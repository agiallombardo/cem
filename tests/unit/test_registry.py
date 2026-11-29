from typing import ClassVar

import pytest

from cem.ingestion import registry
from cem.ingestion.base import FetchContext, Loader, Page


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(registry, "_REGISTRY", {})


def _make(source: str, entity: str, kind: str = "delta") -> type[Loader]:
    class L(Loader):
        source_system: ClassVar[str] = source
        load_kind: ClassVar[str] = kind

        async def fetch_page(self, ctx: FetchContext) -> Page:
            return Page([])

    L.entity = entity
    return L


def test_register_and_get() -> None:
    cls = registry.register(_make("sf", "account"))
    assert registry.get_loader("sf", "account") is cls
    assert registry.all_loaders() == [cls]


def test_register_returns_class_so_it_works_as_decorator() -> None:
    cls = _make("sf", "deal")
    assert registry.register(cls) is cls


def test_duplicate_key_refused() -> None:
    registry.register(_make("sf", "account"))
    with pytest.raises(ValueError, match="already registered"):
        registry.register(_make("sf", "account"))


def test_same_system_different_entity_is_fine() -> None:
    registry.register(_make("sf", "account"))
    registry.register(_make("sf", "deal"))
    assert len(registry.all_loaders()) == 2


def test_bad_load_kind_refused() -> None:
    with pytest.raises(ValueError, match="load_kind"):
        registry.register(_make("sf", "account", kind="weekly"))


def test_full_compare_is_accepted() -> None:
    cls = registry.register(_make("sf", "account", kind="full_compare"))
    assert registry.get_loader("sf", "account") is cls


def test_backfill_load_kind_is_still_accepted() -> None:
    cls = registry.register(_make("sf", "account", kind="backfill"))
    assert registry.get_loader("sf", "account") is cls


def test_unknown_loader() -> None:
    with pytest.raises(registry.UnknownLoaderError):
        registry.get_loader("nope", "nothing")


def test_load_sources_discovers_the_example_template(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib
    import sys

    sys.modules.pop("cem.ingestion.sources.example_http", None)
    registry.load_sources()
    cls = registry.get_loader("example_http", "items")
    assert cls.__name__ == "ExampleHttpLoader"
    importlib.invalidate_caches()
