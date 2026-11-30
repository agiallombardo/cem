from collections.abc import Iterator
from pathlib import Path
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


# ---- load_sources after a module that registered and then raised -------------------------------

_LOADER_BODY = """
from typing import ClassVar

from cem.ingestion.base import FetchContext, Loader, Page
from cem.ingestion.registry import register


@register
class {cls}(Loader):
    source_system: ClassVar[str] = "t"
    entity: ClassVar[str] = "{entity}"
    load_kind: ClassVar[str] = "delta"

    async def fetch_page(self, ctx: FetchContext) -> Page:
        return Page([])
"""


@pytest.fixture
def package(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Path]:
    """A throwaway ``cem.ingestion.sources`` search path (the real example module is not on it)."""
    import importlib
    import sys

    from cem.ingestion import sources

    monkeypatch.setattr(sources, "__path__", [str(tmp_path)])
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    before = set(sys.modules)
    importlib.invalidate_caches()
    yield tmp_path
    for name in set(sys.modules) - before:
        del sys.modules[name]
        if name.startswith(f"{sources.__name__}."):  # the import also set the leaf on the package
            leaf = name.rsplit(".", 1)[1]
            if hasattr(sources, leaf):
                delattr(sources, leaf)
    importlib.invalidate_caches()


def _write(package: Path, name: str, entity: str, tail: str = "") -> None:
    body = _LOADER_BODY.format(cls=name.title().replace("_", ""), entity=entity) + tail
    (package / f"{name}.py").write_text(body)


def test_a_module_that_registered_then_raised_leaves_nothing_behind(package: Path) -> None:
    _write(package, "aa_dep", "dep")
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('the real error')\n")
    for _ in range(2):  # the retry must hit the SAME error, not 'already registered'
        with pytest.raises(RuntimeError, match="the real error"):
            registry.load_sources()
    keys = {key for key in registry._REGISTRY}
    assert ("t", "broken") not in keys
    assert ("t", "dep") in keys  # a module that imported fine keeps its loader


def test_a_fixed_module_loads_on_the_next_call(package: Path) -> None:
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('the real error')\n")
    with pytest.raises(RuntimeError):
        registry.load_sources()
    _write(package, "bb_broken", "broken")
    registry.load_sources()
    assert registry.get_loader("t", "broken").entity == "broken"


def test_a_sibling_imported_by_the_broken_module_keeps_its_loader(package: Path) -> None:
    # ``cc_helper`` sorts after the broken module, so it is first imported (and registered) by
    # the broken module itself; it stays in sys.modules, is never re-executed, so its loader
    # must survive the clean-up.
    _write(package, "cc_helper", "helper")
    _write(
        package,
        "bb_broken",
        "broken",
        tail="\nfrom cem.ingestion.sources import cc_helper  # noqa: F401\nraise RuntimeError('x')\n",
    )
    for _ in range(2):
        with pytest.raises(RuntimeError, match="x"):
            registry.load_sources()
        assert ("t", "helper") in registry._REGISTRY
        assert ("t", "broken") not in registry._REGISTRY


def test_on_error_gets_the_real_error_every_time_and_the_registry_stays_clean(
    package: Path,
) -> None:
    _write(package, "aa_ok", "ok")
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('the real error')\n")
    seen: list[tuple[str, Exception]] = []
    for _ in range(2):
        registry.load_sources(on_error=lambda name, exc: seen.append((name, exc)))
    assert [(n, type(e), str(e)) for n, e in seen] == [
        ("cem.ingestion.sources.bb_broken", RuntimeError, "the real error")
    ] * 2
    assert ("t", "broken") not in registry._REGISTRY and ("t", "ok") in registry._REGISTRY


def test_a_genuine_duplicate_is_still_refused_and_the_first_owner_stays(package: Path) -> None:
    first = registry.register(_make("t", "dup"))
    _write(package, "aa_dup", "dup")
    for _ in range(2):
        with pytest.raises(ValueError, match="already registered"):
            registry.load_sources()
    assert registry.get_loader("t", "dup") is first


def test_a_base_exception_is_not_passed_to_on_error_but_still_cleans_up(package: Path) -> None:
    _write(package, "bb_broken", "broken", tail="\nraise KeyboardInterrupt\n")
    seen: list[str] = []
    with pytest.raises(KeyboardInterrupt):
        registry.load_sources(on_error=lambda name, exc: seen.append(name))
    assert seen == [] and ("t", "broken") not in registry._REGISTRY


def test_a_module_imported_and_swallowed_by_a_sibling_leaves_no_registration(
    package: Path,
) -> None:
    # aa imports bb inside try/except: bb registered, then raised; aa itself succeeds, so the
    # failure-time clean-up (which only runs for the module being imported) never sees bb
    _write(
        package,
        "aa_swallower",
        "swallow",
        tail=(
            "\ntry:\n    from cem.ingestion.sources import bb_broken  # noqa: F401\n"
            "except RuntimeError:\n    pass\n"
        ),
    )
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('the real error')\n")
    for _ in range(2):
        with pytest.raises(RuntimeError, match="the real error"):  # not 'already registered'
            registry.load_sources()
    assert ("t", "swallow") in registry._REGISTRY and ("t", "broken") not in registry._REGISTRY


def test_a_stale_entry_of_a_gone_sources_module_is_dropped_before_the_first_import(
    package: Path,
) -> None:
    stale = _make("t", "stale")
    stale.__module__ = "cem.ingestion.sources.vanished"
    registry.register(stale)
    other = registry.register(_make("t", "elsewhere"))  # not a sources module: untouched
    registry.load_sources()
    assert ("t", "stale") not in registry._REGISTRY
    assert registry.get_loader("t", "elsewhere") is other


def test_a_registration_after_a_swallowed_import_of_the_same_key_is_a_live_duplicate(
    package: Path,
) -> None:
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('bb error')\n")
    _write(
        package,
        "aa_taker",
        "broken",
        tail=(
            "\ntry:\n    from cem.ingestion.sources import bb_broken  # noqa: F401\n"
            "except RuntimeError:\n    pass\n"
        ),
    )
    # aa's own @register runs BEFORE its trailing import (the tail is appended after the class), so
    # the order is: aa registers, then bb tries the same key: a genuine duplicate between two live
    # modules, refused. bb's ValueError is not a RuntimeError, so it escapes aa and aa fails.
    with pytest.raises(ValueError, match="already registered"):
        registry.load_sources()


def test_two_swallowers_of_one_failing_module_give_no_misleading_error(package: Path) -> None:
    _write(package, "dd_boom", "dd", tail="\nraise RuntimeError('dd boom')\n")
    swallow = "\ntry:\n    from cem.ingestion.sources import dd_boom  # noqa: F401\nexcept RuntimeError:\n    pass\n"
    _write(
        package,
        "bb_second",
        "second",
        tail=swallow,
    )
    _write(
        package,
        "aa_first",
        "first",
        tail=swallow + "\nfrom cem.ingestion.sources import bb_second  # noqa: F401\n",
    )
    for _ in range(2):
        with pytest.raises(RuntimeError, match="dd boom"):  # dd's own turn: its real error
            registry.load_sources()
    assert {("t", "first"), ("t", "second")} <= set(registry._REGISTRY)
    assert ("t", "dd") not in registry._REGISTRY


def test_register_replaces_only_the_entry_of_a_vanished_sources_module(package: Path) -> None:
    gone = _make("t", "k")
    gone.__module__ = "cem.ingestion.sources.vanished"
    registry.register(gone)
    fresh = registry.register(_make("t", "k"))  # a stale sources entry: replaced
    assert registry.get_loader("t", "k") is fresh
    with pytest.raises(ValueError, match="already registered"):  # a live one: refused
        registry.register(_make("t", "k"))


def test_a_swallower_that_imports_first_may_take_the_key_of_the_module_that_failed(
    package: Path,
) -> None:
    _write(package, "bb_broken", "broken", tail="\nraise RuntimeError('bb error')\n")
    (package / "aa_taker.py").write_text(
        "try:\n    from cem.ingestion.sources import bb_broken  # noqa: F401\n"
        "except RuntimeError:\n    pass\n" + _LOADER_BODY.format(cls="Taker", entity="broken")
    )
    # aa loads (the stale entry of the gone bb no longer blocks it) ...
    errors: list[tuple[str, Exception]] = []
    registry.load_sources(on_error=lambda name, exc: errors.append((name, exc)))
    # ... then bb's own turn registers the same key: a genuine duplicate of aa's live loader. That
    # is the error reported for bb (its own RuntimeError comes after the register call).
    assert [(n, type(e)) for n, e in errors] == [("cem.ingestion.sources.bb_broken", ValueError)]
    assert registry.get_loader("t", "broken").__name__ == "Taker"
