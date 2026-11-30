"""Decorator-based loader registry keyed by ``(source_system, entity)``."""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable

from cem.ingestion.base import LOAD_KINDS, Loader

_REGISTRY: dict[tuple[str, str], type[Loader]] = {}


class UnknownLoaderError(KeyError):
    pass


def register[L: type[Loader]](cls: L) -> L:
    """Class decorator: ``@register`` on a :class:`Loader` subclass."""
    key = (cls.source_system, cls.entity)
    if cls.load_kind not in LOAD_KINDS:
        raise ValueError(f"{cls.__name__}.load_kind must be one of {LOAD_KINDS}")
    if key in _REGISTRY:
        raise ValueError(f"loader already registered for {key}: {_REGISTRY[key].__name__}")
    _REGISTRY[key] = cls
    return cls


def get_loader(source_system: str, entity: str) -> type[Loader]:
    try:
        return _REGISTRY[(source_system, entity)]
    except KeyError:
        raise UnknownLoaderError(f"no loader registered for {source_system}/{entity}") from None


def all_loaders() -> list[type[Loader]]:
    return [_REGISTRY[key] for key in sorted(_REGISTRY)]


def load_sources(on_error: Callable[[str, Exception], None] | None = None) -> None:
    """Import every module in ``cem.ingestion.sources`` so its ``@register`` decorators run."""
    from cem.ingestion import sources

    for module in pkgutil.iter_modules(sources.__path__, prefix=f"{sources.__name__}."):
        try:
            importlib.import_module(module.name)
        except Exception as exc:
            if on_error is None:
                raise
            on_error(module.name, exc)
