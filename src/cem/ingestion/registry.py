"""Decorator-based loader registry keyed by ``(source_system, entity)``."""

from __future__ import annotations

import importlib
import pkgutil
import sys
import weakref
from collections.abc import Callable
from types import ModuleType

from cem.ingestion.base import LOAD_KINDS, Loader

_REGISTRY: dict[tuple[str, str], type[Loader]] = {}


class UnknownLoaderError(KeyError):
    pass


_SOURCES_PREFIX = "cem.ingestion.sources."


#: The module object each loader class was registered from. A class of a module that failed after
#: ``@register`` outlives it, and a retry's NEW module object has the same name, so the name in
#: ``sys.modules`` alone cannot tell the two apart while the retry is still executing.
_OWNER: weakref.WeakKeyDictionary[type, ModuleType | None] = weakref.WeakKeyDictionary()


def _vanished(cls: type[Loader]) -> bool:
    """A loader of a sources module that is no longer the imported one (it raised after
    ``@register``, or is being imported again)."""
    name = cls.__module__
    if not name.startswith(_SOURCES_PREFIX):
        return False
    owner = _OWNER.get(cls)
    return owner is None or sys.modules.get(name) is not owner


def register[L: type[Loader]](cls: L) -> L:
    """Class decorator: ``@register`` on a :class:`Loader` subclass."""
    key = (cls.source_system, cls.entity)
    if cls.load_kind not in LOAD_KINDS:
        raise ValueError(f"{cls.__name__}.load_kind must be one of {LOAD_KINDS}")
    if key in _REGISTRY and not _vanished(_REGISTRY[key]):
        raise ValueError(f"loader already registered for {key}: {_REGISTRY[key].__name__}")
    _REGISTRY[key] = cls
    _OWNER[cls] = sys.modules.get(cls.__module__)
    return cls


def get_loader(source_system: str, entity: str) -> type[Loader]:
    try:
        return _REGISTRY[(source_system, entity)]
    except KeyError:
        raise UnknownLoaderError(f"no loader registered for {source_system}/{entity}") from None


def all_loaders() -> list[type[Loader]]:
    return [_REGISTRY[key] for key in sorted(_REGISTRY)]


def _forget_failed_registrations(before: set[tuple[str, str]]) -> None:
    """Drop the loaders a failed import registered.

    ``@register`` runs while the module body executes; if the body then raises, importlib
    removes the module from ``sys.modules`` but the class stays here, and the retry would die on
    "already registered" and hide the real error. Only keys that are new since ``before`` and
    whose module is gone are removed: a submodule that imported fine stays in ``sys.modules``,
    is not executed again, and so keeps its registration.
    """
    for key in set(_REGISTRY) - before:
        if _REGISTRY[key].__module__ not in sys.modules:
            del _REGISTRY[key]


def _forget_vanished_sources() -> None:
    """Drop any loader of a sources module that is no longer imported, new or not.

    A module that swallows the failure of one it imported (``try: from . import bb except
    Exception``) succeeds while ``bb``'s class stays registered, and ``bb`` would then report
    "already registered" when its own turn comes. (Classes built by a factory under another
    module name are not covered.)"""
    for key in [k for k, cls in _REGISTRY.items() if _vanished(cls)]:
        del _REGISTRY[key]


def load_sources(on_error: Callable[[str, Exception], None] | None = None) -> None:
    """Import every module in ``cem.ingestion.sources`` so its ``@register`` decorators run.

    A module that fails leaves no registration behind, so a later call raises (or reports) the
    same error again instead of a duplicate-registration one.
    """
    from cem.ingestion import sources

    prefix = f"{sources.__name__}."
    _forget_vanished_sources()
    for module in pkgutil.iter_modules(sources.__path__, prefix=prefix):
        before = set(_REGISTRY)
        try:
            importlib.import_module(module.name)
        except BaseException as exc:
            _forget_failed_registrations(before)
            _forget_vanished_sources()
            if on_error is None or not isinstance(exc, Exception):
                raise
            on_error(module.name, exc)
        else:
            _forget_vanished_sources()
