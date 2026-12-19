"""Decorator-based loader registry keyed by ``(source_system, entity)``."""

from __future__ import annotations

import importlib
import pkgutil
import sys
from collections.abc import Callable, Sequence

from cem.derive.roles import ROLE_FIELDS, ROLES
from cem.ingestion.base import LOAD_KINDS, Loader

_REGISTRY: dict[tuple[str, str], type[Loader]] = {}


class UnknownLoaderError(KeyError):
    pass


def register[L: type[Loader]](cls: L) -> L:
    """Class decorator: ``@register`` on a :class:`Loader` subclass."""
    key = (cls.source_system, cls.entity)
    if cls.load_kind not in LOAD_KINDS:
        raise ValueError(f"{cls.__name__}.load_kind must be one of {LOAD_KINDS}")
    if cls.role is not None:
        if cls.role not in ROLES:
            raise ValueError(f"{cls.__name__}.role must be one of {ROLES}")
        # only staged loaders declare a feed allow-list
        feed = getattr(cls, "feed", None)
        unknown = sorted(set(feed.allow) - ROLE_FIELDS[cls.role]) if feed else []
        if unknown:
            raise ValueError(
                f"{cls.__name__}.feed has fields outside role {cls.role!r}: {', '.join(unknown)}"
            )
    if key in _REGISTRY:
        existing = _REGISTRY[key]
        raise ValueError(
            f"loader already registered for {key}: existing "
            f"{existing.__module__}.{existing.__qualname__}, new {cls.__module__}.{cls.__qualname__}"
        )
    _REGISTRY[key] = cls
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


def _forget_vanished_sources(prefix: str) -> None:
    """Drop any loader of a sources module that is no longer imported, new or not.

    A module that swallows the failure of one it imported (``try: from . import bb except
    Exception``) succeeds while ``bb``'s class stays registered, and ``bb`` would then report
    "already registered" when its own turn comes. (Classes built by a factory under another
    module name are not covered.)"""
    for key in [k for k, cls in _REGISTRY.items() if cls.__module__.startswith(prefix)]:
        if _REGISTRY[key].__module__ not in sys.modules:
            del _REGISTRY[key]


class SourceModuleError(RuntimeError):
    """A module named in ``CEM_INGEST_SOURCE_MODULES`` could not be imported."""


def _import_extra(name: str) -> None:
    """Import one adopter module, and, when it is a package, each of its direct submodules (like
    the built-in ``cem.ingestion.sources``). A failure leaves no registration behind."""
    from cem.ingestion.extract import staging

    before = set(_REGISTRY)
    sources_before = staging.snapshot_record_sources()
    try:
        module = importlib.import_module(name)
        path = getattr(module, "__path__", None)
        if path is not None:
            for sub in pkgutil.iter_modules(path, prefix=f"{name}."):
                importlib.import_module(sub.name)
    except BaseException as exc:
        _forget_failed_registrations(before)
        _forget_vanished_sources(f"{name}.")
        staging.forget_failed_record_sources(
            sources_before
        )  # a retry must meet the real error again
        if not isinstance(exc, Exception):
            raise
        raise SourceModuleError(
            f"cannot import source module {name!r} (CEM_INGEST_SOURCE_MODULES): "
            f"{type(exc).__name__}; see the chained error"
        ) from exc
    _forget_vanished_sources(f"{name}.")


def load_sources(
    on_error: Callable[[str, Exception], None] | None = None,
    modules: Sequence[str] | None = None,
) -> None:
    """Import every module in ``cem.ingestion.sources``, then the adopter modules, so their
    ``@register`` decorators run.

    ``modules`` defaults to ``Settings.ingest_source_modules`` (``CEM_INGEST_SOURCE_MODULES``): dotted
    module or package names outside this package. An import failure raises
    :class:`SourceModuleError` naming the module (or goes to ``on_error`` with the module name).

    A module that fails leaves no registration behind, so a later call raises (or reports) the
    same error again instead of a duplicate-registration one.
    """
    from cem.ingestion import sources

    prefix = f"{sources.__name__}."
    _forget_vanished_sources(prefix)
    for module in pkgutil.iter_modules(sources.__path__, prefix=prefix):
        before = set(_REGISTRY)
        try:
            importlib.import_module(module.name)
        except BaseException as exc:
            _forget_failed_registrations(before)
            _forget_vanished_sources(prefix)
            if on_error is None or not isinstance(exc, Exception):
                raise
            on_error(module.name, exc)
        else:
            _forget_vanished_sources(prefix)
    if modules is None:
        from cem.config import get_settings

        modules = get_settings().source_modules()
    for name in modules:
        try:
            _import_extra(name)
        except SourceModuleError as exc:
            if on_error is None:
                raise
            on_error(name, exc.__cause__ if isinstance(exc.__cause__, Exception) else exc)
