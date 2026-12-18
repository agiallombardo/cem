"""Shared helpers for HTTP sources built on dlt's RESTClient: settings, secrets, paging guards.

Credentials and base URLs come only from dlt's configuration (env `SOURCES__<SOURCE>__<NAME>` or
`.dlt/secrets.toml` / `.dlt/config.toml`, section `sources.<source>`), never from the repo. Error
messages name the missing setting, never a value.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from cem.ingestion.errors import LoaderConfigError

if TYPE_CHECKING:
    from dlt.sources.helpers.requests import Response
    from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

DEFAULT_MAX_PAGES = 100_000
MAX_PAGE_SIZE = 10_000
#: Payload names whose source field is not configurable: paging and change detection rely on them.
FIXED_FIELDS = ("source_key", "source_updated_at")


class SourceConfigError(LoaderConfigError):
    """A source setting is missing or unusable. The message names the setting, never its value."""


class MissingCredentials(SourceConfigError):
    pass


class SourceDataError(RuntimeError):
    """The source returned data that cannot be paged safely. Unlike a configuration error this may
    pass on a retry. The message never quotes a value."""

    safe_to_store = True  # our own message, no source values
    retryable = True


class UnexpectedNextUrl(RuntimeError):
    """A paging link left the API host or scheme: following it would send credentials there."""

    safe_to_store = True  # our own message, no source values
    retryable = False  # the source would send the same link again


class PagingLoop(RuntimeError):
    """Paging did not advance (a repeated next link or keyset) or exceeded the page cap."""

    safe_to_store = True  # our own message, no source values

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable  # False for the page cap: a retry stops at the same place


def _lookup(kind: str, key: str) -> Any:
    """The raw dlt value of `key`; a seam so tests can ignore any local .dlt/*.toml."""
    import dlt

    store = dlt.secrets if kind == "secret" else dlt.config
    return store.get(key)


def _providers() -> list[Any]:
    """dlt's config providers, secret ones included; a seam like `_lookup`."""
    import dlt

    return list(dlt.config.config_providers)


def _refuse_unknown_fields(section: str, entity: str, names: set[str]) -> None:
    """Refuse a non-empty ``<entity>_field_*`` setting that `_lookup` would never read, so a
    misspelled one does not silently leave the default in place. Names only, never values."""
    from dlt.common.typing import AnyType, TSecretValue

    prefix = f"{entity}_field_"
    known = {prefix + name for name in names}
    unknown: set[str] = set()
    env_prefix = env_hint(section, prefix)
    readable = {env_hint(section, key) for key in known}
    for env, value in os.environ.items():
        if value and env.upper().startswith(env_prefix) and env not in readable:
            # the setting part as typed, lowercased when it is the usual all-caps form
            typed = env[len(env_hint(section, "")) :]
            unknown.add(typed.lower() if typed.isupper() else typed)
    for provider in _providers():
        if provider.is_empty:
            continue
        hint = TSecretValue if provider.supports_secrets else AnyType
        table, _ = provider.get_value(section, hint, None, "sources")
        if not isinstance(table, Mapping):  # the environment has no tables: scanned above
            continue
        for key, value in table.items():
            if value not in (None, "") and key.casefold().startswith(prefix) and key not in known:
                unknown.add(key)
    if unknown:
        key = min(unknown)
        shown = key if re.fullmatch(r"[A-Za-z0-9_]+", key) else f"{prefix}<unprintable name>"
        raise SourceConfigError(
            f"sources.{section}.{shown} is not a configurable field setting; "
            f"use one of: {', '.join(sorted(known))}"
        )


def _key(section: str, name: str) -> str:
    return f"sources.{section}.{name}"


def env_hint(section: str, name: str) -> str:
    return f"SOURCES__{section.upper()}__{name.upper()}"


def secret(section: str, name: str) -> str | None:
    v = _lookup("secret", _key(section, name))
    return str(v) if v not in (None, "") else None


def setting(section: str, name: str, default: str | None = None) -> str | None:
    v = _lookup("config", _key(section, name))
    if v in (None, ""):  # a plain value may also be provided as a secret
        v = _lookup("secret", _key(section, name))
    return str(v) if v not in (None, "") else default


def int_setting(section: str, name: str, default: int, lo: int, hi: int) -> int:
    raw = setting(section, name)
    if raw is None:
        return default
    try:
        v = int(raw)
    except ValueError:
        raise SourceConfigError(f"sources.{section}.{name} must be an integer") from None
    if not lo <= v <= hi:
        raise SourceConfigError(f"sources.{section}.{name} must be between {lo} and {hi}")
    return v


def max_pages(section: str) -> int:
    return int_setting(section, "max_pages", DEFAULT_MAX_PAGES, 1, 10**9)


def require_base_url(section: str) -> str:
    url = setting(section, "base_url")
    if url is None:
        raise MissingCredentials(
            f"missing setting sources.{section}.base_url (env {env_hint(section, 'base_url')})"
        )
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise SourceConfigError(f"sources.{section}.base_url must be an https URL")
    if "@" in parsed.netloc:
        raise SourceConfigError(f"sources.{section}.base_url must not contain credentials")
    return url.rstrip("/")


def require_all(section: str, names: tuple[str, ...]) -> dict[str, str]:
    """All of `names` as secrets, or MissingCredentials listing the missing names."""
    got = {n: secret(section, n) for n in names}
    missing = [n for n, v in got.items() if v is None]
    if missing:
        hints = ", ".join(f"sources.{section}.{n} (env {env_hint(section, n)})" for n in missing)
        raise MissingCredentials(f"missing credentials: {hints}")
    return {n: v for n, v in got.items() if v is not None}


def require_pattern(section: str, name: str, value: str, pattern: str) -> str:
    if not re.fullmatch(pattern, value):
        raise SourceConfigError(f"sources.{section}.{name} has an invalid format")
    return value


def field_map(
    section: str, entity: str, defaults: Mapping[str, str], pattern: str
) -> dict[str, str]:
    """`defaults` (source field -> payload name) with each source field replaced by the one set in
    ``sources.<section>.<entity>_field_<payload name>``. A configured name must match `pattern` (it
    goes into the source's query) and may not repeat another field, ignoring case. Any other
    ``<entity>_field_*`` setting is refused."""
    _refuse_unknown_fields(section, entity, set(defaults.values()) - set(FIXED_FIELDS))
    fields: dict[str, str] = {}  # payload name -> source field
    configured: list[str] = []
    for source, name in defaults.items():
        key = f"{entity}_field_{name}"
        value = None if name in FIXED_FIELDS else setting(section, key)
        if value is not None:
            source = require_pattern(section, key, value, pattern)
            configured.append(name)
        fields[name] = source
    used = [source.casefold() for source in fields.values()]
    for name in configured:
        if used.count(fields[name].casefold()) > 1:
            raise SourceConfigError(
                f"sources.{section}.{entity}_field_{name} repeats a field already in use"
            )
    return {source: name for name, source in fields.items()}


def as_utc(since: datetime | None) -> datetime | None:
    """The watermark as an aware UTC datetime (naive input is read as UTC); None passes through."""
    if since is None:
        return None
    if since.tzinfo is None:
        since = since.replace(tzinfo=UTC)
    return since.astimezone(UTC)


def check_host(next_ref: Any, host: str) -> None:
    """A next link must be relative or https on the API host."""
    if next_ref:
        p = urlparse(str(next_ref))
        if p.netloc and (p.scheme != "https" or p.netloc.lower() != host.lower()):
            raise UnexpectedNextUrl("next page URL leaves the API host or is not https")


def same_host_paginator(
    next_url_path: str, host: str, max_pages: int = DEFAULT_MAX_PAGES
) -> JSONLinkPaginator:
    """A JSONLinkPaginator that refuses a next link leaving the API host, repeating, or past the
    page cap."""
    from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

    class SameHostJSONLinkPaginator(JSONLinkPaginator):
        def __init__(self) -> None:
            super().__init__(next_url_path=next_url_path)
            self._seen: set[str] = set()

        def update_state(self, response: Response, data: list[Any] | None = None) -> None:
            super().update_state(response, data)
            ref = self._next_reference
            check_host(ref, host)
            if ref:
                if ref in self._seen:
                    raise PagingLoop("paging did not advance")
                if len(self._seen) + 1 >= max_pages:
                    raise PagingLoop("page cap reached", retryable=False)
                self._seen.add(ref)

    return SameHostJSONLinkPaginator()
