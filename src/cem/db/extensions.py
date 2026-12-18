"""Optional PostgreSQL extensions: TimescaleDB, pgvector and Apache AGE.

The hub installs and runs on stock PostgreSQL with only the contrib modules the baseline creates (pg_trgm,
btree_gist). Nothing in the schema depends on these three: no table is a hypertable, no column is a vector and no
graph exists. A hub whose server has them can turn them on with ``cem db extensions enable``; this is not a
migration, so it never changes the schema version and a hub without them is not behind.

``CREATE EXTENSION`` runs with the schema named: without it the extension goes to the first schema of the role's
search_path, and timescaledb cannot be moved afterwards. age fixes its own schema (ag_catalog).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(frozen=True, slots=True)
class OptionalExtension:
    name: str
    schema: str | None  # None: the extension fixes its own schema
    needs_preload: bool  # must be in shared_preload_libraries before CREATE EXTENSION works


OPTIONAL_EXTENSIONS: tuple[OptionalExtension, ...] = (
    OptionalExtension("timescaledb", "public", needs_preload=True),
    OptionalExtension("vector", "public", needs_preload=False),
    OptionalExtension("age", None, needs_preload=False),
)
NAMES: tuple[str, ...] = tuple(e.name for e in OPTIONAL_EXTENSIONS)


class ExtensionsUnavailableError(Exception):
    """The server cannot create the requested extensions. The message names each one and what is missing."""


def choose(names: Iterable[str]) -> list[OptionalExtension]:
    """The requested extensions in install order; none given means all three. Names are case-insensitive (lower-cased).
    ValueError names an empty or unknown one."""
    given = [n.strip().lower() for n in names]
    if any(not n for n in given):
        raise ValueError("empty extension name (choose from " + ", ".join(NAMES) + ")")
    wanted = list(dict.fromkeys(given)) or list(NAMES)
    unknown = [n for n in wanted if n not in NAMES]
    if unknown:
        raise ValueError(f"unknown extension {', '.join(unknown)} (choose from {', '.join(NAMES)})")
    return [e for e in OPTIONAL_EXTENSIONS if e.name in wanted]


def problems(
    wanted: Iterable[OptionalExtension], available: set[str], preloaded: set[str] | None
) -> list[str]:
    """What the server is missing for the requested extensions, one sentence each (empty: all can be created).
    ``preloaded`` None means the role may not read shared_preload_libraries: the preload is not checked, and CREATE EXTENSION
    reports it if it is missing."""
    found: list[str] = []
    for ext in wanted:
        if ext.name not in available:
            found.append(
                f"{ext.name}: not available on this server (install its package; on Azure add "
                f"'{ext.name}' to the azure.extensions server parameter)"
            )
        elif ext.needs_preload and preloaded is not None and ext.name not in preloaded:
            found.append(
                f"{ext.name}: not in shared_preload_libraries (add it to the server setting and "
                "restart the server)"
            )
    return found


def _preloaded(setting: str) -> set[str]:
    return {part.strip().strip('"') for part in setting.split(",") if part.strip()}


_PRELOAD_SQL = "SELECT setting FROM pg_settings WHERE name = 'shared_preload_libraries'"


async def enable(engine: AsyncEngine, wanted: list[OptionalExtension]) -> list[tuple[str, bool]]:
    """Create the requested extensions that are not there, in ONE transaction (all or none).

    Returns ``(name, created)`` for each: ``created`` is False when it already existed. Raises
    ``ExtensionsUnavailableError`` naming everything the server is missing before anything is created. A concurrent
    ``cem db extensions enable`` that creates one first makes ours fail with a unique violation on ``pg_extension``: the
    whole run is repeated once and then finds it there (``already enabled``)."""
    try:
        return await _enable_once(engine, wanted)
    except IntegrityError as exc:
        if getattr(exc.orig, "sqlstate", None) != "23505":
            raise
        return await _enable_once(engine, wanted)


async def _enable_once(
    engine: AsyncEngine, wanted: list[OptionalExtension]
) -> list[tuple[str, bool]]:
    names = [e.name for e in wanted]
    async with engine.connect() as conn:
        available = {
            r[0]
            for r in await conn.execute(
                text("SELECT name FROM pg_available_extensions WHERE name = ANY(:n)"), {"n": names}
            )
        }
        existing = {
            r[0]
            for r in await conn.execute(
                text("SELECT extname FROM pg_extension WHERE extname = ANY(:n)"), {"n": names}
            )
        }
        preloaded: set[str] | None = None
        if any(e.needs_preload and e.name not in existing for e in wanted):
            # shared_preload_libraries is superuser-only to read with current_setting(): pg_settings shows no row to a
            # role that may not see it. No row is not "empty": the check is skipped and CREATE EXTENSION reports it.
            row = (await conn.execute(text(_PRELOAD_SQL))).first()
            preloaded = None if row is None else _preloaded(row[0])
        await conn.rollback()
    missing = problems([e for e in wanted if e.name not in existing], available, preloaded)
    if missing:
        raise ExtensionsUnavailableError("; ".join(missing))
    async with engine.begin() as conn:
        for ext in wanted:
            if ext.name in existing:
                continue
            clause = f" SCHEMA {ext.schema}" if ext.schema else ""
            # names and schemas come from OPTIONAL_EXTENSIONS, never from the caller
            await conn.execute(text(f"CREATE EXTENSION IF NOT EXISTS {ext.name}{clause}"))
    return [(e.name, e.name not in existing) for e in wanted]
