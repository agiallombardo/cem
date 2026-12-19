"""The example seed pack: ``seeds/example/*.sql``, applied by ``cem db seed example``.

CEM is a framework. The baseline seeds only the lookup rows that fit any installation; the rows that describe one
organisation (team functions, units and their conversions, cost categories) are an EXAMPLE an adopter copies and
edits. Every file is idempotent (``INSERT ... ON CONFLICT DO NOTHING``), so applying the pack twice changes nothing.
Like the migrations, the pack sits beside the package in a source checkout (and in the image), not inside it.
"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction

EXAMPLE_DIR = Path(__file__).resolve().parents[3] / "seeds" / "example"


class SeedPackNotFoundError(Exception):
    """The pack directory is missing or holds no .sql file (a wheel install has no seeds/ directory)."""


def pack_files(directory: Path | None = None) -> list[Path]:
    """The pack's SQL files in name order (the numeric prefix is the apply order)."""
    directory = directory or EXAMPLE_DIR
    files = sorted(directory.glob("*.sql")) if directory.is_dir() else []
    if not files:
        raise SeedPackNotFoundError("the example seed pack (seeds/example/*.sql) was not found")
    return files


PSQL_ACTOR = "cli/psql"


def pack_body(directory: Path | None = None) -> str:
    """The pack's files only, each under its own name, with no transaction wrapper: for a caller that already
    holds a transaction (a COMMIT inside it would end that transaction). Each file ends in a newline and an
    extra ``;`` (an empty statement when the file already ends in one), so a file without a trailing ``;``
    never runs into the next statement."""
    parts = []
    for f in pack_files(directory):
        text = f.read_text(encoding="utf-8")
        if not text.endswith("\n"):
            text += "\n"
        parts.append(f"-- {f.name}\n{text};\n")
    return "\n".join(parts)


def pack_sql(directory: Path | None = None, actor: str = PSQL_ACTOR) -> str:
    """The whole pack as one script for ``psql`` (``--print``): all or none, with the session settings that
    ``cem.db.transaction`` applies (the tables refuse a non-UTC session, and the audited tables record
    ``cem.actor``), then each file under its own name."""
    quoted = "'" + actor.replace("'", "''") + "'"
    head = (
        "BEGIN;\n"
        "SET LOCAL TimeZone = 'UTC';\n"
        "SET LOCAL DateStyle = 'ISO, MDY';\n"
        "-- the audit actor of these rows; change it to who is applying the pack\n"
        f"SELECT set_config('cem.actor', {quoted}, true);\n"
    )
    return f"{head}\n{pack_body(directory)}\nCOMMIT;\n"


async def apply(engine: AsyncEngine, actor: str, directory: Path | None = None) -> int:
    """Run every file of the pack in ONE transaction (all or none); returns the number of files.

    The session settings and the audit actor are set by ``transaction``: the tables refuse a non-UTC session,
    and the audited tables record who wrote."""
    files = pack_files(directory)
    async with transaction(engine, actor) as conn:
        for f in files:
            # the files are the repository's own, never a caller's input. no_parameters sends the text to the driver
            # without a parameter set, so psycopg does not scan it for % placeholders: a literal '50%' stays as written
            await conn.exec_driver_sql(
                f.read_text(encoding="utf-8"), execution_options={"no_parameters": True}
            )
    return len(files)
