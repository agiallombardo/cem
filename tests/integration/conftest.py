"""Integration fixtures: a uniquely named throwaway database per test session.

``CEM_TEST_DATABASE_URL`` points at a PostgreSQL 18 server (any existing database on it, normally ``postgres``;
stock PostgreSQL is enough: the tests of the optional timescaledb, vector and age extensions skip when the server
lacks them). The session fixture creates ``cem_it_<random>_test`` there, applies every migration
through Alembic and drops the database at the end. Nothing in the named database is touched.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, ClassVar

import httpx
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.db.transaction import transaction
from cem.ingestion.base import FetchContext, Loader, Page
from cem.ingestion.session import SourceSession, TokenBucket

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def alembic_config(url: str) -> Config:
    cfg = Config(os.path.join(REPO_ROOT, "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return cfg


@contextmanager
def throwaway_database() -> Iterator[str]:
    """Create a uniquely named empty database on the test server; yield its URL; drop it afterwards."""
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    admin = create_engine(
        admin_url, isolation_level="AUTOCOMMIT", connect_args={"prepare_threshold": None}
    )
    with admin.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{name}"'))
    url = make_url(admin_url).set(database=name).render_as_string(hide_password=False)
    try:
        yield url
    finally:
        with admin.connect() as conn:
            conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


def load_example_seeds(conn: Any) -> None:
    """Apply the example seed pack (seeds/example/*.sql) on a psycopg connection, inside its transaction.

    The baseline seeds only what fits any installation; a test that needs a unit such as ``endpoint``, a cost
    category or a team function loads the pack explicitly (the connection's session must be UTC / ISO). The wrapper-free
    ``pack_body`` is used: ``pack_sql``'s COMMIT would end the caller's transaction and its settings."""
    from cem.db import seeds

    conn.execute(seeds.pack_body())  # no BEGIN/COMMIT: the caller's transaction stays open


@pytest.fixture(scope="session")
def migrated_url() -> Iterator[str]:
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        yield url


@pytest.fixture(scope="session")
def clean_head_url() -> Iterator[str]:
    """A database migrated to head that no other test writes to (``migrated_url`` is shared and written to)."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        yield url


@pytest.fixture
async def engine(migrated_url: str) -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(migrated_url, connect_args={"prepare_threshold": None})
    yield eng
    await eng.dispose()


@dataclass(frozen=True, slots=True)
class Feed:
    code: str
    entity: str
    source_system_id: int
    lands_in: str


async def register_feed(
    engine: AsyncEngine, entity: str = "account", lands_in: str = "landing", code: str | None = None
) -> Feed:
    """Seed a uniquely named source system and one feed (tests never share feeds)."""
    code = code or f"it_{uuid.uuid4().hex[:10]}"
    async with transaction(engine, "test") as conn:
        ssid = (
            await conn.execute(
                text(
                    "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
                    "ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name RETURNING source_system_id"
                ),
                {"c": code},
            )
        ).scalar_one()
        await conn.execute(
            text(
                "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, "
                "expected_interval, late_after) "
                "VALUES (:s, :e, 'test feed', :l, interval '1 hour', interval '2 hours')"
            ),
            {"s": ssid, "e": entity, "l": lands_in},
        )
    return Feed(code, entity, int(ssid), lands_in)


async def mark_running(conn: Any, job_id: int) -> None:
    """A claim as a test needs one: a queued or paused job becomes running with a lease. The schema allows
    ``succeeded`` only from ``running`` and a lease only while running, so a test that wants a finished job
    passes through here and then clears the lease in the same UPDATE that finishes it."""
    await conn.execute(
        text(
            "UPDATE landing.ingest_job SET status = 'running', lease_owner = 'test', "
            "lease_until = now() + interval '1 hour', started_at = COALESCE(started_at, now()) "
            "WHERE job_id = :j AND status IN ('queued', 'paused')"
        ),
        {"j": job_id},
    )


@pytest.fixture
async def quiet_queue(engine: AsyncEngine) -> None:
    """Retire every open job so a test that claims from the global queue sees only its own."""
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'cancelled', finished_at = now(), "
                "control_request = NULL, control_requested_by = NULL "
                "WHERE status IN ('queued','paused')"
            )
        )
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'failed', finished_at = now(), "
                "lease_owner = NULL, lease_until = NULL, control_request = NULL, "
                "control_requested_by = NULL WHERE status = 'running'"
            )
        )


# ---- a scripted, page-based loader ----------------------------------------------------------------


def make_session() -> SourceSession:
    return SourceSession(httpx.AsyncClient(), TokenBucket(0), asyncio.Semaphore(1))


class ScriptedLoader(Loader):
    """Hands out whatever ``script(ctx)`` returns; records every FetchContext it was given."""

    source_system: ClassVar[str] = "unset"
    entity: ClassVar[str] = "unset"

    def __init__(self, script: Callable[[FetchContext], Page]) -> None:
        self.script = script
        self.calls: list[FetchContext] = []

    async def fetch_page(self, ctx: FetchContext) -> Page:
        self.calls.append(ctx)
        return self.script(ctx)


def scripted_loader(
    feed: Feed, script: Callable[[FetchContext], Page], **class_attrs: Any
) -> ScriptedLoader:
    cls = type(
        "Scripted",
        (ScriptedLoader,),
        {"source_system": feed.code, "entity": feed.entity, **class_attrs},
    )
    return cls(script)  # type: ignore[no-any-return]


def pages_script(pages: list[Page]) -> Callable[[FetchContext], Page]:
    """Page N is served for page_token str(N); the first call has no token."""

    def script(ctx: FetchContext) -> Page:
        index = int(ctx.page_token) if ctx.page_token else 0
        return pages[index]

    return script


async def ensure_shadow_partition(conn: Any, job_id: int) -> None:
    """Create the ``landing.shadow_record`` partition of a running shadow job (what the shadow run
    does at its start); a test that inserts shadow rows by hand needs it first."""
    await conn.execute(text("SELECT landing.shadow_partition_ensure(:j)"), {"j": job_id})
