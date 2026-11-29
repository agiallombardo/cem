"""Needs PostgreSQL 17 (CEM_TEST_DATABASE_URL). Skipped otherwise."""

from __future__ import annotations

import os

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.repositories import customers, feeds, ingest
from tests.integration.conftest import REPO_ROOT, register_feed

pytestmark = pytest.mark.integration


async def test_migrations_applied_and_every_table_is_guarded(engine: AsyncEngine) -> None:
    async with transaction(engine, "test") as conn:
        missing = (
            await conn.execute(text("SELECT table_name FROM core.v_missing_utc_guard"))
        ).all()
        version = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
        tables = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname IN ('landing','core','summary','fin') AND c.relkind IN ('r','p')"
                )
            )
        ).scalar_one()
        ingest_tables = (
            (
                await conn.execute(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = 'landing' AND table_name LIKE 'ingest\\_%' "
                        "OR table_name IN ('shadow_record','parity_run','parity_diff') "
                        "ORDER BY 1"
                    )
                )
            )
            .scalars()
            .all()
        )
    assert missing == []
    # the database is at the newest migration the repo ships (no hard-coded revision to bump)
    assert (
        version
        == ScriptDirectory.from_config(
            Config(os.path.join(REPO_ROOT, "alembic.ini"))
        ).get_current_head()
    )
    assert tables > 50
    assert {"ingest_job", "ingest_job_batch", "ingest_checkpoint", "shadow_record"} <= set(
        ingest_tables
    )


async def test_stopped_batch_status_is_accepted_and_unknown_is_refused(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        for status in ("stopped", "succeeded"):
            await conn.execute(
                text(
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status) "
                    "VALUES (:s, :e, 'delta', :st)"
                ),
                {"s": feed.source_system_id, "e": feed.entity, "st": status},
            )
        assert (
            await conn.execute(text("SELECT table_name FROM core.v_missing_utc_guard"))
        ).all() == []
    with pytest.raises(DBAPIError):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status) "
                    "VALUES (:s, :e, 'delta', 'paused')"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )


async def test_transaction_helper_passes_the_utc_guard_and_sets_actor(engine: AsyncEngine) -> None:
    async with transaction(engine, "jane@msp.example") as conn:
        actor = (await conn.execute(text("SELECT current_setting('cem.actor')"))).scalar_one()
        tz = (await conn.execute(text("SHOW TimeZone"))).scalar_one()
        datestyle = (await conn.execute(text("SHOW DateStyle"))).scalar_one()
        await conn.execute(
            text(
                "INSERT INTO core.source_system (code, name, domain) "
                "VALUES ('guard_ok', 'g', 'ticketing')"
            )
        )
    assert actor == "jane@msp.example"
    assert tz == "UTC"
    assert datestyle == "ISO, MDY"  # the hub guard requires exactly this from revision 8
    async with transaction(engine, "test") as conn:
        n = (
            await conn.execute(
                text("SELECT count(*) FROM core.source_system WHERE code='guard_ok'")
            )
        ).scalar_one()
    assert n == 1  # committed


async def test_guard_refuses_a_non_utc_session_without_the_helper(engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError, match="UTC session"):
        async with engine.begin() as conn:
            await conn.execute(text("SET LOCAL TimeZone = 'America/New_York'"))
            await conn.execute(
                text(
                    "INSERT INTO core.source_system (code, name, domain) "
                    "VALUES ('guard_bad', 'g', 'ticketing')"
                )
            )


async def test_guard_also_covers_the_ingest_tables(engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError, match="UTC session"):
        async with engine.begin() as conn:
            await conn.execute(text("SET LOCAL TimeZone = 'America/New_York'"))
            await conn.execute(text("UPDATE landing.ingest_job SET priority = priority"))


async def test_views_and_lookup_are_queryable(engine: AsyncEngine) -> None:
    async with transaction(engine, "test") as conn:
        assert isinstance(await feeds.list_feed_health(conn), list)
        assert isinstance(await feeds.list_late_feeds(conn), list)
        assert await customers.lookup_by_any_id(conn, "does-not-exist") == []
        status = await ingest.ingest_status(conn)
        assert status.queued >= 0
        listed = await ingest.list_jobs(
            conn, status=None, kind=None, source_system=None, entity=None, limit=10
        )
        assert isinstance(listed.items, list)
