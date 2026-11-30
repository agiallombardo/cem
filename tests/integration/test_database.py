"""Needs PostgreSQL 17 (CEM_TEST_DATABASE_URL). Skipped otherwise."""

from __future__ import annotations

import os
import re

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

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
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, "
                    "finished_at) VALUES (:s, :e, 'delta', :st, now())"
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
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, "
                    "finished_at) VALUES (:s, :e, 'delta', 'paused', now())"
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


# ---- search paths (cold review round 1, R1; the check of tests/schema/round5_paths.sql S1) -----

# Baseline (0001, deployed, never edited) plpgsql functions that do not pin their search path yet.
# Main's schema draft revision 8 pins them; they ship with migration 0007 (cut-over windows and the
# search-path pins), which is not part of this branch. Remove each name here when 0007 lands.
_BASELINE_UNPINNED_UNTIL_0007 = frozenset(
    {
        # plpgsql
        "core.analyze_partitioned_parents", "core.audit_row", "core.customer_hierarchy_guard",
        "core.cutover_window", "core.ensure_year_partitions", "core.identity_allocation_share_check",
        "core.identity_link_history_guard", "core.merge_customer", "core.merge_guard",
        "core.queue_rebuild", "core.refuse_truncate", "core.reject_cycle",
        "core.require_utc_session", "core.set_updated_at", "core.ticket_propagate_chain",
        "core.ticket_set_chain", "core.touch_updated_at", "fin.cost_entry_guard",
        # sql (not inlined ones: revision 8 pins them)
        "core.ticket_chain_head", "core.ticket_chain_start", "core.ticket_effective_parent",
    }
)  # fmt: skip
# SQL functions that stay unpinned on purpose: a SET clause stops inlining. Each qualifies the
# objects it uses. The core ones are the baseline's (round5_paths.sql); the landing one is 0004's.
_INLINED_SQL_FUNCTIONS = frozenset(
    {
        "core.utc_today", "core.sf_id18", "core.deal_quantity", "core.sold_line_offering_as_of",
        "core.sold_quantity_as_of", "core.lookup_by_any_id", "landing.empty_payload_hash",
    }
)  # fmt: skip
_UNPINNED = text(
    "SELECT n.nspname || '.' || p.proname FROM pg_proc p "
    "JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang "
    "WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND l.lanname = :lang "
    "AND p.prokind = 'f' "
    "AND NOT (COALESCE(p.proconfig, ARRAY[]::text[]) @> ARRAY['search_path=pg_catalog, pg_temp']) "
    "ORDER BY 1"
)


async def test_every_function_pins_its_search_path_except_known_exceptions(
    engine: AsyncEngine,
) -> None:
    """Every plpgsql function of core, fin, landing and summary carries SET search_path =
    pg_catalog, pg_temp (so a caller's search_path cannot redirect it to a planted object). The
    only exceptions are listed above: baseline functions fixed by 0007, and inlined SQL functions."""
    async with transaction(engine, "test") as conn:
        plpgsql = {r[0] for r in (await conn.execute(_UNPINNED, {"lang": "plpgsql"})).all()}
        sql = {r[0] for r in (await conn.execute(_UNPINNED, {"lang": "sql"})).all()}
        inlined_with_set = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname || '.' || p.proname = ANY(:names) AND p.proconfig IS NOT NULL"
                ),
                {"names": sorted(_INLINED_SQL_FUNCTIONS)},
            )
        ).scalar_one()
    assert plpgsql - _BASELINE_UNPINNED_UNTIL_0007 == set()
    assert not any(name.startswith("landing.") for name in plpgsql)  # every ingest function pinned
    assert sql - _INLINED_SQL_FUNCTIONS - _BASELINE_UNPINNED_UNTIL_0007 == set()
    assert inlined_with_set == 0  # an inlined function with a SET clause would no longer inline


async def test_not_valid_checks_were_validated_after_their_migration_committed(
    engine: AsyncEngine,
) -> None:
    """R2: 0003 and 0005 add their CHECK NOT VALID and VALIDATE it in an autocommit step after the
    migration's own transaction committed; the end state is a validated constraint."""
    async with transaction(engine, "test") as conn:
        rows = dict(
            (
                await conn.execute(
                    text(
                        "SELECT conname, convalidated FROM pg_constraint WHERE conname IN "
                        "('load_batch_status_check', 'ingest_job_shadow_purge_started_at_check')"
                    )
                )
            ).all()
        )
    assert rows == {
        "load_batch_status_check": True,
        "ingest_job_shadow_purge_started_at_check": True,
    }


@pytest.mark.parametrize(
    ("where", "index"),
    [
        ("", "ingest_job_created_idx"),
        ("WHERE kind = 'manual' ", "ingest_job_kind_idx"),
        ("WHERE source_system_id = 1 ", "ingest_job_source_idx"),
    ],
)
async def test_the_job_list_without_a_status_filter_reads_an_ordered_index(
    engine: AsyncEngine, where: str, index: str
) -> None:
    """P6: the API job list (newest first) with no filter, kind only or source system only walks an
    index in its ORDER BY, with no sort of the whole (kept forever) table."""
    sql = f"EXPLAIN SELECT job_id FROM landing.ingest_job {where}ORDER BY created_at DESC, job_id DESC LIMIT 51"  # noqa: S608 - fixed test strings
    async with transaction(engine, "test") as conn:
        await conn.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(str(r[0]) for r in (await conn.execute(text(sql))).all())
    assert index in plan and "Sort" not in plan, plan


_PLAN_SOURCES = 12
_PLAN_JOBS = 20_000
_PLAN_TABLES = (
    "landing.ingest_job",
    "landing.ingest_checkpoint",
    "core.source_system",
    "landing.parity_run",
    "landing.full_compare_state",
)


async def _seed_job_history(conn: AsyncConnection) -> list[str]:
    """A dozen source systems with two feeds each and ~20k finished jobs (one checkpoint per job)
    spread over them, inserted oldest first so ``job_id`` and the heap follow ``created_at`` as they
    do in production (the planner's cost of an index depends on that correlation). Returns the
    source codes."""
    await conn.execute(
        text(
            "INSERT INTO core.source_system (code, name, domain) "
            "SELECT 'plan_' || lpad(i::text, 2, '0'), 'plan', 'ticketing' "
            "FROM generate_series(1, :n) i"
        ),
        {"n": _PLAN_SOURCES},
    )
    await conn.execute(
        text(
            "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, "
            "expected_interval, late_after) "
            "SELECT s.source_system_id, e.entity, 'plan', 'landing', interval '1 hour', "
            "interval '2 hours' FROM core.source_system s "
            "CROSS JOIN (VALUES ('account'), ('deal')) e(entity) WHERE s.code LIKE 'plan\\_%'"
        )
    )
    await conn.execute(
        text(
            "WITH f AS (SELECT source_system_id, entity, (row_number() OVER (ORDER BY feed_id) - 1) "
            "AS slot FROM landing.feed f JOIN core.source_system s USING (source_system_id) "
            "WHERE s.code LIKE 'plan\\_%') "
            "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, requested_by, "
            "created_at, started_at, finished_at) "
            "SELECT 'scheduled', f.source_system_id, f.entity, 'succeeded', 'scheduler', "
            "t, t, t FROM (SELECT g, now() - (:jobs - g) * interval '1 minute' AS t "
            "FROM generate_series(1, :jobs) g) h JOIN f ON f.slot = h.g % (:n * 2) "
            "ORDER BY h.g"
        ),
        {"jobs": _PLAN_JOBS, "n": _PLAN_SOURCES},
    )
    await conn.execute(
        text(
            "INSERT INTO landing.ingest_checkpoint (job_id, pages_done, rows_done) "
            "SELECT j.job_id, 3, 300 FROM landing.ingest_job j "
            "JOIN core.source_system s USING (source_system_id) WHERE s.code LIKE 'plan\\_%'"
        )
    )
    for table in _PLAN_TABLES:
        await conn.execute(text(f"ANALYZE {table}"))
    return [f"plan_{i:02}" for i in range(1, _PLAN_SOURCES + 1)]


@pytest.mark.parametrize(
    ("with_entity", "index"),
    [
        (False, ("ingest_job_source_idx",)),
        # either index serves the order (the feed one holds the entity as well); what matters is
        # that it is an index scan keyed on the id
        (True, ("ingest_job_feed_idx", "ingest_job_source_idx")),
    ],
)
async def test_the_real_job_list_statement_with_a_source_filter_reads_an_ordered_index(
    engine: AsyncEngine, with_entity: bool, index: tuple[str, ...]
) -> None:
    """P6 (round 2): the statement list_jobs really runs, filtered by source system code (alone, and
    with an entity), is served by an index in the ORDER BY: no sort of the kept-forever table, and
    on a keyset page (a cursor) too.

    Planned on realistic data with NO planner switches: ~20k finished jobs over a dozen sources,
    with their checkpoints, analysed. (Turning hash and merge joins and sequential scans off would
    let a join that reads the whole table pass.) Everything is rolled back; the statistics the
    ANALYZE left in pg_class (updated in place, not transactionally) are refreshed afterwards."""
    from datetime import UTC, datetime

    from cem.repositories.ingest import list_jobs_query

    try:
        with pytest.raises(_Rollback):
            async with transaction(engine, "test") as conn:
                code = (await _seed_job_history(conn))[3]
                for after in (None, (datetime(2030, 1, 1, tzinfo=UTC), 10)):
                    filters = {
                        "source_system": code,
                        **({"entity": "account"} if with_entity else {}),
                    }
                    sql, params = list_jobs_query(**filters, after=after)
                    plan = "\n".join(
                        str(r[0])
                        for r in (await conn.execute(text("EXPLAIN " + sql), params)).all()
                    )
                    assert any(i in plan for i in index), plan
                    assert "Sort" not in plan, plan
                    assert not re.search(r"\b(Hash|Merge)\b", plan), plan  # no whole-table join
                    assert not re.search(r"Seq Scan on (ingest_job|ingest_checkpoint)\b", plan), (
                        plan
                    )
                    # the InitPlan's value is an index condition (alone, or with the entity / cursor)
                    assert re.search(r"Index Cond: \(+source_system_id = \(InitPlan", plan), plan
                raise _Rollback
    finally:
        # pg_class.reltuples / relpages were set by the ANALYZE above and survive the rollback:
        # put honest numbers back for the tests that run after this one.
        autocommit = engine.execution_options(isolation_level="AUTOCOMMIT")
        async with autocommit.connect() as conn:
            for table in _PLAN_TABLES:
                await conn.execute(text(f"VACUUM (ANALYZE) {table}"))


_FUNCTION_ARGS = {
    "landing.purge_parity_pairs": "integer, bigint, text",
    "landing.purge_full_compare_seen": "integer, bigint, text",
    "landing.full_compare_sweep": "bigint, smallint, text, bigint, timestamp with time zone, text, integer, numeric, bigint",
}


@pytest.mark.parametrize(
    "function",
    [
        "landing.purge_parity_pairs",
        "landing.purge_full_compare_seen",
        "landing.full_compare_sweep",
    ],
)
async def test_the_batched_scratch_functions_force_custom_plans(
    engine: AsyncEngine, function: str
) -> None:
    """N2 (round 2): these functions run once per batch / slice with a key bound
    ((p_after_key IS NULL OR key > p_after_key)). After five calls plpgsql would switch to a generic
    plan, where that predicate is no index bound and every batch rescans the run: the functions pin
    plan_cache_mode = force_custom_plan."""
    async with transaction(engine, "test") as conn:
        config = (
            await conn.execute(
                text(
                    "SELECT proconfig FROM pg_proc WHERE oid = CAST(:f || '(' || :args || ')' AS regprocedure)"
                ),
                {"f": function, "args": _FUNCTION_ARGS[function]},
            )
        ).scalar_one()
    assert "plan_cache_mode=force_custom_plan" in config, config


async def test_the_last_success_index_was_built_concurrently_and_is_valid(
    engine: AsyncEngine,
) -> None:
    """0003 builds load_batch_last_success_idx in the wrapper's autocommit step (CONCURRENTLY, after
    the migration's transaction committed): it exists and is valid after upgrade."""
    async with transaction(engine, "test") as conn:
        valid = (
            await conn.execute(
                text(
                    "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                    "WHERE c.relname = 'load_batch_last_success_idx' "
                    "AND c.relnamespace = 'landing'::regnamespace"
                )
            )
        ).scalar_one_or_none()
    assert valid is True


_LOAD_BATCH_INDEXES = (
    "load_batch_last_success_idx",
    "load_batch_running_idx",
    "load_batch_failed_idx",
)


async def test_the_v_feed_health_indexes_exist_valid_and_partial(engine: AsyncEngine) -> None:
    """Finding G3: 0003's wrapper builds the running and failed partial indexes too."""
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT c.relname, i.indisvalid, pg_get_expr(i.indpred, i.indrelid) AS pred "
                    "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                    "WHERE c.relname = ANY(:names) AND c.relnamespace = 'landing'::regnamespace"
                ),
                {"names": list(_LOAD_BATCH_INDEXES)},
            )
        ).all()
    got = {r.relname: (r.indisvalid, r.pred) for r in rows}
    assert set(got) == set(_LOAD_BATCH_INDEXES)
    assert all(valid for valid, _ in got.values())
    assert "'running'" in got["load_batch_running_idx"][1]
    assert "'failed'" in got["load_batch_failed_idx"][1]


class _Rollback(Exception):
    pass


async def test_v_feed_health_laterals_use_an_index_on_load_batch(engine: AsyncEngine) -> None:
    """Findings G3 and R5-3: all five load_batch laterals of v_feed_health are index probes (seq
    scans are switched off so the tiny test table cannot excuse a missing index), and the failure
    count is bounded by an Index Cond on started_at, not a Filter that reads every failed load."""
    await register_feed(engine)
    with pytest.raises(_Rollback):
        async with transaction(engine, "test") as conn:
            await conn.execute(text("SET LOCAL enable_seqscan = off"))
            plan = "\n".join(
                r[0]
                for r in await conn.execute(text("EXPLAIN SELECT * FROM landing.v_feed_health"))
            )
            assert "Seq Scan on load_batch" not in plan, plan
            for index in (
                "load_batch_running_idx",
                "load_batch_failed_idx",
                "load_batch_last_success_idx",
            ):
                assert index in plan, (index, plan)
            conds = [ln for ln in plan.splitlines() if "Index Cond" in ln and "started_at >" in ln]
            assert any("COALESCE" in ln for ln in conds), plan
            # (the 24 h window of the d lateral filters on started_at >=, not >)
            assert not [
                ln for ln in plan.splitlines() if "Filter" in ln and "started_at > " in ln
            ], plan
            raise _Rollback


async def test_load_batch_checks_have_the_names_postgres_gives_the_draft_and_are_validated(
    engine: AsyncEngine,
) -> None:
    """Finding G8: 0003 adds main's draft CHECKs as load_batch_check / load_batch_check1 (the names
    Postgres generates for the draft's table), NOT VALID in the file and VALIDATEd by the wrapper."""
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT conname, convalidated FROM pg_constraint "
                    "WHERE conrelid = 'landing.load_batch'::regclass AND contype = 'c'"
                )
            )
        ).all()
    got = {r.conname: r.convalidated for r in rows}
    assert got["load_batch_check"] is True
    assert got["load_batch_check1"] is True
    assert got["load_batch_status_check"] is True


@pytest.mark.parametrize(
    ("status", "finished", "why"),
    [
        ("running", "0 seconds", "a running run with finished_at"),
        ("succeeded", None, "a succeeded run without finished_at"),
        ("stopped", None, "a stopped run without finished_at"),
        ("failed", "1 hour", "finished before it started"),
    ],
)
async def test_load_batch_refuses_an_inconsistent_finished_at(
    engine: AsyncEngine, status: str, finished: str | None, why: str
) -> None:
    feed = await register_feed(engine)
    with pytest.raises(DBAPIError):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, "
                    "finished_at) VALUES (:s, :e, 'delta', :st, now() - CAST(:ago AS interval))"
                ),
                {"s": feed.source_system_id, "e": feed.entity, "st": status, "ago": finished},
            )
