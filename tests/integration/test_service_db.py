"""Operator actions (cem.ingestion.service), the ingest read queries and the scheduler's feed query."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest
import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from cem.db.transaction import transaction
from cem.ingestion import registry
from cem.ingestion.errors import (
    ConflictingActiveJobError,
    FeedDisabledError,
    FeedNotRegisteredError,
    InvalidJobRequestError,
    JobNotFoundError,
    ShadowNotReadyError,
)
from cem.ingestion.jobs import JobStore
from cem.ingestion.scheduling import due_feeds
from cem.ingestion.service import (
    ParitySpec,
    SideSpec,
    control_job,
    pause_feed,
    resume_feed,
    start_job,
)
from cem.repositories import ingest
from tests.integration.conftest import Feed, ScriptedLoader, register_feed

pytestmark = pytest.mark.integration


def _loader_for(feed: Feed) -> None:
    cls = type("L", (ScriptedLoader,), {"source_system": feed.code, "entity": feed.entity})
    registry._REGISTRY[(feed.code, feed.entity)] = cls


@pytest.fixture(autouse=True)
def _clean_registry() -> Iterator[None]:
    before = dict(registry._REGISTRY)
    yield
    registry._REGISTRY.clear()
    registry._REGISTRY.update(before)


async def _feed_row(engine: AsyncEngine, feed: Feed) -> tuple[bool, datetime | None]:
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT is_enabled, paused_until FROM landing.feed "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).one()
    return row[0], row[1]


async def test_pause_feed_refuses_a_past_or_naive_until_like_the_api(
    engine: AsyncEngine,
) -> None:
    """The CLI calls the service directly: it must not pause nothing for a past time or take a naive
    one (the API's FeedPause refuses both)."""
    from cem.ingestion.errors import InvalidJobRequestError

    feed = await register_feed(engine)
    for bad in (
        datetime.now(UTC) - timedelta(hours=1),
        datetime.now() + timedelta(hours=1),  # naive
    ):
        with pytest.raises(InvalidJobRequestError):
            await pause_feed(engine, "jane", feed.code, feed.entity, bad)
    assert await _feed_row(engine, feed) == (True, None)  # untouched


async def test_pause_and_resume_feed_write_landing_feed(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await pause_feed(engine, "jane", feed.code, feed.entity, None)
    assert await _feed_row(engine, feed) == (False, None)

    await resume_feed(engine, "jane", feed.code, feed.entity)
    assert await _feed_row(engine, feed) == (True, None)

    until = datetime.now(UTC) + timedelta(hours=2)
    await pause_feed(engine, "jane", feed.code, feed.entity, until)
    enabled, paused_until = await _feed_row(engine, feed)
    assert enabled is True and paused_until == until

    await resume_feed(engine, "jane", feed.code, feed.entity)
    assert await _feed_row(engine, feed) == (True, None)

    async with transaction(engine, "test") as conn:
        audited = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM core.audit_log "
                    "WHERE table_name = 'landing.feed' AND actor = 'jane'"
                )
            )
        ).scalar_one()
    assert audited >= 4  # every change is audited with the actor


async def test_pause_unknown_feed_is_an_error(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    with pytest.raises(FeedNotRegisteredError):
        await pause_feed(engine, "jane", feed.code, "nope", None)
    with pytest.raises(FeedNotRegisteredError):
        await resume_feed(engine, "jane", "no-such-system", "x")


async def test_start_job_with_start_watermark_and_coalescing(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    _loader_for(feed)
    first = await start_job(
        engine,
        "jane",
        kind="manual",
        source_system=feed.code,
        entity=feed.entity,
        start_watermark="wm-5",
    )
    assert (first.created, first.coalesced, first.status) == (True, False, "queued")
    async with transaction(engine, "test") as conn:
        job = await ingest.get_job(conn, first.job_id)
    assert job is not None
    assert (job.kind, job.start_watermark, job.requested_by, job.priority) == (
        "manual",
        "wm-5",
        "jane",
        100,
    )
    assert job.pages_done is None  # no checkpoint yet

    with pytest.raises(ConflictingActiveJobError) as conflict:  # another watermark is no duplicate
        await start_job(
            engine,
            "bob",
            kind="manual",
            source_system=feed.code,
            entity=feed.entity,
            start_watermark="wm-6",
        )
    assert conflict.value.active_job_id == first.job_id
    second = await start_job(
        engine,
        "bob",
        kind="manual",
        source_system=feed.code,
        entity=feed.entity,
        start_watermark="wm-5",
    )
    assert (second.job_id, second.created, second.coalesced) == (first.job_id, False, True)

    # backfill runs alongside, with a lower default priority
    bf = await start_job(
        engine,
        "jane",
        kind="backfill",
        source_system=feed.code,
        entity=feed.entity,
        window_from=datetime(2025, 1, 1, tzinfo=UTC),
        window_to=datetime(2025, 2, 1, tzinfo=UTC),
    )
    assert bf.created and bf.job_id != first.job_id
    sh = await start_job(
        engine,
        "jane",
        kind="shadow",
        source_system=feed.code,
        entity=feed.entity,
        start_watermark="wm-0",
    )
    assert sh.created
    async with transaction(engine, "test") as conn:
        listed = await ingest.list_jobs(
            conn,
            status="queued",
            kind=None,
            source_system=feed.code,
            entity=None,
            limit=10,
        )
    assert {j.kind: j.priority for j in listed.items} == {
        "manual": 100,
        "backfill": 10,
        "shadow": 20,
    }


async def test_start_job_refusals(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    with pytest.raises(InvalidJobRequestError):  # no loader registered
        await start_job(engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity)
    _loader_for(feed)
    with pytest.raises(InvalidJobRequestError):
        await start_job(
            engine, "jane", kind="backfill", source_system=feed.code, entity=feed.entity
        )
    ghost = Feed(feed.code, "ghost", feed.source_system_id, "landing")
    _loader_for(ghost)
    with pytest.raises(FeedNotRegisteredError):
        await start_job(engine, "jane", kind="manual", source_system=ghost.code, entity="ghost")


async def test_control_job_through_the_service(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    _loader_for(feed)
    structlog.contextvars.bind_contextvars(request_id="req-db-1")
    try:
        with capture_logs() as events:
            started = await start_job(
                engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity
            )
            paused = await control_job(engine, "jane", started.job_id, "pause")
            assert paused.status == "paused"
            async with transaction(engine, "test") as conn:
                got = await ingest.get_job(conn, started.job_id)
            assert got is not None and got.status == "paused"
            cancelled = await control_job(engine, "jane", started.job_id, "cancel")
            assert cancelled.status == "cancelled"
            with pytest.raises(JobNotFoundError):
                await control_job(engine, "jane", 2_000_000_000, "pause")
    finally:
        structlog.contextvars.clear_contextvars()
    (enqueued,) = [e for e in events if e["event"] == "job_enqueued"]
    assert (enqueued["job_id"], enqueued["request_id"]) == (started.job_id, "req-db-1")
    audit = [e for e in events if e["event"] == "job_control"]
    assert [(e["action"], e["control_outcome"], e["request_id"]) for e in audit] == [
        ("pause", "applied", "req-db-1"),
        ("cancel", "applied", "req-db-1"),
        ("pause", "refused", "req-db-1"),
    ]
    assert all("actor" not in e and "jane" not in str(e) for e in audit)  # the log row names who


async def test_feed_states_drive_the_scheduler(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    now = datetime.now(UTC)
    async with transaction(engine, "test") as conn:
        states = {s.entity + s.source_system: s for s in await JobStore(conn).feed_states()}
    state = states[feed.entity + feed.code]
    assert (state.source_system_id, state.is_enabled, state.has_active_job) == (
        feed.source_system_id,
        True,
        False,
    )
    assert state.last_success_at is None
    assert any(f.source_system == feed.code for f in due_feeds(states.values(), now))

    async with transaction(engine, "test") as conn:
        await JobStore(conn).enqueue(
            kind="scheduled",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="scheduler",
        )
        again = {s.source_system + s.entity: s for s in await JobStore(conn).feed_states()}
    assert again[feed.code + feed.entity].has_active_job is True
    assert not any(f.source_system == feed.code for f in due_feeds(again.values(), now))


async def test_job_progress_shows_in_the_read_queries(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        r = await JobStore(conn).enqueue(
            kind="manual",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="x",
        )
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_checkpoint (job_id, watermark, pages_done, rows_done) "
                "VALUES (:j, 'w', 4, 40)"
            ),
            {"j": r.job_id},
        )
        job = await ingest.get_job(conn, r.job_id)
        status = await ingest.ingest_status(conn)
    assert job is not None
    assert (job.pages_done, job.rows_done, job.progress_watermark) == (4, 40, "w")
    assert status.queued >= 1


async def _shadow_job(engine: AsyncEngine, feed: Feed, status: str = "succeeded") -> int:
    async with transaction(engine, "test") as conn:
        return int(
            (
                await conn.execute(
                    text(
                        "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, "
                        "requested_by, finished_at) VALUES ('shadow', :s, :e, :st, 'test', "
                        "CASE WHEN :st IN ('succeeded','failed','cancelled') THEN now() END) "
                        "RETURNING job_id"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity, "st": status},
                )
            ).scalar_one()
        )


async def _parity_runs(engine: AsyncEngine, feed: Feed) -> int:
    async with transaction(engine, "test") as conn:
        return int(
            (
                await conn.execute(
                    text(
                        "SELECT count(*) FROM landing.parity_run r JOIN landing.ingest_job j "
                        "USING (job_id) WHERE j.source_system_id = :s AND j.entity = :e"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            ).scalar_one()
        )


def _parity(feed: Feed, shadow_id: int) -> ParitySpec:
    return ParitySpec(SideSpec(feed.code, feed.entity), SideSpec(shadow_job_id=shadow_id))


async def test_parity_side_must_be_a_succeeded_shadow(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    for status in ("queued", "failed"):
        shadow = await _shadow_job(engine, feed, status)
        with pytest.raises(ShadowNotReadyError, match=status):
            await start_job(
                engine,
                "jane",
                kind="parity",
                source_system=feed.code,
                entity=feed.entity,
                parity=_parity(feed, shadow),
            )
    assert await _parity_runs(engine, feed) == 0
    ok = await _shadow_job(engine, feed, "succeeded")
    started = await start_job(
        engine,
        "jane",
        kind="parity",
        source_system=feed.code,
        entity=feed.entity,
        parity=_parity(feed, ok),
    )
    assert started.created and await _parity_runs(engine, feed) == 1


async def test_parity_needs_two_different_shadow_jobs(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    shadow = await _shadow_job(engine, feed)
    with pytest.raises(InvalidJobRequestError, match="different shadow jobs"):
        await start_job(
            engine,
            "jane",
            kind="parity",
            source_system=feed.code,
            entity=feed.entity,
            parity=ParitySpec(SideSpec(shadow_job_id=shadow), SideSpec(shadow_job_id=shadow)),
        )


async def test_parity_coalesces_an_equal_request_and_refuses_a_different_one(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    s1, s2 = await _shadow_job(engine, feed), await _shadow_job(engine, feed)

    def go(shadow: int):
        return start_job(
            engine,
            "jane",
            kind="parity",
            source_system=feed.code,
            entity=feed.entity,
            parity=_parity(feed, shadow),
        )

    first = await go(s1)
    again = await go(s1)
    assert (again.job_id, again.created, again.coalesced) == (first.job_id, False, True)
    assert await _parity_runs(engine, feed) == 1  # a coalesced request makes no second run
    with pytest.raises(ConflictingActiveJobError) as info:
        await go(s2)
    assert info.value.active_job_id == first.job_id
    assert await _parity_runs(engine, feed) == 1


async def test_request_caps_and_length_bounds(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    _loader_for(feed)
    t0 = datetime(2024, 1, 1, tzinfo=UTC)

    async def backfill(days: int):
        return await start_job(
            engine,
            "jane",
            kind="backfill",
            source_system=feed.code,
            entity=feed.entity,
            window_from=t0,
            window_to=t0 + timedelta(days=days),
        )

    with pytest.raises(InvalidJobRequestError, match="at most 800 days"):
        await backfill(801)
    assert (await backfill(800)).created
    with pytest.raises(InvalidJobRequestError, match="at most 100"):
        await start_job(
            engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity, priority=101
        )
    shadow = await _shadow_job(engine, feed)
    long_name = "x" * 5000
    for spec in (
        ParitySpec(SideSpec(long_name, feed.entity), SideSpec(shadow_job_id=shadow)),
        ParitySpec(SideSpec(feed.code, long_name), SideSpec(shadow_job_id=shadow)),
        ParitySpec(
            SideSpec(feed.code, feed.entity), SideSpec(shadow_job_id=shadow), key_map=long_name
        ),
    ):
        with pytest.raises(InvalidJobRequestError) as info:
            await start_job(
                engine,
                "jane",
                kind="parity",
                source_system=feed.code,
                entity=feed.entity,
                parity=spec,
            )
        assert long_name not in str(info.value) and len(str(info.value)) < 200
    with pytest.raises(InvalidJobRequestError, match="entity is longer"):
        await start_job(engine, "jane", kind="manual", source_system=feed.code, entity=long_name)


# ---- cold review round 1: U1, U5, B2, U3 ------------------------------------------------------


async def _job_max_attempts(engine: AsyncEngine, job_id: int) -> int:
    async with transaction(engine, "test") as conn:
        return int(
            (
                await conn.execute(
                    text("SELECT max_attempts FROM landing.ingest_job WHERE job_id = :j"),
                    {"j": job_id},
                )
            ).scalar_one()
        )


async def test_a_switched_off_or_retired_feed_refuses_a_job_but_a_timed_pause_does_not(
    engine: AsyncEngine,
) -> None:
    """U1: no worker claims a job of a switched-off or retired feed, so it is refused up front
    (409 feed_disabled) instead of sitting queued forever. A timed pause only delays the job."""
    feed = await register_feed(engine)
    _loader_for(feed)
    await pause_feed(engine, "jane", feed.code, feed.entity, None)  # switched off
    with pytest.raises(FeedDisabledError, match="switched off"):
        await start_job(engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity)
    shadow = await _shadow_job(engine, feed)
    with pytest.raises(FeedDisabledError):
        await start_job(
            engine, "jane", kind="parity", source_system=feed.code, entity=feed.entity,
            parity=_parity(feed, shadow),
        )  # fmt: skip
    await resume_feed(engine, "jane", feed.code, feed.entity)
    await pause_feed(engine, "jane", feed.code, feed.entity, datetime.now(UTC) + timedelta(hours=1))
    started = await start_job(
        engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity
    )
    assert started.created and started.status == "queued"
    retired = await register_feed(engine)
    _loader_for(retired)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.feed SET retired_at = now() "
                "WHERE source_system_id = :s AND entity = :e"
            ),
            {"s": retired.source_system_id, "e": retired.entity},
        )
    with pytest.raises(FeedDisabledError, match="retired"):
        await start_job(
            engine, "jane", kind="manual", source_system=retired.code, entity=retired.entity
        )


async def test_max_attempts_defaults_to_the_setting(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """U5: a job started without max_attempts (the API route passes none) takes
    CEM_INGEST_MAX_ATTEMPTS, not a hard-coded 5."""
    from cem.config import get_settings

    monkeypatch.setattr(get_settings(), "ingest_max_attempts", 9)
    feed = await register_feed(engine)
    _loader_for(feed)
    started = await start_job(
        engine, "jane", kind="manual", source_system=feed.code, entity=feed.entity
    )
    assert await _job_max_attempts(engine, started.job_id) == 9
    other = await register_feed(engine)
    _loader_for(other)
    explicit = await start_job(
        engine, "jane", kind="manual", source_system=other.code, entity=other.entity,
        max_attempts=2,
    )  # fmt: skip
    assert await _job_max_attempts(engine, explicit.job_id) == 2


async def test_a_parity_side_must_be_a_registered_feed(engine: AsyncEngine) -> None:
    """B2: a right side of a known source system but an unregistered entity is a 404
    feed_not_registered, not the parity_run FK's IntegrityError (500)."""
    feed = await register_feed(engine)
    with pytest.raises(FeedNotRegisteredError, match="no_such_entity"):
        await start_job(
            engine, "jane", kind="parity", source_system=feed.code, entity=feed.entity,
            parity=ParitySpec(SideSpec(feed.code, feed.entity), SideSpec(feed.code, "no_such_entity")),
        )  # fmt: skip
    assert await _parity_runs(engine, feed) == 0


async def test_parity_left_must_be_the_jobs_feed(engine: AsyncEngine) -> None:
    """U3: the job is queued in the lane of its top-level feed, so the left side must be that feed
    (current state) or a shadow job of it; anything else is 422."""
    a = await register_feed(engine)
    b = await register_feed(engine)
    c = await register_feed(engine)
    shadow_b = await _shadow_job(engine, b)
    for left in (SideSpec(b.code, b.entity), SideSpec(shadow_job_id=shadow_b)):
        with pytest.raises(InvalidJobRequestError, match=r"parity\.left"):
            await start_job(
                engine, "jane", kind="parity", source_system=a.code, entity=a.entity,
                parity=ParitySpec(left, SideSpec(c.code, c.entity)),
            )  # fmt: skip
    assert await _parity_runs(engine, a) == 0
    shadow_a = await _shadow_job(engine, a)
    ok = await start_job(
        engine, "jane", kind="parity", source_system=a.code, entity=a.entity,
        parity=ParitySpec(SideSpec(shadow_job_id=shadow_a), SideSpec(c.code, c.entity)),
    )  # fmt: skip
    assert ok.created and await _parity_runs(engine, a) == 1


async def test_start_job_that_merges_into_a_queued_job_audits_and_the_log_names_the_actor(
    engine: AsyncEngine,
) -> None:
    """Finding G4: the merge appears in the control log (actor, field names) and as a job_control
    audit event without the actor; the log API reads the new action."""
    feed = await register_feed(engine)
    _loader_for(feed)
    async with transaction(engine, "test") as conn:
        queued = await JobStore(conn).enqueue(
            kind="scheduled",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="scheduler",
            priority=10,
        )
    structlog.contextvars.bind_contextvars(request_id="req-merge-2")
    try:
        with capture_logs() as events:
            started = await start_job(
                engine,
                "jane",
                kind="manual",
                source_system=feed.code,
                entity=feed.entity,
                start_watermark="wm-secret",
            )
    finally:
        structlog.contextvars.clear_contextvars()
    assert (started.job_id, started.coalesced) == (queued.job_id, True)
    (audit,) = [e for e in events if e["event"] == "job_control"]
    assert (audit["action"], audit["control_outcome"], audit["request_id"]) == (
        "merge",
        "applied",
        "req-merge-2",
    )
    assert sorted(audit["changed_fields"]) == ["kind", "priority", "start_watermark"]
    assert "jane" not in str(audit) and "wm-secret" not in str(audit)
    async with transaction(engine, "test") as conn:
        items, _ = await ingest.list_job_controls(conn, queued.job_id)
    (item,) = items
    assert (item.action, item.outcome, item.actor) == ("merge", "applied", "jane")
    assert sorted(item.changed_fields or []) == ["kind", "priority", "start_watermark"]


async def test_start_job_reports_the_merged_fields_and_links_the_audit_event(
    engine: AsyncEngine,
) -> None:
    """Round 5 minors 9 and 10: a request merged into a queued scheduled job names the fields it
    changed (never values) and its audit event id lands on the request's wide event."""
    feed = await register_feed(engine)
    _loader_for(feed)
    async with transaction(engine, "scheduler") as conn:
        queued = await JobStore(conn).enqueue(
            kind="scheduled",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="scheduler",
            priority=50,
        )
    wide: dict[str, object] = {}
    with capture_logs() as events:
        r = await start_job(
            engine,
            "jane",
            kind="manual",
            source_system=feed.code,
            entity=feed.entity,
            start_watermark="wm-secret-9",
            wide_event=wide,
        )
    assert (r.job_id, r.created, r.coalesced) == (queued.job_id, False, True)
    assert set(r.merged_fields) == {"kind", "priority", "start_watermark"}
    (audit,) = [e for e in events if e["event"] == "job_control"]
    assert audit["action"] == "merge" and wide["audit_event_id"] == audit["audit_event_id"]
    assert "wm-secret-9" not in str(events)


async def test_start_job_refuses_an_empty_start_watermark(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    _loader_for(feed)
    with pytest.raises(InvalidJobRequestError, match="must not be empty"):
        await start_job(
            engine,
            "jane",
            kind="manual",
            source_system=feed.code,
            entity=feed.entity,
            start_watermark="",
        )
