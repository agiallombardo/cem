"""Operator actions on jobs and feeds. Shared by the API routes and the CLI (one code path)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.config import get_settings
from cem.db.transaction import transaction
from cem.ingestion.errors import (
    FeedDisabledError,
    FeedNotRegisteredError,
    InvalidJobRequestError,
    JobBusyError,
    JobNotFoundError,
    ShadowNotReadyError,
    ShadowPurgedError,
)
from cem.ingestion.jobs import ControlAction, JobStore
from cem.ingestion.parity import get_key_map
from cem.ingestion.parity_store import ParityStore, Side
from cem.ingestion.registry import UnknownLoaderError, get_loader
from cem.ingestion.store import JobRow, LandingStore
from cem.logging import audit_event, error_fields
from cem.schemas.types import (
    MAX_NAME_LENGTH,
    MAX_PAUSE_DAYS,
    MAX_PAUSE_SPAN,
    MAX_WATERMARK_LENGTH,
    has_control_chars,
)

log = structlog.get_logger(__name__)

#: Higher runs first. Backfills sit well below scheduled deltas.
PRIORITY = {"scheduled": 100, "manual": 100, "backfill": 10, "shadow": 20, "parity": 20}
REQUESTABLE_KINDS = ("manual", "backfill", "shadow", "parity")
#: A control call that finds the job's row locked by a worker's page transaction waits up to the
#: store's 2 s lock timeout per try; it is tried this many times (about 6 s) before ``job_busy``.
#: A backfill window lies between these bounds (a far-off bound would overflow chunking).
MIN_WINDOW = datetime(1970, 1, 1, tzinfo=UTC)
MAX_WINDOW_AHEAD = timedelta(days=366)
CONTROL_TRIES = 3
CONTROL_RETRY_PAUSE_S = 0.25

_SHADOW_JOB = text(
    "SELECT j.source_system_id, j.entity, j.shadow_purged_at, j.status, j.shadow_purge_started_at "
    "FROM landing.ingest_job j "
    "WHERE j.job_id = :job_id AND j.kind = 'shadow'"
)
_PAUSE_FEED = text(
    "UPDATE landing.feed SET is_enabled = CASE WHEN CAST(:until AS timestamptz) IS NULL THEN false "
    "ELSE is_enabled END, paused_until = COALESCE(:until, paused_until) "
    "WHERE source_system_id = (SELECT source_system_id FROM core.source_system WHERE code = :code) "
    "AND entity = :entity"
)
_RESUME_FEED = text(
    "UPDATE landing.feed SET is_enabled = true, paused_until = NULL "
    "WHERE source_system_id = (SELECT source_system_id FROM core.source_system WHERE code = :code) "
    "AND entity = :entity"
)


@dataclass(frozen=True, slots=True)
class SideSpec:
    """A parity side: a feed's current landing state (source_system + entity), or a shadow job."""

    source_system: str | None = None
    entity: str | None = None
    shadow_job_id: int | None = None


@dataclass(frozen=True, slots=True)
class ParitySpec:
    left: SideSpec
    right: SideSpec
    compare_mode: str = "payload_hash"  # or 'projection_hash'
    key_map: str | None = None


#: Reads the API's model of a job on the caller's connection (inside the transaction).
JobReader = Callable[[AsyncConnection, int], Awaitable[Any]]
#: The same for a feed's state (no id: the feed is the one the call named).
FeedReader = Callable[[AsyncConnection], Awaitable[Any]]


@dataclass(frozen=True, slots=True)
class StartResult:
    job_id: int
    status: str
    created: bool
    coalesced: bool
    #: Names (never values) of the queued job's fields a coalescing request changed.
    merged_fields: tuple[str, ...] = ()
    #: What ``read_job`` returned, read in the transaction that made the change.
    job: Any = None


def clip(value: object) -> str:
    """A caller-supplied value for an error message: never echoed in full."""
    shown = str(value)
    return shown if len(shown) <= MAX_NAME_LENGTH else shown[:MAX_NAME_LENGTH] + "..."


_clip = clip


def check_text(label: str, value: str | None, limit: int = MAX_NAME_LENGTH) -> None:
    """The API's rules for a caller-supplied string, for every caller of this module (the CLI too):
    at most ``limit`` characters (checked first, so a huge value is never scanned), no control
    characters (NUL, C0/C1, lone surrogates such as an invalid UTF-8 argument). The message never
    quotes the value."""
    if value is None:
        return
    if len(value) > limit:
        raise InvalidJobRequestError(f"{label} is longer than {limit} characters")
    if has_control_chars(value):
        raise InvalidJobRequestError(f"{label} must not contain control characters")


async def _resolve_side(conn: AsyncConnection, spec: SideSpec) -> Side:
    if spec.shadow_job_id is not None:
        row = (await conn.execute(_SHADOW_JOB, {"job_id": spec.shadow_job_id})).one_or_none()
        if row is None:
            raise InvalidJobRequestError(f"job {_clip(spec.shadow_job_id)} is not a shadow job")
        if row[3] != "succeeded":
            raise ShadowNotReadyError(
                f"shadow job {_clip(spec.shadow_job_id)} is {row[3]}; compare against it once it has succeeded"
            )
        if row[2] is not None or row[4] is not None:
            when = row[2] or row[4]
            raise ShadowPurgedError(
                f"shadow job {_clip(spec.shadow_job_id)} was purged on {when:%Y-%m-%d} (retention); "
                "run a new shadow job to compare against"
            )
        return Side(int(row[0]), str(row[1]), spec.shadow_job_id)
    if not spec.source_system or not spec.entity:
        raise InvalidJobRequestError("a current-state side needs source_system and entity")
    # The side must be a registered feed (not only a known source system): the parity_run FKs to
    # landing.feed would otherwise fail as a 500 database_error.
    feed = await LandingStore(conn).find_feed(spec.source_system, spec.entity)
    if feed is None:
        raise FeedNotRegisteredError(
            f"no landing.feed row for {_clip(spec.source_system)}/{_clip(spec.entity)}"
        )
    return Side(feed.source_system_id, feed.entity, None)


def validate_request(
    kind: str,
    start_watermark: str | None,
    window_from: datetime | None,
    window_to: datetime | None,
    parity: ParitySpec | None,
    *,
    priority: int | None = None,
    max_backfill_days: int | None = None,
    max_priority: int | None = None,
    now: datetime | None = None,
) -> None:
    """Pure request validation (also unit-tested). The caps are the settings' values; None = no cap.
    ``now`` (default: the clock) bounds how far ahead a backfill window may reach."""
    if kind not in REQUESTABLE_KINDS:
        raise InvalidJobRequestError(f"kind must be one of {REQUESTABLE_KINDS}")
    if kind == "backfill":
        if window_from is None or window_to is None:
            raise InvalidJobRequestError("a backfill needs window_from and window_to")
        if window_from.utcoffset() is None or window_to.utcoffset() is None:
            raise InvalidJobRequestError("window bounds must carry a UTC offset")
        if window_from >= window_to:
            raise InvalidJobRequestError("window_from must be before window_to")
        # Bounded so that chunking (``next_window``) can never overflow datetime.
        if window_from < MIN_WINDOW:
            raise InvalidJobRequestError("window_from must not be before 1970-01-01")
        if window_to > (now or datetime.now(UTC)) + MAX_WINDOW_AHEAD:
            raise InvalidJobRequestError("window_to must not be more than 366 days ahead")
        if max_backfill_days is not None and window_to - window_from > timedelta(
            days=max_backfill_days
        ):
            raise InvalidJobRequestError(
                f"a backfill window may span at most {max_backfill_days} days; split it"
            )
    elif window_from is not None or window_to is not None:
        raise InvalidJobRequestError("a window is only valid for a backfill")
    if start_watermark is not None:
        check_text("start_watermark", start_watermark, MAX_WATERMARK_LENGTH)
        if not start_watermark:
            # An empty start point reads as "from the beginning": a silent full reload.
            raise InvalidJobRequestError(
                "start_watermark must not be empty (omit it to start where the feed left off)"
            )
    if start_watermark is not None and kind not in ("manual", "shadow"):
        raise InvalidJobRequestError("start_watermark is only valid for manual and shadow jobs")
    if priority is not None:
        if priority < 0:
            raise InvalidJobRequestError("priority must not be negative")
        if max_priority is not None and priority > max_priority:
            raise InvalidJobRequestError(f"priority may be at most {max_priority}")
    if (kind == "parity") != (parity is not None):
        raise InvalidJobRequestError("parity settings are required for, and only for, a parity job")
    if parity is not None:
        if parity.compare_mode not in ("payload_hash", "projection_hash"):
            raise InvalidJobRequestError("compare_mode must be payload_hash or projection_hash")
        if parity.compare_mode == "projection_hash" and (
            parity.left.shadow_job_id is None or parity.right.shadow_job_id is None
        ):
            raise InvalidJobRequestError("projection_hash compares two shadow runs")
        for side in (parity.left, parity.right):
            check_text("a side's source_system", side.source_system)
            check_text("a side's entity", side.entity)
        left_id, right_id = parity.left.shadow_job_id, parity.right.shadow_job_id
        if left_id is not None and left_id == right_id:
            raise InvalidJobRequestError("left and right must be different shadow jobs")
        if parity.key_map is not None:
            check_text("key_map", parity.key_map)
            try:
                get_key_map(parity.key_map)
            except KeyError:
                raise InvalidJobRequestError(
                    f"no key map registered as {_clip(parity.key_map)!r}"
                ) from None


def _side_params(side: Side) -> dict[str, object]:
    return {
        "source_system_id": side.source_system_id,
        "entity": side.entity,
        "shadow_job_id": side.shadow_job_id,
    }


def _parity_params(left: Side | None, right: Side | None, parity: ParitySpec) -> dict[str, object]:
    """The resolved request, stored on the job: only an equal one coalesces (see JobStore.enqueue)."""
    assert left is not None and right is not None  # noqa: S101
    return {
        "left": _side_params(left),
        "right": _side_params(right),
        "compare_mode": parity.compare_mode,
        "key_map": parity.key_map,
    }


async def start_job(
    engine: AsyncEngine,
    actor: str,
    *,
    kind: str,
    source_system: str,
    entity: str,
    start_watermark: str | None = None,
    window_from: datetime | None = None,
    window_to: datetime | None = None,
    priority: int | None = None,
    max_attempts: int | None = None,
    parity: ParitySpec | None = None,
    wide_event: MutableMapping[str, Any] | None = None,
    read_job: JobReader | None = None,
) -> StartResult:
    """Enqueue a manual / backfill / shadow / parity job.

    An equivalent request coalesces into the feed's active job in the lane; a different one makes
    ``JobStore.enqueue`` raise ``ConflictingActiveJobError`` (409), which propagates. The parity run
    is created only when a NEW job was created.

    A feed that is switched off (``is_enabled`` false) or retired is refused with
    ``FeedDisabledError`` (409 ``feed_disabled``): no worker would ever claim the job. A timed pause
    (``paused_until`` in the future) is accepted: the job waits in the queue until the pause ends.
    ``max_attempts`` defaults to the ``CEM_INGEST_MAX_ATTEMPTS`` setting.

    For a parity job the top-level feed is the LEFT side's feed: a current-state left side must be
    that feed, and a shadow left side must be a shadow job of that feed (422 otherwise), so the job
    is queued, coalesced and listed in the lane of the feed it really reads.

    ``read_job`` (the API's read model) runs in the SAME transaction on the job the call created or
    coalesced into, and its result comes back as ``StartResult.job``: a failure of that read rolls
    the whole call back (nothing is done that the caller was not told of), and a read after the
    commit can no longer fail for work that succeeded.

    A merge that changes a queued job emits the ``job_control`` audit event (``merge``) and, when
    ``wide_event`` is given (the API's ``request_log``), sets its ``audit_event_id`` there.
    """
    check_text("source_system", source_system)
    check_text("entity", entity)
    settings = get_settings()
    validate_request(
        kind,
        start_watermark,
        window_from,
        window_to,
        parity,
        priority=priority,
        max_backfill_days=settings.ingest_backfill_max_days,
        max_priority=settings.ingest_api_max_priority,
    )
    full_compare = False
    if kind != "parity":
        try:
            loader = get_loader(source_system, entity)
        except UnknownLoaderError as exc:
            raise InvalidJobRequestError(exc.args[0]) from exc
        full_compare = getattr(loader, "load_kind", None) == "full_compare"
        if start_watermark is not None and full_compare:
            # A full_compare pass reads the whole source: a start point has no meaning for it.
            raise InvalidJobRequestError("start_watermark is not valid for a full_compare feed")
    async with transaction(engine, actor) as conn:
        feed = await LandingStore(conn).find_feed(source_system, entity)
        if feed is None:
            raise FeedNotRegisteredError(
                f"no landing.feed row for {_clip(source_system)}/{_clip(entity)}"
            )
        if not feed.is_enabled or feed.retired_at is not None:
            raise FeedDisabledError(
                f"feed {_clip(source_system)}/{_clip(entity)} is "
                f"{'retired' if feed.retired_at is not None else 'switched off'}"
            )
        if full_compare and feed.lands_in != "landing":
            # The runner refuses it too (the job would fail on its first run); refuse it up front.
            raise InvalidJobRequestError(
                "a full_compare loader needs a feed that lands in 'landing'; "
                f"{_clip(source_system)}/{_clip(entity)} lands in {feed.lands_in!r}"
            )
        left = right = None
        if parity is not None:
            left = await _resolve_side(conn, parity.left)
            right = await _resolve_side(conn, parity.right)
            if (left.source_system_id, left.entity) != (feed.source_system_id, feed.entity):
                raise InvalidJobRequestError(
                    "parity.left must be the job's feed (source_system/entity) or a shadow job of it"
                )
            if (
                left.shadow_job_id is None
                and right.shadow_job_id is None
                and (left.source_system_id, left.entity) == (right.source_system_id, right.entity)
            ):
                raise InvalidJobRequestError("cannot compare a feed's current state with itself")
        result = await JobStore(conn).enqueue(
            kind=kind,
            source_system_id=feed.source_system_id,
            entity=entity,
            requested_by=actor,
            priority=priority if priority is not None else PRIORITY[kind],
            start_watermark=start_watermark,
            window_from=window_from,
            window_to=window_to,
            max_attempts=max_attempts if max_attempts is not None else settings.ingest_max_attempts,
            params=_parity_params(left, right, parity) if parity is not None else None,
        )
        if parity is not None and result.created:
            assert left is not None and right is not None  # noqa: S101
            await ParityStore(conn).create_run(
                result.job_id, left, right, parity.compare_mode, parity.key_map
            )
        view = await read_job(conn, result.job_id) if read_job is not None else None
    # The request -> job link: request_id rides on the log line, never on ingest_job.params (params
    # are compared for coalescing).
    log.info(
        "job_enqueued",
        job_id=result.job_id,
        kind=kind,
        feed=f"{source_system}/{entity}",
        coalesced=result.coalesced,
        created=result.created,
        request_id=structlog.contextvars.get_contextvars().get("request_id"),
    )
    if result.merged_fields:
        # A merge that changed a queued job (the control log has the 'merge' row, with the actor).
        _audit_control(
            "merge", result.job_id, "applied", wide_event,
            changed_fields=list(result.merged_fields),
        )  # fmt: skip
    return StartResult(
        result.job_id,
        result.status,
        result.created,
        result.coalesced,
        tuple(result.merged_fields),
        view,
    )


#: The shared ``outcome`` enum of the logging standard, for each control outcome (the domain value
#: stays in ``control_outcome``).
_AUDIT_OUTCOME = {"refused": "client_error"}


def _audit_control(
    action: str,
    job_id: int,
    outcome: str,
    wide_event: MutableMapping[str, Any] | None,
    **extra: object,
) -> None:
    """The ``job_control`` audit event. It never names the actor: who asked is in the control log
    (``landing.ingest_job_control``); the event carries the ``request_id`` that links to it. The id
    of the event goes on the request's wide event (``wide_event``, the API's ``request_log``)."""
    audit_outcome = "failure" if outcome == "failure" else _AUDIT_OUTCOME.get(outcome, "success")
    event_id = audit_event(
        "job_control",
        category="administrative",
        outcome=audit_outcome,
        action=action,
        job_id=job_id,
        request_id=structlog.contextvars.get_contextvars().get("request_id"),
        **({} if outcome == "failure" else {"control_outcome": outcome}),
        **extra,
    )
    if wide_event is not None:
        wide_event["audit_event_id"] = event_id


async def control_job(
    engine: AsyncEngine,
    actor: str,
    job_id: int,
    action: ControlAction,
    *,
    wide_event: MutableMapping[str, Any] | None = None,
) -> JobRow:
    """Pause / resume / cancel (see ``control_job_view``); returns the job's row."""
    job, _ = await control_job_view(engine, actor, job_id, action, wide_event=wide_event)
    return job


async def control_job_view(
    engine: AsyncEngine,
    actor: str,
    job_id: int,
    action: ControlAction,
    *,
    wide_event: MutableMapping[str, Any] | None = None,
    read_job: JobReader | None = None,
) -> tuple[JobRow, Any]:
    """Pause / resume / cancel. A running job is asked, not stopped: it honours the request
    between pages (so its status stays 'running' until it checkpoints and stops).

    A job whose row a worker's page transaction holds is retried ``CONTROL_TRIES`` times (about 6
    seconds; only the last try writes the 'refused' log row) before ``JobBusyError`` (409
    ``job_busy``, transient: the caller may try again later).

    Emits the ``job_control`` audit event (what was asked and what came of it, never who) and, when
    ``wide_event`` is given, sets its ``audit_event_id`` there.

    ``read_job`` runs in the same transaction, after the change and only when it succeeded (a
    refusal's log row still commits and the error is raised after it); its result is the second
    element of the answer."""
    view: Any = None
    for attempt in range(1, CONTROL_TRIES + 1):
        last = attempt == CONTROL_TRIES
        try:
            async with transaction(engine, actor) as conn:
                result = await JobStore(conn).control(job_id, action, actor, record_busy=last)
                if read_job is not None and result.error is None and result.job is not None:
                    view = await read_job(conn, job_id)
        except Exception as exc:
            _audit_control(
                action, job_id, "failure", wide_event,
                **error_fields(exc, error_code="job_control_failed"),
            )  # fmt: skip
            raise
        if isinstance(result.error, JobBusyError) and not last:
            await asyncio.sleep(CONTROL_RETRY_PAUSE_S)
            continue
        break
    # The refusal row was committed with the transaction above; raise only now.
    if result.error is not None:  # wrong state, busy, ...
        _audit_control(action, job_id, "refused", wide_event, error_code=result.error.code)
        raise result.error
    if result.job is None:
        _audit_control(action, job_id, "refused", wide_event, error_code=JobNotFoundError.code)
        raise JobNotFoundError(f"job {_clip(job_id)} not found")
    _audit_control(action, job_id, result.outcome, wide_event)
    return result.job, view


async def pause_feed(
    engine: AsyncEngine,
    actor: str,
    source_system: str,
    entity: str,
    until: datetime | None,
    read_state: FeedReader | None = None,
) -> Any:
    """Without ``until``: switch the feed off (``is_enabled = false``). With it: ``paused_until``,
    which must carry a UTC offset and lie in the future, at most 3650 days (about 10 years) ahead
    (the API's own rule, enforced here so the CLI agrees with it: a past or naive time would
    silently pause nothing).

    ``read_state`` runs in the same transaction after the change; its result is returned."""
    check_text("source_system", source_system)
    check_text("entity", entity)
    if until is not None:
        if until.tzinfo is None or until.utcoffset() is None:
            raise InvalidJobRequestError("until must carry a UTC offset")
        if until <= datetime.now(UTC):
            raise InvalidJobRequestError("until must be in the future")
        if until > datetime.now(UTC) + MAX_PAUSE_SPAN:
            # Far-future instants (year 9999 and beyond in UTC) cannot be read back by the driver
            # and would stall every scheduler pass.
            raise InvalidJobRequestError(f"until must be at most {MAX_PAUSE_DAYS} days ahead")
    async with transaction(engine, actor) as conn:
        result = await conn.execute(
            _PAUSE_FEED, {"code": source_system, "entity": entity, "until": until}
        )
        if result.rowcount == 0:
            raise FeedNotRegisteredError(
                f"no landing.feed row for {_clip(source_system)}/{_clip(entity)}"
            )
        return await read_state(conn) if read_state is not None else None


async def resume_feed(
    engine: AsyncEngine,
    actor: str,
    source_system: str,
    entity: str,
    read_state: FeedReader | None = None,
) -> Any:
    """Re-enable the feed and clear ``paused_until``; ``read_state`` as in ``pause_feed``."""
    check_text("source_system", source_system)
    check_text("entity", entity)
    async with transaction(engine, actor) as conn:
        result = await conn.execute(_RESUME_FEED, {"code": source_system, "entity": entity})
        if result.rowcount == 0:
            raise FeedNotRegisteredError(
                f"no landing.feed row for {_clip(source_system)}/{_clip(entity)}"
            )
        return await read_state(conn) if read_state is not None else None
