"""service.start_job / control_job log lines: the request -> job link and the control audit event."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
import structlog
from structlog.testing import capture_logs

from cem.config import get_settings
from cem.ingestion import service
from cem.ingestion.errors import InvalidJobStateError, JobNotFoundError
from cem.ingestion.jobs import ControlResult, EnqueueResult
from tests.unit.fakes import make_job


class _Store:
    """``JobStore.control`` returns a ControlResult; ``outcome`` is what the real store decided."""

    def __init__(self, job: Any, outcome: str = "applied", error: Exception | None = None,
                 raises: Exception | None = None) -> None:  # fmt: skip
        self.job, self.outcome, self.error, self.raises = job, outcome, error, raises
        self.control_calls: list[dict[str, Any]] = []

    async def control(self, job_id: int, action: str, actor: str, **kw: Any) -> ControlResult:
        self.control_calls.append(kw)
        if self.raises:
            raise self.raises
        return ControlResult(self.job, self.outcome, self.error)  # type: ignore[arg-type]

    async def enqueue(self, **kw: Any) -> EnqueueResult:
        self.enqueued = kw
        return EnqueueResult(7, False, True, "queued")


def _patch(monkeypatch: pytest.MonkeyPatch, store: _Store) -> None:
    @asynccontextmanager
    async def tx(engine: Any, actor: str) -> AsyncIterator[None]:
        yield None

    monkeypatch.setattr(service, "transaction", tx)
    monkeypatch.setattr(service, "JobStore", lambda conn: store)


def _audit(events: list[dict[str, Any]]) -> dict[str, Any]:
    (event,) = [e for e in events if e["event"] == "job_control"]
    assert event["category"] == "administrative" and event["audit"] is True
    assert "actor" not in event  # who asked lives in ingest_job_control, never in the logs
    return event


@pytest.fixture(autouse=True)
def _bound_request() -> Any:
    structlog.contextvars.bind_contextvars(request_id="req-1")
    yield
    structlog.contextvars.clear_contextvars()


@pytest.mark.parametrize("outcome", ["applied", "requested", "noop"])
@pytest.mark.parametrize("action", ["pause", "resume", "cancel"])
async def test_control_job_emits_the_audit_event_without_the_actor(
    monkeypatch: pytest.MonkeyPatch, action: Any, outcome: str
) -> None:
    _patch(monkeypatch, _Store(make_job(job_id=5), outcome))
    wide: dict[str, Any] = {}
    with capture_logs() as events:
        job = await service.control_job(None, "cli/jane", 5, action, wide_event=wide)  # type: ignore[arg-type]
    assert job.job_id == 5
    e = _audit(events)
    assert (e["action"], e["job_id"], e["outcome"], e["control_outcome"], e["request_id"]) == (
        action, 5, "success", outcome, "req-1",
    )  # fmt: skip
    assert "jane" not in str(events)
    assert wide["audit_event_id"] == e["audit_event_id"]  # the request's wide event links to it


async def test_a_refused_or_unknown_control_is_audited_and_still_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    refusal = InvalidJobStateError("cannot pause")
    _patch(monkeypatch, _Store(make_job(job_id=5), "refused", refusal))
    with capture_logs() as events, pytest.raises(InvalidJobStateError) as raised:
        await service.control_job(None, "jane", 5, "pause")  # type: ignore[arg-type]
    assert raised.value is refusal
    e = _audit(events)
    assert (e["outcome"], e["control_outcome"], e["error_code"]) == (
        "client_error", "refused", "invalid_job_state",
    )  # fmt: skip

    _patch(monkeypatch, _Store(None, "refused"))
    with capture_logs() as events, pytest.raises(JobNotFoundError):
        await service.control_job(None, "jane", 5, "cancel")  # type: ignore[arg-type]
    assert (_audit(events)["control_outcome"], _audit(events)["error_code"]) == (
        "refused", "job_not_found",
    )  # fmt: skip


async def test_an_unexpected_control_error_is_audited_as_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch(monkeypatch, _Store(make_job(job_id=5), raises=ConnectionError("down")))
    with capture_logs() as events, pytest.raises(ConnectionError):
        await service.control_job(None, "jane", 5, "pause")  # type: ignore[arg-type]
    e = _audit(events)
    assert (e["outcome"], e["error_code"], e["error_type"]) == (
        "failure", "job_control_failed", "ConnectionError",
    )  # fmt: skip
    assert "jane" not in str(events)


async def test_start_job_logs_job_enqueued_with_the_request_id_but_not_in_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    store = _Store(None)
    _patch(monkeypatch, store)
    get_settings.cache_clear()
    monkeypatch.setattr(service, "get_loader", lambda ss, e: object)

    class Landing:
        def __init__(self, conn: Any) -> None: ...

        async def find_feed(self, ss: str, entity: str) -> Any:
            return SimpleNamespace(source_system_id=1, is_enabled=True, retired_at=None)

    monkeypatch.setattr(service, "LandingStore", Landing)
    with capture_logs() as events:
        r = await service.start_job(
            None,
            "cli/jane",
            kind="manual",
            source_system="sf",
            entity="account",  # type: ignore[arg-type]
        )
    assert r.coalesced
    (e,) = [e for e in events if e["event"] == "job_enqueued"]
    assert (e["job_id"], e["kind"], e["feed"], e["coalesced"], e["request_id"]) == (
        7, "manual", "sf/account", True, "req-1",
    )  # fmt: skip
    assert "request_id" not in str(
        store.enqueued.get("params")
    )  # params are compared for coalescing


@pytest.mark.parametrize(("load_kind", "refused"), [("full_compare", True), ("delta", False)])
async def test_start_watermark_is_refused_for_a_full_compare_loader(
    monkeypatch: pytest.MonkeyPatch, load_kind: str, refused: bool
) -> None:
    from types import SimpleNamespace

    store = _Store(None)
    _patch(monkeypatch, store)
    get_settings.cache_clear()
    monkeypatch.setattr(service, "get_loader", lambda ss, e: SimpleNamespace(load_kind=load_kind))

    class Landing:
        def __init__(self, conn: Any) -> None: ...

        async def find_feed(self, ss: str, entity: str) -> Any:
            return SimpleNamespace(source_system_id=1, is_enabled=True, retired_at=None)

    monkeypatch.setattr(service, "LandingStore", Landing)

    async def go() -> Any:
        return await service.start_job(
            None,  # type: ignore[arg-type]
            "cli/jane",
            kind="manual",
            source_system="sf",
            entity="account",
            start_watermark="2026-01-01",
        )

    if refused:
        with pytest.raises(service.InvalidJobRequestError, match="full_compare") as raised:
            await go()
        assert raised.value.status_code == 422
        assert not hasattr(store, "enqueued")  # refused before anything was enqueued
    else:
        await go()
        assert store.enqueued["start_watermark"] == "2026-01-01"


# ---- Q6: a busy job is retried a bounded number of times, then job_busy -------------------------


async def test_a_busy_job_is_retried_then_refused_as_job_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.errors import JobBusyError

    store = _Store(make_job(job_id=5), "refused", JobBusyError("job is busy; retry"))
    _patch(monkeypatch, store)
    pauses: list[float] = []

    async def no_sleep(s: float) -> None:
        pauses.append(s)

    monkeypatch.setattr(service.asyncio, "sleep", no_sleep)
    with capture_logs() as events, pytest.raises(JobBusyError) as raised:
        await service.control_job(None, "cli/jane", 5, "pause")  # type: ignore[arg-type]
    assert raised.value.status_code == 409 and raised.value.code == "job_busy"
    assert len(store.control_calls) == service.CONTROL_TRIES == 3
    # Only the last try writes the refused row; the earlier ones leave no trace in the log.
    assert [c["record_busy"] for c in store.control_calls] == [False, False, True]
    assert len(pauses) == 2
    assert _audit(events)["error_code"] == "job_busy"  # one audit event for the whole call


async def test_a_busy_job_that_frees_up_succeeds_on_the_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.errors import JobBusyError

    busy = ControlResult(make_job(job_id=5), "refused", JobBusyError("busy"))
    done = ControlResult(make_job(job_id=5), "requested")
    results = [busy, done]

    class Flaky(_Store):
        async def control(self, *a: Any, **kw: Any) -> ControlResult:
            return results.pop(0)

    _patch(monkeypatch, Flaky(None))

    async def no_sleep(s: float) -> None: ...

    monkeypatch.setattr(service.asyncio, "sleep", no_sleep)
    with capture_logs() as events:
        job = await service.control_job(None, "cli/jane", 5, "pause")  # type: ignore[arg-type]
    assert job.job_id == 5 and _audit(events)["control_outcome"] == "requested"


# ---- Q9: a full_compare loader needs a feed that lands in 'landing' -----------------------------


@pytest.mark.parametrize(("lands_in", "refused"), [("core", True), ("landing", False)])
async def test_a_full_compare_loader_needs_a_landing_feed(
    monkeypatch: pytest.MonkeyPatch, lands_in: str, refused: bool
) -> None:
    from types import SimpleNamespace

    store = _Store(None)
    _patch(monkeypatch, store)
    get_settings.cache_clear()
    monkeypatch.setattr(
        service, "get_loader", lambda ss, e: SimpleNamespace(load_kind="full_compare")
    )

    class Landing:
        def __init__(self, conn: Any) -> None: ...

        async def find_feed(self, ss: str, entity: str) -> Any:
            return SimpleNamespace(
                source_system_id=1, lands_in=lands_in, is_enabled=True, retired_at=None
            )

    monkeypatch.setattr(service, "LandingStore", Landing)

    async def go() -> Any:
        return await service.start_job(
            None,
            "cli/jane",
            kind="manual",
            source_system="sf",
            entity="account",  # type: ignore[arg-type]
        )

    if refused:
        with pytest.raises(service.InvalidJobRequestError, match="landing") as raised:
            await go()
        assert raised.value.status_code == 422 and not hasattr(store, "enqueued")
    else:
        await go()
        assert store.enqueued["kind"] == "manual"


async def test_a_merge_audit_event_links_to_the_requests_wide_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Round 5 minors 9 and 10: the merge event id goes on the request's wide event, and the
    caller is told which fields the merge changed (names only)."""
    from types import SimpleNamespace

    class MergingStore(_Store):
        async def enqueue(self, **kw: Any) -> EnqueueResult:
            return EnqueueResult(7, False, True, "queued", merged_fields=("priority", "not_before"))

    _patch(monkeypatch, MergingStore(None))
    get_settings.cache_clear()
    monkeypatch.setattr(service, "get_loader", lambda ss, e: object)

    class Landing:
        def __init__(self, conn: Any) -> None: ...

        async def find_feed(self, ss: str, entity: str) -> Any:
            return SimpleNamespace(source_system_id=1, is_enabled=True, retired_at=None)

    monkeypatch.setattr(service, "LandingStore", Landing)
    wide: dict[str, Any] = {}
    with capture_logs() as events:
        r = await service.start_job(
            None, "cli/jane", kind="manual", source_system="sf", entity="account",  # type: ignore[arg-type]
            wide_event=wide,
        )  # fmt: skip
    assert r.merged_fields == ("priority", "not_before")
    e = _audit(events)
    assert (e["action"], e["changed_fields"]) == ("merge", ["priority", "not_before"])
    assert wide["audit_event_id"] == e["audit_event_id"]
