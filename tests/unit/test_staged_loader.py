"""StagedLoader over a fake Staging: no dlt destination, no database."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from cem.ingestion.base import FetchContext, Page
from cem.ingestion.extract import (
    REJECT_COLUMN,
    SALESFORCE_ACCOUNT,
    SEQ_COLUMN,
    SERVICENOW_TICKET,
    Extracted,
    FeedConfig,
)
from cem.ingestion.extract.transform import to_row
from cem.ingestion.hashing import payload_hash
from cem.ingestion.registry import get_loader, load_sources
from cem.ingestion.runner import _is_retryable, describe_error, run_job, run_loader
from cem.ingestion.sources.salesforce_account import SalesforceAccountLoader
from cem.ingestion.sources.servicenow_ticket import ServiceNowTicketLoader
from tests.unit.fakes import World, make_job

SESSION: Any = object()
PAST = datetime(2026, 1, 1, tzinfo=UTC)


class FakeStaging:
    """Staged loads kept in memory; ``rows`` is what the next extract stages."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or []
        self.loads: dict[str, list[dict[str, Any]]] = {}
        self.sinces: list[datetime | None] = []
        self.reads: list[tuple[str, int | None, int]] = []

    def extract(
        self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
    ) -> Extracted:
        self.sinces.append(since)
        if not self.rows:
            return Extracted(None, 0)
        load_id = f"{1000 + len(self.sinces)}.5"
        # kept back to front, with ``_dlt_id`` running against the source order, as a destination
        # may: only ``row_seq`` says in which order the source yielded the rows
        n = len(self.rows)
        self.loads[load_id] = [
            {
                **dict.fromkeys(cfg.allow),
                REJECT_COLUMN: None,
                **row,
                SEQ_COLUMN: i,
                "_dlt_id": f"id{n - i:04d}",
            }
            for i, row in enumerate(self.rows, 1)
        ][::-1]
        return Extracted(load_id, len(self.rows))

    def read(
        self, cfg: FeedConfig, load_id: str, after_seq: int | None, limit: int
    ) -> list[dict[str, Any]]:
        self.reads.append((load_id, after_seq, limit))
        rows = sorted(self.loads.get(load_id, []), key=lambda r: r[SEQ_COLUMN])
        return [r for r in rows if after_seq is None or r[SEQ_COLUMN] > after_seq][:limit]


def loader(
    staging: FakeStaging, cls: type[Any] = ServiceNowTicketLoader, page_size: int = 500
) -> Any:
    attrs = {"staging_factory": staticmethod(lambda: staging), "page_size": page_size}
    sub = type(f"Test{cls.__name__}", (cls,), attrs)
    return sub()


def ctx(
    watermark: str | None = None,
    token: str | None = None,
    progress: str | None = None,
    kind: str = "scheduled",
    window: tuple[datetime, datetime] | None = None,
) -> FetchContext:
    w_from, w_to = window or (None, None)
    return FetchContext(watermark, progress, token, w_from, w_to, kind, SESSION)


def ticket(key: str, updated: Any = PAST, **more: Any) -> dict[str, Any]:
    return {"source_key": key, "source_updated_at": updated, **more}


# ---- registration --------------------------------------------------------------------------------


def test_both_feeds_are_registered_with_their_load_kind() -> None:
    load_sources()
    account = get_loader("salesforce", "account")
    tickets = get_loader("servicenow", "ticket")
    assert (account.load_kind, tickets.load_kind) == ("full_compare", "delta")
    assert account.feed is SALESFORCE_ACCOUNT and tickets.feed is SERVICENOW_TICKET
    assert account.page_size == 500 and account.overlap == timedelta(minutes=5)


# ---- first page: since ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("watermark", "since"),
    [
        (None, None),
        ("2026-03-01T10:00:00+00:00", datetime(2026, 3, 1, 9, 55, tzinfo=UTC)),
        ("2026-03-01T12:00:00+02:00", datetime(2026, 3, 1, 9, 55, tzinfo=UTC)),
        ("2026-03-01T10:00:00", datetime(2026, 3, 1, 9, 55, tzinfo=UTC)),
    ],
)
async def test_since_is_the_watermark_minus_the_overlap(
    watermark: str | None, since: datetime | None
) -> None:
    staging = FakeStaging([ticket("a")])
    await loader(staging).fetch_page(ctx(watermark))
    assert staging.sinces == [since]


async def test_full_compare_ignores_the_watermark() -> None:
    staging = FakeStaging([ticket("a")])
    await loader(staging, SalesforceAccountLoader).fetch_page(ctx("2026-03-01T10:00:00+00:00"))
    assert staging.sinces == [None]


@pytest.mark.parametrize("watermark", ["secret-value", "0001-01-01T00:00:00+00:00"])
async def test_unusable_watermark_fails_without_quoting_it(watermark: str) -> None:
    staging = FakeStaging([ticket("a")])
    with pytest.raises(Exception) as err:
        await loader(staging).fetch_page(ctx(watermark))
    assert not _is_retryable(err.value) and watermark not in describe_error(err.value)
    assert staging.sinces == []


async def test_later_pages_do_not_extract_again() -> None:
    staging = FakeStaging([ticket("a"), ticket("b")])
    ld = loader(staging, page_size=1)
    first = await ld.fetch_page(ctx())
    await ld.fetch_page(ctx(token=first.next_page_token))
    assert len(staging.sinces) == 1


# ---- empty extract -------------------------------------------------------------------------------


async def test_empty_delta_extract_is_an_empty_last_page() -> None:
    staging = FakeStaging()
    page = await loader(staging).fetch_page(ctx("2026-03-01T10:00:00+00:00"))
    assert page == Page([], None, None) and staging.reads == []


async def test_empty_full_compare_extract_fails_and_sweeps_nothing() -> None:
    world = World()
    world.current["gone"] = (b"h", False)
    result = await run_job(
        loader(FakeStaging(), SalesforceAccountLoader), make_job(), world.uow(), SESSION
    )
    assert result.status == "failed" and not result.retryable
    assert "returned no records" in str(result.error)
    assert world.swept == [] and world.phases == [] and world.cursor is None


# ---- backfill ------------------------------------------------------------------------------------


@pytest.mark.parametrize("cls", [ServiceNowTicketLoader, SalesforceAccountLoader])
async def test_backfill_is_refused_before_extracting(cls: type[Any]) -> None:
    staging = FakeStaging([ticket("a")])
    with pytest.raises(Exception, match="backfill") as err:
        await loader(staging, cls).fetch_page(
            ctx(kind="backfill", window=(PAST, PAST + timedelta(days=1)))
        )
    assert not _is_retryable(err.value) and staging.sinces == []


# ---- paging and token ----------------------------------------------------------------------------


@pytest.mark.parametrize(("n", "sizes"), [(1, [1]), (2, [2]), (3, [2, 1]), (4, [2, 2])])
async def test_next_token_only_when_the_extra_row_came_back(n: int, sizes: list[int]) -> None:
    staging = FakeStaging([ticket(f"k{i}") for i in range(n)])
    ld = loader(staging, page_size=2)
    token, keys, got = None, [], []
    while True:
        page = await ld.fetch_page(ctx(token=token))
        got.append(len(page.records))
        keys += [r.source_key for r in page.records]
        token = page.next_page_token
        if token is None:
            break
    assert got == sizes and keys == [f"k{i}" for i in range(n)]
    assert [r[2] for r in staging.reads] == [3] * len(sizes)


async def test_token_holds_load_id_extract_start_last_row_seq_and_total() -> None:
    staging = FakeStaging([ticket(f"k{i}") for i in range(3)])
    before = datetime.now(UTC)
    page = await loader(staging, page_size=2).fetch_page(ctx())
    load_id, started, seq, total = str(page.next_page_token).split("|")
    assert load_id == "1001.5" and (seq, total) == ("2", "3")
    assert before <= datetime.fromisoformat(started) <= datetime.now(UTC)


async def test_source_changes_while_paging_the_job_keeps_its_load_id() -> None:
    staging = FakeStaging([ticket("a"), ticket("b")])
    first = await loader(staging, page_size=1).fetch_page(ctx())
    staging.rows = [ticket("z1"), ticket("z2"), ticket("z3")]
    staging.extract(SERVICENOW_TICKET, None)  # another job stages a newer load
    second = await loader(staging, page_size=1).fetch_page(ctx(token=first.next_page_token))
    assert [r.source_key for r in second.records] == ["b"] and second.next_page_token is None
    assert staging.reads[-1][0] == "1001.5"


@pytest.mark.parametrize(
    "token",
    [
        "",
        "secret",
        "1|2026-01-01T00:00:00+00:00|1",
        "1|secret|1|2",
        "1|2026-01-01T00:00:00|1|2",
        "|2026-01-01T00:00:00+00:00|1|2",
        "1|2026-01-01T00:00:00+00:00||2",
        "1|2026-01-01T00:00:00+00:00|1|",
        "1|2026-01-01T00:00:00+00:00|1|2|y",
        "1|2026-01-01T00:00:00+00:00|secret|2",
        "1|2026-01-01T00:00:00+00:00|-1|2",
        "1|2026-01-01T00:00:00+00:00|\u00b2|2",
        "1|2026-01-01T00:00:00+00:00|1|secret",
        "1|2026-01-01T00:00:00+00:00|1|-2",
    ],
)
async def test_malformed_token_fails_non_retryably(token: str) -> None:
    staging = FakeStaging([ticket("a")])
    with pytest.raises(Exception) as err:
        await loader(staging).fetch_page(ctx(token=token))
    assert not _is_retryable(err.value)
    assert "page token" in describe_error(err.value) and "secret" not in describe_error(err.value)
    assert staging.sinces == [] and staging.reads == []


# ---- source order --------------------------------------------------------------------------------


async def test_paging_follows_the_source_order_numerically() -> None:
    staging = FakeStaging([ticket(f"k{i}") for i in range(12)])
    ld = loader(staging, page_size=1)
    token, keys = None, []
    while True:
        page = await ld.fetch_page(ctx(token=token))
        keys += [r.source_key for r in page.records]
        token = page.next_page_token
        if token is None:
            break
    assert keys == [f"k{i}" for i in range(12)]
    assert [r[1] for r in staging.reads] == [None, *range(1, 12)]


@pytest.mark.parametrize("page_size", [500, 1], ids=["within-a-page", "across-pages"])
async def test_key_updated_mid_extract_ends_at_its_newer_version(page_size: int) -> None:
    newer = datetime(2026, 1, 2, tzinfo=UTC)
    staging = FakeStaging(
        [
            ticket("a", source_status="old"),
            ticket("b"),
            ticket("a", newer, source_status="new"),
        ]
    )
    world = World()
    ld = loader(staging, page_size=page_size)
    result = await run_job(ld, make_job(), world.uow(), SESSION)

    assert result.status == "succeeded"
    last = [w for w in world.written if w.record.source_key == "a"][-1]
    assert last.record.payload["source_status"] == "new"
    assert world.current["a"][0] == payload_hash(last.record.payload)


# ---- the staged load is gone ---------------------------------------------------------------------


async def test_non_empty_extract_with_no_rows_to_read_fails() -> None:
    class Vanishing(FakeStaging):
        def read(self, *args: Any) -> list[dict[str, Any]]:
            return []

    with pytest.raises(Exception, match="staged load is gone") as err:
        await loader(Vanishing([ticket("a")])).fetch_page(ctx())
    assert not _is_retryable(err.value)


@pytest.mark.parametrize("cls", [ServiceNowTicketLoader, SalesforceAccountLoader])
async def test_load_emptied_before_resume_fails_the_run(cls: type[Any]) -> None:
    """Never read as "last page": no cursor, no sweep."""
    staging = FakeStaging([ticket("a"), ticket("b")])
    world = World()
    world.current["old"] = (b"h", False)
    job = make_job()

    def pause(n: int) -> None:
        if n == 2:  # during page 1's transaction
            world.control_request = "pause"

    world.on_control_read = pause
    paused = await run_job(loader(staging, cls, page_size=1), job, world.uow(), SESSION)
    assert paused.status == "paused"

    staging.loads.clear()
    world.control_request, world.on_control_read = None, None
    result = await run_job(loader(staging, cls, page_size=1), job, world.uow(), SESSION)
    assert result.status == "failed" and not result.retryable
    assert "staged load is gone" in str(result.error)
    assert world.swept == [] and world.cursor is None and len(staging.sinces) == 1


@pytest.mark.parametrize("cls", [ServiceNowTicketLoader, SalesforceAccountLoader])
@pytest.mark.parametrize("page_size", [500, 2], ids=["first-page", "later-page"])
async def test_load_missing_its_tail_fails_the_run(cls: type[Any], page_size: int) -> None:
    class Truncated(FakeStaging):
        def extract(
            self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
        ) -> Extracted:
            extracted = super().extract(cfg, since, stop)
            rows = self.loads[str(extracted.load_id)]
            rows[:] = [r for r in rows if r[SEQ_COLUMN] <= 3]
            return extracted

    staging = Truncated([ticket(f"k{i}") for i in range(5)])
    world = World()
    world.current["k4"] = (b"h", False)
    result = await run_job(
        loader(staging, cls, page_size=page_size), make_job(), world.uow(), SESSION
    )
    assert result.status == "failed" and not result.retryable
    assert "staged load is incomplete" in str(result.error)
    assert world.swept == [] and world.phases == [] and world.cursor is None


@pytest.mark.parametrize(
    "seqs",
    [[1, 2, 4, 5, 6], [1, 3, 4, 5, 6], [1, 2, 3, 3, 4, 5, 6], [2, 3, 4, 5, 6]],
    ids=["hole-at-page-boundary", "hole-inside-first-page", "duplicate", "missing-head"],
)
@pytest.mark.parametrize("page_size", [500, 2], ids=["one-page", "paged"])
async def test_load_with_a_hole_or_duplicate_fails_the_run(seqs: list[int], page_size: int) -> None:
    class Damaged(FakeStaging):
        def extract(
            self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
        ) -> Extracted:
            extracted = super().extract(cfg, since, stop)
            rows = self.loads[str(extracted.load_id)]
            by_seq = {r[SEQ_COLUMN]: r for r in rows}
            rows[:] = [by_seq[n] for n in seqs]
            return extracted

    world = World()
    staging = Damaged([ticket(f"k{i}") for i in range(6)])
    ld = loader(staging, SalesforceAccountLoader, page_size=page_size)
    result = await run_job(ld, make_job(), world.uow(), SESSION)
    assert result.status == "failed" and not result.retryable
    assert "staged load is incomplete" in str(result.error)
    assert world.swept == [] and world.phases == [] and world.cursor is None


# ---- records and rejects -------------------------------------------------------------------------


async def test_record_payload_is_the_allow_fields_with_utc_timestamps() -> None:
    plus2 = timezone(timedelta(hours=2))
    staging = FakeStaging(
        [
            ticket(
                "a",
                datetime(2026, 3, 1, 12, tzinfo=plus2),
                opened_at=datetime(2026, 3, 1, 8),  # naive from a destination: UTC
                resolved_at="2026-03-01 09:00:00",  # some destinations return text
                source_status="2",
            )
        ]
    )
    (record,) = (await loader(staging).fetch_page(ctx())).records
    assert record.source_key == "a" and not record.is_deleted
    assert record.source_updated_at == datetime(2026, 3, 1, 10, tzinfo=UTC)
    assert set(record.payload) == set(SERVICENOW_TICKET.allow)
    assert record.payload["source_updated_at"] == "2026-03-01T10:00:00+00:00"
    assert record.payload["opened_at"] == "2026-03-01T08:00:00+00:00"
    assert record.payload["resolved_at"] == "2026-03-01T09:00:00+00:00"
    assert record.payload["source_status"] == "2" and record.payload["closed_at"] is None


async def test_rejected_and_keyless_rows_reject_themselves_only() -> None:
    staging = FakeStaging(
        [
            {"source_key": "bad", REJECT_COLUMN: "fixed reason"},
            {"source_key": None, REJECT_COLUMN: "fixed reason"},
            ticket(None),  # type: ignore[arg-type]
            ticket("  "),
            ticket("when", "secret-not-a-date"),
            ticket("far", "9999-12-31T23:59:59-05:00"),
            ticket("ok"),
        ]
    )
    page = await loader(staging).fetch_page(ctx())
    assert [r.source_key for r in page.records] == ["ok"]
    assert [r.source_key for r in page.rejects] == ["bad", None, None, None, "when", "far"]
    assert page.rejects[0].reason == "fixed reason"
    assert not any("secret" in r.reason or "9999" in r.reason for r in page.rejects)


@pytest.mark.parametrize(
    "bad",
    [
        {"source_key": "not-a-salesforce-id"},
        {"source_key": "001000000000002AAA", "source_updated_at": "secret-timestamp"},
    ],
)
async def test_one_bad_source_row_is_rejected_and_the_run_continues(bad: Mapping[str, Any]) -> None:
    good = {"source_key": "001000000000001", "source_updated_at": "2026-01-01T00:00:00Z"}
    staging = FakeStaging([to_row(r, SALESFORCE_ACCOUNT) for r in (bad, good)])
    world = World()
    result = await run_job(
        loader(staging, SalesforceAccountLoader), make_job(), world.uow(), SESSION
    )
    assert result.status == "succeeded" and result.rows_rejected == 1
    assert [w.record.source_key for w in world.written] == ["001000000000001AAA"]


# ---- watermark -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("watermark", "progress", "updated", "expected"),
    [
        (None, None, [PAST], "2026-01-01T00:00:00+00:00"),
        # older rows never move it back
        ("2026-02-01T00:00:00+00:00", None, [PAST], "2026-02-01T00:00:00+00:00"),
        (None, "2026-02-01T00:00:00+00:00", [PAST], "2026-02-01T00:00:00+00:00"),
        ("2026-02-01T02:00:00+02:00", None, [PAST], "2026-02-01T00:00:00+00:00"),
        # a row stamped after the extract started is loaded but does not move it
        (None, None, [PAST, datetime(2999, 1, 1, tzinfo=UTC)], "2026-01-01T00:00:00+00:00"),
        (None, None, [datetime(2999, 1, 1, tzinfo=UTC)], None),
        (None, None, [None], None),
    ],
)
async def test_watermark(
    watermark: str | None, progress: str | None, updated: list[Any], expected: str | None
) -> None:
    staging = FakeStaging([ticket(f"k{i}", u) for i, u in enumerate(updated)])
    page = await loader(staging).fetch_page(ctx(watermark, progress=progress))
    assert page.watermark == expected and len(page.records) == len(updated)


async def test_later_page_caps_the_watermark_at_the_extract_start_in_the_token() -> None:
    staging = FakeStaging([ticket("a"), ticket("b", datetime(2026, 1, 3, tzinfo=UTC))])
    ld = loader(staging, page_size=1)
    first = await ld.fetch_page(ctx())
    load_id, _, seq, total = str(first.next_page_token).split("|")
    token = f"{load_id}|2026-01-02T00:00:00+00:00|{seq}|{total}"
    page = await ld.fetch_page(ctx(token=token, progress=first.watermark))
    assert [r.source_key for r in page.records] == ["b"]
    assert page.watermark == "2026-01-01T00:00:00+00:00"


# ---- through the runner --------------------------------------------------------------------------


async def test_run_loader_pages_the_staged_load_and_advances_the_cursor() -> None:
    staging = FakeStaging(
        [ticket(f"k{i}", PAST + timedelta(minutes=i)) for i in range(5)],
    )
    world = World()
    result = await run_loader(
        loader(staging, page_size=2), unit_of_work=world.uow(), session=SESSION
    )
    assert (result.status, result.rows_received, result.rows_changed) == ("succeeded", 5, 5)
    assert world.cursor == "2026-01-01T00:04:00+00:00"
    assert len(staging.sinces) == 1 and len(staging.reads) == 3


# ---- stopping the extract thread ----------------------------------------------------------------


class SlowStaging(FakeStaging):
    """An extract that fetches one "page" at a time until the stop flag is set."""

    def __init__(self) -> None:
        super().__init__([ticket("a")])
        self.pages = 0
        self.started = threading.Event()
        self.finished = threading.Event()
        self.stop_seen: threading.Event | None = None

    def extract(
        self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
    ) -> Extracted:
        from cem.ingestion.extract.stop import check_stop

        self.stop_seen = stop
        try:
            while True:
                check_stop(stop)
                self.pages += 1
                self.started.set()
                time.sleep(0.01)  # one page
        finally:
            self.finished.set()


async def test_cancelling_the_wait_stops_the_extract_within_a_page() -> None:
    staging = SlowStaging()
    task = asyncio.ensure_future(loader(staging).fetch_page(ctx()))
    await asyncio.to_thread(staging.started.wait, 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert staging.stop_seen is not None and staging.stop_seen.is_set()
    assert await asyncio.to_thread(staging.finished.wait, 5)
    pages = staging.pages
    await asyncio.sleep(0.1)
    assert staging.pages == pages  # no further page fetched after the stop
    assert staging.loads == {}  # nothing staged


async def test_the_extract_deadline_stops_it_and_fails_retryably(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.config import get_settings
    from cem.ingestion.staged import StagedExtractTimeout

    monkeypatch.setattr(get_settings(), "ingest_staged_extract_timeout_s", 0.1)
    staging = SlowStaging()
    with pytest.raises(StagedExtractTimeout, match="STAGED_EXTRACT_TIMEOUT") as err:
        await loader(staging).fetch_page(ctx())
    assert not _is_retryable(err.value)  # a deadline the extract cannot meet is not retried
    assert staging.stop_seen is not None and staging.stop_seen.is_set()
    assert await asyncio.to_thread(staging.finished.wait, 5)


async def test_a_run_whose_extract_was_stopped_fails_and_records_nothing() -> None:
    from cem.ingestion.extract.stop import ExtractStopped

    class Stopped(FakeStaging):
        def extract(
            self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
        ) -> Extracted:
            raise ExtractStopped("the extract was stopped before it finished")

    world = World()
    result = await run_job(loader(Stopped([ticket("a")])), make_job(), world.uow(), SESSION)
    assert result.status == "failed" and result.retryable
    assert world.swept == [] and world.cursor is None and world.written == []


async def test_a_normal_extract_leaves_the_stop_flag_unset() -> None:
    class Recording(FakeStaging):
        def extract(
            self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
        ) -> Extracted:
            self.stop_seen = stop
            return super().extract(cfg, since, stop)

    staging = Recording([ticket("a")])
    await loader(staging).fetch_page(ctx())
    assert staging.stop_seen is not None and not staging.stop_seen.is_set()


async def test_a_staging_with_the_old_two_argument_extract_still_runs() -> None:
    class Old:
        def __init__(self) -> None:
            self.inner = FakeStaging([ticket("a")])

        def extract(self, cfg: FeedConfig, since: datetime | None) -> Extracted:
            return self.inner.extract(cfg, since)

        def read(self, *args: Any) -> list[dict[str, Any]]:
            return self.inner.read(*args)

    page = await loader(Old()).fetch_page(ctx())  # type: ignore[arg-type]
    assert [r.source_key for r in page.records] == ["a"]
