"""Loader base for feeds that dlt stages first.

The first page of a job extracts the whole read into the staging destination; every page then
reads that one load back, so a resume (possibly in another process) continues the same snapshot.
The page token is ``"<load_id>|<extract start>|<last row_seq>|<rows extracted>"``. See ``docs/ingestion-dlt.md``.
"""

from __future__ import annotations

import asyncio
import functools
import re
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

from cem.config import get_settings
from cem.ingestion.base import FetchContext, Loader, Page, SourceRecord, SourceReject
from cem.ingestion.extract import (
    REJECT_COLUMN,
    SEQ_COLUMN,
    DltStaging,
    Extracted,
    FeedConfig,
    Staging,
)
from cem.ingestion.extract.stop import accepts_stop

_MISSING_KEY = "row has no source key"
_BAD_TIMESTAMP = "row has an unusable timestamp"


class StagedLoadError(RuntimeError):
    """This job cannot be served from a staged load; running it again cannot fix that."""

    safe_to_store = True  # our own message, no source values
    retryable = False


class StagedExtractTimeout(RuntimeError):
    """The staged extract passed ``ingest_staged_extract_timeout_s``; nothing was recorded. The job
    fails at once with no retry of its own. A scheduled feed is still enqueued again after the
    scheduler's retry hold-off, so a source that never meets the deadline is listed again."""

    safe_to_store = True  # our own message, no source values
    retryable = False


def _utc(value: datetime | str) -> datetime:
    """An aware UTC datetime. A naive value (some destinations return them) is UTC."""
    parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _watermark(value: str) -> datetime:
    try:
        return _utc(value)
    except (ValueError, OverflowError):
        raise StagedLoadError("the watermark is not a usable ISO-8601 timestamp") from None


def _split_token(token: str) -> tuple[str, datetime, int, int]:
    error = StagedLoadError("the page token is not valid")
    parts = token.split("|")
    if len(parts) != 4 or not all(parts) or not all(re.fullmatch(r"[0-9]+", p) for p in parts[2:]):
        raise error
    try:
        started = datetime.fromisoformat(parts[1])
    except ValueError:
        raise error from None
    if started.tzinfo is None:
        raise error
    return parts[0], started, int(parts[2]), int(parts[3])


class StagedLoader(Loader):
    """Subclasses set ``source_system``, ``entity``, ``load_kind`` and ``feed``."""

    feed: ClassVar[FeedConfig]
    staging_factory: ClassVar[Callable[[], Staging]] = DltStaging
    page_size: ClassVar[int] = 500
    #: Subtracted from the watermark when extracting (never from the stored cursor).
    overlap: ClassVar[timedelta] = timedelta(minutes=5)

    async def fetch_page(self, ctx: FetchContext) -> Page:
        if ctx.job_kind == "backfill" or ctx.window_from is not None:
            raise StagedLoadError("staged loaders do not support backfill jobs")
        staging = type(self).staging_factory()
        after: int | None = None
        if ctx.page_token is None:
            since = self._since(ctx.watermark)
            started = datetime.now(UTC)
            extracted = await self._extract(staging, since)
            if extracted.load_id is None or extracted.rows == 0:
                if self.load_kind == "full_compare":
                    raise StagedLoadError(
                        "the extract returned no records for a full_compare feed; nothing was marked"
                    )
                return Page([])
            load_id, total = extracted.load_id, extracted.rows
        else:
            load_id, started, after, total = _split_token(ctx.page_token)

        rows = await asyncio.to_thread(staging.read, self.feed, load_id, after, self.page_size + 1)
        if not rows:  # a token is only given when a further row exists
            raise StagedLoadError("the staged load is gone; start a new job")
        # rows are numbered 1..total: a gap, a repeat or an early end means the load is not the
        # snapshot, and a full_compare sweep would mark the missing records deleted
        seqs = [int(row[SEQ_COLUMN]) for row in rows]
        first = (after or 0) + 1
        ends_early = len(rows) <= self.page_size and seqs[-1] != total
        if seqs != list(range(first, first + len(seqs))) or ends_early:
            raise StagedLoadError("the staged load is incomplete; start a new job")
        next_token = None
        if len(rows) > self.page_size:
            rows = rows[: self.page_size]
            next_token = f"{load_id}|{started.isoformat()}|{int(rows[-1][SEQ_COLUMN])}|{total}"

        records: list[SourceRecord] = []
        rejects: list[SourceReject] = []
        for row in rows:
            item = self._item(row)
            if isinstance(item, SourceRecord):
                records.append(item)
            else:
                rejects.append(item)

        marks = [_watermark(w) for w in (ctx.watermark, ctx.progress_watermark) if w is not None]
        marks += [
            r.source_updated_at
            for r in records
            if r.source_updated_at is not None and r.source_updated_at <= started
        ]
        watermark = max(marks).isoformat() if marks else None
        return Page(records, next_token, watermark, rejects)

    async def _extract(self, staging: Staging, since: datetime | None) -> Extracted:
        """Run the extract in a thread. However the wait ends before the thread has returned (a
        cancel for a lost lease, a pause or a shutdown; the deadline; any error), the stop flag is
        set so the thread aborts at its next page instead of running on against the source (and
        holding the interpreter's exit). A stopped extract raises, so it is never taken as a load."""
        stop = threading.Event()
        limit = get_settings().ingest_staged_extract_timeout_s
        done = False
        try:
            async with asyncio.timeout(limit) as scope:
                if accepts_stop(staging.extract):
                    call = functools.partial(staging.extract, self.feed, since, stop=stop)
                else:  # an out-of-tree staging written before the stop flag
                    call = functools.partial(staging.extract, self.feed, since)
                result = await asyncio.to_thread(call)
            done = True
            return result
        except TimeoutError:
            if not scope.expired():
                raise
            raise StagedExtractTimeout(
                "the staged extract passed CEM_INGEST_STAGED_EXTRACT_TIMEOUT_S and was stopped; "
                "nothing was recorded (raise the setting, or unset it for no limit)"
            ) from None
        finally:
            if not done:
                stop.set()

    def _since(self, watermark: str | None) -> datetime | None:
        if watermark is None or self.load_kind == "full_compare":
            return None
        try:
            return _watermark(watermark) - self.overlap
        except OverflowError:
            raise StagedLoadError("the watermark is not a usable ISO-8601 timestamp") from None

    def _item(self, row: dict[str, Any]) -> SourceRecord | SourceReject:
        key = row.get(self.feed.key_field)
        if not isinstance(key, str) or not key.strip():
            key = None
        reason = row.get(REJECT_COLUMN)
        if reason or key is None:
            return SourceReject(key, str(reason) if reason else _MISSING_KEY)
        payload: dict[str, Any] = {name: row.get(name) for name in self.feed.allow}
        updated: datetime | None = None
        try:
            for name in self.feed.allow:
                value, kind = payload[name], self.feed.column_types[name]
                if value is not None and kind in ("bool", "double"):
                    # some destinations return 0/1 or a Decimal: the payload hash must not move
                    payload[name] = bool(value) if kind == "bool" else float(value)
                if kind == "timestamp" and value is not None:
                    stamp = _utc(value)
                    payload[name] = stamp.isoformat()
                    if name == self.feed.updated_at_field:
                        updated = stamp
        except (ValueError, OverflowError):
            return SourceReject(key, _BAD_TIMESTAMP)
        return SourceRecord(source_key=key, payload=payload, source_updated_at=updated)
