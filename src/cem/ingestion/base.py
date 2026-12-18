"""Loader contract.

A loader pulls ONE entity from ONE source system, one page at a time, and returns
:class:`SourceRecord` values. The runner (``cem.ingestion.runner``) owns everything else: the feed
check, the ``load_batch`` row, change detection, rejects, page checkpoints, the cursor.

Loaders are stateless between pages: a crashed job resumes by calling ``fetch_page`` again with the
last committed ``page_token``, possibly in another process. Everything a loader needs to continue is
in the :class:`FetchContext`.

Each loader MUST strip content and personal data before returning records (spec section 11):
ticket, alert and finding descriptions, comments, payloads and messages, and any customer-person
data never reach CEM. Project the source record down to an explicit allow-list of fields.

Timestamps must be timezone-aware (any offset; the runner converts to UTC). A naive datetime is
rejected to ``landing.rejected_row``.

A record the loader cannot even build (an unparseable value) is reported in ``Page.rejects``, not by
raising: one bad record must reject itself, not the page. Reasons must not quote source values.

Load kinds: ``delta`` (changes since the cursor), ``backfill`` (a historical window, run by backfill
jobs) and ``full_compare``. A ``full_compare`` loader returns EVERY live record of the feed over its
pages (a full listing, not a delta); the runner records every key it sees, and after the last page
marks the feed's live keys that were not seen as deleted (a deleted version; nothing is hard-deleted),
unless that would mark more than ``settings.ingest_full_compare_max_delete_ratio`` of them. It needs a
job (``cem ingest start``); a backfill job of such a loader is an ordinary backfill (no sweep).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, ClassVar

import httpx

from cem.config import Settings
from cem.ingestion.session import SourceSession, default_client

LOAD_KINDS = ("delta", "full_compare", "backfill")


@dataclass(slots=True)
class SourceRecord:
    source_key: str
    payload: dict[str, Any]
    is_deleted: bool = False  # the source no longer has this record
    source_updated_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class SourceReject:
    """A source item the loader could not turn into a record. ``reason`` must be value-free."""

    source_key: str | None
    reason: str


@dataclass(frozen=True, slots=True)
class FetchContext:
    #: Where this job started reading (the stored cursor, or an operator override); constant per job.
    watermark: str | None
    #: The watermark reached by the pages already committed (resume point); None on a first page.
    progress_watermark: str | None
    #: Opaque token returned by the previous page; None = first page of the job / backfill chunk.
    page_token: str | None
    #: Backfill chunk bounds [window_from, window_to); None for live jobs.
    window_from: datetime | None
    window_to: datetime | None
    job_kind: str
    session: SourceSession
    extras: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class Page:
    records: list[SourceRecord]
    #: None = this was the last page (of the job, or of the backfill chunk).
    next_page_token: str | None = None
    #: Cursor reached once this page is committed. None leaves the progress watermark unchanged.
    watermark: str | None = None
    #: Items that could not be built into records; the runner stores them in ``rejected_row``.
    rejects: list[SourceReject] = field(default_factory=list)


class Loader(ABC):
    #: ``core.source_system.code`` this loader reads from.
    source_system: ClassVar[str]
    #: Feed entity (``landing.feed.entity``): 'account', 'deal', 'ticket', ...
    entity: ClassVar[str]
    #: What the landed records become (``cem.derive.roles.ROLES``); None: landed and left alone.
    role: ClassVar[str | None] = None
    #: 'delta' (changes since the cursor) or 'full_compare' (full listing, then deletion detection).
    load_kind: ClassVar[str] = "delta"
    #: Backfill windows are walked in chunks of this size (pausable/resumable per chunk).
    backfill_chunk: ClassVar[timedelta] = timedelta(days=1)
    #: Loaders of one source system with the same key share one HTTP client (auth, pool).
    bundle_key: ClassVar[str | None] = None

    @classmethod
    def make_client(cls, settings: Settings) -> httpx.AsyncClient:
        """Build the shared client. Override to add auth headers or a base URL."""
        return default_client(settings)

    @abstractmethod
    async def fetch_page(self, ctx: FetchContext) -> Page:
        """Fetch ONE page. Use ``ctx.session.request`` so the rate limit and cap apply."""

    @classmethod
    def parity_projection(cls, payload: dict[str, Any]) -> dict[str, Any] | None:
        """Optional: a normalized view of a payload for cross-system parity (legacy vs new).

        Return only comparable business fields, with the same names and normalization on both
        sides' loaders. ``None`` (the default) means projections are not supported.
        """
        return None

    async def load_core(self, conn: Any, records: list[SourceRecord]) -> int:
        """Only for feeds with ``lands_in = 'core'`` (high-volume streams that skip landing).

        Write ``records`` into the core tables using ``conn`` (a transaction already carrying the
        UTC/actor settings) and return the number of rows changed. Landing feeds never call this.
        """
        raise NotImplementedError(f"{type(self).__name__} has no core writer")
