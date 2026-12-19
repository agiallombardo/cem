from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.schemas.customers import (
    ContractList,
    ContractRow,
    CustomerLookupRow,
    CustomerTicketPage,
    CustomerTicketRow,
    OffboardingDuePage,
    OffboardingDueRow,
    OffboardingGap,
    OffboardingGapList,
)
from cem.schemas.pagination import (
    decode_customer_cursor,
    decode_ticket_cursor,
    encode_customer_cursor,
    encode_ticket_cursor,
)

#: Most gaps one offboarding answer lists (a customer with more is marked ``truncated``).
MAX_GAPS = 500

LOOKUP_SQL = text(
    "SELECT customer_id, customer_name, lifecycle_status, source_system, entity_kind, "
    "source_key, source_name, source_status, norm_status, is_live, link_is_current, "
    "source_url, matched_input "
    "FROM core.lookup_by_any_id(:key)"
)


async def lookup_by_any_id(conn: AsyncConnection, key: str) -> list[CustomerLookupRow]:
    result = await conn.execute(LOOKUP_SQL, {"key": key})
    return [CustomerLookupRow.model_validate(dict(row)) for row in result.mappings().all()]


@dataclass(frozen=True, slots=True)
class ResolvedCustomer:
    """The customer a request id stands for, after following merges."""

    customer_id: int
    display_name: str
    lifecycle_status: str
    offboarded_on: date | None


_RESOLVE = text(
    "SELECT c.customer_id, c.display_name, c.lifecycle_status, c.offboarded_on "
    "FROM core.v_customer_resolved cr JOIN core.customer c ON c.customer_id = cr.resolved_customer_id "
    "WHERE cr.customer_id = :id"
)


async def resolve_customer(conn: AsyncConnection, customer_id: int) -> ResolvedCustomer | None:
    """None when no such customer exists. A merged customer resolves to the one it was merged into."""
    row = (await conn.execute(_RESOLVE, {"id": customer_id})).mappings().first()
    return ResolvedCustomer(**row) if row else None


# Effective tickets of the customer's identities. v_identity_last_customer already follows merges
# and keeps an identity whose link was ended (offboarding), so past tickets stay with the customer.
#
# One page reads about identities x limit rows of the view, not the customer's history. core.v_ticket_effective
# cannot be read in order through an index (its chained branch opens at LEAST(first hop, own time)), so per
# identity (CROSS JOIN LATERAL) the candidates are two parts, merged and deduplicated by UNION:
#   1. the plain part: the identity's unchained tickets (chain_depth = 0, whose effective time is their own
#      opened_at) walked in ticket_identity_opened_idx order (source_identity_id, opened_at DESC, ticket_id
#      DESC) under the keyset. Rows are rejected by the cheap row-local tests first (chain_depth = 0, deleted in
#      the source, audit mode); only a row that passes them runs the live-successor probe (``_VISIBLE``: the
#      view's own v_ticket_live test, an index probe by chain root) and then the view probe by ticket_id
#      (OFFSET 0 keeps it a per-row lookup), so the scan stops after limit + 1 visible rows. Rows of a
#      successor identity that are chained (chain_depth > 0) are read and rejected on the way (no index covers
#      chain_depth = 0), and every ticket of a legacy identity whose tickets all have a live successor runs the
#      live-successor probe: the walk of such an identity is O(its history) in cheap steps (README);
#   2. the chain part: the identity's chained tickets (chain_depth > 0), read through
#      ticket_chain_identity_idx (source_identity_id, opened_at DESC, ticket_id DESC WHERE chain_depth > 0).
#      Their effective time (eot, ``_EOT``: the view's own formula, from the chain root and the earlier hops)
#      is not indexable, so the rows are sorted by it and the view is probed in that order. What bounds the
#      set: eot <= opened_at always (the view takes the LEAST of the row's own time and its chain's earlier
#      ones). Let W be the smallest eot among the first limit + 1 rows that survive (visibility and the view
#      probe) in opened_at DESC order, taken from the rows the keyset admits for certain. The page is the top
#      limit + 1 by (eot, ticket_id) of the admitted rows; those first limit + 1 rows are admitted rows with
#      eot >= W, so the limit + 1st largest eot is >= W, and a row with opened_at < W has eot < W: it cannot
#      be on the page. So only rows with opened_at >= W need their eot computed. The keyset is on (eot,
#      ticket_id) < (after_at, after_id): a row with opened_at < after_at has eot <= opened_at < after_at,
#      so it is admitted without computing anything, and the W rows are taken from there (the index range
#      starts below the cursor). A row with opened_at >= after_at may still be admitted (its chain started
#      earlier), so the bounded set has to look at every row from W up, cursor or not: a deep page computes
#      eot for the rows above the cursor too (cheap, no view probe), it does not sort or probe them. With
#      fewer than limit + 1 such rows there is no bound (W = -infinity) and the whole chained history of
#      the identity is read.
# Together they hold every effective ticket of the identity that can fall in the page, in the same order as
# one sort over all of them.
_COLS = (
    "e.ticket_id, e.source_system_id, e.source_number, e.source_key, e.norm_class, e.norm_status, "
    "e.source_status, e.norm_severity, e.source_severity, e.origin, e.effective_opened_at, e.is_open, "
    "e.is_audit_mode, e.chain_time_worked_seconds, e.source_url "
)
# What core.v_ticket_live / v_ticket_effective hide for sure, on the row itself: deleted in the source,
# audit mode (cheap, row-local, tested first), and a live later hop of its chain (the view's own test:
# a v_ticket_live probe by chain root, not a cheap test). A cut-over window that excludes a row is left to
# the view probe. The probe is written as the view writes it (chain_depth > 0 lets ticket_chain_idx serve it)
# and OFFSET 0 keeps it a per-row index probe: without it the planner joins the whole ticket table once per
# identity.
_VISIBLE = (
    "{a}.source_deleted_at IS NULL AND NOT {a}.is_audit_mode AND NOT EXISTS ("
    "SELECT 1 FROM (SELECT s.ticket_id FROM core.v_ticket_live s "
    "WHERE s.chain_root_ticket_id = {a}.chain_root_ticket_id AND s.chain_depth > 0 "
    "AND s.chain_depth > {a}.chain_depth AND s.is_live OFFSET 0) z) "
)
_TICKETS_HEAD = (
    "WITH ids AS MATERIALIZED (SELECT lc.source_identity_id AS id FROM core.v_identity_last_customer lc "
    "WHERE lc.customer_id = :customer_id) "
    "SELECT t.ticket_id, ss.code AS source_system, t.source_number AS number, t.source_key, "
    "t.norm_class, t.norm_status, t.source_status, t.norm_severity, t.source_severity, t.origin, "
    "t.effective_opened_at AS opened_at, t.is_open, t.is_audit_mode, "
    "t.chain_time_worked_seconds AS time_worked_seconds, t.source_url "
    "FROM ids i CROSS JOIN LATERAL ("
)
# The view's effective_opened_at of a chained ticket, without the view: the earliest of its own open time,
# the root's and the earlier hops' (core.v_ticket_effective, second branch).
_EOT = (
    "LEAST({a}.opened_at, (SELECT min(x.opened_at) FROM ("
    "SELECT r.opened_at FROM core.ticket r WHERE r.ticket_id = {a}.chain_root_ticket_id "
    "UNION ALL SELECT m.opened_at FROM core.ticket m WHERE m.chain_root_ticket_id = {a}.chain_root_ticket_id "
    "AND m.chain_depth > 0 AND m.chain_depth < {a}.chain_depth) x))"
)
_PART_PLAIN = (
    "(SELECT " + _COLS + "FROM core.ticket p CROSS JOIN LATERAL "  # noqa: S608
    "(SELECT x.* FROM core.v_ticket_effective x WHERE x.ticket_id = p.ticket_id OFFSET 0) e "
    "WHERE p.source_identity_id = i.id AND p.chain_depth = 0 AND "
    + _VISIBLE.replace("{a}", "p")
    + "{keyset_p}"
    "ORDER BY p.opened_at DESC, p.ticket_id DESC LIMIT :limit) "
)
# W: the smallest eot of the first :limit (= limit + 1) surviving rows in opened_at DESC order; NULL, hence
# no bound, when fewer survive. {keyset_w} restricts them to opened_at < after_at (admitted for certain).
_BOUND = (
    "SELECT CASE WHEN count(*) >= :limit THEN min(b.eot) END AS w FROM ("  # noqa: S608
    "SELECT " + _EOT.replace("{a}", "g") + " AS eot FROM core.ticket g CROSS JOIN LATERAL "
    "(SELECT x.ticket_id FROM core.v_ticket_effective x WHERE x.ticket_id = g.ticket_id OFFSET 0) v "
    "WHERE g.source_identity_id = i.id AND g.chain_depth > 0 AND "
    + _VISIBLE.replace("{a}", "g")
    + "{keyset_w}"
    "ORDER BY g.opened_at DESC, g.ticket_id DESC LIMIT :limit) b"
)
_PART_CHAIN = (
    "UNION (SELECT " + _COLS + "FROM (SELECT cc.ticket_id, cc.eot FROM ("  # noqa: S608
    "SELECT h.ticket_id, " + _EOT.replace("{a}", "h") + " AS eot "
    "FROM (SELECT COALESCE((" + _BOUND + "), '-infinity'::timestamptz) AS w) bw, core.ticket h "
    "WHERE h.source_identity_id = i.id AND h.chain_depth > 0 AND h.opened_at >= bw.w AND "
    + _VISIBLE.replace("{a}", "h")
    + ") cc {keyset_c}ORDER BY cc.eot DESC, cc.ticket_id DESC OFFSET 0) c CROSS JOIN LATERAL "
    "(SELECT x.* FROM core.v_ticket_effective x WHERE x.ticket_id = c.ticket_id OFFSET 0) e "
    "ORDER BY c.eot DESC, c.ticket_id DESC LIMIT :limit)"
)
_TICKETS_TAIL = (
    ") t JOIN core.source_system ss ON ss.source_system_id = t.source_system_id "
    "ORDER BY t.effective_opened_at DESC, t.ticket_id DESC LIMIT :limit"
)
_KEYSET_P = "AND (p.opened_at, p.ticket_id) < (:after_at, :after_id) "
_KEYSET_C = "WHERE (cc.eot, cc.ticket_id) < (:after_at, :after_id) "
_KEYSET_W = "AND g.opened_at < :after_at "


def tickets_sql(*, keyset: bool) -> str:
    """The page query, with the keyset predicates when a cursor is given."""
    return (
        _TICKETS_HEAD
        + _PART_PLAIN.replace("{keyset_p}", _KEYSET_P if keyset else "")
        + _PART_CHAIN.replace("{keyset_c}", _KEYSET_C if keyset else "").replace(
            "{keyset_w}", _KEYSET_W if keyset else ""
        )
        + _TICKETS_TAIL
    )


async def list_customer_tickets(
    conn: AsyncConnection, customer_id: int, *, limit: int, cursor: str | None
) -> CustomerTicketPage:
    """Newest first, keyset-paged on ``(opened_at DESC, ticket_id DESC)``. ``customer_id`` is the
    resolved customer. A bad ``cursor`` raises ``InvalidCursorError``."""
    params: dict[str, object] = {"customer_id": customer_id, "limit": limit + 1}
    if cursor is not None:
        params["after_at"], params["after_id"] = decode_ticket_cursor(cursor)
    sql = tickets_sql(keyset=cursor is not None)
    rows = (await conn.execute(text(sql), params)).mappings().all()
    items = [CustomerTicketRow.model_validate(dict(r)) for r in rows]
    more = len(items) > limit
    items = items[:limit]
    next_cursor = encode_ticket_cursor(items[-1].opened_at, items[-1].ticket_id) if more else None
    return CustomerTicketPage(items=items, next_cursor=next_cursor)


# Contracts attach to the family's top-level customer. term_end 'infinity' (no end) is returned as NULL:
# the driver cannot read an infinite date.
_CONTRACTS = text(
    "SELECT k.deal_id, ss.code AS source_system, d.source_key AS deal_ref, k.deal_type, k.term_start, "
    "CASE WHEN k.term_end = 'infinity' THEN NULL ELSE k.term_end END AS term_end, "
    "k.contract_status, k.renewal_stage, k.renewal_is_fallback, k.is_unattached_addon, d.source_url "
    "FROM core.v_contract k JOIN core.deal d ON d.deal_id = k.deal_id "
    "JOIN core.source_system ss ON ss.source_system_id = d.source_system_id "
    "WHERE k.root_customer_id = COALESCE((SELECT t.root_customer_id FROM core.v_customer_tree t "
    "WHERE t.customer_id = :customer_id), :customer_id) "
    "ORDER BY k.term_end DESC, k.deal_id DESC"
)
_ROOT = text(
    "SELECT COALESCE((SELECT t.root_customer_id FROM core.v_customer_tree t "
    "WHERE t.customer_id = :customer_id), :customer_id)"
)


async def list_customer_contracts(conn: AsyncConnection, customer_id: int) -> ContractList:
    root = (await conn.execute(_ROOT, {"customer_id": customer_id})).scalar_one()
    rows = (await conn.execute(_CONTRACTS, {"customer_id": customer_id})).mappings().all()
    return ContractList(
        customer_id=customer_id,
        root_customer_id=root,
        items=[ContractRow.model_validate(dict(r)) for r in rows],
    )


_GAPS = text(
    "SELECT gap_kind, source_system, reference, detail, source_url FROM core.v_offboarding_gap "
    "WHERE customer_id = :customer_id ORDER BY gap_kind, source_system, reference LIMIT :limit"
)


async def list_offboarding_gaps(
    conn: AsyncConnection, customer: ResolvedCustomer
) -> OffboardingGapList:
    rows = (
        (await conn.execute(_GAPS, {"customer_id": customer.customer_id, "limit": MAX_GAPS + 1}))
        .mappings()
        .all()
    )
    return OffboardingGapList(
        customer_id=customer.customer_id,
        customer_name=customer.display_name,
        lifecycle_status=customer.lifecycle_status,
        offboarded_on=customer.offboarded_on,
        gaps=[OffboardingGap.model_validate(dict(r)) for r in rows[:MAX_GAPS]],
        truncated=len(rows) > MAX_GAPS,
    )


_DUE = (
    "SELECT root_customer_id AS customer_id, display_name AS customer_name, lifecycle_status, "
    "CASE WHEN last_end_date = 'infinity' THEN NULL ELSE last_end_date END AS last_end_date, "
    "latest_renewal_stage, contract_count FROM core.v_offboarding_due "
)


async def list_offboarding_due(
    conn: AsyncConnection, *, limit: int, cursor: str | None
) -> OffboardingDuePage:
    """Families due for offboarding, keyset-paged on ``customer_id``. A bad ``cursor`` raises
    ``InvalidCursorError``."""
    params: dict[str, object] = {"limit": limit + 1}
    sql = _DUE
    if cursor is not None:
        params["after_id"] = decode_customer_cursor(cursor)
        sql += "WHERE root_customer_id > :after_id "
    sql += "ORDER BY root_customer_id LIMIT :limit"
    rows = (await conn.execute(text(sql), params)).mappings().all()
    items = [OffboardingDueRow.model_validate(dict(r)) for r in rows]
    more = len(items) > limit
    items = items[:limit]
    return OffboardingDuePage(
        items=items, next_cursor=encode_customer_cursor(items[-1].customer_id) if more else None
    )
