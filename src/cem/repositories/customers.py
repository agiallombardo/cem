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
# One page costs about identities x limit rows, not the customer's history. core.v_ticket_effective cannot
# be read in order through an index (its chained branch opens at LEAST(first hop, own time)), so per
# identity (CROSS JOIN LATERAL) the candidates are two parts, merged and deduplicated by UNION:
#   1. the plain part: core.ticket walked in ticket_identity_opened_idx order (source_identity_id,
#      opened_at DESC, ticket_id DESC) under the keyset, each row probed in the view by ticket_id
#      (OFFSET 0 keeps the probe a per-row lookup, so the scan stops after limit + 1 matches). A row the
#      view hides, or whose effective time is not its own opened_at, fails the join here;
#   2. the chain part: the identity's chained tickets (chain_depth > 0, the only rows whose effective time
#      differs), through the view, ordered and keyset-limited by their effective time. Small per identity.
# Together they hold every effective ticket of the identity that can fall in the page, in the same order
# as one sort over all of them.
_COLS = (
    "e.ticket_id, e.source_system_id, e.source_number, e.source_key, e.norm_class, e.norm_status, "
    "e.source_status, e.norm_severity, e.source_severity, e.origin, e.effective_opened_at, e.is_open, "
    "e.is_audit_mode, e.chain_time_worked_seconds, e.source_url "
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
_PART_PLAIN = (
    "(SELECT " + _COLS + "FROM core.ticket p CROSS JOIN LATERAL "  # noqa: S608
    "(SELECT x.* FROM core.v_ticket_effective x WHERE x.ticket_id = p.ticket_id OFFSET 0) e "
    "WHERE p.source_identity_id = i.id AND e.effective_opened_at = p.opened_at {keyset_p}"
    "ORDER BY p.opened_at DESC, p.ticket_id DESC LIMIT :limit) "
)
_PART_CHAIN = (
    "UNION (SELECT " + _COLS + "FROM core.ticket h CROSS JOIN LATERAL "  # noqa: S608
    "(SELECT x.* FROM core.v_ticket_effective x WHERE x.ticket_id = h.ticket_id OFFSET 0) e "
    "WHERE h.source_identity_id = i.id AND h.chain_depth > 0 {keyset_e}"
    "ORDER BY e.effective_opened_at DESC, e.ticket_id DESC LIMIT :limit)"
)
_TICKETS_TAIL = (
    ") t JOIN core.source_system ss ON ss.source_system_id = t.source_system_id "
    "ORDER BY t.effective_opened_at DESC, t.ticket_id DESC LIMIT :limit"
)
_KEYSET_P = "AND (p.opened_at, p.ticket_id) < (:after_at, :after_id) "
_KEYSET_E = "AND (e.effective_opened_at, e.ticket_id) < (:after_at, :after_id) "


async def list_customer_tickets(
    conn: AsyncConnection, customer_id: int, *, limit: int, cursor: str | None
) -> CustomerTicketPage:
    """Newest first, keyset-paged on ``(opened_at DESC, ticket_id DESC)``. ``customer_id`` is the
    resolved customer. A bad ``cursor`` raises ``InvalidCursorError``."""
    params: dict[str, object] = {"customer_id": customer_id, "limit": limit + 1}
    keyset_p = keyset_e = ""
    if cursor is not None:
        params["after_at"], params["after_id"] = decode_ticket_cursor(cursor)
        keyset_p, keyset_e = _KEYSET_P, _KEYSET_E
    sql = (
        _TICKETS_HEAD
        + _PART_PLAIN.replace("{keyset_p}", keyset_p)
        + _PART_CHAIN.replace("{keyset_e}", keyset_e)
        + _TICKETS_TAIL
    )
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
