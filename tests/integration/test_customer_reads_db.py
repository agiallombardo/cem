"""The customer read endpoints (tickets, contracts, offboarding gaps, offboarding due) against a real
database: merges are followed, audit-mode tickets stay out, paging is stable, nothing is written."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.api.deps import get_engine
from cem.config import Settings
from cem.db.transaction import transaction
from cem.main import create_app
from cem.schemas.pagination import encode_job_cursor
from tests.conftest import API_KEYS, READ_KEY, auth

pytestmark = pytest.mark.integration


@dataclass(frozen=True)
class World:
    parent: int  # offboarding family root
    child: int  # active child of parent; holds the tickets
    duplicate: int  # merged into child
    due_family: int  # a family whose contract ended with the renewal lost
    ticket_numbers: list[str]  # newest first, as the endpoint must list them


async def _one(conn: Any, sql: str, **params: Any) -> Any:
    return (await conn.execute(text(sql), params)).scalar_one()


@pytest.fixture
async def world(engine: AsyncEngine) -> World:
    return await seed_world(engine)


async def seed_world(engine: AsyncEngine) -> World:
    """The rows the read endpoints are tested on (also used by ``test_api_role_db.py``, which runs them as the API role)."""
    tag = uuid.uuid4().hex[:8]
    async with transaction(engine, "test") as conn:
        tix = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
            "RETURNING source_system_id",
            c=f"it_tix_{tag}",
        )
        crm = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'crm') "
            "RETURNING source_system_id",
            c=f"it_crm_{tag}",
        )

        async def customer(name: str) -> int:
            return int(
                await _one(
                    conn,
                    "INSERT INTO core.customer (display_name) VALUES (:n) RETURNING customer_id",
                    n=f"{name} {tag}",
                )
            )

        async def identity(system: int, key: str, norm_status: str = "active") -> int:
            return int(
                await _one(
                    conn,
                    "INSERT INTO core.source_identity (source_system_id, source_key, source_name, "
                    "norm_status, source_url) VALUES (:s, :k, :k, :n, :u) RETURNING source_identity_id",
                    s=system,
                    k=f"{key}-{tag}",
                    n=norm_status,
                    u=f"https://source.example/{key}-{tag}",
                )
            )

        async def link(identity_id: int, customer_id: int) -> None:
            await conn.execute(
                text(
                    "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, "
                    "confidence, link_status, decided_by) VALUES (:i, :c, 'manual', 1, 'confirmed', 't')"
                ),
                {"i": identity_id, "c": customer_id},
            )

        parent = await customer("Parent")
        child = await customer("Child")
        duplicate = await customer("Duplicate")
        other = await customer("Other")
        due_family = await customer("Due family")
        await conn.execute(
            text("UPDATE core.customer SET source_parent_customer_id = :p WHERE customer_id = :c"),
            {"p": parent, "c": child},
        )

        # tickets: one identity on the child, one on the duplicate (merged into the child below)
        i_child, i_dup, i_other = (
            await identity(tix, "child"),
            await identity(tix, "dup"),
            await identity(tix, "other"),
        )
        await link(i_child, child)
        await link(i_dup, duplicate)
        await link(i_other, other)
        # (key, identity, opened_at, audit mode); T3 and T4 share an opened_at: the id breaks the tie
        rows = [
            ("T1", i_child, "2026-01-01 10:00+00", False),
            ("T2", i_dup, "2026-02-01 10:00+00", False),
            ("T3", i_child, "2026-03-01 10:00+00", False),
            ("T4", i_dup, "2026-03-01 10:00+00", False),
            ("T5", i_child, "2026-04-01 10:00+00", False),
            ("T-AUDIT", i_child, "2026-05-01 10:00+00", True),
            ("T-OTHER", i_other, "2026-06-01 10:00+00", False),
        ]
        ids: dict[str, int] = {}
        for key, ident, opened, audit in rows:
            ids[key] = int(
                await _one(
                    conn,
                    "INSERT INTO core.ticket (source_system_id, source_key, source_number, "
                    "source_identity_id, opened_at, norm_status, is_audit_mode, source_url) "
                    "VALUES (:s, :k, :k, :i, :o, 'in_progress', :a, 'https://source.example/t') "
                    "RETURNING ticket_id",
                    s=tix,
                    k=f"{key}-{tag}",
                    i=ident,
                    o=opened,
                    a=audit,
                )
            )
        await conn.execute(
            text("SELECT core.merge_customer(:d, :s, 'tester')"), {"d": duplicate, "s": child}
        )
        # newest first; the tie on 2026-03-01 is broken by ticket_id descending
        tied = sorted(("T3", "T4"), key=lambda k: ids[k], reverse=True)
        numbers = [f"{k}-{tag}" for k in ["T5", *tied, "T2", "T1"]]

        # contracts and offboarding gaps: the parent holds a live CRM identity and an open-ended deal
        i_crm = await identity(crm, "crm")
        await link(i_crm, parent)
        family = int(
            await _one(
                conn,
                "INSERT INTO core.product_family (code, name) VALUES (:c, :c) RETURNING product_family_id",
                c=f"it_fam_{tag}",
            )
        )
        offering = await _one(
            conn,
            "INSERT INTO core.offering (product_family_id, code, name) VALUES (:f, :c, :c) "
            "RETURNING offering_id",
            f=family,
            c=f"it_off_{tag}",
        )
        sku = await _one(
            conn,
            "INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:s, :c, false) "
            "RETURNING sku_id",
            s=crm,
            c=f"SKU-{tag}",
        )
        await conn.execute(
            text(
                "INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) "
                "VALUES (:s, :o, 'inherit', 't')"
            ),
            {"s": sku, "o": offering},
        )

        async def deal(
            ident: int,
            key: str,
            deal_type: str,
            stage: str,
            end_in_days: int | None,
            *,
            with_line: bool = True,
        ) -> int:
            deal_id = int(
                await _one(
                    conn,
                    "INSERT INTO core.deal (source_system_id, source_key, source_identity_id, "
                    "deal_type, norm_stage, source_url) VALUES (:s, :k, :i, :t, :n, 'https://source.example/d') "
                    "RETURNING deal_id",
                    s=crm,
                    k=f"{key}-{tag}",
                    i=ident,
                    t=deal_type,
                    n=stage,
                )
            )
            if with_line:
                await conn.execute(
                    text(
                        "INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, "
                        "quantity, start_date, end_date) VALUES (:d, :s, :k, :sku, 10, '2026-01-01', "
                        "core.utc_today() + CAST(:end_in_days AS integer))"
                    ),
                    {
                        "d": deal_id,
                        "s": crm,
                        "k": f"L-{key}-{tag}",
                        "sku": sku,
                        "end_in_days": end_in_days,
                    },
                )
            return deal_id

        await deal(i_crm, "OPEN-ENDED", "new", "won", None)

        # a family whose contract ended 30 days ago and whose renewal was lost: offboard_due
        i_due = await identity(crm, "due")
        await link(i_due, due_family)
        await deal(i_due, "ENDED", "new", "won", -30)
        await deal(i_due, "RENEWAL", "renewal", "lost", None, with_line=False)

        await conn.execute(
            text(
                "UPDATE core.customer SET lifecycle_status = 'offboarding' WHERE customer_id = :c"
            ),
            {"c": parent},
        )
    return World(parent, child, duplicate, due_family, numbers)


@pytest.fixture
async def client(engine: AsyncEngine) -> AsyncIterator[httpx.AsyncClient]:
    app: FastAPI = create_app(
        Settings(_env_file=None, api_keys=API_KEYS),  # type: ignore[call-arg]
        configure_logs=False,
    )
    app.dependency_overrides[get_engine] = lambda: engine
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test/api/v1", headers=auth(READ_KEY)
    ) as c:
        yield c


async def _ticket_pages(
    client: httpx.AsyncClient, customer: int, limit: int, max_pages: int = 20
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(max_pages):
        r = await client.get(
            f"/customers/{customer}/tickets",
            params={"limit": limit, **({"cursor": cursor} if cursor else {})},
        )
        assert r.status_code == 200, r.text
        body = r.json()
        assert len(body["items"]) <= limit
        items += body["items"]
        cursor = body["next_cursor"]
        if cursor is None:
            return items
    raise AssertionError("paging did not end")


async def test_tickets_are_paged_newest_first_through_a_merge(
    client: httpx.AsyncClient, world: World
) -> None:
    for customer in (world.child, world.duplicate):  # the merged customer resolves to the survivor
        items = await _ticket_pages(client, customer, limit=2)
        assert [i["number"] for i in items] == world.ticket_numbers
        assert len({i["ticket_id"] for i in items}) == len(items)  # no row twice across pages
    first = items[0]
    assert first["is_audit_mode"] is False and first["is_open"] is True
    assert first["source_url"] == "https://source.example/t"
    assert set(first) == {
        "ticket_id", "source_system", "number", "source_key", "norm_class", "norm_status",
        "source_status", "norm_severity", "source_severity", "origin", "opened_at", "is_open",
        "is_audit_mode", "time_worked_seconds", "source_url",
    }  # fmt: skip


async def test_tickets_refuse_a_bad_or_foreign_cursor_and_an_unknown_customer(
    client: httpx.AsyncClient, world: World
) -> None:
    url = f"/customers/{world.child}/tickets"
    assert (await client.get(url, params={"cursor": "not-a-cursor!"})).status_code == 422
    r = await client.get(url, params={"cursor": "e30"})  # {}
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_cursor"
    from datetime import UTC, datetime

    job_cursor = encode_job_cursor(datetime(2026, 1, 1, tzinfo=UTC), 1)  # another list's cursor
    assert (await client.get(url, params={"cursor": job_cursor})).status_code == 422
    r = await client.get("/customers/999999999/tickets")
    assert r.status_code == 404 and r.json()["error"]["code"] == "customer_not_found"
    assert (
        await client.get(f"/customers/{world.child}/tickets", params={"limit": 0})
    ).status_code == 422


async def test_contracts_belong_to_the_family_and_open_ended_has_no_end(
    client: httpx.AsyncClient, world: World
) -> None:
    r = await client.get(
        f"/customers/{world.child}/contracts"
    )  # a child sees its family's contracts
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["root_customer_id"] == world.parent
    [contract] = body["items"]
    assert contract["deal_ref"].startswith("OPEN-ENDED-")
    assert contract["term_end"] is None and contract["contract_status"] == "in_term"
    assert contract["source_url"] == "https://source.example/d"
    r = await client.get(f"/customers/{world.due_family}/contracts")
    assert [c["contract_status"] for c in r.json()["items"]] == ["offboard_due"]


async def test_offboarding_gaps_name_what_is_still_live(
    client: httpx.AsyncClient, world: World
) -> None:
    r = await client.get(f"/customers/{world.parent}/offboarding-gaps")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["lifecycle_status"] == "offboarding" and body["truncated"] is False
    kinds = {g["gap_kind"] for g in body["gaps"]}
    assert {"identity_live", "sold_line_in_term", "child_customer_active"} <= kinds
    live = next(g for g in body["gaps"] if g["gap_kind"] == "identity_live")
    assert live["source_url"].startswith("https://source.example/crm-")
    # an active customer has no gaps: an empty list, not an error
    r = await client.get(f"/customers/{world.child}/offboarding-gaps")
    assert r.status_code == 200 and r.json()["gaps"] == []
    assert (await client.get("/customers/999999999/offboarding-gaps")).status_code == 404


async def test_offboarding_due_lists_the_family_and_pages(
    client: httpx.AsyncClient, world: World
) -> None:
    seen: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(50):
        r = await client.get(
            "/offboarding/due", params={"limit": 1, **({"cursor": cursor} if cursor else {})}
        )
        assert r.status_code == 200, r.text
        seen += r.json()["items"]
        cursor = r.json()["next_cursor"]
        if cursor is None:
            break
    ids = [row["customer_id"] for row in seen]
    assert world.due_family in ids and ids == sorted(set(ids))
    row = seen[ids.index(world.due_family)]
    assert row["lifecycle_status"] == "active" and row["contract_count"] == 1
    assert (await client.get("/offboarding/due", params={"cursor": "bad!"})).status_code == 422


async def test_the_reads_need_a_key(client: httpx.AsyncClient, world: World) -> None:
    for path in (
        f"/customers/{world.child}/tickets",
        f"/customers/{world.child}/contracts",
        f"/customers/{world.child}/offboarding-gaps",
        "/offboarding/due",
    ):
        r = await client.get(path, headers={"Authorization": "Bearer wrong-key-000000000000"})
        assert r.status_code == 401, path


_OLD_ORDER = (
    "SELECT t.ticket_id FROM core.v_ticket_effective t WHERE t.source_identity_id IN "
    "(SELECT lc.source_identity_id FROM core.v_identity_last_customer lc WHERE lc.customer_id = :c) "
    "ORDER BY t.effective_opened_at DESC, t.ticket_id DESC"
)


async def test_tickets_of_a_customer_with_many_identities_page_like_one_sorted_query(
    engine: AsyncEngine, client: httpx.AsyncClient
) -> None:
    """Several identities, many tickets, repeated open times (the id breaks ties), one migration chain
    whose hops sit on different identities: the pages concatenate to the single-query order."""
    tag = uuid.uuid4().hex[:8]
    async with transaction(engine, "test") as conn:
        system = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
            "RETURNING source_system_id",
            c=f"it_pg_{tag}",
        )
        customer = await _one(
            conn,
            "INSERT INTO core.customer (display_name) VALUES (:n) RETURNING customer_id",
            n=f"Paged {tag}",
        )
        idents = []
        for n in range(3):
            ident = await _one(
                conn,
                "INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) "
                "VALUES (:s, :k, :k, 'active') RETURNING source_identity_id",
                s=system,
                k=f"pg{n}-{tag}",
            )
            await conn.execute(
                text(
                    "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, "
                    "confidence, link_status, decided_by) VALUES (:i, :c, 'manual', 1, 'confirmed', 't')"
                ),
                {"i": ident, "c": customer},
            )
            idents.append(ident)
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status) "
                "SELECT :s, 'P' || g || '-' || :tag, (ARRAY[:a, :b, :c])[1 + g % 3], "
                "timestamptz '2026-01-01 00:00+00' + (g / 4) * interval '1 hour', 'in_progress' "
                "FROM generate_series(0, 59) g"
            ),
            {"s": system, "tag": tag, "a": idents[0], "b": idents[1], "c": idents[2]},
        )
        # a migration chain: the legacy hop on identity 0, the counted hop on identity 1; opened_at is the
        # chain's start, so it sorts away from the counted row's own opened_at
        legacy = await _one(
            conn,
            "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status) "
            "VALUES (:s, :k, :i, '2025-12-01 00:00+00', 'closed') RETURNING ticket_id",
            s=system,
            k=f"L-{tag}",
            i=idents[0],
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status, "
                "migrated_from_ticket_id, chain_depth) VALUES (:s, :k, :i, '2026-01-01 00:30+00', 'in_progress', :l, 1)"
            ),
            {"s": system, "k": f"H-{tag}", "i": idents[1], "l": legacy},
        )
        # a second chain whose effective time (the legacy hop's 07:30) falls in the middle of the plain tickets,
        # the head itself sitting later (13:00) on another identity: it must surface mid-paging
        legacy2 = await _one(
            conn,
            "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status) "
            "VALUES (:s, :k, :i, '2026-01-01 07:30+00', 'closed') RETURNING ticket_id",
            s=system,
            k=f"L2-{tag}",
            i=idents[0],
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status, "
                "migrated_from_ticket_id, chain_depth) VALUES (:s, :k, :i, '2026-01-01 13:00+00', 'in_progress', :l, 1)"
            ),
            {"s": system, "k": f"H2-{tag}", "i": idents[2], "l": legacy2},
        )
        expected = [r[0] for r in (await conn.execute(text(_OLD_ORDER), {"c": customer})).all()]
    assert len(expected) == 62  # 60 plain tickets + the two chains' counted hops

    for limit in (4, 7, 200):
        items = await _ticket_pages(client, customer, limit=limit)
        assert [i["ticket_id"] for i in items] == expected


# ---- a migrated customer: the legacy identity's tickets are all superseded -------------------------

_MIGRATED = 2500  # legacy tickets, each with a successor hop on the other identity (chain_depth 1)


@dataclass(frozen=True)
class Migrated:
    customer: int
    legacy_identity: int
    successor_identity: int
    other_customers: int


async def _build_migrated(engine: AsyncEngine) -> Migrated:
    """One customer with a legacy identity and a successor identity after a cut-over: every legacy ticket has
    a live successor hop (hidden), 100 more legacy tickets are deleted or audit-mode (hidden), 50 are plain
    and visible; the hub also holds other customers' chained tickets (the index must not read them)."""
    tag = uuid.uuid4().hex[:8]
    async with transaction(engine, "test") as conn:
        legacy_sys = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
            "RETURNING source_system_id",
            c=f"it_old_{tag}",
        )
        succ_sys = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
            "RETURNING source_system_id",
            c=f"it_new_{tag}",
        )
        customer = await _one(
            conn,
            "INSERT INTO core.customer (display_name) VALUES (:n) RETURNING customer_id",
            n=f"Migrated {tag}",
        )

        async def identity(system: int, key: str, cust: int) -> int:
            ident = await _one(
                conn,
                "INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) "
                "VALUES (:s, :k, :k, 'active') RETURNING source_identity_id",
                s=system,
                k=f"{key}-{tag}",
            )
            await conn.execute(
                text(
                    "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, "
                    "confidence, link_status, decided_by) VALUES (:i, :c, 'manual', 1, 'confirmed', 't')"
                ),
                {"i": ident, "c": cust},
            )
            return ident

        legacy_identity = await identity(legacy_sys, "old", customer)
        successor_identity = await identity(succ_sys, "new", customer)
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status) SELECT :s, 'L' || g || '-' || :tag, :i, "
                "timestamptz '2024-01-01 00:00+00' + g * interval '3 hours', 'closed' "
                "FROM generate_series(1, :n) g"
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_identity, "n": _MIGRATED},
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status, migrated_from_ticket_id) "
                "SELECT :s, 'S' || l.source_key, :i, l.opened_at + interval '1 hour', 'in_progress', l.ticket_id "
                "FROM core.ticket l WHERE l.source_identity_id = :li"
            ),
            {"s": succ_sys, "i": successor_identity, "li": legacy_identity},
        )
        await conn.execute(  # hidden: deleted in the source, or audit mode
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status, source_deleted_at, is_audit_mode) SELECT :s, 'H' || g || '-' || :tag, :i, "
                "timestamptz '2024-06-01 00:00+00' + g * interval '1 hour', 'closed', "
                "CASE WHEN g % 2 = 0 THEN now() END, g % 2 = 1 FROM generate_series(1, 100) g"
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_identity},
        )
        await conn.execute(  # plain and visible
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status) SELECT :s, 'V' || g || '-' || :tag, :i, "
                "timestamptz '2023-01-01 00:00+00' + g * interval '7 hours', 'closed' "
                "FROM generate_series(1, 50) g"
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_identity},
        )
        others = 0
        for n in range(3):  # other customers' chains, in the hub next to ours
            other = await _one(
                conn,
                "INSERT INTO core.customer (display_name) VALUES (:n) RETURNING customer_id",
                n=f"Other {n} {tag}",
            )
            o_old = await identity(legacy_sys, f"o{n}old", other)
            o_new = await identity(succ_sys, f"o{n}new", other)
            await conn.execute(
                text(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                    "norm_status) SELECT :s, 'OL' || :n || '-' || g || '-' || :tag, :i, "
                    "timestamptz '2025-01-01 00:00+00' + g * interval '1 hour', 'closed' "
                    "FROM generate_series(1, 400) g"
                ),
                {"s": legacy_sys, "tag": tag, "i": o_old, "n": n},
            )
            await conn.execute(
                text(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                    "norm_status, migrated_from_ticket_id) SELECT :s, 'OS' || l.source_key, :i, "
                    "l.opened_at + interval '1 hour', 'closed', l.ticket_id FROM core.ticket l "
                    "WHERE l.source_identity_id = :li"
                ),
                {"s": succ_sys, "i": o_new, "li": o_old},
            )
            others += 1
    async with transaction(engine, "test") as conn:
        await conn.execute(text("ANALYZE core.ticket"))
    return Migrated(customer, legacy_identity, successor_identity, others)


@pytest.fixture
async def migrated(engine: AsyncEngine) -> Migrated:
    return await _build_migrated(engine)


async def test_a_migrated_customers_tickets_page_like_one_sorted_query(
    engine: AsyncEngine, client: httpx.AsyncClient, migrated: Migrated
) -> None:
    async with transaction(engine, "test") as conn:
        expected = [
            r[0] for r in (await conn.execute(text(_OLD_ORDER), {"c": migrated.customer})).all()
        ]
    assert (
        len(expected) == _MIGRATED + 50
    )  # the successor hops count, the superseded and hidden ones do not
    for limit in (200, 150):
        items = await _ticket_pages(client, migrated.customer, limit=limit)
        assert [i["ticket_id"] for i in items] == expected


def _plan_text(rows: list[Any]) -> str:
    return "\n".join(r[0] for r in rows)


async def _explain(engine: AsyncEngine, migrated: Migrated, *, limit: int, cursor: bool) -> str:
    from cem.repositories.customers import tickets_sql

    params: dict[str, object] = {"customer_id": migrated.customer, "limit": limit + 1}
    if cursor:
        async with transaction(engine, "test") as conn:  # the keyset of a page in the middle
            row = (
                await conn.execute(
                    text(
                        "SELECT effective_opened_at, ticket_id FROM core.v_ticket_effective "
                        "WHERE source_identity_id = :i ORDER BY effective_opened_at DESC, ticket_id DESC "
                        "OFFSET 1500 LIMIT 1"
                    ),
                    {"i": migrated.successor_identity},
                )
            ).one()
        params["after_at"], params["after_id"] = row[0], row[1]
    async with transaction(engine, "test") as conn:
        plan = (
            await conn.execute(
                text("EXPLAIN (ANALYZE, BUFFERS) " + tickets_sql(keyset=cursor)), params
            )
        ).all()
    return _plan_text(plan)


async def test_plans_of_a_migrated_customer_page_read_about_a_page_of_the_view_not_the_history(
    engine: AsyncEngine, migrated: Migrated
) -> None:
    """The plan of page 1 and of a deep page: both parts walk their index, and the view (the per-ticket probe
    by primary key) runs about limit + 1 times per part and identity, not once per ticket of the history."""
    import re

    limit = 50
    for cursor in (False, True):
        plan = await _explain(engine, migrated, limit=limit, cursor=cursor)
        assert "using ticket_identity_opened_idx" in plan  # the plain part
        assert (
            "using ticket_chain_identity_idx" in plan
        )  # the chain part: one identity's chained tickets
        assert "Seq Scan on ticket" not in plan
        # view probes: the view's own alias of core.ticket (t, t_1, ...) read by primary key, once per candidate
        probes = [
            float(m.group(1))
            for m in re.finditer(
                r"Index Scan using ticket_pkey on ticket t(?:_\d+)? .*?loops=(\d+)", plan
            )
        ]
        assert probes and max(probes) <= 2 * (limit + 1), (cursor, probes)
        print("\n==== plan", "deep page" if cursor else "first page")  # kept for the review
        print(
            "\n".join(
                line.strip()
                for line in plan.splitlines()
                if "Execution Time" in line
                or "using ticket_identity_opened_idx" in line
                or "using ticket_chain_identity_idx" in line
            )
        )


# ---- chained tickets of one identity: the chain part is bounded by W (R5-3) --------------------------------


async def _make_customer(conn: Any, tag: str) -> tuple[int, int, int, int, int]:
    """(customer, legacy system, successor system, legacy identity, successor identity)."""
    legacy_sys = await _one(
        conn,
        "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
        "RETURNING source_system_id",
        c=f"it_cl_{tag}",
    )
    succ_sys = await _one(
        conn,
        "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
        "RETURNING source_system_id",
        c=f"it_cs_{tag}",
    )
    customer = await _one(
        conn,
        "INSERT INTO core.customer (display_name) VALUES (:n) RETURNING customer_id",
        n=f"Chained {tag}",
    )
    idents = []
    for system, key in ((legacy_sys, "cl"), (succ_sys, "cs")):
        ident = await _one(
            conn,
            "INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) "
            "VALUES (:s, :k, :k, 'active') RETURNING source_identity_id",
            s=system,
            k=f"{key}-{tag}",
        )
        await conn.execute(
            text(
                "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, "
                "confidence, link_status, decided_by) VALUES (:i, :c, 'manual', 1, 'confirmed', 't')"
            ),
            {"i": ident, "c": customer},
        )
        idents.append(ident)
    return customer, legacy_sys, succ_sys, idents[0], idents[1]


async def test_chained_tickets_page_like_one_sorted_query_with_late_hops_and_cutover_drops(
    engine: AsyncEngine, client: httpx.AsyncClient
) -> None:
    """The chain part keeps only rows with opened_at >= W. Hops opened late whose chain started long before
    (eot far below opened_at) must still surface at their eot, and the newest chained rows, which a cut-over
    window hides in the view, must not fix W too high. The pages concatenate to the single-query order."""
    tag = uuid.uuid4().hex[:8]
    async with transaction(engine, "test") as conn:
        customer, legacy_sys, succ_sys, legacy_i, succ_i = await _make_customer(conn, tag)
        ins = (
            "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
            "norm_status{extra_cols}) SELECT {sel} FROM {src}"
        )
        # 120 roots on the legacy identity, each with one hop on the successor an hour later
        await conn.execute(
            text(
                ins.format(
                    extra_cols="",
                    sel=(
                        ":s, 'R' || g || '-' || :tag, :i, timestamptz '2025-01-01 00:00+00' "
                        "+ g * interval '1 hour', 'closed'"
                    ),
                    src="generate_series(1, 120) g",
                )
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_i},
        )
        # 10 old roots; their hops open much later: effective time = the root's, far below opened_at
        await conn.execute(
            text(
                ins.format(
                    extra_cols="",
                    sel=(
                        ":s, 'O' || g || '-' || :tag, :i, timestamptz '2024-01-01 00:00+00' "
                        "+ g * interval '1 day', 'closed'"
                    ),
                    src="generate_series(1, 10) g",
                )
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_i},
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status, migrated_from_ticket_id) SELECT :s, 'H' || l.source_key, :i, "
                "CASE WHEN l.source_key LIKE 'O%' THEN timestamptz '2025-03-01 00:00+00' "
                "+ (split_part(substring(l.source_key FROM 2), '-', 1)::int) * interval '1 hour' "
                "ELSE l.opened_at + interval '1 hour' END, 'in_progress', l.ticket_id "
                "FROM core.ticket l WHERE l.source_identity_id = :li AND l.source_key LIKE '%-' || :tag"
            ),
            {"s": succ_sys, "i": succ_i, "li": legacy_i, "tag": tag},
        )
        # 15 more hops on the successor, the newest chained rows of the identity: a second cut-over (successor ->
        # a third system, 2025-04-01) hides the successor's tickets from that day, so the view drops them while
        # the cheap tests keep them
        await conn.execute(
            text(
                ins.format(
                    extra_cols="",
                    sel=(
                        ":s, 'D' || g || '-' || :tag, :i, timestamptz '2025-05-01 00:00+00' "
                        "+ g * interval '1 hour', 'closed'"
                    ),
                    src="generate_series(1, 15) g",
                )
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_i},
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status, migrated_from_ticket_id) SELECT :s, 'X' || l.source_key, :i, "
                "l.opened_at + interval '30 days', 'in_progress', l.ticket_id "
                "FROM core.ticket l WHERE l.source_identity_id = :li AND l.source_key LIKE 'D%-' || :tag"
            ),
            {"s": succ_sys, "i": succ_i, "li": legacy_i, "tag": tag},
        )
        third = await _one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
            "RETURNING source_system_id",
            c=f"it_c3_{tag}",
        )
        await conn.execute(
            text(
                "INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, "
                "entity, cutover_at, decided_by) VALUES (:l, :s, 'ticket', :at, 't')"
            ),
            {"l": legacy_sys, "s": succ_sys, "at": "2025-01-03 00:00+00"},
        )
        await conn.execute(
            text(
                "INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, "
                "entity, cutover_at, decided_by) VALUES (:l, :s, 'ticket', :at, 't')"
            ),
            {"l": succ_sys, "s": third, "at": "2025-04-01 00:00+00"},
        )
        expected = [r[0] for r in (await conn.execute(text(_OLD_ORDER), {"c": customer})).all()]
    assert 100 <= len(expected) <= 130, len(expected)  # the cut-over hides part of them

    for limit in (6, 7, 50, 200):
        items = await _ticket_pages(client, customer, limit=limit, max_pages=40)
        assert [i["ticket_id"] for i in items] == expected, limit


_LARGE = 20_000  # chained tickets of one identity


async def _build_large_chained(engine: AsyncEngine) -> tuple[int, int, int]:
    """(customer, legacy identity, successor identity): the legacy identity has _LARGE roots, every one with a
    live hop on the successor identity (so all _LARGE successor tickets are chained and all legacy ones are
    superseded)."""
    tag = uuid.uuid4().hex[:8]
    async with transaction(engine, "test") as conn:
        customer, legacy_sys, succ_sys, legacy_i, succ_i = await _make_customer(conn, tag)
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status) SELECT :s, 'LR' || g || '-' || :tag, :i, "
                "timestamptz '2023-01-01 00:00+00' + g * interval '20 minutes', 'closed' "
                "FROM generate_series(1, :n) g"
            ),
            {"s": legacy_sys, "tag": tag, "i": legacy_i, "n": _LARGE},
        )
        await conn.execute(
            text(
                "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                "norm_status, migrated_from_ticket_id) SELECT :s, 'LH' || l.source_key, :i, "
                "l.opened_at + interval '5 minutes', 'in_progress', l.ticket_id "
                "FROM core.ticket l WHERE l.source_identity_id = :li"
            ),
            {"s": succ_sys, "i": succ_i, "li": legacy_i},
        )
    async with transaction(engine, "test") as conn:
        await conn.execute(text("ANALYZE core.ticket"))
    return customer, legacy_i, succ_i


async def test_a_page_of_an_identity_with_20k_chained_tickets_reads_about_a_page_of_the_chain_part(
    engine: AsyncEngine,
) -> None:
    """Page 1 and a deep page (offset 10,000) of one identity with 20,000 chained tickets and a fully
    superseded legacy identity of 20,000: the pages equal the single-query order, and the chain part reads
    about limit + 1 rows of ticket_chain_identity_idx on page 1 (a deep page also computes the effective time of
    the rows above the cursor, see customers.py)."""
    import re
    import time

    from cem.repositories.customers import tickets_sql

    customer, _legacy_i, succ_i = await _build_large_chained(engine)
    limit = 50
    async with transaction(engine, "test") as conn:
        expected = [r[0] for r in (await conn.execute(text(_OLD_ORDER), {"c": customer})).all()]
        assert len(expected) == _LARGE
        deep = (
            await conn.execute(
                text(
                    "SELECT effective_opened_at, ticket_id FROM core.v_ticket_effective "
                    "WHERE source_identity_id = :i ORDER BY effective_opened_at DESC, ticket_id DESC "
                    "OFFSET 9999 LIMIT 1"
                ),
                {"i": succ_i},
            )
        ).one()
    for cursor, params, offset in (
        (False, {}, 0),
        (True, {"after_at": deep[0], "after_id": deep[1]}, 10_000),
    ):
        sql = tickets_sql(keyset=cursor)
        args: dict[str, object] = {"customer_id": customer, "limit": limit + 1, **params}
        timings = []
        async with transaction(engine, "test") as conn:
            for _ in range(5):
                started = time.perf_counter()
                rows = (await conn.execute(text(sql), args)).all()
                timings.append((time.perf_counter() - started) * 1000)
            plan = "\n".join(
                r[0]
                for r in (await conn.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + sql), args)).all()
            )
        assert [r[0] for r in rows][:limit] == expected[offset : offset + limit]

        def scans(index: str, plan: str = plan) -> list[tuple[float, int]]:
            pattern = rf"using {index} on ticket \w+ .*?actual time=[\d.]+\.\.[\d.]+ rows=([\d.]+) loops=(\d+)"
            return [(float(m.group(1)), int(m.group(2))) for m in re.finditer(pattern, plan)]

        chain = scans("ticket_chain_identity_idx")  # the bound (g) and the bounded set (h)
        plain = scans("ticket_identity_opened_idx")
        label = "deep page (offset 10000)" if cursor else "page 1"
        print(f"\n==== {label}: query ms over 5 runs {sorted(round(t) for t in timings)}")
        print("chain part index scans (rows per loop, loops):", chain, "| plain part:", plain)
        print("EXPLAIN ANALYZE:", re.findall(r"(?:Planning|Execution) Time: [\d.]+ ms", plan))
        print(plan)
        assert "Seq Scan on ticket" not in plan
        if not cursor:
            assert sum(r * n for r, n in chain) <= 6 * (limit + 1) * 2  # about a page, not 20,000
