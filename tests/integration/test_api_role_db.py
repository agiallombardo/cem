"""The API runs as a least-privilege role (``CEM_API_DATABASE_URL``), not as the schema owner.

A throwaway database is migrated, a LOGIN role is created and granted with the real command
(``cem db api-role grant``, run twice: it must be repeatable). Every route of the API then runs
connected as that role, and the role is shown unable to do what only the owner may."""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from alembic import command
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion import registry
from cem.main import create_app
from tests.conftest import APP_KEY, auth
from tests.integration.conftest import (
    REPO_ROOT,
    Feed,
    ScriptedLoader,
    alembic_config,
    register_feed,
    throwaway_database,
)

pytestmark = pytest.mark.integration

API = "/api/v1"
JOBS = f"{API}/ingest/jobs"
H = auth(actor="jane")
INSUFFICIENT_PRIVILEGE = "42501"


@dataclass(frozen=True, slots=True)
class RoleEnv:
    owner_url: str
    api_url: str
    role: str


def _cli(owner_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "CEM_ENVIRONMENT": "dev", "CEM_DATABASE_URL": owner_url}
    env.pop("CEM_API_DATABASE_URL", None)
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "cem", *args],
        env=env,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


@pytest.fixture(scope="module")
def role_env() -> Iterator[RoleEnv]:
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    role = f"cem_it_api_{uuid.uuid4().hex[:10]}"
    password = uuid.uuid4().hex  # test value, made here; hex only, so it can sit in the statement
    admin = create_engine(
        admin_url, isolation_level="AUTOCOMMIT", connect_args={"prepare_threshold": None}
    )
    try:
        with throwaway_database() as owner_url:
            command.upgrade(alembic_config(owner_url), "head")
            try:
                with admin.connect() as conn:
                    conn.execute(text(f"CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'"))
            except DBAPIError as exc:
                pytest.skip(f"the test server user cannot create roles: {type(exc).__name__}")
            for _ in range(2):  # the second run changes nothing and must not fail
                done = _cli(owner_url, "db", "api-role", "grant", role)
                assert done.returncode == 0, done.stderr
            api_url = (
                make_url(owner_url)
                .set(username=role, password=password)
                .render_as_string(hide_password=False)
            )
            yield RoleEnv(owner_url, api_url, role)
    finally:
        with admin.connect() as conn:
            conn.execute(text(f'DROP ROLE IF EXISTS "{role}"'))
        admin.dispose()


@pytest.fixture
async def owner(role_env: RoleEnv) -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(role_env.owner_url, connect_args={"prepare_threshold": None})
    yield eng
    await eng.dispose()


@pytest.fixture
async def as_role(role_env: RoleEnv) -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(role_env.api_url, connect_args={"prepare_threshold": None})
    yield eng
    await eng.dispose()


@pytest.fixture(autouse=True)
def _clean_registry() -> Iterator[None]:
    before = dict(registry._REGISTRY)
    yield
    registry._REGISTRY.clear()
    registry._REGISTRY.update(before)


@pytest.fixture
async def client(role_env: RoleEnv) -> AsyncIterator[httpx.AsyncClient]:
    """The real app, its real lifespan: the engine it builds connects as the API role."""
    app = create_app(
        Settings(  # type: ignore[call-arg]
            _env_file=None,
            database_url=role_env.owner_url,
            api_database_url=role_env.api_url,
            api_keys=f"dashboards:operate:{APP_KEY}",
        ),
        configure_logs=False,
    )
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://test") as c,
    ):
        yield c


def _body(feed: Feed, **extra: object) -> dict[str, object]:
    cls = type("L", (ScriptedLoader,), {"source_system": feed.code, "entity": feed.entity})
    registry._REGISTRY[(feed.code, feed.entity)] = cls
    return {"kind": "manual", "source_system": feed.code, "entity": feed.entity, **extra}


async def _seed_customer(owner: AsyncEngine, feed: Feed, key: str) -> None:
    async with transaction(owner, "test") as conn:
        cid = (
            await conn.execute(
                text(
                    "INSERT INTO core.customer (display_name) VALUES ('Role Test Co') RETURNING customer_id"
                )
            )
        ).scalar_one()
        sid = (
            await conn.execute(
                text(
                    "INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, "
                    "source_name, source_status, norm_status) "
                    "VALUES (:s, 'account', :k, 'Role Test Co', 'Active', 'active') "
                    "RETURNING source_identity_id"
                ),
                {"s": feed.source_system_id, "k": key},
            )
        ).scalar_one()
        await conn.execute(
            text(
                "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, "
                "confidence, link_status, decided_by) VALUES (:i, :c, 'manual', 1, 'confirmed', 't')"
            ),
            {"i": sid, "c": cid},
        )


async def test_the_api_engine_connects_as_the_role(
    client: httpx.AsyncClient, role_env: RoleEnv
) -> None:
    # /ready runs SELECT 1 on the app's engine; the role in the audit trail proves which engine.
    assert (await client.get(f"{API}/health/ready")).status_code == 200
    app: Any = client._transport.app  # type: ignore[attr-defined]
    async with app.state.engine.connect() as conn:
        who = (await conn.execute(text("SELECT current_user, session_user"))).one()
    assert tuple(who) == (role_env.role, role_env.role)


async def test_every_route_works_as_the_api_role(
    client: httpx.AsyncClient, owner: AsyncEngine, role_env: RoleEnv
) -> None:
    feed = await register_feed(owner)
    other = await register_feed(owner)
    await _seed_customer(owner, feed, f"K-{uuid.uuid4().hex[:8]}")

    # health
    assert (await client.get(f"{API}/health/live")).status_code == 200
    assert (await client.get(f"{API}/health/ready")).status_code == 200

    # customers: a hit (the lookup joins every table it is granted) and a miss
    async with transaction(owner, "test") as conn:
        key = (
            await conn.execute(
                text("SELECT source_key FROM core.source_identity WHERE source_system_id = :s"),
                {"s": feed.source_system_id},
            )
        ).scalar_one()
    r = await client.get(f"{API}/customers/lookup", params={"key": key}, headers=auth())
    assert r.status_code == 200 and r.json()[0]["customer_name"] == "Role Test Co", r.text
    r = await client.get(f"{API}/customers/lookup", params={"key": "nope"}, headers=auth())
    assert r.status_code == 200 and r.json() == []

    # feeds: reads, then the switch (writes landing.feed, fires the audit trigger into core.audit_log)
    assert (await client.get(f"{API}/feeds/health", headers=auth())).status_code == 200
    assert (await client.get(f"{API}/feeds/late", headers=auth())).status_code == 200
    base = f"{API}/feeds/{feed.code}/{feed.entity}"
    r = await client.post(f"{base}/pause", headers=H)
    assert r.status_code == 200 and r.json()["is_enabled"] is False, r.text
    r = await client.post(f"{base}/resume", headers=H)
    assert r.status_code == 200 and r.json()["is_enabled"] is True, r.text
    until = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    r = await client.post(f"{base}/pause", headers=H, json={"until": until})
    assert r.status_code == 200 and r.json()["paused_until"] is not None, r.text
    assert (await client.post(f"{base}/resume", headers=H)).status_code == 200
    async with transaction(owner, "test") as conn:
        audited = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM core.audit_log "
                    "WHERE table_name = 'landing.feed' AND db_user = :r"
                ),
                {"r": role_env.role},
            )
        ).scalar_one()
    assert audited >= 1  # the trigger ran as the role and its insert was allowed

    # ingest: start (201), coalesce (200), merge into the queued job (needs UPDATE + control INSERT)
    r = await client.post(JOBS, json=_body(feed), headers=H)
    assert r.status_code == 201, r.text
    job_id = r.json()["job"]["job_id"]
    r = await client.post(JOBS, json=_body(feed), headers=H)
    assert r.status_code == 200 and r.json()["coalesced"] is True, r.text
    r = await client.post(JOBS, json=_body(feed, start_watermark="w1"), headers=H)
    assert r.status_code == 200 and r.json()["merged_fields"], r.text

    # reads
    assert (await client.get(JOBS, headers=auth())).status_code == 200
    r = await client.get(
        JOBS, params={"source_system": feed.code, "kind": "manual"}, headers=auth()
    )
    assert r.status_code == 200 and r.json()["items"][0]["job_id"] == job_id
    r = await client.get(f"{JOBS}/{job_id}", headers=auth())
    assert r.status_code == 200 and r.json()["status"] == "queued"
    r = await client.get(f"{JOBS}/{job_id}/controls", headers=H)
    assert r.status_code == 200 and [c["action"] for c in r.json()["items"]] == ["merge"]
    assert (await client.get(f"{API}/ingest/status", headers=auth())).status_code == 200

    # control on a queued job
    r = await client.post(f"{JOBS}/{job_id}/pause", headers=H)
    assert r.status_code == 200 and r.json()["status"] == "paused", r.text
    r = await client.post(f"{JOBS}/{job_id}/resume", headers=H)
    assert r.status_code == 200 and r.json()["status"] == "queued", r.text

    # control on a RUNNING job (the owner plays the worker): a request, then a cancel replacing it
    async with transaction(owner, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'running', lease_owner = 'w', "
                "lease_until = now() + interval '1 hour' WHERE job_id = :j"
            ),
            {"j": job_id},
        )
    r = await client.post(f"{JOBS}/{job_id}/pause", headers=H)
    assert r.status_code == 200, r.text
    r = await client.post(f"{JOBS}/{job_id}/cancel", headers=H)
    assert r.status_code == 200, r.text
    async with transaction(owner, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'cancelled', finished_at = now(), "
                "lease_owner = NULL, lease_until = NULL, control_request = NULL, "
                "control_requested_by = NULL WHERE job_id = :j"
            ),
            {"j": job_id},
        )

    # a backfill and a shadow job
    win = {
        "window_from": "2026-01-01T00:00:00Z",
        "window_to": "2026-01-08T00:00:00Z",
    }
    r = await client.post(JOBS, json=_body(feed, kind="backfill", **win), headers=H)
    assert r.status_code == 201, r.text
    r = await client.post(JOBS, json=_body(feed, kind="shadow"), headers=H)
    assert r.status_code == 201, r.text

    # parity between two feeds: inserts landing.parity_run; GET the run and its diffs
    _body(other)  # registers its loader
    parity = {
        "kind": "parity",
        "source_system": feed.code,
        "entity": feed.entity,
        "parity": {
            "left": {"source_system": feed.code, "entity": feed.entity},
            "right": {"source_system": other.code, "entity": other.entity},
        },
    }
    r = await client.post(JOBS, json=parity, headers=H)
    assert r.status_code == 201, r.text
    pjob = r.json()["job"]["job_id"]
    r = await client.get(f"{JOBS}/{pjob}/parity", headers=auth())
    assert r.status_code == 200, r.text
    parity_id = r.json()["parity_id"]
    assert (await client.get(f"{API}/ingest/parity/{parity_id}", headers=auth())).status_code == 200
    r = await client.get(f"{API}/ingest/parity/{parity_id}/diffs", headers=auth())
    assert r.status_code == 200, r.text
    # cancelling the parity job fires parity_close_with_job, which updates the run as the role
    r = await client.post(f"{JOBS}/{pjob}/cancel", headers=H)
    assert r.status_code == 200 and r.json()["status"] == "cancelled", r.text
    r = await client.get(f"{API}/ingest/parity/{parity_id}", headers=auth())
    assert r.json()["status"] == "failed"


async def test_the_customer_read_routes_work_as_the_api_role(
    client: httpx.AsyncClient, owner: AsyncEngine
) -> None:
    """The tickets, contracts, offboarding gaps and offboarding due reads (a chained and a merged ticket, an open-ended
    contract, a family due for offboarding) run with the rights of the role and nothing else."""
    from tests.integration.test_customer_reads_db import seed_world

    world = await seed_world(owner)
    async with transaction(
        owner, "test"
    ) as conn:  # a chained pair (a migrated ticket): the chain probes run as the role
        first = (
            await conn.execute(
                text(
                    "SELECT ticket_id, source_system_id, source_identity_id FROM core.ticket "
                    "WHERE source_key LIKE 'T1-%'"
                )
            )
        ).one()
        for key, opened, prev in (("CH-2", "2026-07-01", first[0]), ("CH-3", "2026-08-01", None)):
            prev = (
                prev
                or (
                    await conn.execute(
                        text("SELECT ticket_id FROM core.ticket WHERE source_key = 'CH-2'")
                    )
                ).scalar_one()
            )
            await conn.execute(
                text(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                    "norm_status, migrated_from_ticket_id) VALUES (:s, :k, :i, :o, 'in_progress', :p)"
                ),
                {"s": first[1], "k": key, "i": first[2], "o": opened, "p": prev},
            )
    r = await client.get(f"{API}/customers/{world.child}/tickets", headers=auth())
    assert r.status_code == 200, r.text
    keys = {t["source_key"] for t in r.json()["items"]}
    assert "CH-3" in keys and "CH-2" not in keys  # only the last hop of a chain is shown
    r = await client.get(
        f"{API}/customers/{world.child}/tickets", params={"limit": 2}, headers=auth()
    )
    assert r.status_code == 200 and r.json()["next_cursor"], r.text
    r = await client.get(
        f"{API}/customers/{world.child}/tickets",
        params={"limit": 2, "cursor": r.json()["next_cursor"]},
        headers=auth(),
    )
    assert r.status_code == 200, r.text
    r = await client.get(f"{API}/customers/{world.child}/contracts", headers=auth())
    assert r.status_code == 200 and len(r.json()["items"]) == 1, r.text
    r = await client.get(f"{API}/customers/{world.parent}/offboarding-gaps", headers=auth())
    assert r.status_code == 200 and r.json()["gaps"], r.text
    r = await client.get(f"{API}/offboarding/due", headers=auth())
    assert r.status_code == 200, r.text
    assert world.due_family in [row["customer_id"] for row in r.json()["items"]]


# ---- what the role cannot do ----------------------------------------------------------------------


DENIED = [
    pytest.param("CREATE TABLE landing.api_role_probe (x int)", id="ddl-in-landing"),
    pytest.param("CREATE TABLE public.api_role_probe (x int)", id="ddl-in-public"),
    pytest.param("CREATE SCHEMA api_role_probe", id="create-schema"),
    pytest.param("ALTER TABLE landing.feed ADD COLUMN api_role_probe int", id="alter-table"),
    pytest.param("DROP TABLE landing.ingest_job_control", id="drop-table"),
    pytest.param("TRUNCATE landing.ingest_job", id="truncate"),
    pytest.param("CREATE INDEX api_role_probe ON landing.feed (entity)", id="create-index"),
    pytest.param("SELECT * FROM fin.cost_entry", id="read-fin"),
    pytest.param("SELECT * FROM fin.fx_rate", id="read-fin-fx"),
    pytest.param("SELECT * FROM summary.rebuild_queue", id="read-rebuild-queue"),
    pytest.param("SELECT * FROM landing.source_record", id="read-records"),
    pytest.param("SELECT * FROM landing.source_record_current", id="read-current-records"),
    pytest.param("SELECT * FROM landing.shadow_record", id="read-shadow"),
    pytest.param("SELECT * FROM landing.rejected_row", id="read-rejects"),
    pytest.param("SELECT * FROM core.audit_log", id="read-audit"),
    pytest.param("UPDATE core.audit_log SET actor = 'x'", id="rewrite-audit"),
    pytest.param("DELETE FROM core.audit_log", id="delete-audit"),
    pytest.param("SELECT public_id FROM core.customer", id="read-ungranted-column"),
    pytest.param("SELECT name FROM core.source_system", id="read-ungranted-column-2"),
    pytest.param("SELECT * FROM core.ticket", id="read-tickets"),
    pytest.param("INSERT INTO core.customer (display_name) VALUES ('x')", id="write-core"),
    pytest.param("UPDATE core.customer SET display_name = 'x'", id="update-core"),
    pytest.param(
        "INSERT INTO core.source_system (code, name, domain) VALUES ('x','x','crm')",
        id="write-source-system",
    ),
    pytest.param("SELECT core.merge_customer(1, 2, 'x')", id="merge-customers"),
    pytest.param("UPDATE landing.feed SET lands_in = 'core'", id="feed-columns"),
    pytest.param("UPDATE landing.feed SET retired_at = now()", id="retire-feed"),
    pytest.param(
        "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after) VALUES (1,'x','x','landing',interval '1 h',interval '2 h')",
        id="register-feed",
    ),
    pytest.param("UPDATE landing.ingest_job SET attempts = 0", id="job-attempts"),
    pytest.param("UPDATE landing.ingest_job SET lease_owner = 'x'", id="job-lease"),
    pytest.param("UPDATE landing.ingest_job SET max_attempts = 99", id="job-max-attempts"),
    pytest.param("DELETE FROM landing.ingest_job", id="delete-jobs"),
    pytest.param("UPDATE landing.ingest_job_control SET actor = 'x'", id="rewrite-control-log"),
    pytest.param("DELETE FROM landing.ingest_job_control", id="delete-control-log"),
    pytest.param(
        "INSERT INTO landing.ingest_job_control (job_id, action, outcome, actor, at) VALUES (1,'cancel','applied','x', now())",
        id="forge-control-time",
    ),
    pytest.param(
        "INSERT INTO landing.ingest_job (kind, source_system_id, entity, requested_by, lease_owner) VALUES ('manual',1,'x','x','x')",
        id="insert-job-lease",
    ),
    pytest.param("UPDATE landing.parity_run SET matched = 1", id="parity-counters"),
    pytest.param(
        "INSERT INTO landing.parity_diff (parity_id, diff_kind, left_key) VALUES (1,'missing_right','k')",
        id="write-diffs",
    ),
    pytest.param(
        "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status) VALUES (1,'x','delta','running')",
        id="write-batches",
    ),
    pytest.param(
        "INSERT INTO landing.source_cursor (source_system_id, entity, watermark) VALUES (1,'x','x')",
        id="write-cursor",
    ),
    pytest.param(
        "CREATE FUNCTION landing.api_role_probe() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        id="create-function",
    ),
    pytest.param("CREATE ROLE api_role_probe", id="create-role"),
]


@pytest.mark.parametrize("statement", DENIED)
async def test_the_role_cannot_do_owner_things(as_role: AsyncEngine, statement: str) -> None:
    with pytest.raises(DBAPIError) as caught:
        async with transaction(as_role, "test") as conn:
            await conn.execute(text(statement))
    sqlstate = getattr(caught.value.orig, "sqlstate", None)
    # 42501 insufficient_privilege; CREATE ROLE says the same. A statement naming an object the
    # role cannot even see (undefined table) would be a different state and must not pass here.
    assert sqlstate == INSUFFICIENT_PRIVILEGE, (statement, sqlstate)


# ---- job state guards: what the column grants alone would let a forged UPDATE do --------------------

RAISE_EXCEPTION = "P0001"  # the guard triggers
CHECK_VIOLATION = "23514"


async def _job(owner: AsyncEngine, feed: Feed, status: str, kind: str = "manual") -> int:
    """A job row in the given state, written as the owner (a running job holds a lease, as a claim leaves it)."""
    running = status == "running"
    finished = status in ("succeeded", "failed", "cancelled")
    async with transaction(owner, "test") as conn:
        return int(
            (
                await conn.execute(
                    text(
                        "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, requested_by, "
                        "lease_owner, lease_until, started_at, finished_at) "
                        "VALUES (:k, :s, :e, :st, 'guard-test', "
                        "CASE WHEN :run THEN 'w1' END, CASE WHEN :run THEN now() + interval '1 hour' END, "
                        "CASE WHEN :run THEN now() END, CASE WHEN :fin THEN now() END) RETURNING job_id"
                    ),
                    {
                        "k": kind,
                        "s": feed.source_system_id,
                        "e": feed.entity,
                        "st": status,
                        "run": running,
                        "fin": finished,
                    },
                )
            ).scalar_one()
        )


async def _forged(engine: AsyncEngine, statement: str, **params: object) -> str | None:
    """The SQLSTATE of a statement that the database refused, or None when it ran."""
    try:
        async with transaction(engine, "test") as conn:
            await conn.execute(text(statement), params)
    except DBAPIError as exc:
        return getattr(exc.orig, "sqlstate", None)
    return None


async def test_a_running_job_cannot_be_marked_succeeded_with_its_lease_left(
    as_role: AsyncEngine, owner: AsyncEngine
) -> None:
    """The role may write status and finished_at, not lease_owner: the lease CHECK says a job that is
    not running holds no lease, so the forged success is refused and the worker's lease stays consistent."""
    feed = await register_feed(owner)
    job = await _job(owner, feed, "running")
    state = await _forged(
        as_role,
        "UPDATE landing.ingest_job SET status = 'succeeded', finished_at = now() WHERE job_id = :j",
        j=job,
    )
    assert state == CHECK_VIOLATION
    async with transaction(owner, "test") as conn:
        row = (
            await conn.execute(
                text("SELECT status, lease_owner FROM landing.ingest_job WHERE job_id = :j"),
                {"j": job},
            )
        ).one()
    assert tuple(row) == ("running", "w1")


@pytest.mark.parametrize("status", ["queued", "paused"])
async def test_a_job_that_never_ran_cannot_be_marked_succeeded(
    as_role: AsyncEngine, owner: AsyncEngine, status: str
) -> None:
    feed = await register_feed(owner)
    job = await _job(owner, feed, status)
    state = await _forged(
        as_role,
        "UPDATE landing.ingest_job SET status = 'succeeded', finished_at = now() WHERE job_id = :j",
        j=job,
    )
    assert state == RAISE_EXCEPTION


async def test_the_owner_is_held_to_the_same_job_guards(owner: AsyncEngine) -> None:
    feed = await register_feed(owner)
    queued = await _job(owner, feed, "queued")
    assert (
        await _forged(
            owner,
            "UPDATE landing.ingest_job SET status = 'succeeded', finished_at = now() WHERE job_id = :j",
            j=queued,
        )
        == RAISE_EXCEPTION
    )
    # a lease on a job that is not running is refused too (the CHECK is an equivalence now)
    assert (
        await _forged(
            owner, "UPDATE landing.ingest_job SET lease_owner = 'w9' WHERE job_id = :j", j=queued
        )
        == CHECK_VIOLATION
    )


async def test_the_worker_paths_still_pass_the_job_guards(owner: AsyncEngine) -> None:
    """The statements the worker uses to claim and end a job keep (status = 'running') = (lease_owner is set)."""
    feed = await register_feed(owner)
    job = await _job(owner, feed, "queued")
    claim = (
        "UPDATE landing.ingest_job SET status = 'running', lease_owner = 'w1', "
        "lease_until = now() + interval '1 hour', started_at = now() WHERE job_id = :j AND status = 'queued'"
    )
    end = (
        "UPDATE landing.ingest_job SET status = 'succeeded', lease_owner = NULL, lease_until = NULL, "
        "finished_at = clock_timestamp() WHERE job_id = :j AND lease_owner = 'w1' AND status = 'running'"
    )
    assert await _forged(owner, claim, j=job) is None
    assert await _forged(owner, end, j=job) is None


async def _parity_run(owner: AsyncEngine, feed: Feed, other: Feed, status: str) -> int:
    job = await _job(owner, feed, "queued", kind="parity")
    closed = status != "running"
    async with transaction(owner, "test") as conn:
        return int(
            (
                await conn.execute(
                    text(
                        "INSERT INTO landing.parity_run (job_id, left_source_system_id, left_entity, "
                        "right_source_system_id, right_entity, compare_mode, status, finished_at) "
                        "VALUES (:j, :ls, :le, :rs, :re, 'payload_hash', :st, CASE WHEN :c THEN now() END) "
                        "RETURNING parity_id"
                    ),
                    {
                        "j": job,
                        "ls": feed.source_system_id,
                        "le": feed.entity,
                        "rs": other.source_system_id,
                        "re": other.entity,
                        "st": status,
                        "c": closed,
                    },
                )
            ).scalar_one()
        )


@pytest.mark.parametrize("status", ["completed", "failed"])
@pytest.mark.parametrize(
    "assignment",
    [
        "status = 'running', finished_at = NULL",
        "finished_at = now() + interval '1 day'",
        "error = 'rewritten'",
    ],
)
async def test_a_closed_parity_run_cannot_be_rewritten(
    owner: AsyncEngine, status: str, assignment: str
) -> None:
    """The guard binds every role, the owner included (the API role has no UPDATE on the table at all)."""
    feed, other = await register_feed(owner), await register_feed(owner)
    run = await _parity_run(owner, feed, other, status)
    state = await _forged(
        owner,
        f"UPDATE landing.parity_run SET {assignment} WHERE parity_id = :p",  # noqa: S608 (test constants)
        p=run,
    )
    assert state == RAISE_EXCEPTION


async def test_the_role_cannot_write_a_parity_result(
    as_role: AsyncEngine, owner: AsyncEngine
) -> None:
    feed, other = await register_feed(owner), await register_feed(owner)
    run = await _parity_run(owner, feed, other, "running")
    for assignment in (
        "status = 'completed', finished_at = now()",
        "error = 'x'",
        "truncated = true",
        "matched = 5",
    ):
        state = await _forged(
            as_role,
            f"UPDATE landing.parity_run SET {assignment} WHERE parity_id = :p",  # noqa: S608
            p=run,
        )
        assert state == INSUFFICIENT_PRIVILEGE, assignment


async def test_ending_a_parity_job_as_the_role_closes_its_run_through_the_definer_trigger(
    as_role: AsyncEngine, owner: AsyncEngine
) -> None:
    feed, other = await register_feed(owner), await register_feed(owner)
    run = await _parity_run(owner, feed, other, "running")
    async with transaction(owner, "test") as conn:
        job = (
            await conn.execute(
                text("SELECT job_id FROM landing.parity_run WHERE parity_id = :p"), {"p": run}
            )
        ).scalar_one()
    assert (
        await _forged(
            as_role,
            "UPDATE landing.ingest_job SET status = 'cancelled', finished_at = now() WHERE job_id = :j",
            j=job,
        )
        is None
    )
    async with transaction(owner, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, finished_at IS NOT NULL, error FROM landing.parity_run WHERE parity_id = :p"
                ),
                {"p": run},
            )
        ).one()
    assert row[0] == "failed" and row[1] is True and "cancelled" in row[2]


async def test_finish_run_refuses_a_run_that_was_not_running(owner: AsyncEngine) -> None:
    """A result written by someone else is not overwritten and the job must not end 'succeeded' over it."""
    from cem.ingestion.parity_store import ParityFailure, ParityStore

    feed, other = await register_feed(owner), await register_feed(owner)
    closed = await _parity_run(owner, feed, other, "completed")
    with pytest.raises(ParityFailure, match="was not running"):
        async with transaction(owner, "test") as conn:
            await ParityStore(conn).finish_run(closed, status="completed")
    async with transaction(owner, "test") as conn:  # the failure and cancel paths leave it alone
        await ParityStore(conn).finish_run(closed, status="failed", strict=False)
        status = (
            await conn.execute(
                text("SELECT status FROM landing.parity_run WHERE parity_id = :p"), {"p": closed}
            )
        ).scalar_one()
    assert status == "completed"
    open_run = await _parity_run(owner, await register_feed(owner), other, "running")
    async with transaction(owner, "test") as conn:
        await ParityStore(conn).finish_run(open_run, status="completed")


async def test_the_role_holds_no_privilege_on_a_record_partition(
    as_role: AsyncEngine, owner: AsyncEngine, role_env: RoleEnv
) -> None:
    """The API reads no record table, so a partition the worker adds later needs no grant (and none
    is given: no default privileges)."""
    async with transaction(owner, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT c.relname, has_table_privilege(:r, c.oid, 'SELECT') "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'landing' AND c.relkind IN ('r', 'p') "
                    "AND c.relname ~ '^(source|shadow)_record'"
                ),
                {"r": role_env.role},
            )
        ).all()
        defaults = (await conn.execute(text("SELECT count(*) FROM pg_default_acl"))).scalar_one()
    assert rows and not any(r[1] for r in rows), rows
    assert defaults == 0  # the command sets no default privilege


_SNAPSHOT = text(
    "SELECT 'table' AS kind, n.nspname, c.relname, '' AS col, a.privilege_type, a.is_grantable "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, LATERAL aclexplode(c.relacl) a "
    "WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = :r) "
    "UNION ALL "
    "SELECT 'column', n.nspname, c.relname, t.attname, a.privilege_type, a.is_grantable "
    "FROM pg_attribute t JOIN pg_class c ON c.oid = t.attrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace, LATERAL aclexplode(t.attacl) a "
    "WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = :r) "
    "UNION ALL "
    "SELECT 'schema', n.nspname, '', '', a.privilege_type, a.is_grantable "
    "FROM pg_namespace n, LATERAL aclexplode(n.nspacl) a "
    "WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = :r) "
    "ORDER BY 1, 2, 3, 4, 5"
)


async def _acls(owner: AsyncEngine, role: str) -> list[Any]:
    async with transaction(owner, "test") as conn:
        return [tuple(r) for r in (await conn.execute(_SNAPSHOT, {"r": role})).all()]


async def test_granting_twice_changes_no_privilege(role_env: RoleEnv, owner: AsyncEngine) -> None:
    before = await _acls(owner, role_env.role)
    again = _cli(role_env.owner_url, "db", "api-role", "grant", role_env.role)
    assert again.returncode == 0, again.stderr
    assert before and before == await _acls(owner, role_env.role)


async def test_a_rerun_removes_what_was_added_by_hand(
    role_env: RoleEnv, owner: AsyncEngine
) -> None:
    """The command converges: whatever else the role holds in core, landing, fin or summary goes."""
    before = await _acls(owner, role_env.role)
    n_grants = len(before)
    extras = [
        f'GRANT SELECT ON core.ticket TO "{role_env.role}"',  # table-level
        f'GRANT UPDATE (display_name) ON core.customer TO "{role_env.role}"',  # column-level
        f'GRANT SELECT (rate_to_usd) ON fin.fx_rate TO "{role_env.role}" ',  # column, other schema
        f'GRANT USAGE ON SCHEMA fin TO "{role_env.role}"',
        f'GRANT DELETE ON landing.ingest_job TO "{role_env.role}"',  # widens a granted table
        f'GRANT SELECT ON summary.rebuild_queue TO "{role_env.role}" WITH GRANT OPTION',
    ]
    async with transaction(owner, "test") as conn:
        for sql in extras:
            await conn.execute(text(sql))
    assert len(await _acls(owner, role_env.role)) > n_grants
    done = _cli(role_env.owner_url, "db", "api-role", "grant", role_env.role)
    assert done.returncode == 0, done.stderr
    assert await _acls(owner, role_env.role) == before


@pytest.mark.parametrize(
    ("attrs", "message"),
    [
        ("SUPERUSER", "superuser"),
        ("BYPASSRLS", "BYPASSRLS"),
        ("MEMBER", "member of the role that owns"),
    ],
)
async def test_the_command_refuses_a_role_with_owner_power(
    role_env: RoleEnv, owner: AsyncEngine, attrs: str, message: str
) -> None:
    name = f"cem_it_pow_{uuid.uuid4().hex[:8]}"
    owner_name = make_url(role_env.owner_url).username
    ddl = f'CREATE ROLE "{name}" LOGIN' + ("" if attrs == "MEMBER" else f" {attrs}")
    async with owner.execution_options(isolation_level="AUTOCOMMIT").connect() as conn:
        await conn.execute(text(ddl))
        try:
            if attrs == "MEMBER":
                await conn.execute(text(f'GRANT "{owner_name}" TO "{name}"'))
            refused = _cli(role_env.owner_url, "db", "api-role", "grant", name)
            assert refused.returncode == 2, refused.stderr
            assert message in refused.stderr and name not in refused.stderr
            assert await _acls(owner, name) == []  # nothing was granted
        finally:
            await conn.execute(text(f'DROP ROLE "{name}"'))


def test_the_command_refuses_a_missing_role_and_the_owner(role_env: RoleEnv) -> None:
    missing = _cli(role_env.owner_url, "db", "api-role", "grant", "cem_it_no_such_role")
    assert missing.returncode == 2
    assert "error: role_not_found" in missing.stderr
    owner_name = make_url(role_env.owner_url).username
    assert owner_name
    refused = _cli(role_env.owner_url, "db", "api-role", "grant", owner_name)
    assert refused.returncode == 2
    assert "the owner" in refused.stderr


# ---- the startup check: which owner-like right does the connected role hold -------------------


async def test_the_startup_check_names_the_owner_like_right_the_role_holds(
    role_env: RoleEnv, owner: AsyncEngine, as_role: AsyncEngine
) -> None:
    from cem.db.roles import owner_like_reason

    suffix = uuid.uuid4().hex[:8]
    password = uuid.uuid4().hex  # test value, made here
    cases = {  # role -> (extra CREATE ROLE options, roles granted to it, expected answer)
        f"cem_it_su_{suffix}": ("SUPERUSER", [], "superuser"),
        f"cem_it_bypass_{suffix}": ("BYPASSRLS", [], "BYPASSRLS"),
        f"cem_it_mem_{suffix}": ("", ["{owner}"], "member of the owner role"),
        f"cem_it_rd_{suffix}": ("", ["pg_read_all_data"], "member of pg_read_all_data"),
        f"cem_it_wr_{suffix}": ("", ["pg_write_all_data"], "member of pg_write_all_data"),
        f"cem_it_mt_{suffix}": ("", ["pg_maintain"], "member of pg_maintain"),
    }
    async with owner.connect() as conn:
        owner_name = (await conn.execute(text("SELECT current_user"))).scalar_one()
    admin = create_engine(
        os.environ["CEM_TEST_DATABASE_URL"],
        isolation_level="AUTOCOMMIT",
        connect_args={"prepare_threshold": None},
    )
    made: list[str] = []
    try:
        try:
            with admin.connect() as conn:
                for name, (opts, granted, _) in cases.items():
                    conn.execute(text(f"CREATE ROLE \"{name}\" LOGIN {opts} PASSWORD '{password}'"))
                    made.append(name)
                    for g in granted:
                        conn.execute(text(f'GRANT {g.format(owner=f'"{owner_name}"')} TO "{name}"'))
        except DBAPIError as exc:
            pytest.skip(f"the test server user cannot create roles: {type(exc).__name__}")
        assert await owner_like_reason(owner) == "owner"
        assert await owner_like_reason(as_role) is None  # the role `api-role grant` set up
        for name, (_, _, expected) in cases.items():
            url = (
                make_url(role_env.owner_url)
                .set(username=name, password=password)
                .render_as_string(hide_password=False)
            )
            eng = create_async_engine(url, connect_args={"prepare_threshold": None})
            try:
                assert await owner_like_reason(eng) == expected, name
            finally:
                await eng.dispose()
    finally:
        with admin.connect() as conn:
            for name in made:
                conn.execute(text(f'DROP ROLE IF EXISTS "{name}"'))
        admin.dispose()


@pytest.fixture
def make_role(role_env: RoleEnv) -> Iterator[Any]:
    """``make_role(options, *member_of) -> (name, url)``: a LOGIN role on the test server, dropped after."""
    admin = create_engine(
        os.environ["CEM_TEST_DATABASE_URL"],
        isolation_level="AUTOCOMMIT",
        connect_args={"prepare_threshold": None},
    )
    made: list[str] = []
    password = uuid.uuid4().hex  # test value, made here

    def make(options: str = "", *member_of: str) -> tuple[str, str]:
        name = f"cem_it_x_{uuid.uuid4().hex[:10]}"
        try:
            with admin.connect() as conn:
                conn.execute(text(f"CREATE ROLE \"{name}\" LOGIN {options} PASSWORD '{password}'"))
                made.append(name)
                for g in member_of:
                    conn.execute(text(f'GRANT {g} TO "{name}"'))
        except DBAPIError as exc:
            pytest.skip(f"the test server user cannot create roles: {type(exc).__name__}")
        url = (
            make_url(role_env.owner_url)
            .set(username=name, password=password)
            .render_as_string(hide_password=False)
        )
        return name, url

    yield make
    with admin.connect() as conn:
        for name in made:
            conn.execute(text(f'DROP OWNED BY "{name}"'))
            conn.execute(text(f'DROP ROLE IF EXISTS "{name}"'))
    admin.dispose()


async def test_a_database_before_the_migrations_still_reports_its_owner_as_owner_like() -> None:
    """The owner is the database's owner when ``landing.ingest_job`` does not exist yet (the
    comparison was NULL, so a connection passed)."""
    from cem.db.roles import owner_like_reason

    with throwaway_database() as url:
        eng = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            assert await owner_like_reason(eng) == "owner of the database"
        finally:
            await eng.dispose()


async def test_the_check_sees_a_role_that_owns_a_cem_schema_or_set_role_down(
    role_env: RoleEnv, owner: AsyncEngine, make_role: Any
) -> None:
    from cem.db.roles import owner_like_reason

    name, url = make_role()
    async with owner.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "cem_it_ns_{name[-6:]}"'))  # not a CEM schema
        await conn.execute(text(f'GRANT USAGE ON SCHEMA summary TO "{name}"'))
    eng = create_async_engine(url, connect_args={"prepare_threshold": None})
    try:
        assert await owner_like_reason(eng) is None  # a plain role, a schema it merely uses
    finally:
        await eng.dispose()
    async with owner.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "cem_it_ns_{name[-6:]}"'))
        await conn.execute(text(f'ALTER SCHEMA summary OWNER TO "{name}"'))
    eng = create_async_engine(url, connect_args={"prepare_threshold": None})
    try:
        assert await owner_like_reason(eng) == "owner"  # owns a CEM schema
    finally:
        await eng.dispose()
        async with owner.begin() as conn:  # hand the schema back to the owner
            owner_name = (await conn.execute(text("SELECT current_user"))).scalar_one()
            await conn.execute(text(f'ALTER SCHEMA summary OWNER TO "{owner_name}"'))
    # the session user counts too: a plain role the owner's login SET ROLE'd down to
    owner_name = make_url(role_env.owner_url).username
    eng = create_async_engine(
        role_env.owner_url,
        connect_args={"prepare_threshold": None, "options": f"-c role={role_env.role}"},
    )
    try:
        async with eng.connect() as conn:
            assert (await conn.execute(text("SELECT current_user"))).scalar_one() == role_env.role
        assert await owner_like_reason(eng) == "owner (login role)", owner_name
    finally:
        await eng.dispose()


async def test_grant_refuses_every_owner_like_reason(owner: AsyncEngine, make_role: Any) -> None:
    from cem.db import roles

    name, _ = make_role("", "pg_read_all_data")
    with pytest.raises(roles.InvalidRoleError, match="member of pg_read_all_data"):
        await roles.grant(owner, name)
    name, _ = make_role("", "pg_maintain")
    with pytest.raises(roles.InvalidRoleError, match="member of pg_maintain"):
        await roles.grant(owner, name)
    name, _ = make_role("", "pg_write_all_data")
    with pytest.raises(roles.InvalidRoleError, match="member of pg_write_all_data"):
        await roles.grant(owner, name)
    name, _ = make_role("SUPERUSER")
    with pytest.raises(roles.InvalidRoleError, match="superuser"):
        await roles.grant(owner, name)


def test_the_sync_startup_check_on_the_real_database(role_env: RoleEnv, make_role: Any) -> None:
    from cem.db.engine import create_api_check_engine
    from cem.db.roles import startup_role_check

    def check(url: str) -> Any:
        s = Settings(_env_file=None, environment="dev", database_url=url)  # type: ignore[call-arg]
        eng = create_api_check_engine(s)
        try:
            return startup_role_check(eng)
        finally:
            eng.dispose()

    assert check(role_env.owner_url).reason == "owner"
    assert (
        check(role_env.api_url) == type(check(role_env.api_url))()
    )  # plain: no reason, not skipped
    _, url = make_role("", "pg_read_all_data")
    assert check(url).reason == "member of pg_read_all_data"
    dead = make_url(role_env.api_url).set(port=1).render_as_string(hide_password=False)
    got = check(dead)
    assert got.skipped and got.reason is None  # connection refused is connectivity


def test_create_app_refuses_to_start_as_a_role_with_owner_rights(
    role_env: RoleEnv, make_role: Any, tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """Against the real database, through ``create_app`` itself (outside dev, no fallback)."""
    ca = tmp_path / "ca.pem"
    ca.write_text("x")
    tls = f"?sslmode=verify-full&sslrootcert={ca}"
    _, url = make_role("", "pg_read_all_data")
    s = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment="prod",
        database_url=role_env.owner_url + tls,
        api_database_url=url + tls,
        api_keys=f"a:read:{'z' * 20}",
    )
    # TLS is required by the settings, not by the test server: connect without it
    import cem.main as main
    from cem.db.engine import create_api_check_engine

    real = create_api_check_engine

    def plain(settings: Settings) -> Any:
        return real(
            Settings(  # type: ignore[call-arg]
                _env_file=None, environment="dev", database_url=url
            )
        )

    original = main.create_api_check_engine
    main.create_api_check_engine = plain  # type: ignore[assignment]
    try:
        with pytest.raises(SystemExit) as stop:
            create_app(s, configure_logs=False)
    finally:
        main.create_api_check_engine = original  # type: ignore[assignment]
    assert stop.value.code == 2
    assert "member of pg_read_all_data" in capsys.readouterr().err


async def test_the_first_connection_is_checked_after_a_skipped_startup_check(
    role_env: RoleEnv, make_role: Any
) -> None:
    from cem.db.roles import RoleGuard

    # an owner-like role: the pool's first connection fails, and so does every later one
    guard = RoleGuard(enforce=True)
    eng = create_async_engine(role_env.owner_url, connect_args={"prepare_threshold": None})
    guard.install(eng)
    try:
        for _ in range(2):
            with pytest.raises(DBAPIError) as caught:
                async with eng.connect() as conn:
                    await conn.execute(text("SELECT 1"))
            assert caught.value.connection_invalidated or caught.value.orig is not None
    finally:
        await eng.dispose()
    # a plain role: connections work, and the checking stops
    guard = RoleGuard(enforce=True)
    eng = create_async_engine(role_env.api_url, connect_args={"prepare_threshold": None})
    guard.install(eng)
    try:
        for _ in range(2):
            async with eng.connect() as conn:
                assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
        assert guard._done
    finally:
        await eng.dispose()
    # dev (not enforced): the owner connects, with one warning
    guard = RoleGuard(enforce=False)
    eng = create_async_engine(role_env.owner_url, connect_args={"prepare_threshold": None})
    guard.install(eng)
    try:
        async with eng.connect() as conn:
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
        assert guard._done
    finally:
        await eng.dispose()


async def test_a_role_that_owns_the_database_is_refused_after_the_migrations(
    role_env: RoleEnv, owner: AsyncEngine, make_role: Any
) -> None:
    """The database's owner counts whether or not ``landing.ingest_job`` exists, and so does a
    member of it (the verdict used to flip with the migration state)."""
    from cem.db import roles

    name, url = make_role()
    member, member_url = make_role("", name)
    db = make_url(role_env.owner_url).database
    async with owner.connect() as conn:
        original = (
            await conn.execute(
                text("SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = :d"),
                {"d": db},
            )
        ).scalar_one()
        await conn.execute(text("ROLLBACK"))
        await conn.execute(text(f'ALTER DATABASE "{db}" OWNER TO "{name}"'))
        await conn.commit()
    try:
        for who, expected in (
            (url, "owner of the database"),
            (member_url, "member of the owner role"),
        ):
            eng = create_async_engine(who, connect_args={"prepare_threshold": None})
            try:
                assert await roles.owner_like_reason(eng) == expected
            finally:
                await eng.dispose()
        with pytest.raises(roles.InvalidRoleError, match="owner of the database"):
            await roles.grant(owner, name)
        with pytest.raises(roles.InvalidRoleError, match="member of the role that owns the schema"):
            await roles.grant(owner, member)
    finally:
        async with owner.connect() as conn:
            await conn.execute(text(f'ALTER DATABASE "{db}" OWNER TO "{original}"'))
            await conn.commit()


async def test_a_member_of_a_privileged_role_or_an_owner_role_is_refused(
    owner: AsyncEngine, make_role: Any
) -> None:
    from cem.db import roles

    cases = [
        (make_role("SUPERUSER"), "member of a superuser role"),
        (make_role("BYPASSRLS"), "member of a BYPASSRLS role"),
        (make_role("REPLICATION"), "member of a REPLICATION role"),
        (("pg_execute_server_program",), "member of pg_execute_server_program"),
        (("pg_read_server_files",), "member of pg_read_server_files"),
        (("pg_write_server_files",), "member of pg_write_server_files"),
    ]
    for source, expected in cases:
        group = source[0]
        name, url = make_role("", group)
        eng = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            assert await roles.owner_like_reason(eng) == expected
        finally:
            await eng.dispose()
        with pytest.raises(roles.InvalidRoleError, match="owner-like rights"):
            await roles.grant(owner, name)
    # a member of the role that owns ANY relation in a CEM schema
    holder, _ = make_role()
    async with owner.begin() as conn:
        await conn.execute(text(f"CREATE TABLE summary.cem_it_rel_{holder[-6:]} (a int)"))
        await conn.execute(
            text(f'ALTER TABLE summary.cem_it_rel_{holder[-6:]} OWNER TO "{holder}"')
        )
    try:
        name, url = make_role("", holder)
        eng = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            assert await roles.owner_like_reason(eng) == "member of the owner role"
        finally:
            await eng.dispose()
    finally:
        async with owner.begin() as conn:
            await conn.execute(text(f"DROP TABLE summary.cem_it_rel_{holder[-6:]}"))


def test_startup_options_in_the_url_are_kept_so_a_role_it_switches_to_is_checked(
    make_role: Any,
) -> None:
    """``options=-c role=<superuser>``: the login role is plain, the session the API would serve
    from is a superuser's. The check must run in that same session (it used to replace ``options``)."""
    from urllib.parse import quote

    from cem.db.engine import create_api_check_engine
    from cem.main import _run_role_check

    su, _ = make_role("SUPERUSER")
    _, url = make_role("", su)
    s = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment="dev",
        database_url=url + "?options=" + quote(f"-c role={su}"),
    )
    assert create_api_check_engine(s).url.query["options"] == f"-c role={su}"
    got = _run_role_check(s)
    assert got.reason == "superuser" and not got.skipped


def test_a_wrong_password_is_unreachable_not_a_refusal(role_env: RoleEnv) -> None:
    """Every connect-time failure, authentication included, carries no SQLSTATE: the check is
    skipped (the guard re-checks), not refused."""
    from cem.main import _run_role_check

    bad = (
        make_url(role_env.api_url)
        .set(password="not-the-password")
        .render_as_string(hide_password=False)
    )
    s = Settings(_env_file=None, environment="dev", database_url=bad)  # type: ignore[call-arg]
    got = _run_role_check(s)
    assert got.skipped and got.reason is None


async def test_an_owner_like_first_pooled_connection_is_refused_when_the_check_was_skipped(
    role_env: RoleEnv,
) -> None:
    from cem.db.roles import RoleGuard

    guard = RoleGuard(enforce=True)
    eng = create_async_engine(role_env.owner_url, connect_args={"prepare_threshold": None})
    guard.install(eng)
    try:
        with pytest.raises(DBAPIError):
            async with eng.connect() as conn:
                await conn.execute(text("SELECT 1"))
        assert guard._refused == "owner"
    finally:
        await eng.dispose()
