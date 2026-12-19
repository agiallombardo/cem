"""The API's database role: what its routes need, and ``cem db api-role grant``.

The app runs as two database identities. The OWNER (``CEM_DATABASE_URL``) runs the migrations and the
ingest worker and scheduler (partition DDL, shadow and parity work). The API (``CEM_API_DATABASE_URL``)
connects as a role that holds only the rights below: no DDL, no ``TRUNCATE``, nothing on ``fin``,
``summary`` or the record tables, and writes only to the job queue, its control log, the feed switch
and the audit log of that switch.

Every statement is derived from the SQL the API process can run (``cem.repositories``,
``cem.ingestion.service``, ``JobStore.enqueue`` / ``JobStore.control``, ``ParityStore.create_run``)
and from the triggers those writes fire (triggers and the functions they call run as the invoking
role, except ``landing.parity_close_with_job``, which is SECURITY DEFINER). ``tests/integration/test_api_role_db.py`` runs every
route as the role.

Not granted, on purpose:

* ``landing.source_record*`` / ``landing.shadow_record*``: the API reads no record table, so a
  partition the worker creates later needs no grant, and no ``ALTER DEFAULT PRIVILEGES`` is set (a
  default privilege would hand every future table to the API role).
* ``CONNECT`` on the database: ``PUBLIC`` has it unless the operator revoked it.
* Views run with their owner's rights (none is ``security_invoker``), so ``SELECT`` on a view is
  enough; the tables under it are not granted. The one exception is ``core.sold_line_offering_as_of``,
  an inlined SQL function that runs as the caller: the tables it reads are granted by column, only the
  columns it names.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import psycopg
import structlog
from sqlalchemy import Connection, Engine, event, text
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.logging import error_fields

#: ``(why, statement)``; ``{role}`` is the quoted role. The last statement is the README group
#: ``audit_core``, unchanged.
GRANT_TEMPLATES: tuple[tuple[str, str], ...] = (
    (
        "every route: the queue tables are in landing, the lookup and the audit log in core",
        "GRANT USAGE ON SCHEMA core, landing TO {role}",
    ),
    (
        "GET /customers/lookup: core.lookup_by_any_id reads these columns (core.sf_id18 is executable by PUBLIC)",
        "GRANT SELECT (source_system_id, code, key_format) ON core.source_system TO {role}",
    ),
    (
        "GET /customers/lookup",
        "GRANT SELECT (source_identity_id, source_system_id, source_key, entity_kind, source_name, "
        "source_status, norm_status, source_deleted_at, source_url) ON core.source_identity "
        "TO {role}",
    ),
    (
        "GET /customers/lookup",
        "GRANT SELECT (source_identity_id, customer_id, link_status, valid_to) "
        "ON core.identity_link TO {role}",
    ),
    (
        "GET /customers/lookup",
        "GRANT SELECT (code, is_live) ON core.norm_identity_status TO {role}",
    ),
    (
        "GET /customers/lookup; the customer reads (/customers/{id}/tickets, /contracts, /offboarding-gaps) "
        "resolve the id they are given",
        "GRANT SELECT (customer_id, display_name, lifecycle_status, offboarded_on) "
        "ON core.customer TO {role}",
    ),
    (
        "GET /customers/lookup: the two views the function reads (a view needs SELECT on the view "
        "only: it reads its tables as its owner)",
        "GRANT SELECT ON core.v_customer_resolved, core.v_identity_last_customer TO {role}",
    ),
    (
        "GET /feeds/health, /feeds/late, /ingest/status; the feed state read back by the feed routes",
        "GRANT SELECT ON landing.v_feed_health, landing.v_late_feed, landing.v_ingest_status "
        "TO {role}",
    ),
    (
        "GET /ingest/jobs*, /ingest/parity*; POST /ingest/jobs (feed, job, parity sides); the "
        "read-back of every write route; row locks and the insert's RETURNING need SELECT",
        "GRANT SELECT ON landing.feed, landing.ingest_job, landing.ingest_checkpoint, "
        "landing.ingest_job_control, landing.parity_run, landing.parity_diff, "
        "landing.full_compare_state TO {role}",
    ),
    (
        "POST /feeds/*/pause|resume: the feed switch (the update trigger also stamps updated_at)",
        "GRANT UPDATE (is_enabled, paused_until) ON landing.feed TO {role}",
    ),
    (
        "POST /ingest/jobs: enqueue",
        "GRANT INSERT (kind, source_system_id, entity, priority, requested_by, start_watermark, "
        "window_from, window_to, max_attempts, params, not_before) ON landing.ingest_job TO {role}",
    ),
    (
        "POST /ingest/jobs (merge into a queued job); POST /ingest/jobs/*/pause|resume|cancel; "
        "the row locks of both need UPDATE",
        "GRANT UPDATE (kind, status, priority, start_watermark, not_before, control_request, "
        "control_requested_by, finished_at) ON landing.ingest_job TO {role}",
    ),
    (
        "POST /ingest/jobs (merge row); POST /ingest/jobs/*/pause|resume|cancel (control log)",
        "GRANT INSERT (job_id, action, outcome, actor, error_code, request_id, changed_fields) "
        "ON landing.ingest_job_control TO {role}",
    ),
    (
        "POST /ingest/jobs kind=parity: the run row",
        "GRANT INSERT (job_id, left_source_system_id, left_entity, left_shadow_job_id, "
        "right_source_system_id, right_entity, right_shadow_job_id, compare_mode, key_map) "
        "ON landing.parity_run TO {role}",
    ),
    (
        "GET /customers/{id}/tickets: the page query reads these columns of core.ticket itself (the "
        "chained rows are probed by chain root; the ticket columns of the answer come from the view)",
        "GRANT SELECT (ticket_id, source_identity_id, chain_root_ticket_id, chain_depth, opened_at, "
        "source_deleted_at, is_audit_mode) ON core.ticket TO {role}",
    ),
    (
        "GET /customers/{id}/tickets, /contracts, /offboarding-gaps; GET /offboarding/due: the views "
        "the reads go through (a view needs SELECT on the view only: it reads its tables as its owner)",
        "GRANT SELECT ON core.v_ticket_live, core.v_ticket_effective, core.v_customer_tree, "
        "core.v_contract, core.v_offboarding_gap, core.v_offboarding_due TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: core.v_contract reads the sold lines through "
        "core.sold_line_offering_as_of, an inlined SQL function that runs as the caller, so each table "
        "and the view under it is read with the role's own rights, on the columns the function names "
        "only; the contracts route also reads the deal's own reference columns",
        "GRANT SELECT (deal_id, source_system_id, source_identity_id, source_key, source_url, close_date, "
        "source_deleted_at) ON core.deal TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the sold-line columns of "
        "core.sold_line_offering_as_of",
        "GRANT SELECT (sold_line_id, deal_id, sku_id, quantity, unit_code, start_date, end_date, "
        "created_at, source_deleted_at) ON core.sold_line TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the SKU columns of the same function",
        "GRANT SELECT (sku_id, is_bundle, is_ignored) ON core.sku TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the mapping columns of the same function",
        "GRANT SELECT (sku_id, offering_id, quantity_rule, quantity_ratio, unit_code, valid_from, "
        "valid_to) ON core.sku_offering_map TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the offering unit of the same function",
        "GRANT SELECT (offering_id, default_unit_code) ON core.offering TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the unit conversion of the same function",
        "GRANT SELECT (offering_id, from_unit_code, to_unit_code, valid_from, valid_to, factor) "
        "ON core.unit_conversion TO {role}",
    ),
    (
        "GET /customers/{id}/contracts, GET /offboarding/due: the SKU replacement chain the same function "
        "joins (a view: its columns are granted, its tables are read as its owner)",
        "GRANT SELECT (sku_id, hop_sku_id, lvl) ON core.v_sku_chain TO {role}",
    ),
    (
        "POST /feeds/*/pause|resume: trigger feed_audit writes the audit row as the caller "
        "(README group audit_core)",
        "GRANT INSERT ON core.audit_log TO {role}",
    ),
)

#: Run first, in the same transaction: the role ends up with exactly the grants above, whatever it held
#: before (an extra privilege added by hand is removed). Revoking a table's privileges also revokes the
#: column privileges on it. Only privileges granted by the connected role are removed.
_SCHEMAS = ("core", "landing", "fin", "summary")
REVOKE_TEMPLATES: tuple[str, ...] = tuple(
    f"REVOKE ALL ON {what} IN SCHEMA {schema} FROM {{role}}"
    for schema in _SCHEMAS
    for what in ("ALL TABLES", "ALL SEQUENCES", "ALL FUNCTIONS")
) + tuple(f"REVOKE ALL ON SCHEMA {schema} FROM {{role}}" for schema in _SCHEMAS)

#: Role names are always quoted; this keeps the printed SQL and the error text simple. Azure Entra
#: roles (``user@tenant``) are not supported by the command: grant them with ``--print``.
_ROLE = re.compile(r"[A-Za-z_][A-Za-z0-9_$-]{0,62}")


class InvalidRoleError(ValueError):
    """The role name is not usable (the message never quotes the input)."""


class RoleNotFoundError(Exception):
    """The role does not exist (this command creates no roles and no passwords)."""


def validate_role(role: str) -> str:
    """The role name when it is a plain identifier (1-63 characters) and not a reserved one."""
    if not _ROLE.fullmatch(role):
        raise InvalidRoleError(
            "the role name must be 1-63 characters: a letter or '_', then letters, digits, '_', "
            "'$' or '-'"
        )
    if role.lower() == "public" or role.lower().startswith("pg_"):
        raise InvalidRoleError("the role name must not be PUBLIC or start with pg_")
    return role


@dataclass(frozen=True, slots=True)
class GrantPlan:
    role: str
    revokes: tuple[str, ...]
    statements: tuple[str, ...]
    reasons: tuple[str, ...]


def plan(role: str) -> GrantPlan:
    quoted = f'"{validate_role(role)}"'
    return GrantPlan(
        role,
        tuple(sql.format(role=quoted) for sql in REVOKE_TEMPLATES),
        tuple(sql.format(role=quoted) for _, sql in GRANT_TEMPLATES),
        tuple(why for why, _ in GRANT_TEMPLATES),
    )


def render_sql(role: str) -> str:
    """The grants as one SQL script (``--print``): one transaction, each statement with its reason."""
    p = plan(role)
    out = ["BEGIN;", "-- converge: drop everything the role holds in these schemas first"]
    out.extend(f"{sql};" for sql in p.revokes)
    for why, sql in zip(p.reasons, p.statements, strict=True):
        out.append(f"-- {why}")
        out.append(f"{sql};")
    out.append("COMMIT;")
    return "\n".join(out) + "\n"


# The owners, read from the catalogs (a ``'landing.ingest_job'::regclass`` cast needs USAGE on the
# schema, which a plain role may not hold): the owner of each CEM schema, of every relation in them,
# and of the current database (always, so a role that owns the database is refused whether or not
# the migrations ran). Everything is ``pg_catalog``-qualified: a ``search_path`` must not shadow it.
_SCHEMA_LIST = ", ".join(f"'{s}'" for s in _SCHEMAS)
_OWNERS_CTE = (
    "WITH owners(oid, kind) AS ("  # noqa: S608
    f"SELECT ns.nspowner, 'object' FROM pg_catalog.pg_namespace ns WHERE ns.nspname IN ({_SCHEMA_LIST}) "
    "UNION SELECT c.relowner, 'object' FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    f"WHERE n.nspname IN ({_SCHEMA_LIST}) "
    "UNION SELECT d.datdba, 'database' FROM pg_catalog.pg_database d "
    "WHERE d.datname = pg_catalog.current_database()) "
)


def _member_of_role_where(where: str) -> str:
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_roles s "  # noqa: S608
        f"WHERE s.oid <> r.oid AND {where} AND pg_catalog.pg_has_role(r.oid, s.oid, 'MEMBER'))"
    )


def _member_of_named(name: str) -> str:
    return _member_of_role_where(f"s.rolname = '{name}'")


#: ``current_user`` and ``session_user``: the two identities the startup check examines.
_CHECK_WHERE = "r.rolname IN (current_user, session_user)"


def _rights_sql(where: str) -> str:
    """One catalog query: the owner-like rights of every role matching ``where`` (a condition on
    ``pg_roles r``: :data:`_CHECK_WHERE`, or ``r.rolname = :r``). Shared by ``grant`` and the API's
    startup check; the check reads both its identities in this one statement."""
    return (
        _OWNERS_CTE  # noqa: S608
        + "SELECT r.rolname = current_user AS is_current, r.rolname = session_user AS is_session, "  # noqa: S608
        "EXISTS (SELECT 1 FROM owners o WHERE o.kind = 'object' AND o.oid = r.oid) AS owns_object, "
        "EXISTS (SELECT 1 FROM owners o WHERE o.kind = 'database' AND o.oid = r.oid) AS owns_db, "
        "r.rolsuper, r.rolbypassrls, r.rolreplication, "
        "EXISTS (SELECT 1 FROM owners o WHERE pg_catalog.pg_has_role(r.oid, o.oid, 'MEMBER')) "
        "AS owner_member, "
        f"{_member_of_role_where('s.rolsuper')} AS member_super, "
        f"{_member_of_role_where('s.rolbypassrls')} AS member_bypassrls, "
        f"{_member_of_role_where('s.rolreplication')} AS member_replication, "
        f"{_member_of_named('pg_execute_server_program')} AS exec_program, "
        f"{_member_of_named('pg_read_server_files')} AS read_files, "
        f"{_member_of_named('pg_write_server_files')} AS write_files, "
        f"{_member_of_named('pg_write_all_data')} AS write_all, "
        f"{_member_of_named('pg_read_all_data')} AS read_all, "
        f"{_member_of_named('pg_maintain')} AS maintain "
        f"FROM pg_catalog.pg_roles r WHERE {where}"
    )


def reason_from_row(row: Any) -> str | None:
    """The first owner-like right a ``_rights_sql`` row shows, as a fixed value-free phrase."""
    for held, why in (
        (row.owns_object, "owner"),
        (row.owns_db, "owner of the database"),
        (row.rolsuper, "superuser"),  # before memberships: pg_has_role is true for a superuser
        (row.rolbypassrls, "BYPASSRLS"),
        (row.rolreplication, "REPLICATION"),
        (row.owner_member, "member of the owner role"),
        (row.member_super, "member of a superuser role"),
        (row.member_bypassrls, "member of a BYPASSRLS role"),
        (row.member_replication, "member of a REPLICATION role"),
        (row.exec_program, "member of pg_execute_server_program"),
        (row.read_files, "member of pg_read_server_files"),
        (row.write_files, "member of pg_write_server_files"),
        (row.write_all, "member of pg_write_all_data"),
        (row.read_all, "member of pg_read_all_data"),
        (row.maintain, "member of pg_maintain"),
    ):
        if held:
            return why
    return None


#: Bounds the check's one statement (a ``SET LOCAL``, so it works through a transaction pooler).
_CHECK_TIMEOUT_SQL = "SET LOCAL statement_timeout = '5s'"


def _first_reason(fetch: Callable[[str], list[Any]]) -> str | None:
    """The reason for ``current_user``, else for ``session_user`` (a login role that ``SET ROLE``d
    down to a plain role is still the owner's login), from ONE query returning both rows."""
    rows = sorted(fetch(_rights_sql(_CHECK_WHERE)), key=lambda r: not r.is_current)
    for row in rows:
        reason = reason_from_row(row)
        if reason is not None:
            return reason + ("" if row.is_current else " (login role)")
    return None


def owner_like_reason_sync(conn: Connection) -> str | None:
    """Which owner-like right the role this connection runs as holds, or None for a plain role.

    One value-free query for both identities, after ``SET LOCAL statement_timeout`` (the caller ends
    the transaction). The answer is a fixed phrase (see :func:`reason_from_row`); ``(login role)`` is
    appended when only the session user holds the right. Raises on a database failure (the caller
    decides what that means)."""
    conn.execute(text(_CHECK_TIMEOUT_SQL))
    return _first_reason(lambda sql: list(conn.execute(text(sql)).all()))


async def owner_like_reason(engine: AsyncEngine) -> str | None:
    """:func:`owner_like_reason_sync` on an async engine."""
    async with engine.connect() as conn:
        return await conn.run_sync(owner_like_reason_sync)


def owner_like_reason_dbapi(dbapi_conn: Any) -> str | None:
    """:func:`owner_like_reason_sync` on a DBAPI connection (the pool's ``connect`` event)."""

    def fetch(sql: str) -> list[Any]:
        cur = dbapi_conn.cursor()
        try:
            cur.execute(_CHECK_TIMEOUT_SQL)
            cur.execute(sql)
            names = [d[0] for d in cur.description]
            return [SimpleNamespace(**dict(zip(names, v, strict=True))) for v in cur.fetchall()]
        finally:
            cur.close()

    try:
        return _first_reason(fetch)
    finally:
        dbapi_conn.rollback()  # leave no transaction open on a connection about to be pooled


#: SQLSTATE classes that mean "the server could not serve us now": ``08`` connection exception,
#: ``53`` insufficient resources (too many connections, out of memory), ``57`` operator intervention
#: (admin shutdown, crash recovery, cannot connect now, statement timeout).
_CONNECTIVITY_CLASSES = ("08", "53", "57")


def is_connectivity_error(exc: BaseException) -> bool:
    """True when ``exc`` says the database could not be reached or answered too slowly: an OS or
    timeout error, a pool timeout, the statement timeout, or an operational or interface error from
    psycopg with no SQLSTATE (every connect-time failure, authentication included, has none) or one
    of classes ``08``, ``53`` and ``57``. Any other database error is not connectivity."""
    if isinstance(exc, OSError | PoolTimeoutError):  # TimeoutError is an OSError
        return True
    orig = exc.orig if isinstance(exc, DBAPIError) else exc
    if isinstance(exc, DBAPIError) and not isinstance(exc, OperationalError | InterfaceError):
        return False
    if isinstance(orig, psycopg.errors.QueryCanceled):
        return True
    if isinstance(orig, psycopg.OperationalError | psycopg.InterfaceError):
        state = orig.sqlstate
        return state is None or state.startswith(_CONNECTIVITY_CLASSES)
    return False


@dataclass(frozen=True, slots=True)
class RoleCheck:
    """The startup check's outcome: ``reason`` (an owner-like right, or ``role_check_failed``),
    ``skipped`` (the database was unreachable: nothing is known), or neither (a plain role)."""

    reason: str | None = None
    skipped: bool = False
    error: BaseException | None = None


def startup_role_check(engine: Engine) -> RoleCheck:
    """Run the owner-like check on a short-lived SYNC engine (see ``create_api_check_engine``)."""
    try:
        with engine.connect() as conn:
            return RoleCheck(reason=owner_like_reason_sync(conn))
    except Exception as exc:
        if is_connectivity_error(exc):
            return RoleCheck(skipped=True, error=exc)
        return RoleCheck(reason=ROLE_CHECK_FAILED, error=exc)


ROLE_CHECK_FAILED = "role_check_failed"


class RoleGuard:
    """Re-check the role on the connections the API's pool opens, after a startup check that was
    skipped for connectivity. A plain role ends the checking. An owner-like role outside dev and
    without the fallback ``allow`` is logged once (``startup_failed``, critical) and makes that and
    every later connection fail, so requests answer the database-unavailable error instead of
    running with owner rights. A check that fails for another reason refuses only that connection
    (logged, critical) and runs again on the next one; an unreachable database re-raises and the
    next connection is checked too. Only a positive owner-like result is remembered.

    No lock: SQLAlchemy runs the first connection's ``connect`` listeners alone, the others wait
    (``_exec_w_sync_on_first_run``); a race after that only repeats an idempotent check."""

    def __init__(self, *, enforce: bool) -> None:
        self._enforce = enforce
        self._done = False
        self._refused: str | None = None
        self._log = structlog.get_logger(__name__)

    def install(self, engine: AsyncEngine) -> None:
        event.listen(engine.sync_engine, "connect", self)

    def __call__(self, dbapi_conn: Any, _record: Any = None) -> None:
        if self._done:
            return
        if self._refused is not None:
            raise self._unavailable()
        try:
            reason: str | None = owner_like_reason_dbapi(dbapi_conn)
            error: BaseException | None = None
        except Exception as exc:
            if is_connectivity_error(exc):
                raise  # still unreachable: nothing learned, check the next connection
            reason, error = ROLE_CHECK_FAILED, exc
        if reason is None:
            self._done = True
            return
        if self._enforce:
            if error is None:
                self._refused = reason
            self._log.critical(
                "startup_failed",
                setting="CEM_API_DATABASE_URL",
                reason="role_check_failed" if error else "owner_rights",
                **(
                    {"right": reason}
                    if error is None
                    else error_fields(error, error_code=ROLE_CHECK_FAILED)
                ),
            )
            raise self._unavailable()
        self._done = True
        if error is None:
            self._log.warning("api_db_url_fallback", reason="owner_rights", right=reason)
        else:
            self._log.warning(
                "api_role_check_skipped", **error_fields(error, error_code=ROLE_CHECK_FAILED)
            )

    @staticmethod
    def _unavailable() -> psycopg.OperationalError:
        return psycopg.OperationalError("the API database role failed its owner-rights check")


#: What ``grant`` says for the reasons it always refused; any other reason gets the generic text.
_GRANT_MESSAGES = {
    "superuser": "the role is a superuser; give the API a plain role",
    "BYPASSRLS": "the role has BYPASSRLS; give the API a plain role",
    "member of the owner role": (
        "the role is a member of the role that owns the schema; give the API a plain role"
    ),
}


async def grant(engine: AsyncEngine, role: str) -> tuple[int, int]:
    """Grant the API's rights to an EXISTING role in one transaction (idempotent: a ``GRANT`` of a
    privilege already held changes nothing). Returns ``(revokes, grants)``: the number of REVOKE and of GRANT statements applied.

    Raises ``InvalidRoleError`` (also for the owner, a superuser, a BYPASSRLS role or a member of the
    owner: the API must not hold owner rights) or ``RoleNotFoundError``."""
    p = plan(role)  # validates the name
    async with engine.begin() as conn:
        row = (await conn.execute(text(_rights_sql("r.rolname = :r")), {"r": role})).first()
        if row is None:
            raise RoleNotFoundError("no such role; create it (and its password) first")
        if row.is_current:
            raise InvalidRoleError(
                "the role is the one this command connects as (the owner); give the API its own role"
            )
        reason = reason_from_row(row)
        if reason is not None:
            raise InvalidRoleError(
                _GRANT_MESSAGES.get(
                    reason, f"the role has owner-like rights ({reason}); give the API a plain role"
                )
            )
        for sql in (*p.revokes, *p.statements):
            await conn.execute(text(sql))
    return len(p.revokes), len(p.statements)
