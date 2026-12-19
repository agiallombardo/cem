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
  enough; the tables under it are not granted.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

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
        "GET /customers/lookup",
        "GRANT SELECT (customer_id, display_name, lifecycle_status) ON core.customer TO {role}",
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


# The owner of ``landing.ingest_job``, read from the catalogs (a ``'landing.ingest_job'::regclass``
# cast needs USAGE on the schema, which a plain role may not hold).
_INGEST_JOB_OWNER = (
    "(SELECT c.relowner FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = 'landing' AND c.relname = 'ingest_job')"
)

# Owner-like rights of the role in ``pg_roles`` (shared by ``grant`` and the API's startup check).
_RIGHTS_COLUMNS = (
    "rolsuper, rolbypassrls, "
    f"pg_has_role(rolname, {_INGEST_JOB_OWNER}, 'MEMBER') AS owner_member, "
    f"pg_roles.oid = {_INGEST_JOB_OWNER} AS owns_schema, "
    "pg_has_role(rolname, 'pg_write_all_data', 'MEMBER') AS write_all, "
    "pg_has_role(rolname, 'pg_read_all_data', 'MEMBER') AS read_all"
)


async def owner_like_reason(engine: AsyncEngine) -> str | None:
    """Which owner-like right the role this engine connects as holds, or None for a plain role.

    One value-free query. The answer is one of ``owner``, ``member of the owner role``,
    ``superuser``, ``BYPASSRLS``, ``member of pg_write_all_data``, ``member of pg_read_all_data``.
    Raises on a connection failure (the caller decides what that means)."""
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    f"SELECT {_RIGHTS_COLUMNS} FROM pg_roles WHERE rolname = current_user"  # noqa: S608
                )
            )
        ).first()
    if row is None:
        return None
    for held, why in (
        (row.owns_schema, "owner"),
        (row.rolsuper, "superuser"),  # before membership: pg_has_role is true for a superuser
        (row.owner_member, "member of the owner role"),
        (row.rolbypassrls, "BYPASSRLS"),
        (row.write_all, "member of pg_write_all_data"),
        (row.read_all, "member of pg_read_all_data"),
    ):
        if held:
            return why
    return None


async def grant(engine: AsyncEngine, role: str) -> tuple[int, int]:
    """Grant the API's rights to an EXISTING role in one transaction (idempotent: a ``GRANT`` of a
    privilege already held changes nothing). Returns ``(revokes, grants)``: the number of REVOKE and of GRANT statements applied.

    Raises ``InvalidRoleError`` (also for the owner, a superuser, a BYPASSRLS role or a member of the
    owner: the API must not hold owner rights) or ``RoleNotFoundError``."""
    p = plan(role)  # validates the name
    async with engine.begin() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT rolname = current_user AS is_owner, "  # noqa: S608
                    + _RIGHTS_COLUMNS
                    + " FROM pg_roles WHERE rolname = :r"
                ),
                {"r": role},
            )
        ).first()
        if row is None:
            raise RoleNotFoundError("no such role; create it (and its password) first")
        if row.is_owner:
            raise InvalidRoleError(
                "the role is the one this command connects as (the owner); give the API its own role"
            )
        if row.rolsuper:
            raise InvalidRoleError("the role is a superuser; give the API a plain role")
        if row.rolbypassrls:
            raise InvalidRoleError("the role has BYPASSRLS; give the API a plain role")
        if row.owner_member:
            raise InvalidRoleError(
                "the role is a member of the role that owns the schema; give the API a plain role"
            )
        for sql in (*p.revokes, *p.statements):
            await conn.execute(text(sql))
    return len(p.revokes), len(p.statements)
