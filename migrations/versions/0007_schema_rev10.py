"""Hub schema revision 10 (2026-11-27 draft): cut-over windows, per-statement rebuild queue, http(s) URL checks.

Executes migrations/sql/0007_schema_rev10.sql as raw SQL, in this order: (1) read-only pre-flight, (2) the
unique index the new core.merge_customer infers with ON CONFLICT (CONCURRENTLY, before the file commits),
(3) the file, (4) the remaining indexes (CONCURRENTLY) and one VALIDATE per table, all in autocommit after the
file's transaction committed. See the header of the SQL file for what changes, the locks and the re-run rules.

Revision ID: 0007
Revises: 0006
"""

from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0007_schema_rev10.sql"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)

# ---- pre-flight (read-only) --------------------------------------------------------------------
# Rows the new CHECKs would refuse. The error names table.column and a count, never a value.
URL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("core.source_system", "record_url_template"),
    ("core.source_identity", "source_url"),
    ("core.ticket", "source_url"),
    ("core.alert", "source_url"),
    ("core.deal", "source_url"),
    ("core.sold_line", "source_url"),
    ("core.automation_rule", "source_url"),
    ("core.health_finding", "source_url"),
    ("core.journey_event", "source_url"),
)
URL_VIOLATION_SQL = (
    "SELECT count(*) FROM {table} WHERE {col} IS NOT NULL AND {col} !~* '^https?://'"
)
# Queue rows the conversion in the SQL file cannot fix: a day-scope row without an identity that names
# a customer, and an all_sold row that names a target (the new target checks refuse both).
QUEUE_UNFIXABLE_SQL = (
    "SELECT count(*) FROM summary.rebuild_queue "
    "WHERE (scope IN ('ticket_day', 'alert_day') AND source_identity_id IS NULL AND customer_id IS NOT NULL) "
    "OR (scope = 'all_sold' AND (source_identity_id IS NOT NULL OR customer_id IS NOT NULL))"
)
# Groups of open proposals for one (identity, customer): identity_link_open_proposal_uq refuses them.
DUPLICATE_PROPOSAL_SQL = (
    "SELECT count(*) FROM (SELECT 1 FROM core.identity_link "
    "WHERE link_status = 'proposed' AND valid_to IS NULL "
    "GROUP BY source_identity_id, customer_id HAVING count(*) > 1) d"
)

# ---- indexes, built CONCURRENTLY (no SHARE lock, loaders keep writing; cannot run in a transaction) ----
# (schema, table, name, definition, marker): marker is a text of the NEW definition that an index of the
# same name from an earlier revision lacks (None: an existing valid index of that name is the right one).
UNIQUE_INDEX = (
    "core",
    "identity_link",
    "identity_link_open_proposal_uq",
    "(source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL",
    None,
)
_INDEXES: tuple[tuple[str, str, str, str, str | None], ...] = (
    (
        "core",
        "source_identity",
        "source_identity_sfkey_idx",
        "(lower(core.sf_id18(source_key)))",
        None,
    ),
    (
        "summary",
        "rebuild_queue",
        "rebuild_queue_scope_day_idx",
        "(scope, queued_xid, from_day) WHERE processed_at IS NULL",
        None,
    ),
    (
        "summary",
        "rebuild_queue",
        "rebuild_queue_done_idx",
        "(processed_at) WHERE processed_at IS NOT NULL",
        None,
    ),
    (
        "summary",
        "rebuild_queue",
        "rebuild_queue_identity_idx",
        "(source_identity_id, queued_xid) WHERE processed_at IS NULL AND source_identity_id IS NOT NULL",
        "queued_xid",
    ),
    (
        "summary",
        "rebuild_queue",
        "rebuild_queue_customer_idx",
        "(customer_id, queued_xid) WHERE processed_at IS NULL AND customer_id IS NOT NULL",
        "queued_xid",
    ),
    (
        "landing",
        "load_batch",
        "load_batch_success_idx",
        "(source_system_id, entity, finished_at DESC NULLS LAST) WHERE status = 'succeeded'",
        "NULLS LAST",
    ),
)
_OLD_INDEXES = (("summary", "rebuild_queue_ticket_day_idx"),)
_INDEX_STATE_SQL = (
    "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i "
    "JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = :name AND c.relnamespace = CAST(:schema AS regnamespace)"
)

# One ALTER per table, all that table's clauses in it: one lock, one scan. Run after the file's
# transaction committed: VALIDATE takes SHARE UPDATE EXCLUSIVE only. Until then the NOT VALID checks
# already guard every new or updated row.
_VALIDATE: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("core.source_system", ("source_system_record_url_template_check",)),
    ("core.source_identity", ("source_identity_source_url_check",)),
    ("core.ticket", ("ticket_source_url_check",)),
    ("core.alert", ("alert_source_url_check",)),
    ("core.deal", ("deal_source_url_check",)),
    ("core.sold_line", ("sold_line_source_url_check",)),
    ("core.automation_rule", ("automation_rule_source_url_check",)),
    ("core.health_finding", ("health_finding_source_url_check",)),
    ("core.journey_event", ("journey_event_source_url_check",)),
    (
        "summary.rebuild_queue",
        ("rebuild_queue_scope_check", "rebuild_queue_check", "rebuild_queue_check1"),
    ),
)


def _preflight() -> None:
    bind = op.get_bind()
    problems: list[str] = []
    for table, col in URL_COLUMNS:
        n = bind.execute(sa.text(URL_VIOLATION_SQL.format(table=table, col=col))).scalar_one()
        if n:
            problems.append(f"{table}.{col}: {n} row(s) are not an http(s) URL")
    n = bind.execute(sa.text(QUEUE_UNFIXABLE_SQL)).scalar_one()
    if n:
        problems.append(
            f"summary.rebuild_queue: {n} row(s) name a customer or identity the new scope checks refuse"
        )
    n = bind.execute(sa.text(DUPLICATE_PROPOSAL_SQL)).scalar_one()
    if n:
        problems.append(f"core.identity_link: {n} group(s) of duplicate open proposals")
    if problems:
        raise CommandError(
            "0007 pre-flight: " + "; ".join(problems) + "; see README 'Deploying migrations'"
        )


def _build_index(
    schema: str, table: str, name: str, definition: str, marker: str | None, *, unique: bool = False
) -> None:
    """CREATE INDEX CONCURRENTLY IF NOT EXISTS; first drop an invalid leftover of an interrupted build
    and an index of an earlier revision under the same name (its definition lacks `marker`)."""
    state = (
        op.get_bind().execute(sa.text(_INDEX_STATE_SQL), {"name": name, "schema": schema}).first()
    )
    if state is not None:
        valid, indexdef = state
        if not valid or (marker is not None and marker not in indexdef):
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {schema}.{name}")
    try:
        op.execute(
            f"CREATE {'UNIQUE ' if unique else ''}INDEX CONCURRENTLY IF NOT EXISTS {name} "
            f"ON {schema}.{table} {definition}"
        )
    except Exception:
        # A failed concurrent build leaves an invalid index behind: drop it (best effort) and re-raise.
        with suppress(Exception):
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {schema}.{name}")
        raise


def upgrade() -> None:
    _preflight()
    with op.get_context().autocommit_block():
        # The new core.merge_customer infers this index with ON CONFLICT: it must exist before the file
        # commits. A duplicate that appeared after the pre-flight fails the build here.
        schema, table, name, definition, marker = UNIQUE_INDEX
        _build_index(schema, table, name, definition, marker, unique=True)
    # autocommit_block restored the connection to transaction mode (psycopg opens the transaction with
    # the first statement): the file must run inside one, its SET LOCAL and the lock block need it.
    raw = op.get_bind().connection.driver_connection
    if raw.autocommit:  # type: ignore[union-attr]
        raise CommandError("0007: the SQL file would run outside a transaction")
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        # No session-level SET / RESET here: behind the transaction-mode pooler consecutive autocommit
        # statements can land on different backends (see 0003). Every statement below runs on the
        # server's defaults: CREATE INDEX CONCURRENTLY and VALIDATE take SHARE UPDATE EXCLUSIVE only and
        # block no writer; the index steps wait for transactions older than their snapshot (database-wide),
        # so run it in a quiet window; a re-run is safe.
        for schema, table, name, definition, marker in _INDEXES:
            _build_index(schema, table, name, definition, marker)
        for schema, name in _OLD_INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {schema}.{name}")
        for table, constraints in _VALIDATE:
            clauses = ", ".join(f"VALIDATE CONSTRAINT {c}" for c in constraints)
            op.execute(f"ALTER TABLE {table} {clauses}")


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
