"""Backlog trigger and chained-ticket index (round-4 review fixes).

Refuses first (catalog reads only, before any DDL) when a role can UPDATE core.ticket but cannot SELECT
core.norm_status: the new core.queue_ticket_rebuild() is SECURITY INVOKER and reads core.norm_status on every
UPDATE of core.ticket, so that role's writes would fail with 42501 the moment this commits. The error names the
roles (names only) and the GRANT to run; the version stays at b0002. Every non-superuser role is checked, the
table owner included (it must be able to read core.norm_status too); the built-in pg_* roles are not. The right
needed is SELECT on the columns the trigger reads (code, is_open), table-level or column-level, own or inherited
(a group role that holds UPDATE is named too: grant it to that role). When PUBLIC holds UPDATE on core.ticket
and cannot read them, the error says so once and suggests GRANT ... TO PUBLIC instead of listing every role.

Executes migrations/sql/0003_ticket_backlog_trigger.sql as raw SQL (replaces core.queue_ticket_rebuild), then,
in autocommit after that transaction committed, migrations/sql/0003_ticket_chain_identity_idx.sql
(CREATE INDEX CONCURRENTLY, which cannot run in a transaction). In the transaction that stamps the version the
index must exist and be valid, or the migration raises and a re-run repairs it. Neither step uses an extension:
0003 applies the same whether or not the optional extensions were enabled.

Revision ID: b0003
Revises: b0002
"""

from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError

revision: str = "b0003"
down_revision: str | None = "b0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
FUNCTION_FILE = SQL_DIR / "0003_ticket_backlog_trigger.sql"
INDEX_FILE = SQL_DIR / "0003_ticket_chain_identity_idx.sql"
INDEX_NAME = "ticket_chain_identity_idx"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)

# A build interrupted earlier leaves an INVALID index of the same name, which IF NOT EXISTS would skip.
_INVALID_INDEX_SQL = (
    "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = :name AND c.relnamespace = 'core'::regnamespace AND NOT i.indisvalid"
)
_VALID_INDEX_SQL = (
    "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = :name AND c.relnamespace = 'core'::regnamespace "
    "AND i.indrelid = 'core.ticket'::regclass AND i.indisvalid"
)

# One row: whether PUBLIC can UPDATE core.ticket without reading the two columns the trigger reads
# (core.norm_status code and is_open: the right may be column-level), and the non-superuser roles (the owner
# included) that can. Catalog reads only: no lock, no DDL, one statement (pooler-safe).
_UNGRANTED_WRITERS_SQL = """
SELECT
  has_any_column_privilege('public', 'core.ticket', 'UPDATE')
    AND NOT (has_column_privilege('public', 'core.norm_status', 'code', 'SELECT')
             AND has_column_privilege('public', 'core.norm_status', 'is_open', 'SELECT')) AS via_public,
  COALESCE((
    SELECT array_agg(r.rolname ORDER BY r.rolname) FROM pg_roles r
    WHERE NOT r.rolsuper
      AND r.rolname !~ '^pg_'
      AND has_any_column_privilege(r.oid, 'core.ticket', 'UPDATE')
      AND NOT (has_column_privilege(r.oid, 'core.norm_status', 'code', 'SELECT')
               AND has_column_privilege(r.oid, 'core.norm_status', 'is_open', 'SELECT'))
  ), CAST('{}' AS name[])) AS roles
"""

_WHY = (
    "which the new core.queue_ticket_rebuild() reads on every UPDATE of core.ticket (their writes would fail "
    "with 42501)"
)
_THEN = "(README, 'Migration b0003'), then `cem db upgrade` again; the version stays at b0002"


def _refuse_writers_without_norm_status_select() -> None:
    via_public, roles = op.get_bind().execute(sa.text(_UNGRANTED_WRITERS_SQL)).one()
    if via_public:
        raise CommandError(
            "b0003 refused: PUBLIC can UPDATE core.ticket but cannot SELECT core.norm_status, "
            f"{_WHY}. Run GRANT SELECT ON core.norm_status TO PUBLIC {_THEN}"
        )
    if roles:
        raise CommandError(
            "b0003 refused: these roles can UPDATE core.ticket (directly or through a group role) but cannot "
            f"SELECT core.norm_status, {_WHY}: {', '.join(roles)}. Run GRANT SELECT ON core.norm_status TO <role> "
            f"for each, a group role that holds the UPDATE included {_THEN}"
        )


def upgrade() -> None:
    _refuse_writers_without_norm_status_select()
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(FUNCTION_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        # No session-level SET here: behind the transaction-mode pooler consecutive autocommit statements can
        # land on different backends. CREATE INDEX CONCURRENTLY takes SHARE UPDATE EXCLUSIVE only
        # and blocks no writer; it waits for every transaction older than its snapshot, database-wide: run it
        # in a quiet window. A re-run is safe.
        bind = op.get_bind()
        if bind.execute(sa.text(_INVALID_INDEX_SQL), {"name": INDEX_NAME}).first() is not None:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS core.{INDEX_NAME}")
        op.execute(INDEX_FILE.read_text(encoding="utf-8"))
    # Back in the migration's transaction, the one that stamps the version: the index must be there.
    if op.get_bind().execute(sa.text(_VALID_INDEX_SQL), {"name": INDEX_NAME}).first() is None:
        raise CommandError(
            f"0003 is not complete: core.{INDEX_NAME} is missing or invalid; "
            "the version stays at b0002, run `cem db upgrade` again"
        )


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
