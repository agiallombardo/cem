"""Backlog trigger and chained-ticket index (round-4 review fixes).

Refuses first (catalog reads only, before any DDL) when a role can UPDATE core.ticket but cannot SELECT
core.norm_status: the new core.queue_ticket_rebuild() is SECURITY INVOKER and reads core.norm_status on every
UPDATE of core.ticket, so that role's writes would fail with 42501 the moment this commits. The error names the
roles (names only) and the GRANT to run; the version stays at b0002. Superusers, the table owner and roles that
are members of the owner are not checked.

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

# Roles that can UPDATE core.ticket (table- or column-level) and cannot SELECT core.norm_status. Catalog reads
# only: no lock, no DDL, one statement (pooler-safe).
_UNGRANTED_WRITERS_SQL = """
SELECT r.rolname FROM pg_roles r
WHERE NOT r.rolsuper
  AND r.rolname !~ '^pg_'
  AND NOT pg_has_role(r.oid, (SELECT relowner FROM pg_class WHERE oid = 'core.ticket'::regclass), 'MEMBER')
  AND has_any_column_privilege(r.oid, 'core.ticket', 'UPDATE')
  AND NOT has_table_privilege(r.oid, 'core.norm_status', 'SELECT')
ORDER BY r.rolname
"""


def _refuse_writers_without_norm_status_select() -> None:
    roles = [r[0] for r in op.get_bind().execute(sa.text(_UNGRANTED_WRITERS_SQL)).all()]
    if roles:
        raise CommandError(
            "0003 refused: these roles can UPDATE core.ticket but cannot SELECT core.norm_status, which the "
            "new core.queue_ticket_rebuild() reads on every UPDATE of core.ticket (their writes would fail "
            f"with 42501): {', '.join(roles)}. Run GRANT SELECT ON core.norm_status TO <role> for each "
            "(README, 'Migration b0003'), then `cem db upgrade` again; the version stays at b0002"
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
