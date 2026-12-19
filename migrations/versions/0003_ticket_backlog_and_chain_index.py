"""Backlog trigger and chained-ticket index (round-4 review fixes).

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


def upgrade() -> None:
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
