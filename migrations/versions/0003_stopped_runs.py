"""Stopped runs (approved 2026-11-28): load_batch status 'stopped'; feed health ignores backfills.

Executes migrations/sql/0003_stopped_runs.sql as raw SQL. Widens one CHECK on landing.load_batch and
replaces landing.v_feed_health with the same columns, then (autocommit, after that transaction
committed) builds the partial index the view's last-success lookup uses CONCURRENTLY and validates
the CHECK.

Revision ID: 0003
Revises: 0002
"""

from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0003_stopped_runs.sql"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)


# Run after the file's transaction committed (autocommit): VALIDATE takes SHARE UPDATE EXCLUSIVE
# only, so its scan of load_batch never runs under the ACCESS EXCLUSIVE lock that DROP / ADD
# CONSTRAINT took (loaders keep writing). Widening the allowed set cannot fail; until it runs, the
# NOT VALID check already guards every new or updated row.
_VALIDATE_SQL = "ALTER TABLE landing.load_batch VALIDATE CONSTRAINT load_batch_status_check"

# The feed's last success (v_feed_health): non-backfill succeeded runs, newest finished first. Built
# CONCURRENTLY (no SHARE lock on load_batch, so loaders keep writing); that cannot run in a
# transaction, hence here. A build interrupted earlier leaves an INVALID index of the same name,
# which IF NOT EXISTS would skip: drop it first.
_INDEX_NAME = "load_batch_last_success_idx"
_INDEX_SQL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX_NAME} "
    "ON landing.load_batch (source_system_id, entity, finished_at DESC NULLS LAST) "
    "WHERE status = 'succeeded' AND load_kind <> 'backfill'"
)
_INVALID_INDEX_SQL = (
    "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = 'load_batch_last_success_idx' "
    "AND c.relnamespace = 'landing'::regnamespace AND NOT i.indisvalid"
)


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        # No session-level SET / RESET here: behind the transaction-mode pooler consecutive
        # autocommit statements can land on different backends, so a SET could stick on a pooled
        # backend (and leak into worker / API / purge transactions) while a RESET missed it. Every
        # statement below runs on the server's defaults: CREATE INDEX CONCURRENTLY and VALIDATE take
        # SHARE UPDATE EXCLUSIVE only and block no writer; the index step waits for transactions
        # older than its snapshot (database-wide), so run it in a quiet window; a re-run is safe.
        if op.get_bind().execute(sa.text(_INVALID_INDEX_SQL)).first() is not None:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS landing.{_INDEX_NAME}")
        op.execute(_INDEX_SQL)
        op.execute(_VALIDATE_SQL)


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
