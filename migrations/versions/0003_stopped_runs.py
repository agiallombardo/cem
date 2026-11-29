"""Stopped runs (approved 2026-11-28): load_batch status 'stopped'; feed health ignores backfills.

Executes migrations/sql/0003_stopped_runs.sql as raw SQL. Widens one CHECK on landing.load_batch and
replaces landing.v_feed_health with the same columns.

Revision ID: 0003
Revises: 0002
"""

from collections.abc import Sequence
from pathlib import Path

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


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        op.execute(_VALIDATE_SQL)


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
