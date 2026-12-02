"""Reject dedupe (2026-12-01): one open rejected_row per source key and reason.

Executes migrations/sql/0007_reject_dedupe.sql as raw SQL: resolves the extra open duplicates (newest
stays; nothing is deleted) and builds a partial unique index on landing.rejected_row, in one
transaction under a SHARE ROW EXCLUSIVE lock. Deploy the new code and replace every worker FIRST.

Revision ID: 0007
Revises: 0006
"""

from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0007_reject_dedupe.sql"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
