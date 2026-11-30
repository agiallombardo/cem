"""Ingest control (approved 2026-11-28): job queue, checkpoints, shadow runs, parity.

Executes migrations/sql/0002_ingest_control.sql as raw SQL, like the baseline. New tables in the
`landing` schema only; nothing existing is altered.

Revision ID: 0002
Revises: 0001
"""

from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0002_ingest_control.sql"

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
