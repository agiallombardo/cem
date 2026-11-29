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


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))


def downgrade() -> None:
    raise NotImplementedError("never rolled back: nothing is dropped")
