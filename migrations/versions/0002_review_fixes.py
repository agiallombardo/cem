"""Review fixes: scoped rebuild claim, audit rows without staff PII, finished ingest jobs keep their attempt
record, v_feed_run_daily counts stopped batches, source_system.key_format replaces the 'salesforce' code test.

Runs two raw SQL files in two transactions (lock order: see the header of the main file):
1. migrations/sql/0002_review_fixes_key_format.sql (core.source_system.key_format), in Alembic's transaction, which
   ``autocommit_block`` then commits; its ACCESS EXCLUSIVE lock on core.source_system is released there;
2. in that autocommit block, VALIDATE CONSTRAINT on the CHECK the first file added NOT VALID (SHARE UPDATE
   EXCLUSIVE only; the column is new and constant-defaulted, so it cannot fail);
3. migrations/sql/0002_review_fixes.sql (everything else), in a new transaction, the one that stamps the version.
If step 3 fails, Alembic stays at b0001 and a re-run repeats all three: every statement is guarded.

Revision ID: b0002
Revises: b0001
"""

from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "b0002"
down_revision: str | None = "b0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
KEY_FORMAT_FILE = SQL_DIR / "0002_review_fixes_key_format.sql"
SQL_FILE = SQL_DIR / "0002_review_fixes.sql"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)

_VALIDATE_SQL = "ALTER TABLE core.source_system VALIDATE CONSTRAINT source_system_key_format_check"


def _run(path: Path) -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(path.read_text(encoding="utf-8"))


def upgrade() -> None:
    _run(KEY_FORMAT_FILE)
    with op.get_context().autocommit_block():  # commits the transaction above first
        op.execute(_VALIDATE_SQL)
    _run(SQL_FILE)  # a new transaction: no lock of the first one is held


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
