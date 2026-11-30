"""Purge / parity concurrency fixes: shadow_purge_started_at, locked purge, FOR SHARE parity trigger.

Executes migrations/sql/0005_purge_parity_locks.sql as raw SQL. The downgrade drops the two purge
functions, restores the 0002 definition of the parity trigger function and drops the column 0005
added (and its CHECK with it). Partitions already dropped stay dropped. It refuses
while any shadow job's purge has started but not finished: without shadow_purge_started_at that job
would look parity-eligible again although part of its hashes are gone.

Reachable only on a database whose head is 0005: 0006's downgrade raises (forward-fix only), so
``alembic downgrade`` from head never gets here. It exists for development databases stopped at 0005.

Revision ID: 0005
Revises: 0004
"""

from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0005_purge_parity_locks.sql"

# The 0002 state: no purge functions, the 0002 trigger function (migrations/sql/0002_ingest_control.sql),
# search path pinned as there.
_DOWNGRADE_SQL = """
SET LOCAL lock_timeout = '3s';

-- Freeze ingest_job writes (reads go on) from the guard to the DROP COLUMN, so no purge can stamp
-- shadow_purge_started_at after the guard looked; DROP COLUMN then upgrades to ACCESS EXCLUSIVE.
LOCK TABLE landing.ingest_job IN SHARE ROW EXCLUSIVE MODE;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM landing.ingest_job
             WHERE shadow_purge_started_at IS NOT NULL AND shadow_purged_at IS NULL) THEN
    RAISE EXCEPTION 'cannot downgrade 0005: a shadow job purge is in progress (shadow_purge_started_at set, shadow_purged_at NULL); finish the purge first';
  END IF;
END $$;

DROP FUNCTION landing.shadow_purge_finish(bigint);
DROP FUNCTION landing.shadow_purge_begin(interval, bigint);

CREATE OR REPLACE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM landing.ingest_job j
             WHERE j.job_id IN (NEW.left_shadow_job_id, NEW.right_shadow_job_id)
               AND j.shadow_purged_at IS NOT NULL) THEN
    RAISE EXCEPTION 'parity run refers to a shadow job whose records were purged';
  END IF;
  RETURN NEW;
END $$;

ALTER TABLE landing.ingest_job DROP COLUMN shadow_purge_started_at;
"""


# Run after the file's transaction committed (autocommit): VALIDATE takes SHARE UPDATE EXCLUSIVE
# only, so its scan of ingest_job never holds the ACCESS EXCLUSIVE lock that ADD COLUMN took. The
# column is new and all-NULL, so it cannot fail; until it runs, the NOT VALID check already guards
# every new or updated row.
_VALIDATE_SQL = (
    "ALTER TABLE landing.ingest_job VALIDATE CONSTRAINT ingest_job_shadow_purge_started_at_check"
)


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        op.execute(_VALIDATE_SQL)


def downgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(_DOWNGRADE_SQL)
