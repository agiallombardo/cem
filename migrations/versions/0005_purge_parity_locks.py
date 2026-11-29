"""Purge / parity concurrency fixes: shadow_purge_started_at, locked purge, FOR SHARE parity trigger.

Executes migrations/sql/0005_purge_parity_locks.sql as raw SQL. The downgrade restores the 0002
definitions of the two functions and drops the column 0005 added (and its CHECK with it). It refuses
while any shadow job's purge has started but not finished: without shadow_purge_started_at that job
would look parity-eligible again although part of its hashes are gone.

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

# The 0002 definitions, verbatim in behaviour (migrations/sql/0002_ingest_control.sql).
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

CREATE OR REPLACE FUNCTION landing.purge_shadow_records(p_keep      interval DEFAULT interval '30 days',
                                                        p_batch     integer  DEFAULT 50000,
                                                        p_job_id    bigint   DEFAULT NULL,
                                                        p_after_key text     DEFAULT NULL)
RETURNS TABLE (deleted bigint, job_id bigint, last_key text)
LANGUAGE plpgsql AS $$
DECLARE
  v_job   bigint;
  v_hi    text;
  v_count bigint;
BEGIN
  IF p_keep < interval '30 days' THEN
    RAISE EXCEPTION 'shadow records are kept at least 30 days; % asked', p_keep;
  END IF;
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;

  SELECT j.job_id INTO v_job
  FROM landing.ingest_job j
  WHERE j.kind = 'shadow' AND j.finished_at IS NOT NULL AND j.shadow_purged_at IS NULL
    AND j.finished_at < now() - p_keep
    AND (p_job_id IS NULL OR j.job_id = p_job_id)
    AND NOT EXISTS (SELECT 1 FROM landing.parity_run p
                    WHERE p.status = 'running'
                      AND j.job_id IN (p.left_shadow_job_id, p.right_shadow_job_id))
  ORDER BY j.finished_at, j.job_id
  LIMIT 1;

  IF v_job IS NULL THEN
    RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
    RETURN;
  END IF;

  SELECT max(k.source_key) INTO v_hi
  FROM (SELECT r.source_key FROM landing.shadow_record r
        WHERE r.job_id = v_job AND (p_after_key IS NULL OR r.source_key > p_after_key)
        ORDER BY r.source_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
  ELSE
    DELETE FROM landing.shadow_record r
    WHERE r.job_id = v_job AND (p_after_key IS NULL OR r.source_key > p_after_key)
      AND r.source_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
  END IF;

  IF v_count < p_batch THEN
    UPDATE landing.ingest_job SET shadow_purged_at = now() WHERE ingest_job.job_id = v_job;
    RETURN QUERY SELECT v_count, v_job, NULL::text;
  ELSE
    RETURN QUERY SELECT v_count, v_job, v_hi;
  END IF;
END $$;

CREATE OR REPLACE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql AS $$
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
