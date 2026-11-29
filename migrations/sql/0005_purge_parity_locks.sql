-- 0005 purge / parity / heartbeat concurrency fixes (database-architect review 2026-11-28, I-C1, I-C2).
-- Design record: docs/reviews/2026-11-28-database-architect-review.md.
--
-- Problems in 0002:
--   I-C1  nothing serialized purge_shadow_records with a new parity run, so a run could start against
--         a half-purged shadow job and keep bogus 'missing_*' diffs forever.
--   I-C2  two concurrent purge callers: the loser waited, deleted 0 rows, then stamped the job
--         "purged" because 0 < p_batch, leaving most rows behind and out of the purge index.
--
-- Changes:
--   1. landing.ingest_job.shadow_purge_started_at (nullable, no default: catalog-only, no rewrite),
--      with CHECK (only a finished shadow job can have one), added NOT VALID here; the wrapper
--      VALIDATEs it afterwards in its own (autocommit) step.
--   2. landing.purge_shadow_records (same signature) locks the job FOR UPDATE SKIP LOCKED, then
--      re-checks "no running parity run uses it" in a NEW statement (a fresh READ COMMITTED
--      snapshot: a parity run committed between the candidate scan's snapshot and the lock is
--      seen there; its trigger's FOR SHARE leaves no new row version, so the lock alone would not
--      catch it). A job that fails the re-check is skipped (it stays locked to commit, harmlessly)
--      and the next due job is tried. It sets shadow_purge_started_at before the first delete, and
--      stamps shadow_purged_at only when no row with a key above this batch's upper bound remains
--      (not when a batch came back short). A job whose purge started but did not finish stays
--      eligible (shadow_purged_at is still NULL).
--   3. landing.parity_refuse_purged_shadow reads the referenced shadow jobs FOR SHARE (waits for an
--      in-flight purge call, which holds the row lock) and refuses a job whose purge started or ended
--      with SQLSTATE U0001 (shadow_purged), which the application maps to HTTP 409.
--
-- Index: ingest_job_shadow_purge_idx (finished_at, job_id) WHERE kind='shadow' AND finished_at IS NOT
-- NULL AND shadow_purged_at IS NULL already serves the new eligibility predicate (a started-but-
-- unfinished job still has shadow_purged_at IS NULL), so no index is created or replaced.
--
-- Locks / deploy: ADD COLUMN takes ACCESS EXCLUSIVE on landing.ingest_job, and under Alembic's single
-- transaction it is held to commit; every worker gate, heartbeat and claim queues behind it. Deploy
-- with the ingest workers drained, or let lock_timeout (3s) abort the migration and retry it. The
-- CHECK is added NOT VALID here (no scan under the ACCESS EXCLUSIVE lock; new and updated rows are
-- checked from the start). migrations/versions/0005_purge_parity_locks.py then runs VALIDATE
-- CONSTRAINT in an autocommit block, after this transaction committed: VALIDATE takes only SHARE
-- UPDATE EXCLUSIVE (row reads and writes go on), so the scan never runs under ACCESS EXCLUSIVE.
-- CREATE OR REPLACE FUNCTION takes no table lock.
-- No BEGIN/COMMIT: migrations/versions/0005_purge_parity_locks.py runs this inside Alembic's transaction.
--
-- Re-runnable: if this transaction committed but the wrapper's VALIDATE step then failed, Alembic is
-- still at 0004 and runs this file again; every statement is a no-op the second time (ADD COLUMN IF
-- NOT EXISTS, the CHECK added only when pg_constraint lacks it, CREATE OR REPLACE FUNCTION).

SET LOCAL lock_timeout = '3s';

ALTER TABLE landing.ingest_job ADD COLUMN IF NOT EXISTS shadow_purge_started_at timestamptz;
COMMENT ON COLUMN landing.ingest_job.shadow_purge_started_at IS
  'Set by landing.purge_shadow_records before its first delete for the job (0005). A shadow job whose purge started can no longer be a parity side, even before shadow_purged_at is stamped.';
-- NOT VALID: VALIDATE runs in migrations/versions/0005_purge_parity_locks.py (autocommit, after this commits).
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
                 WHERE conrelid = 'landing.ingest_job'::regclass
                   AND conname = 'ingest_job_shadow_purge_started_at_check') THEN
    ALTER TABLE landing.ingest_job ADD CONSTRAINT ingest_job_shadow_purge_started_at_check
      CHECK (shadow_purge_started_at IS NULL OR (kind = 'shadow' AND finished_at IS NOT NULL)) NOT VALID;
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
  v_done  boolean;
  v_skip  bigint[] := '{}';
BEGIN
  IF p_keep < interval '30 days' THEN
    RAISE EXCEPTION 'shadow records are kept at least 30 days; % asked', p_keep;
  END IF;
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;
  -- The re-check below relies on each statement taking a NEW snapshot. Under REPEATABLE READ or
  -- SERIALIZABLE every statement shares the transaction's first snapshot, so a parity run committed
  -- after it stays invisible and the re-check would silently pass: refuse to run there.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'landing.purge_shadow_records must run under READ COMMITTED, not %',
      current_setting('transaction_isolation');
  END IF;

  -- The row lock is held to commit: a second purger skips this job (it takes another due job, or
  -- returns "nothing due"), and a parity run being created waits on it (see the trigger below).
  LOOP
    SELECT j.job_id INTO v_job
    FROM landing.ingest_job j
    WHERE j.kind = 'shadow' AND j.finished_at IS NOT NULL AND j.shadow_purged_at IS NULL
      AND j.finished_at < now() - p_keep
      AND (p_job_id IS NULL OR j.job_id = p_job_id)
      AND j.job_id <> ALL (v_skip)
      AND NOT EXISTS (SELECT 1 FROM landing.parity_run p
                      WHERE p.status = 'running'
                        AND j.job_id IN (p.left_shadow_job_id, p.right_shadow_job_id))
    ORDER BY j.finished_at, j.job_id
    LIMIT 1
    FOR UPDATE OF j SKIP LOCKED;

    IF v_job IS NULL THEN
      RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
      RETURN;
    END IF;

    -- Re-check under the lock, in a new statement (fresh snapshot): the NOT EXISTS above was judged
    -- on the snapshot taken before the lock, so a parity run committed in between is missed there.
    EXIT WHEN NOT EXISTS (SELECT 1 FROM landing.parity_run p
                          WHERE p.status = 'running'
                            AND v_job IN (p.left_shadow_job_id, p.right_shadow_job_id));
    v_skip := v_skip || v_job;   -- in use by a running parity run: try the next due job
  END LOOP;

  UPDATE landing.ingest_job SET shadow_purge_started_at = now()
  WHERE ingest_job.job_id = v_job AND shadow_purge_started_at IS NULL;

  -- Upper bound of this batch: the p_batch-th key after p_after_key (index range scan from there).
  SELECT max(k.source_key) INTO v_hi
  FROM (SELECT r.source_key FROM landing.shadow_record r
        WHERE r.job_id = v_job AND (p_after_key IS NULL OR r.source_key > p_after_key)
        ORDER BY r.source_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
    v_done := true;   -- nothing after p_after_key
  ELSE
    DELETE FROM landing.shadow_record r
    WHERE r.job_id = v_job AND (p_after_key IS NULL OR r.source_key > p_after_key)
      AND r.source_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    -- Done only when no key above this batch remains (a short batch proves nothing: a concurrent
    -- caller may have deleted rows, and the job row lock does not stop a writer of shadow_record).
    v_done := NOT EXISTS (SELECT 1 FROM landing.shadow_record r
                          WHERE r.job_id = v_job AND r.source_key > v_hi);
  END IF;

  IF v_done THEN
    UPDATE landing.ingest_job SET shadow_purged_at = now() WHERE ingest_job.job_id = v_job;
    RETURN QUERY SELECT v_count, v_job, NULL::text;   -- job done; caller continues with p_job_id NULL
  ELSE
    RETURN QUERY SELECT v_count, v_job, v_hi;
  END IF;
END $$;

CREATE OR REPLACE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  j record;
BEGIN
  -- Lock first, test after: a row lock that waits for a purge call re-reads the committed version,
  -- whereas a WHERE on the purge columns would be judged on the old version and skip the wait.
  FOR j IN
    SELECT i.job_id, i.shadow_purge_started_at, i.shadow_purged_at
    FROM landing.ingest_job i
    WHERE i.job_id IN (NEW.left_shadow_job_id, NEW.right_shadow_job_id)
    ORDER BY i.job_id
    FOR SHARE
  LOOP
    IF j.shadow_purge_started_at IS NOT NULL OR j.shadow_purged_at IS NOT NULL THEN
      RAISE EXCEPTION 'parity run refers to a shadow job whose records were purged'
        USING ERRCODE = 'U0001';   -- shadow_purged: cem maps it to ShadowPurgedError (HTTP 409)
    END IF;
  END LOOP;
  RETURN NEW;
END $$;
