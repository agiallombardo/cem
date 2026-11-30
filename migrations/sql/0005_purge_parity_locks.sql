-- 0005 purge / parity / heartbeat concurrency fixes (database-architect review, 2026-11-28, I-C1, I-C2),
-- and the shadow purge as a partition drop (design doc section 13).
--
-- NOT YET DEPLOYED: edited in place during the 2026-11-29 cold-review rounds. Any development
-- database that applied an earlier copy must be recreated (alembic sees the revision as applied
-- and would keep the old function bodies and CHECKs). After the first deployment, changes ship as
-- new migrations only.
--
-- Problems in the first draft of the shadow purge (a batched DELETE):
--   I-C1  nothing serialized the purge with a new parity run, so a run could start against a
--         half-purged shadow job and keep bogus 'missing_*' diffs forever.
--   I-C2  two concurrent purge callers: the loser waited, deleted 0 rows, then stamped the job
--         "purged" because 0 < p_batch, leaving most rows behind and out of the purge index.
--   D2    a batched DELETE of tens of millions of rows leaves dead tuples and index bloat behind.
--         landing.shadow_record is now partitioned by job_id (0002), so retention drops a partition.
--
-- Changes:
--   1. landing.ingest_job.shadow_purge_started_at (nullable, no default: catalog-only, no rewrite),
--      with CHECK (only a finished shadow job can have one), added NOT VALID here; the wrapper
--      VALIDATEs it afterwards in its own (autocommit) step.
--   2. The purge is three steps, driven by the caller (scheduler maintenance, `cem ingest purge-shadow`):
--        landing.shadow_purge_begin   locks the oldest due job FOR UPDATE SKIP LOCKED, re-checks "no
--                                     running parity run uses it" in a NEW statement (a fresh READ
--                                     COMMITTED snapshot: a parity run committed between the candidate
--                                     scan's snapshot and the lock is seen there; its trigger's FOR
--                                     SHARE leaves no new row version, so the lock alone would not
--                                     catch it), skips a job that fails the re-check and tries the next,
--                                     sets shadow_purge_started_at and reports the partition's state
--                                     (attached, detach_pending, detached, absent). The 30-day floor and
--                                     the READ COMMITTED check stay. A job whose purge started but did
--                                     not finish is still due (shadow_purged_at is NULL): it resumes.
--        DETACH PARTITION ... CONCURRENTLY (or ... FINALIZE after an interrupted detach), one
--                                     autocommit statement run by the caller: it cannot run in a
--                                     transaction block or a function.
--        landing.shadow_purge_finish  drops the detached table and stamps shadow_purged_at.
--      landing.purge_shadow_records (the batched DELETE) no longer exists.
--   3. landing.parity_refuse_purged_shadow reads the referenced shadow jobs FOR SHARE (waits for an
--      in-flight begin call, which holds the row lock) and refuses a job whose purge started or ended
--      with SQLSTATE U0001 (shadow_purged), which the application maps to HTTP 409.
--
-- Index: ingest_job_shadow_purge_idx (finished_at, job_id) WHERE kind='shadow' AND finished_at IS NOT
-- NULL AND shadow_purged_at IS NULL already serves the new eligibility predicate (a started-but-
-- unfinished job still has shadow_purged_at IS NULL), so no index is created or replaced.
--
-- Locks / deploy: ADD COLUMN takes ACCESS EXCLUSIVE on landing.ingest_job, held until this
-- migration's transaction commits (one transaction per migration, migrations/env.py); every worker
-- gate, heartbeat and claim queues behind it. Deploy
-- with the ingest workers drained, or let lock_timeout (3s) abort the migration and retry it. The
-- CHECK is added NOT VALID here (no scan under the ACCESS EXCLUSIVE lock; new and updated rows are
-- checked from the start). migrations/versions/0005_purge_parity_locks.py then runs VALIDATE
-- CONSTRAINT in an autocommit block, after this transaction committed: VALIDATE takes only SHARE
-- UPDATE EXCLUSIVE (row reads and writes go on), so the scan never runs under ACCESS EXCLUSIVE.
-- CREATE OR REPLACE FUNCTION takes no table lock. Every function pins SET search_path = pg_catalog,
-- pg_temp (as in 0002; the downgrade's copy in the wrapper does too). Run time locks: DETACH
-- CONCURRENTLY takes SHARE UPDATE EXCLUSIVE on the parent and the partition and blocks no row read or
-- write; DROP TABLE takes ACCESS EXCLUSIVE on the detached table only.
-- No BEGIN/COMMIT: migrations/versions/0005_purge_parity_locks.py runs this inside Alembic's transaction.
--
-- Re-runnable: if this transaction committed but the wrapper's VALIDATE step then failed, Alembic is
-- still at 0004 and runs this file again; every statement is a no-op the second time (ADD COLUMN IF
-- NOT EXISTS, the CHECK added only when pg_constraint lacks it, CREATE OR REPLACE FUNCTION).

SET LOCAL lock_timeout = '3s';

ALTER TABLE landing.ingest_job ADD COLUMN IF NOT EXISTS shadow_purge_started_at timestamptz;
COMMENT ON COLUMN landing.ingest_job.shadow_purge_started_at IS
  'Set by landing.shadow_purge_begin when the purge of the job starts (0005). A shadow job whose purge started can no longer be a parity side, even before shadow_purged_at is stamped.';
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

-- Step 1 of the shadow purge. Picks the oldest due shadow job, locks it, marks the purge started and
-- reports its partition. The caller then runs step 2 (below) and step 3, landing.shadow_purge_finish.
CREATE OR REPLACE FUNCTION landing.shadow_purge_begin(p_keep   interval DEFAULT interval '30 days',
                                                      p_job_id bigint   DEFAULT NULL)
RETURNS TABLE (job_id bigint, partition_name text, state text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_job  bigint;
  v_name text;
  v_skip bigint[] := '{}';
BEGIN
  IF p_keep < interval '30 days' THEN
    RAISE EXCEPTION 'shadow records are kept at least 30 days; % asked', p_keep;
  END IF;
  -- The re-check below relies on each statement taking a NEW snapshot. Under REPEATABLE READ or
  -- SERIALIZABLE every statement shares the transaction's first snapshot, so a parity run committed
  -- after it stays invisible and the re-check would silently pass: refuse to run there.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'landing.shadow_purge_begin must run under READ COMMITTED, not %',
      current_setting('transaction_isolation');
  END IF;

  -- The row lock is held to commit: a second purger skips this job (it takes another due job, or
  -- gets no row), and a parity run being created waits on it (see the trigger below).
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
      RETURN;   -- nothing is due
    END IF;

    -- Re-check under the lock, in a new statement (fresh snapshot): the NOT EXISTS above was judged
    -- on the snapshot taken before the lock, so a parity run committed in between is missed there.
    EXIT WHEN NOT EXISTS (SELECT 1 FROM landing.parity_run p
                          WHERE p.status = 'running'
                            AND v_job IN (p.left_shadow_job_id, p.right_shadow_job_id));
    v_skip := v_skip || v_job;   -- in use by a running parity run: try the next due job
  END LOOP;

  -- From here a new parity run against this job is refused (landing.parity_refuse_purged_shadow).
  -- A job whose purge started earlier but did not finish is still due: this call resumes it.
  UPDATE landing.ingest_job SET shadow_purge_started_at = now()
  WHERE ingest_job.job_id = v_job AND shadow_purge_started_at IS NULL;

  v_name := format('shadow_record_j%s', v_job);
  RETURN QUERY
  SELECT v_job, v_name,
         CASE WHEN i.inhrelid IS NOT NULL AND i.inhdetachpending THEN 'detach_pending'
              WHEN i.inhrelid IS NOT NULL THEN 'attached'
              WHEN c.oid IS NOT NULL THEN 'detached'
              ELSE 'absent' END
  FROM (SELECT 1) AS one
  LEFT JOIN pg_class c ON c.relname = v_name AND c.relnamespace = 'landing'::regnamespace
  LEFT JOIN pg_inherits i ON i.inhrelid = c.oid AND i.inhparent = 'landing.shadow_record'::regclass;
END $$;

-- Step 2 is not a function: DETACH PARTITION ... CONCURRENTLY cannot run in a transaction block or a
-- function. The caller runs, in autocommit, exactly one statement, built from the integer job_id:
--   state 'attached':       ALTER TABLE landing.shadow_record DETACH PARTITION landing.shadow_record_j<N> CONCURRENTLY
--   state 'detach_pending': ALTER TABLE landing.shadow_record DETACH PARTITION landing.shadow_record_j<N> FINALIZE
--   state 'detached' or 'absent': nothing.
-- It takes SHARE UPDATE EXCLUSIVE on the parent and the partition, waits for transactions with older
-- snapshots, and blocks no row read or write.

-- Step 3: requires the purge to have started and the partition to be detached or gone, drops the
-- detached table and stamps the job. Returns the rows removed: pg_class.reltuples (an estimate), or
-- an exact count when the table was never analyzed (reltuples = -1). Idempotent: a job already
-- stamped returns 0.
CREATE OR REPLACE FUNCTION landing.shadow_purge_finish(p_job_id bigint) RETURNS bigint
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET lock_timeout = '5s' AS $$
DECLARE
  v_started timestamptz;
  v_purged  timestamptz;
  v_name    text := format('shadow_record_j%s', p_job_id);
  v_rel     regclass;
  v_rows    bigint := 0;
  v_est     real;
BEGIN
  SELECT j.shadow_purge_started_at, j.shadow_purged_at INTO v_started, v_purged
  FROM landing.ingest_job j
  WHERE j.job_id = p_job_id AND j.kind = 'shadow'
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'job % is not a shadow job', p_job_id;
  END IF;
  IF v_purged IS NOT NULL THEN
    RETURN 0;
  END IF;
  IF v_started IS NULL THEN
    RAISE EXCEPTION 'the purge of shadow job % was not started (landing.shadow_purge_begin)', p_job_id;
  END IF;

  v_rel := to_regclass(format('landing.%I', v_name));
  IF v_rel IS NOT NULL THEN
    IF EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = v_rel) THEN
      RAISE EXCEPTION 'partition % of shadow job % is still attached or detaching: detach it first', v_name, p_job_id;
    END IF;
    SELECT c.reltuples INTO v_est FROM pg_class c WHERE c.oid = v_rel;
    IF v_est >= 0 THEN
      v_rows := v_est::bigint;
    ELSE
      EXECUTE format('SELECT count(*) FROM landing.%I', v_name) INTO v_rows;
    END IF;
    EXECUTE format('DROP TABLE landing.%I', v_name);
  END IF;

  UPDATE landing.ingest_job SET shadow_purged_at = clock_timestamp() WHERE ingest_job.job_id = p_job_id;
  RETURN v_rows;
END $$;

CREATE OR REPLACE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
