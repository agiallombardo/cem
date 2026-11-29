-- 0004 full_compare — deletion detection for loaders whose source can list every live record but
-- cannot say which were deleted. Designed with the database-architect skill (2026-11-28); design
-- record: docs/superpowers/specs/2026-11-28-ingest-control-schema.md, section 10.
--
-- NOT YET DEPLOYED: edited in place during the 2026-11-29 cold-review rounds. Any development
-- database that applied an earlier copy must be recreated (alembic sees the revision as applied
-- and would keep the old function bodies and CHECKs). After the first deployment, changes ship as
-- new migrations only.
--
-- A full_compare run pages through the whole source like a delta, writing every key it sees into
-- landing.full_compare_seen. After the last page it sweeps landing.source_record_current for the
-- feed in key order, one slice per transaction: a live key that was not seen, and was last received
-- before the run began, gets a deleted version (design §7: nothing is hard-deleted; a vanished record
-- is marked and stops counting).
--
-- Seen keys are UNLOGGED scratch (tens of millions of keys per run; no WAL). A crash or failover
-- empties them whole. The pass writes a sentinel seen key '' in its first page's transaction (a
-- restart deletes it first); landing.full_compare_state is LOGGED and holds the number of keys
-- recorded. seen_count > 0 with no sentinel row left means the seen set was lost, so the runner (and
-- every sweep slice, see landing.full_compare_sweep) restarts the run from its first page instead of
-- sweeping with an incomplete seen set, which would mark live records deleted.
--
-- New tables only; no existing object is altered. Locks: FKs to landing.ingest_job take SHARE ROW
-- EXCLUSIVE on it, held until this migration's transaction commits (one transaction per migration,
-- migrations/env.py); the file creates empty objects only, so that is brief. Every plpgsql function
-- pins SET search_path = pg_catalog, pg_temp; landing.empty_payload_hash is the one documented
-- exception (see there). No BEGIN/COMMIT: the Alembic runner owns the transaction.

SET LOCAL lock_timeout = '5s';

-- ---- state (one row per full_compare job, kept forever with the job) -------------------------
CREATE TABLE landing.full_compare_state (
  job_id          bigint PRIMARY KEY REFERENCES landing.ingest_job,
  started_at      timestamptz NOT NULL DEFAULT now(),  -- keys received at or after this are never swept
  phase           text NOT NULL DEFAULT 'paging' CHECK (phase IN ('paging','sweep','done')),
  seen_count      bigint NOT NULL DEFAULT 0 CHECK (seen_count >= 0),    -- distinct keys in full_compare_seen
  live_count      bigint CHECK (live_count >= 0),       -- live current keys at sweep start
  candidate_count bigint CHECK (candidate_count >= 0),  -- of those, not seen: what the sweep would mark
  deleted_count   bigint NOT NULL DEFAULT 0 CHECK (deleted_count >= 0),
  sweep_after_key text,                                 -- sweep resumes after this key
  restarts        smallint NOT NULL DEFAULT 0 CHECK (restarts >= 0),    -- runs restarted after losing seen keys
  updated_at      timestamptz NOT NULL DEFAULT now(),
  CHECK (phase = 'paging' OR (live_count IS NOT NULL AND candidate_count IS NOT NULL)),
  CHECK (candidate_count IS NULL OR live_count IS NULL OR candidate_count <= live_count),
  CHECK (deleted_count <= COALESCE(candidate_count, deleted_count))
);

CREATE TRIGGER full_compare_state_updated_at BEFORE UPDATE ON landing.full_compare_state
FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- ---- seen keys (scratch) ------------------------------------------------------------------------
CREATE UNLOGGED TABLE landing.full_compare_seen (
  job_id     bigint NOT NULL,          -- no FK: an unlogged table cannot reference a logged one
  source_key text   NOT NULL,
  PRIMARY KEY (job_id, source_key)     -- serves the anti-join and the keyset purge
);

-- The deleted version's payload: an empty object. Its hash equals the Python side's
-- payload_hash({}) (sha256 of the canonical JSON '{}'), so a source that later reports the record as
-- deleted with an empty payload is recognised as unchanged, and a record that comes back differs.
-- Deliberately NOT pinned: a SET clause stops inlining, and inlined this IMMUTABLE constant folds
-- into the sweep's UPDATE / INSERT once instead of being called per row. It references only
-- schema-qualified pg_catalog functions, so the caller's search_path cannot redirect it.
CREATE FUNCTION landing.empty_payload_hash() RETURNS bytea
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT pg_catalog.sha256(pg_catalog.convert_to('{}', 'UTF8')) $$;

-- ---- sweep start: how much would be marked -----------------------------------------------------
-- live: current keys of the feed not deleted and last received before the run began.
-- missing: those not in the seen set. The runner compares missing/live with its safety ratio before
-- any key is marked. One anti-join scan over the feed's current rows.
CREATE FUNCTION landing.full_compare_candidates(p_job_id bigint, p_source_system_id smallint,
                                                p_entity text, p_started_before timestamptz)
RETURNS TABLE (live bigint, missing bigint)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT count(*),
         count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                                            WHERE s.job_id = p_job_id AND s.source_key = c.source_key))
  FROM landing.source_record_current c
  WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
    AND NOT c.is_deleted AND c.last_received_at < p_started_before
$$;

-- ---- one sweep slice ------------------------------------------------------------------------------
-- Scans up to p_batch current keys of the feed after p_after_key (all current keys, deleted or not,
-- so the keyset walk is a plain PK range scan), marks the unseen live ones deleted, and returns
-- (marked, scanned, last_key). last_key NULL means the feed is fully swept. Marked rows are locked
-- and re-checked, so a concurrent writer that just changed a key wins. The caller runs one slice per
-- transaction and stores last_key in full_compare_state in the same transaction.
--
-- Every slice re-checks, in its own transaction and before marking anything (cold review,
-- 2026-11-29), so no caller path can sweep unsafely:
--   * the job's state is in phase 'sweep'                                  else SQLSTATE CF003;
--   * the seen keys are still there: a crash or failover empties the UNLOGGED table whole, so
--     seen_count > 0 with no seen row left means they were lost           -> SQLSTATE CF001 (restart);
--   * the pass saw something (seen_count > 0 when the feed has live keys) -> SQLSTATE CF002 (refused);
--   * the stored share to mark is within the limit given by the caller (p_max_delete_ratio, or at
--     most p_always_allow keys whatever the share)                        -> SQLSTATE CF002 (refused).
CREATE FUNCTION landing.full_compare_sweep(p_job_id bigint, p_source_system_id smallint, p_entity text,
                                           p_load_batch_id bigint, p_started_before timestamptz,
                                           p_after_key text, p_batch integer,
                                           p_max_delete_ratio numeric DEFAULT 0.2,  -- = setting default
                                           p_always_allow bigint DEFAULT 0)
RETURNS TABLE (marked bigint, scanned bigint, last_key text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
-- Custom plans only: after five executions plpgsql would switch to a generic plan, where the
-- (p_after_key IS NULL OR key > p_after_key) predicates are no index bound and every slice would
-- scan from the start of the feed. (cold review round 2, N2)
SET plan_cache_mode = force_custom_plan AS $$
DECLARE
  v_last    text;
  v_scanned bigint;
  v_marked  bigint;
  v_state   landing.full_compare_state%ROWTYPE;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;
  IF p_max_delete_ratio IS NULL OR p_max_delete_ratio <= 0 OR p_max_delete_ratio > 1
     OR p_always_allow IS NULL OR p_always_allow < 0 THEN
    RAISE EXCEPTION 'p_max_delete_ratio must be in (0, 1] and p_always_allow >= 0';
  END IF;

  SELECT * INTO v_state FROM landing.full_compare_state fs WHERE fs.job_id = p_job_id FOR SHARE;
  IF NOT FOUND OR v_state.phase <> 'sweep' THEN
    RAISE EXCEPTION 'full_compare job % is not in its sweep phase', p_job_id USING ERRCODE = 'CF003';
  END IF;
  -- The pass writes a sentinel seen key '' in its first page's transaction; a restart deletes it
  -- first. Its absence while keys were counted means the seen set is not whole.
  IF v_state.seen_count > 0
     AND NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                     WHERE s.job_id = p_job_id AND s.source_key = '') THEN
    RAISE EXCEPTION 'full_compare job %: seen keys were lost (crash or failover); the pass must restart',
      p_job_id USING ERRCODE = 'CF001';
  END IF;
  IF v_state.live_count > 0 AND v_state.seen_count = 0 THEN
    RAISE EXCEPTION 'full_compare job %: the source listed nothing but % live records exist; nothing marked',
      p_job_id, v_state.live_count USING ERRCODE = 'CF002';
  END IF;
  IF v_state.candidate_count > p_always_allow
     AND v_state.candidate_count::numeric > p_max_delete_ratio * v_state.live_count THEN
    RAISE EXCEPTION 'full_compare job %: % of % live records would be marked deleted, above the limit',
      p_job_id, v_state.candidate_count, v_state.live_count USING ERRCODE = 'CF002';
  END IF;

  SELECT max(k.source_key), count(*) INTO v_last, v_scanned
  FROM (SELECT c.source_key FROM landing.source_record_current c
        WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
          AND (p_after_key IS NULL OR c.source_key > p_after_key)
        ORDER BY c.source_key LIMIT p_batch) k;

  IF v_scanned = 0 THEN
    RETURN QUERY SELECT 0::bigint, 0::bigint, NULL::text;
    RETURN;
  END IF;

  WITH doomed AS (
    SELECT c.source_key
    FROM landing.source_record_current c
    WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
      AND (p_after_key IS NULL OR c.source_key > p_after_key) AND c.source_key <= v_last
      AND NOT c.is_deleted AND c.last_received_at < p_started_before
      AND NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                      WHERE s.job_id = p_job_id AND s.source_key = c.source_key)
    FOR UPDATE OF c
  ),
  upd AS (
    UPDATE landing.source_record_current c
    SET is_deleted = true, payload_hash = landing.empty_payload_hash(), last_received_at = now()
    FROM doomed d
    WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity AND c.source_key = d.source_key
      AND NOT c.is_deleted AND c.last_received_at < p_started_before   -- re-checked after the lock
    RETURNING c.source_key
  )
  INSERT INTO landing.source_record (source_system_id, entity, source_key, load_batch_id,
                                     payload, payload_hash, is_deleted, source_updated_at)
  SELECT p_source_system_id, p_entity, u.source_key, p_load_batch_id,
         '{}'::jsonb, landing.empty_payload_hash(), true, NULL
  FROM upd u;
  GET DIAGNOSTICS v_marked = ROW_COUNT;

  IF v_scanned < p_batch THEN
    RETURN QUERY SELECT v_marked, v_scanned, NULL::text;   -- last slice
  ELSE
    RETURN QUERY SELECT v_marked, v_scanned, v_last;
  END IF;
END $$;

-- ---- seen-key purge ---------------------------------------------------------------------------------
-- Seen keys are needed only until the sweep ends. Deletes up to p_batch seen keys of one job whose
-- state is 'done' or whose job is finished (succeeded, failed, cancelled), in key order after
-- p_after_key, and returns (deleted, job_id, last_key) — the same calling contract as
-- landing.purge_parity_pairs: pass job_id and last_key back while last_key is not NULL; stop when
-- job_id is NULL. A job still queued, running or paused keeps its keys (it may resume).
CREATE FUNCTION landing.purge_full_compare_seen(p_batch integer DEFAULT 50000,
                                                p_job_id bigint DEFAULT NULL,
                                                p_after_key text DEFAULT NULL)
RETURNS TABLE (deleted bigint, job_id bigint, last_key text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
SET plan_cache_mode = force_custom_plan AS $$   -- see full_compare_sweep: keeps the key bounds usable
DECLARE
  v_job   bigint;
  v_hi    text;
  v_count bigint;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;

  IF p_job_id IS NOT NULL THEN
    -- A named job (every call after the first of a drain): read its state by primary key. The loose
    -- index scan below would restart at the job's lowest key and walk every dead index entry of the
    -- batches already deleted (nothing vacuums between them).
    SELECT j.job_id INTO v_job
    FROM landing.ingest_job j
    LEFT JOIN landing.full_compare_state st ON st.job_id = j.job_id
    WHERE j.job_id = p_job_id AND (st.phase = 'done' OR j.status IN ('succeeded','failed','cancelled'));
  ELSE
    -- Driven from the seen table (a loose index scan over its distinct job ids), not from
    -- full_compare_state, which grows forever: the cost is the number of jobs that still hold keys.
    WITH RECURSIVE held(job_id) AS (
      SELECT min(x.job_id) FROM landing.full_compare_seen x
      UNION ALL
      SELECT (SELECT min(x.job_id) FROM landing.full_compare_seen x WHERE x.job_id > h.job_id)
      FROM held h WHERE h.job_id IS NOT NULL
    )
    SELECT h.job_id INTO v_job
    FROM held h
    JOIN landing.ingest_job j ON j.job_id = h.job_id
    LEFT JOIN landing.full_compare_state st ON st.job_id = h.job_id
    WHERE st.phase = 'done' OR j.status IN ('succeeded','failed','cancelled')
    ORDER BY h.job_id
    LIMIT 1;
  END IF;

  IF v_job IS NULL THEN
    IF p_job_id IS NOT NULL THEN
      -- The named job has nothing left (its last batch drained exactly): report it finished so the
      -- caller moves on to the next job instead of reading "nothing due".
      RETURN QUERY SELECT 0::bigint, p_job_id, NULL::text;
    ELSE
      RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
    END IF;
    RETURN;
  END IF;

  SELECT max(k.source_key) INTO v_hi
  FROM (SELECT x.source_key FROM landing.full_compare_seen x
        WHERE x.job_id = v_job AND (p_after_key IS NULL OR x.source_key > p_after_key)
        ORDER BY x.source_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
  ELSE
    DELETE FROM landing.full_compare_seen x
    WHERE x.job_id = v_job AND (p_after_key IS NULL OR x.source_key > p_after_key)
      AND x.source_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
  END IF;

  IF v_count < p_batch THEN
    RETURN QUERY SELECT v_count, v_job, NULL::text;
  ELSE
    RETURN QUERY SELECT v_count, v_job, v_hi;
  END IF;
END $$;

-- ---- guards -------------------------------------------------------------------------------------
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['full_compare_state','full_compare_seen'] LOOP
    EXECUTE format('CREATE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', t);
  END LOOP;
END $$;

-- The state row is part of the job's history, which is kept forever (owner, 2026-11-28).
CREATE TRIGGER keep_forever BEFORE DELETE ON landing.full_compare_state
FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();
CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.full_compare_state
FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();
