-- 0002 ingest control — schema addition approved by the owner 2026-11-28; designed and reviewed with
-- the database-architect skill (decision log in docs/superpowers/specs/2026-11-28-ingest-control-schema.md).
-- Adds new tables in `landing` only; no existing table is altered.
--
-- NOT YET DEPLOYED: edited in place during the 2026-11-29 cold-review rounds. Any development
-- database that applied an earlier copy must be recreated (alembic sees the revision as applied
-- and would keep the old function bodies and CHECKs). After the first deployment, changes ship as
-- new migrations only.
--
-- Supports the ingest framework: job queue and scheduling (leases, retries, coalescing), per-page
-- checkpoints, pause / resume / cancel, backfill windows, shadow runs and parity comparisons.
-- Parity and shadow tables hold keys and hashes only, never payload content (design §2 anti-goals).
--
-- Conventions follow 0001: identity keys, timestamptz in UTC, text + CHECK enums, set_updated_at,
-- and the statement-level utc_guard on every table (checked by core.v_missing_utc_guard).
-- Locks: every statement creates a new, empty table. The foreign keys to landing.feed,
-- landing.load_batch and core.source_system take SHARE ROW EXCLUSIVE on those tables, and that lock
-- is held until this migration's transaction commits (migrations/env.py runs one transaction per
-- migration): writers of landing.feed and landing.load_batch wait for the rest of this file, which
-- creates empty objects only and is quick. lock_timeout bounds the wait for the locks.
--
-- Search path: every function here pins SET search_path = pg_catalog, pg_temp and qualifies the
-- objects it uses (a caller's search_path cannot redirect it to a planted object).
-- No BEGIN/COMMIT here: migrations/versions/0002_ingest_control.py runs this inside Alembic's transaction.

SET LOCAL lock_timeout = '5s';

-- ---- jobs -------------------------------------------------------------------------------------
-- One row per unit of ingest work. A job may span several load_batch rows (pause then resume), linked
-- through landing.ingest_job_batch.
--
-- lane groups kinds that must not run at the same time for one feed: scheduled and manual runs are the
-- same delta work (a manual start coalesces into a queued scheduled job), backfill, shadow and parity
-- each have their own lane. At most one active job per feed and lane (ingest_job_active_uq).
-- Workers claim with FOR UPDATE SKIP LOCKED and hold a lease; no advisory locks, because the
-- transaction-mode pooler does not keep session state (shadow_partition_ensure serializes on the
-- job row instead).
CREATE TABLE landing.ingest_job (
  job_id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind               text NOT NULL CHECK (kind IN ('scheduled','manual','backfill','shadow','parity')),
  lane               text GENERATED ALWAYS AS (CASE WHEN kind IN ('scheduled','manual') THEN 'delta' ELSE kind END) STORED,
  source_system_id   smallint NOT NULL,
  entity             text NOT NULL,
  status             text NOT NULL DEFAULT 'queued'
                       CHECK (status IN ('queued','running','paused','succeeded','failed','cancelled')),
  -- Pause or cancel asked for; the worker honours it between pages and clears it in the same update.
  control_request    text CHECK (control_request IN ('pause','cancel')),
  control_requested_by text CHECK (length(control_requested_by) BETWEEN 1 AND 200),
  priority           smallint NOT NULL DEFAULT 100,      -- higher runs first; backfill defaults lower (app)
  requested_by       text NOT NULL CHECK (length(requested_by) BETWEEN 1 AND 200),  -- person or 'scheduler'
  params             jsonb NOT NULL DEFAULT '{}'::jsonb, -- loader options; parity sides; never content
  start_watermark    text,                               -- manual override of where to start
  window_from        timestamptz,                        -- backfill window, inclusive
  window_to          timestamptz,                        -- backfill window, exclusive
  not_before         timestamptz NOT NULL DEFAULT now(), -- retry backoff and delayed starts
  lease_owner        text,                               -- worker id holding the job
  lease_until        timestamptz,                        -- expired lease = reclaimable
  attempts           smallint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts       smallint NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
  last_error         text,
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now(),
  started_at         timestamptz,
  finished_at        timestamptz,
  shadow_purged_at   timestamptz,                        -- shadow job whose shadow_record rows were purged
  FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed (source_system_id, entity),
  CHECK (shadow_purged_at IS NULL OR (kind = 'shadow' AND finished_at IS NOT NULL)),
  CHECK ((kind = 'backfill') = (window_from IS NOT NULL AND window_to IS NOT NULL)),
  CHECK (window_from IS NULL OR window_from < window_to),
  CHECK (status <> 'running' OR (lease_owner IS NOT NULL AND lease_until IS NOT NULL)),
  CHECK ((status IN ('succeeded','failed','cancelled')) = (finished_at IS NOT NULL)),
  CHECK (control_request IS NULL OR status IN ('queued','running')),
  CHECK ((control_request IS NULL) = (control_requested_by IS NULL)),
  CHECK (start_watermark IS NULL OR kind IN ('manual','shadow'))
);

CREATE TRIGGER ingest_job_updated_at BEFORE UPDATE ON landing.ingest_job
FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- A finished job is history: its status cannot change again. A retry puts a running job back to
-- queued with a later not_before; it never reopens a terminal row.
CREATE FUNCTION landing.ingest_job_refuse_reopen() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF OLD.status IN ('succeeded','failed','cancelled') AND NEW.status IS DISTINCT FROM OLD.status THEN
    RAISE EXCEPTION 'ingest job % is % and cannot become %', OLD.job_id, OLD.status, NEW.status;
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER ingest_job_refuse_reopen BEFORE UPDATE OF status ON landing.ingest_job
FOR EACH ROW EXECUTE FUNCTION landing.ingest_job_refuse_reopen();

-- One active job per feed and lane: enforces coalescing and stops the scheduler double-queuing.
CREATE UNIQUE INDEX ingest_job_active_uq ON landing.ingest_job (source_system_id, entity, lane)
  WHERE status IN ('queued','running','paused');
-- Worker claim, any source: queued and due, highest priority first, oldest first (the claim's
-- anchor row: ORDER BY priority DESC, not_before, job_id in cem.ingestion.jobs._CLAIM).
CREATE INDEX ingest_job_claim_idx ON landing.ingest_job (priority DESC, not_before, job_id)
  WHERE status = 'queued';
-- Worker claim of a bundle: queued jobs of one source system.
CREATE INDEX ingest_job_claim_source_idx ON landing.ingest_job (source_system_id, priority DESC, not_before, job_id)
  WHERE status = 'queued';
-- Lease recovery: the running jobs (few), filtered on lease_until. lease_until is not indexed, so a
-- heartbeat that only moves it is a HOT update.
CREATE INDEX ingest_job_lease_idx ON landing.ingest_job (job_id) WHERE status = 'running';
-- Job history of a feed, newest first (API list, scheduler "last run" checks). Also serves the feed FK.
CREATE INDEX ingest_job_feed_idx ON landing.ingest_job (source_system_id, entity, created_at DESC, job_id DESC);
-- The retry hold-off probe (cem.ingestion.jobs._FEED_STATES) reads a feed's newest DELTA jobs
-- (lane = 'delta'). ingest_job_feed_idx also holds the backfill, shadow and parity jobs, which are
-- kept forever and can outnumber the delta ones, so a LIMIT 16 over it can walk past many of them.
-- This partial index holds only the delta lane: the probe reads at most RECENT_JOBS entries.
CREATE INDEX ingest_job_feed_delta_idx ON landing.ingest_job (source_system_id, entity, created_at DESC, job_id DESC)
  WHERE lane = 'delta';
-- All jobs newest first with a status filter (API list, status summary). Not partial: the API list
-- filters on any status, terminal ones included.
CREATE INDEX ingest_job_status_idx ON landing.ingest_job (status, created_at DESC, job_id DESC);
-- The API list without a status filter (PG17 has no skip scan, so the indexes above cannot serve
-- it): all jobs, one kind, or one source system, newest first.
CREATE INDEX ingest_job_created_idx ON landing.ingest_job (created_at DESC, job_id DESC);
CREATE INDEX ingest_job_kind_idx ON landing.ingest_job (kind, created_at DESC, job_id DESC);
CREATE INDEX ingest_job_source_idx ON landing.ingest_job (source_system_id, created_at DESC, job_id DESC);
-- Shadow jobs whose hashes are still held, oldest finished first (shadow purge).
CREATE INDEX ingest_job_shadow_purge_idx ON landing.ingest_job (finished_at, job_id)
  WHERE kind = 'shadow' AND finished_at IS NOT NULL AND shadow_purged_at IS NULL;

-- Job history is kept forever (owner, 2026-11-28): jobs, their batch links and parity results are
-- never deleted or truncated. Only shadow_record is purged (partition drop, migration 0005).
CREATE FUNCTION landing.refuse_delete() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are kept forever and cannot be deleted', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

-- Which load_batch rows a job produced. A job paused and resumed has one batch per run segment.
CREATE TABLE landing.ingest_job_batch (
  load_batch_id bigint PRIMARY KEY REFERENCES landing.load_batch,
  job_id        bigint NOT NULL REFERENCES landing.ingest_job,
  segment       integer  NOT NULL CHECK (segment >= 1),   -- 1 for the first run, 2 after the first resume ...
  UNIQUE (job_id, segment)                                -- also serves the job_id FK
);

-- ---- checkpoints ------------------------------------------------------------------------------
-- The resume point of a job, written in the same transaction as each page's landing writes, so a crash
-- resumes after the last committed page. The feed's own landing.source_cursor moves only when a
-- delta job succeeds; backfill, shadow and parity jobs never move it.
CREATE TABLE landing.ingest_checkpoint (
  job_id        bigint PRIMARY KEY REFERENCES landing.ingest_job,
  page_token    text,                              -- opaque next-page token from the source
  watermark     text,                              -- highest watermark seen so far in this job
  window_cursor timestamptz,                       -- backfill: start of the next chunk to load
  pages_done    integer NOT NULL DEFAULT 0 CHECK (pages_done >= 0),
  rows_done     bigint  NOT NULL DEFAULT 0 CHECK (rows_done >= 0),
  updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TRIGGER ingest_checkpoint_updated_at BEFORE UPDATE ON landing.ingest_checkpoint
FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- ---- shadow runs ------------------------------------------------------------------------------
-- A shadow job fetches and hashes a feed but writes nothing to landing or core. This holds what it saw.
-- Keys and hashes only. projection_hash is the hash of the loader's parity projection, when it has one.
--
-- Partitioned LIST (job_id), one partition per shadow job (landing.shadow_record_j<job_id>), so
-- retention is DETACH PARTITION CONCURRENTLY + DROP TABLE instead of a batched DELETE of tens of
-- millions of rows (design doc section 13). There is NO DEFAULT partition (DETACH ... CONCURRENTLY
-- errors while one exists), and NO foreign key to ingest_job: a partition clones the FK, and
-- attaching or dropping a partition with an FK takes SHARE ROW EXCLUSIVE on landing.ingest_job, the
-- hottest table (it would block every heartbeat, claim and page update while it waits). Integrity
-- instead: partitions are created only by landing.shadow_partition_ensure for an existing shadow
-- job, ingest_job rows are never deleted (keep_forever), and a partition holds only its own job_id.
-- A row of a job without a partition fails with SQLSTATE 23514 ("no partition of relation found").
CREATE TABLE landing.shadow_record (
  job_id          bigint NOT NULL,                 -- no FK: see above
  source_key      text NOT NULL,
  payload_hash    bytea NOT NULL,
  projection_hash bytea,
  is_deleted      boolean NOT NULL DEFAULT false,
  seen_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, source_key)                 -- also serves "all keys of a shadow run", ordered
) PARTITION BY LIST (job_id);

-- Creates (idempotently) the partition of one running shadow job. The shadow run calls it in its own
-- short transaction before the first page. CREATE TABLE standalone + CHECK + ATTACH PARTITION: ATTACH
-- takes SHARE UPDATE EXCLUSIVE on the parent (readers and writers of other partitions go on) and
-- skips the validation scan thanks to the CHECK, where CREATE TABLE ... PARTITION OF would take
-- ACCESS EXCLUSIVE on the parent. The function-level lock_timeout bounds the wait (behind a running
-- DETACH ... CONCURRENTLY, say): a timeout is a transient, retryable failure of the run (55P03; the
-- worker defers the job without counting an attempt). Two callers for one job (a reclaim overlapping
-- the old owner's ensure) are serialized on the job row, FOR NO KEY UPDATE, held to the end of the
-- caller's transaction: no advisory lock (no session state across a transaction-mode pooler), and
-- the job's kind / finished state is re-checked under the lock.
CREATE FUNCTION landing.shadow_partition_ensure(p_job_id bigint) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET lock_timeout = '5s' AS $$
DECLARE
  v_name text;
  v_rel  regclass;
BEGIN
  -- Lock the job row first (NO KEY UPDATE: it conflicts with another ensure and with the runner's
  -- gate, not with the foreign-key checks of the checkpoint / batch-link inserts).
  PERFORM 1 FROM landing.ingest_job j
  WHERE j.job_id = p_job_id AND j.kind = 'shadow' AND j.finished_at IS NULL
  FOR NO KEY UPDATE;
  IF p_job_id IS NULL OR NOT FOUND THEN
    RAISE EXCEPTION 'job % is not a running shadow job: no shadow_record partition is created for it', p_job_id;
  END IF;
  v_name := format('shadow_record_j%s', p_job_id);

  v_rel := to_regclass(format('landing.%I', v_name));
  IF v_rel IS NOT NULL AND EXISTS (SELECT 1 FROM pg_inherits i
                                   WHERE i.inhrelid = v_rel
                                     AND i.inhparent = 'landing.shadow_record'::regclass) THEN
    RETURN;   -- attached already
  END IF;

  -- Not attached: create what is missing (a standalone table left by an earlier attempt is reused).
  IF v_rel IS NULL THEN
    EXECUTE format('CREATE TABLE landing.%I (LIKE landing.shadow_record INCLUDING DEFAULTS INCLUDING INDEXES)', v_name);
    v_rel := to_regclass(format('landing.%I', v_name));
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = v_rel AND conname = v_name || '_job_id_chk') THEN
    EXECUTE format('ALTER TABLE landing.%I ADD CONSTRAINT %I CHECK (job_id = %s)', v_name, v_name || '_job_id_chk', p_job_id);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = v_rel AND tgname = 'utc_guard') THEN
    EXECUTE format('CREATE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', v_name);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = v_rel AND tgname = 'refuse_truncate') THEN
    EXECUTE format('CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', v_name);
  END IF;
  EXECUTE format('ALTER TABLE landing.shadow_record ATTACH PARTITION landing.%I FOR VALUES IN (%s)', v_name, p_job_id);
END $$;

-- ---- parity ---------------------------------------------------------------------------------------
-- One comparison of two sides. A side is either a feed's current landing state or a shadow job.
-- Two different feeds (legacy vs new system) are compared through a named key map in the loader code.
CREATE TABLE landing.parity_run (
  parity_id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id                  bigint NOT NULL UNIQUE REFERENCES landing.ingest_job,
  left_source_system_id   smallint NOT NULL,
  left_entity             text NOT NULL,
  left_shadow_job_id      bigint REFERENCES landing.ingest_job,   -- NULL = current landing state
  right_source_system_id  smallint NOT NULL,
  right_entity            text NOT NULL,
  right_shadow_job_id     bigint REFERENCES landing.ingest_job,
  compare_mode            text NOT NULL CHECK (compare_mode IN ('payload_hash','projection_hash')),
  key_map                 text,                    -- registered key-map name; NULL = keys compared as-is
  status                  text NOT NULL DEFAULT 'running' CHECK (status IN ('running','completed','failed')),
  matched                 bigint NOT NULL DEFAULT 0 CHECK (matched >= 0),
  missing_left            bigint NOT NULL DEFAULT 0 CHECK (missing_left >= 0),
  missing_right           bigint NOT NULL DEFAULT 0 CHECK (missing_right >= 0),
  differing               bigint NOT NULL DEFAULT 0 CHECK (differing >= 0),
  error                   text,
  -- The run stopped at CEM_INGEST_PARITY_MAX_DIFFS: parity_diff holds only the first diffs found
  -- (the run is 'failed'; its counts are those of the slices committed before it stopped).
  truncated               boolean NOT NULL DEFAULT false,
  started_at              timestamptz NOT NULL DEFAULT now(),
  finished_at             timestamptz,
  FOREIGN KEY (left_source_system_id, left_entity)   REFERENCES landing.feed (source_system_id, entity),
  FOREIGN KEY (right_source_system_id, right_entity) REFERENCES landing.feed (source_system_id, entity),
  CHECK ((status = 'running') = (finished_at IS NULL)),
  CHECK (left_shadow_job_id IS DISTINCT FROM right_shadow_job_id OR left_shadow_job_id IS NULL),
  CHECK (NOT (left_shadow_job_id IS NULL AND right_shadow_job_id IS NULL
              AND left_source_system_id = right_source_system_id AND left_entity = right_entity))
);

CREATE INDEX parity_run_left_shadow_idx  ON landing.parity_run (left_shadow_job_id)  WHERE left_shadow_job_id IS NOT NULL;
CREATE INDEX parity_run_right_shadow_idx ON landing.parity_run (right_shadow_job_id) WHERE right_shadow_job_id IS NOT NULL;
-- Parity history between two feeds, newest first. Also serves the left feed FK.
CREATE INDEX parity_run_feeds_idx ON landing.parity_run
  (left_source_system_id, left_entity, right_source_system_id, right_entity, started_at DESC);
CREATE INDEX parity_run_right_feed_idx ON landing.parity_run (right_source_system_id, right_entity);

-- One row per key that did not match. Matched keys are only counted. With a key map, left_key and
-- right_key are each side's own key; a key missing on one side has NULL there.
CREATE TABLE landing.parity_diff (
  parity_diff_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  parity_id      bigint NOT NULL REFERENCES landing.parity_run,
  diff_kind      text NOT NULL CHECK (diff_kind IN ('missing_left','missing_right','hash_differs')),
  left_key       text,
  right_key      text,
  left_hash      bytea,
  right_hash     bytea,
  CHECK (CASE diff_kind
           WHEN 'missing_left'  THEN left_key IS NULL AND left_hash IS NULL
                                     AND right_key IS NOT NULL AND right_hash IS NOT NULL
           WHEN 'missing_right' THEN right_key IS NULL AND right_hash IS NULL
                                     AND left_key IS NOT NULL AND left_hash IS NOT NULL
           ELSE left_key IS NOT NULL AND right_key IS NOT NULL
                AND left_hash IS NOT NULL AND right_hash IS NOT NULL AND left_hash <> right_hash
         END),
  UNIQUE NULLS NOT DISTINCT (parity_id, left_key, right_key)  -- a re-run of the compare cannot duplicate
);

-- Diffs of one run, paged by id, optionally filtered by kind.
CREATE INDEX parity_diff_page_idx ON landing.parity_diff (parity_id, diff_kind, parity_diff_id);

-- ---- parity bookkeeping ------------------------------------------------------------------------
-- One row per committed slice of a parity run. A slice's diffs, its counts and this row commit in one
-- transaction, so a resumed run skips slices that have a row and never re-counts one. The run's totals
-- are the sums over its slices, each counted in that slice's own snapshot (no mixed snapshots).
CREATE TABLE landing.parity_slice (
  parity_id     bigint   NOT NULL REFERENCES landing.parity_run,
  slice_no      integer  NOT NULL CHECK (slice_no >= 0),
  lo_key        text,                               -- inclusive; NULL = unbounded
  hi_key        text,                               -- exclusive; NULL = unbounded
  left_count    bigint   NOT NULL CHECK (left_count >= 0),
  right_count   bigint   NOT NULL CHECK (right_count >= 0),
  matched       bigint   NOT NULL CHECK (matched >= 0),
  missing_left  bigint   NOT NULL CHECK (missing_left >= 0),
  missing_right bigint   NOT NULL CHECK (missing_right >= 0),
  differing     bigint   NOT NULL CHECK (differing >= 0),
  done_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (parity_id, slice_no),
  CHECK (lo_key IS NULL OR hi_key IS NULL OR lo_key < hi_key)
);

-- Scratch for parity through a named key map: each left key with the right key the map gives it.
-- Loaded in batches across transactions, so a run is resumable; then diffed in key-range slices like
-- the identity path. UNLOGGED: it is rebuilt from the left side if lost (crash or failover). The
-- pairs of a run that ended are deleted in key batches (landing.purge_parity_pairs, driven by the
-- worker right after the run and by the daily maintenance), never in one statement. Keys and hashes only.
CREATE UNLOGGED TABLE landing.parity_pair (
  parity_id  bigint NOT NULL,                       -- no FK: unlogged tables cannot reference logged ones
  left_key   text   NOT NULL,
  right_key  text,                                  -- NULL = the map has no right key for it
  left_hash  bytea  NOT NULL,
  PRIMARY KEY (parity_id, left_key)
);
-- A key map must be one-to-one: two left keys mapped to one right key are refused here. Also serves
-- the compare slices, which are right-key ranges (a range scan of this index per slice).
CREATE UNIQUE INDEX parity_pair_right_uq ON landing.parity_pair (parity_id, right_key) WHERE right_key IS NOT NULL;
-- Left keys the map has no right key for (all missing_right), sliced in left-key ranges.
CREATE INDEX parity_pair_unmapped_idx ON landing.parity_pair (parity_id, left_key) WHERE right_key IS NULL;

-- A parity run cannot outlive its job: when a parity job reaches a terminal status while its run is
-- still 'running' (cancelled while queued or paused, failed by lease reclaim, or ended without
-- finishing the compare), the run is closed 'failed' in the same transaction. Its scratch pairs are
-- NOT deleted here (this fires inside claim and cancel transactions; a run may hold tens of millions
-- of pairs): landing.purge_parity_pairs removes the pairs of closed runs in key batches.
CREATE FUNCTION landing.parity_close_with_job() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  UPDATE landing.parity_run
  SET status = 'failed', finished_at = now(),
      error = COALESCE(error, 'parity job ended ' || NEW.status || ' before the comparison finished')
  WHERE job_id = NEW.job_id AND status = 'running';
  RETURN NULL;
END $$;

-- ---- parity scratch purge ------------------------------------------------------------------------
-- Deletes up to p_batch pairs of ONE closed run (status 'completed' or 'failed'; a running run keeps
-- its pairs, it may resume) in left-key order after p_after_key and returns (deleted, parity_id,
-- last_key): the calling contract of landing.purge_full_compare_seen. Pass parity_id and last_key
-- back while last_key is not NULL; stop when parity_id is NULL. Driven from the pair table (a loose
-- index scan over its distinct parity ids), not from parity_run, which grows forever.
CREATE FUNCTION landing.purge_parity_pairs(p_batch integer DEFAULT 50000,
                                           p_parity_id bigint DEFAULT NULL,
                                           p_after_key text DEFAULT NULL)
RETURNS TABLE (deleted bigint, parity_id bigint, last_key text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
-- Custom plans only: a generic plan (plpgsql switches after five calls) cannot use the
-- (p_after_key IS NULL OR left_key > p_after_key) predicates as index bounds, so every batch would
-- rescan the run from its first key.
SET plan_cache_mode = force_custom_plan AS $$
DECLARE
  v_run   bigint;
  v_hi    text;
  v_count bigint;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;

  IF p_parity_id IS NOT NULL THEN
    -- A named run (every call after the first of a drain): read its status by primary key and let
    -- the keyset probe below, from p_after_key, find the keys. The loose index scan in the other
    -- branch would restart at the run's lowest left_key and walk every dead index entry of the
    -- batches already deleted (nothing vacuums between them): quadratic in the run's size.
    SELECT r.parity_id INTO v_run FROM landing.parity_run r
    WHERE r.parity_id = p_parity_id AND r.status <> 'running';
  ELSE
    WITH RECURSIVE held(parity_id) AS (
      SELECT min(x.parity_id) FROM landing.parity_pair x
      UNION ALL
      SELECT (SELECT min(x.parity_id) FROM landing.parity_pair x WHERE x.parity_id > h.parity_id)
      FROM held h WHERE h.parity_id IS NOT NULL
    )
    SELECT h.parity_id INTO v_run
    FROM held h
    JOIN landing.parity_run r ON r.parity_id = h.parity_id
    WHERE r.status <> 'running'
    ORDER BY h.parity_id
    LIMIT 1;
  END IF;

  IF v_run IS NULL THEN
    IF p_parity_id IS NOT NULL THEN
      -- The named run has nothing left (its last batch drained exactly), or is still running:
      -- report it finished so the caller moves on instead of reading "nothing due".
      RETURN QUERY SELECT 0::bigint, p_parity_id, NULL::text;
    ELSE
      RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
    END IF;
    RETURN;
  END IF;

  SELECT max(k.left_key) INTO v_hi
  FROM (SELECT x.left_key FROM landing.parity_pair x
        WHERE x.parity_id = v_run AND (p_after_key IS NULL OR x.left_key > p_after_key)
        ORDER BY x.left_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
  ELSE
    DELETE FROM landing.parity_pair x
    WHERE x.parity_id = v_run AND (p_after_key IS NULL OR x.left_key > p_after_key)
      AND x.left_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
  END IF;

  IF v_count < p_batch THEN
    RETURN QUERY SELECT v_count, v_run, NULL::text;
  ELSE
    RETURN QUERY SELECT v_count, v_run, v_hi;
  END IF;
END $$;

CREATE TRIGGER parity_close_with_job AFTER UPDATE OF status ON landing.ingest_job
FOR EACH ROW
WHEN (NEW.kind = 'parity' AND NEW.status IN ('succeeded','failed','cancelled')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION landing.parity_close_with_job();

-- ---- shadow purge ------------------------------------------------------------------------------
-- Shadow hashes are scratch: kept 30 days after their shadow job finishes, then dropped (owner,
-- 2026-11-28). The purge is DETACH PARTITION CONCURRENTLY + DROP TABLE of the job's partition, in
-- three steps driven by the caller (migration 0005: landing.shadow_purge_begin, the DETACH statement,
-- landing.shadow_purge_finish). Parity results survive the purge: parity_diff holds its own keys and hashes.

-- A parity run cannot start against a shadow job whose hashes were purged.
CREATE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM landing.ingest_job j
             WHERE j.job_id IN (NEW.left_shadow_job_id, NEW.right_shadow_job_id)
               AND j.shadow_purged_at IS NOT NULL) THEN
    RAISE EXCEPTION 'parity run refers to a shadow job whose records were purged';
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER parity_refuse_purged_shadow BEFORE INSERT ON landing.parity_run
FOR EACH ROW EXECUTE FUNCTION landing.parity_refuse_purged_shadow();

-- ---- UTC guard and keep-forever guards on the new tables ---------------------------------------
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['ingest_job','ingest_job_batch','ingest_checkpoint',
                           'shadow_record','parity_run','parity_diff','parity_slice','parity_pair'] LOOP
    EXECUTE format('CREATE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', t);
  END LOOP;
  FOREACH t IN ARRAY ARRAY['ingest_job','ingest_job_batch','parity_run','parity_diff','parity_slice'] LOOP
    EXECUTE format('CREATE TRIGGER keep_forever BEFORE DELETE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete()', t);
    EXECUTE format('CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', t);
  END LOOP;
END $$;

-- ---- status summary ------------------------------------------------------------------------------
CREATE VIEW landing.v_ingest_status AS
SELECT
  count(*) FILTER (WHERE status = 'queued')                              AS queued,
  count(*) FILTER (WHERE status = 'queued' AND not_before <= now())      AS queued_due,
  count(*) FILTER (WHERE status = 'running')                             AS running,
  count(*) FILTER (WHERE status = 'paused')                              AS paused,
  count(*) FILTER (WHERE status = 'running' AND lease_until < now())     AS expired_leases,
  now() - min(created_at) FILTER (WHERE status = 'queued' AND not_before <= now()) AS oldest_due_age
FROM landing.ingest_job
WHERE status IN ('queued','running','paused');
