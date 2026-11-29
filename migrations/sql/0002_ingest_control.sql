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
-- landing.load_batch and core.source_system take SHARE ROW EXCLUSIVE on those tables for an instant;
-- lock_timeout bounds the wait.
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
-- transaction-mode pooler does not keep session state.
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
LANGUAGE plpgsql AS $$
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
-- Worker claim, any source: queued and due, highest priority first, oldest first.
CREATE INDEX ingest_job_claim_idx ON landing.ingest_job (priority DESC, not_before, job_id)
  WHERE status = 'queued';
-- Worker claim of a bundle: queued jobs of one source system.
CREATE INDEX ingest_job_claim_source_idx ON landing.ingest_job (source_system_id, priority DESC, not_before, job_id)
  WHERE status = 'queued';
-- Lease recovery: running jobs whose lease has lapsed.
CREATE INDEX ingest_job_lease_idx ON landing.ingest_job (lease_until) WHERE status = 'running';
-- Job history of a feed, newest first (API list, scheduler "last run" checks). Also serves the feed FK.
CREATE INDEX ingest_job_feed_idx ON landing.ingest_job (source_system_id, entity, created_at DESC, job_id DESC);
-- All jobs newest first with a status filter (API list, status summary).
CREATE INDEX ingest_job_status_idx ON landing.ingest_job (status, created_at DESC, job_id DESC);
-- Shadow jobs whose hashes are still held, oldest finished first (shadow purge).
CREATE INDEX ingest_job_shadow_purge_idx ON landing.ingest_job (finished_at, job_id)
  WHERE kind = 'shadow' AND finished_at IS NOT NULL AND shadow_purged_at IS NULL;

-- Job history is kept forever (owner, 2026-11-28): jobs, their batch links and parity results are
-- never deleted or truncated. Only shadow_record is purged (see landing.purge_shadow_records).
CREATE FUNCTION landing.refuse_delete() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are kept forever and cannot be deleted', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

-- Which load_batch rows a job produced. A job paused and resumed has one batch per run segment.
CREATE TABLE landing.ingest_job_batch (
  load_batch_id bigint PRIMARY KEY REFERENCES landing.load_batch,
  job_id        bigint NOT NULL REFERENCES landing.ingest_job,
  segment       smallint NOT NULL CHECK (segment >= 1),   -- 1 for the first run, 2 after the first resume ...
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
CREATE TABLE landing.shadow_record (
  job_id          bigint NOT NULL REFERENCES landing.ingest_job,
  source_key      text NOT NULL,
  payload_hash    bytea NOT NULL,
  projection_hash bytea,
  is_deleted      boolean NOT NULL DEFAULT false,
  seen_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, source_key)                 -- also serves "all keys of a shadow run", ordered
);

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
-- the identity path. UNLOGGED: it is rebuilt from the left side if lost (crash or failover), and it
-- is deleted when its run ends. Keys and hashes only.
CREATE UNLOGGED TABLE landing.parity_pair (
  parity_id  bigint NOT NULL,                       -- no FK: unlogged tables cannot reference logged ones
  left_key   text   NOT NULL,
  right_key  text,                                  -- NULL = the map has no right key for it
  left_hash  bytea  NOT NULL,
  PRIMARY KEY (parity_id, left_key)
);
-- A key map must be one-to-one: two left keys mapped to one right key are refused here.
CREATE UNIQUE INDEX parity_pair_right_uq ON landing.parity_pair (parity_id, right_key) WHERE right_key IS NOT NULL;

-- A parity run cannot outlive its job: when a parity job reaches a terminal status while its run is
-- still 'running' (cancelled while queued or paused, failed by lease reclaim, or ended without
-- finishing the compare), the run is closed 'failed' in the same transaction. Its scratch pairs go.
CREATE FUNCTION landing.parity_close_with_job() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  UPDATE landing.parity_run
  SET status = 'failed', finished_at = now(),
      error = COALESCE(error, 'parity job ended ' || NEW.status || ' before the comparison finished')
  WHERE job_id = NEW.job_id AND status = 'running';
  DELETE FROM landing.parity_pair p
  USING landing.parity_run r
  WHERE r.job_id = NEW.job_id AND p.parity_id = r.parity_id;
  RETURN NULL;
END $$;

CREATE TRIGGER parity_close_with_job AFTER UPDATE OF status ON landing.ingest_job
FOR EACH ROW
WHEN (NEW.kind = 'parity' AND NEW.status IN ('succeeded','failed','cancelled')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION landing.parity_close_with_job();

-- ---- shadow purge ------------------------------------------------------------------------------
-- Shadow hashes are scratch: kept 30 days after their shadow job finishes, then deleted (owner,
-- 2026-11-28). Parity results survive the purge: parity_diff holds its own keys and hashes.
--
-- One call deletes at most p_batch rows of ONE job, in key order, starting after p_after_key, and
-- returns (deleted, job_id, last_key). The caller passes job_id and last_key back on the next call,
-- so no call re-walks index entries an earlier call deleted (they stay in the index until vacuum).
-- With p_job_id NULL the function picks the oldest due job. When a call deletes fewer than p_batch
-- rows the job is finished: it is stamped shadow_purged_at, after which it can no longer be a parity
-- side, and the next call (p_job_id NULL) moves on. deleted = 0 with job_id NULL means nothing is due.
-- Rows of a job that a running parity run still reads are skipped until that run ends.
CREATE FUNCTION landing.purge_shadow_records(p_keep      interval DEFAULT interval '30 days',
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

  -- Upper bound of this batch: the p_batch-th key after p_after_key (index range scan from there).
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
    RETURN QUERY SELECT v_count, v_job, NULL::text;   -- job done; caller continues with p_job_id NULL
  ELSE
    RETURN QUERY SELECT v_count, v_job, v_hi;
  END IF;
END $$;

-- A parity run cannot start against a shadow job whose hashes were purged.
CREATE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
LANGUAGE plpgsql AS $$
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
