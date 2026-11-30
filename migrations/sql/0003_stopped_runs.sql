-- 0003 stopped runs — approved by the owner 2026-11-28; designed with the database-architect skill.
-- Design record: docs/superpowers/specs/2026-11-28-ingest-control-schema.md, section 9.
--
-- NOT YET DEPLOYED: edited in place during the 2026-11-29 cold-review rounds. Any development
-- database that applied an earlier copy must be recreated (alembic sees the revision as applied
-- and would keep the old view and CHECK). After the first deployment, changes ship as new
-- migrations only.
--
-- Deploy order: migrate 0003 first, then deploy the code that writes 'stopped'. Every reader of
-- landing.v_feed_health.last_run_status must accept 'stopped'. Once a 'stopped' row exists, going
-- back is a forward fix only (README "Deploying migrations").
--
-- Changes two baseline (0001) objects, so that a paused or cancelled run, or a backfill, no longer
-- makes a feed look current (and adds what the baseline's draft had and 0001 lacks, see 3 and 4):
--   1. landing.load_batch.status gains 'stopped': a run segment ended on purpose (pause or cancel)
--      before it reached the end of its data. It is neither a success nor a failure.
--   2. landing.v_feed_health counts only non-backfill 'succeeded' runs as the feed's last success,
--      newest finished_at first with NULLS LAST (a row without finished_at never wins), served by the
--      new partial index load_batch_last_success_idx.
--      'stopped' runs already fall outside both the success and the failure lookups. A stopped run is
--      still the feed's last run (last_run_status = 'stopped'), and still counts in the 24-hour row
--      totals. landing.v_late_feed reads v_feed_health and needs no change (same columns).
--   3. Two partial indexes (load_batch_running_idx, load_batch_failed_idx) serve the other three
--      laterals of v_feed_health (running_since, last failure, consecutive failures), which scanned
--      every run of the feed (load_batch is never purged). Built by the wrapper, see Locks.
--   4. Two CHECKs of main's schema draft that 0001 lacks, under the names Postgres gives them when the
--      draft builds the table (so a later draft-sync migration must not add them again):
--      load_batch_check: (status = 'running') = (finished_at IS NULL), and
--      load_batch_check1: finished_at IS NULL OR finished_at >= started_at.
--
-- Locks (live table): DROP/ADD of the CHECK takes ACCESS EXCLUSIVE on landing.load_batch, held
-- until this file's transaction commits (one transaction per migration, migrations/env.py): loaders
-- wait for the rest of this file. NOT VALID skips the scan, so that is the view replacement only.
-- The three indexes are NOT built here: migrations/versions/0003_stopped_runs.py builds them CREATE
-- INDEX CONCURRENTLY IF NOT EXISTS, and VALIDATEs the three CHECKs, AFTER this transaction
-- committed, in its own (autocommit) step, under SHARE UPDATE EXCLUSIVE only, which does not block
-- loaders (the view works without the indexes; they only make its lookups index probes). Validation
-- of the two new CHECKs FAILS if a row of an earlier database breaks them (a succeeded or failed row
-- without finished_at, a running row with one, or finished_at before started_at): fix or delete
-- those rows and re-run. lock_timeout
-- ('5s', SET LOCAL) bounds the waits of THIS file only; the autocommit step sets no session-level
-- timeout (behind a transaction-mode pooler a SET / RESET can land on different backends), so the
-- CONCURRENTLY build waits for older transactions database-wide: run it in a quiet window, a re-run
-- is safe. Widening the allowed set cannot fail validation. CREATE OR REPLACE VIEW keeps
-- the column list, so dependent views and grants are untouched.
-- No BEGIN/COMMIT: migrations/versions/0003_stopped_runs.py runs this inside Alembic's transaction.
--
-- Re-runnable: if this transaction committed but the wrapper's index / VALIDATE step failed, Alembic
-- is still at 0002 and runs this file again; every statement is a no-op or a replacement the second
-- time (DROP CONSTRAINT IF EXISTS, CREATE OR REPLACE VIEW).
-- Deploy note: the loaders must set finished_at exactly when a run leaves 'running' (they do:
-- store.py), since the NOT VALID CHECKs guard every new write from this file's commit on.

SET LOCAL lock_timeout = '5s';

ALTER TABLE landing.load_batch DROP CONSTRAINT IF EXISTS load_batch_status_check;
-- NOT VALID: VALIDATE runs in migrations/versions/0003_stopped_runs.py (autocommit, after this commits).
ALTER TABLE landing.load_batch ADD CONSTRAINT load_batch_status_check
  CHECK (status IN ('running','succeeded','failed','stopped')) NOT VALID;

ALTER TABLE landing.load_batch DROP CONSTRAINT IF EXISTS load_batch_check;
ALTER TABLE landing.load_batch ADD CONSTRAINT load_batch_check
  CHECK ((status = 'running') = (finished_at IS NULL)) NOT VALID;
ALTER TABLE landing.load_batch DROP CONSTRAINT IF EXISTS load_batch_check1;
ALTER TABLE landing.load_batch ADD CONSTRAINT load_batch_check1
  CHECK (finished_at IS NULL OR finished_at >= started_at) NOT VALID;

-- The feed's last success (v_feed_health below) is served by load_batch_last_success_idx, built
-- CONCURRENTLY by the Alembic wrapper (see the header): non-backfill succeeded runs, newest
-- finished first. The running_since and last-failure laterals (and the failure count) are served by
-- load_batch_running_idx and load_batch_failed_idx (started_at DESC, one per status), built there too.

COMMENT ON COLUMN landing.load_batch.status IS
  'running | succeeded | failed | stopped (0003: ended by pause or cancel before the end of its data; neither success nor failure)';

CREATE OR REPLACE VIEW landing.v_feed_health AS
WITH f AS (
  SELECT fd.feed_id, ss.code AS source_system, fd.source_system_id, fd.entity, fd.lands_in,
         fd.expected_interval, fd.late_after, fd.max_run_time, fd.max_reject_ratio, fd.zero_rows_is_suspect,
         t.code AS owner_team, fd.is_enabled, fd.paused_until, fd.retired_at,
         lr.status AS last_run_status, lr.started_at AS last_run_started_at, lr.finished_at AS last_run_finished_at,
         ls.finished_at AS last_success_at, ls.rows_received AS last_success_rows_received,
         now() - ls.finished_at AS since_last_success,
         lf.finished_at AS last_failure_at, lf.error AS last_error,
         COALESCE(cf.n, 0) AS consecutive_failures,
         rn.running_since,
         d.rows_received_24h, d.rows_rejected_24h,
         CASE WHEN d.rows_received_24h > 0 THEN round(d.rows_rejected_24h::numeric / d.rows_received_24h, 4) END AS reject_ratio_24h,
         COALESCE(rr.n, 0) AS open_rejected_rows,
         sc.watermark AS cursor_watermark
  FROM landing.feed fd
  JOIN core.source_system ss USING (source_system_id)
  LEFT JOIN core.team t ON t.team_id = fd.owner_team_id
  LEFT JOIN LATERAL (SELECT b.status, b.started_at, b.finished_at FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity
                     ORDER BY b.started_at DESC LIMIT 1) lr ON true
  LEFT JOIN LATERAL (SELECT b.started_at, b.finished_at, b.rows_received FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'succeeded'
                       AND b.load_kind <> 'backfill'      -- 0003: a backfill does not make a feed current
                     ORDER BY b.finished_at DESC NULLS LAST LIMIT 1) ls ON true
  LEFT JOIN LATERAL (SELECT COALESCE(b.finished_at, b.started_at) AS finished_at, b.error FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'failed'
                     ORDER BY b.started_at DESC LIMIT 1) lf ON true
  LEFT JOIN LATERAL (SELECT count(*) AS n FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'failed'
                       -- an index condition (b.started_at > ...), unlike an OR with IS NULL: the failed-load index serves the whole range
                       AND b.started_at > COALESCE(ls.started_at, '-infinity'::timestamptz)) cf ON true
  LEFT JOIN LATERAL (SELECT min(b.started_at) AS running_since FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'running') rn ON true
  LEFT JOIN LATERAL (SELECT sum(b.rows_received)::bigint AS rows_received_24h, sum(b.rows_rejected)::bigint AS rows_rejected_24h
                     FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity
                       AND b.started_at >= now() - interval '24 hours') d ON true
  LEFT JOIN LATERAL (SELECT count(*) AS n FROM landing.rejected_row r
                     WHERE r.source_system_id = fd.source_system_id AND r.entity = fd.entity
                       AND r.resolved_at IS NULL) rr ON true
  LEFT JOIN landing.source_cursor sc ON sc.source_system_id = fd.source_system_id AND sc.entity = fd.entity
)
SELECT feed_id, source_system, entity, lands_in, expected_interval, late_after, owner_team,
       last_run_status, last_run_started_at, last_run_finished_at,
       last_success_at, since_last_success, last_failure_at, last_error, consecutive_failures,
       running_since, last_success_rows_received, rows_received_24h, rows_rejected_24h, reject_ratio_24h,
       open_rejected_rows, cursor_watermark,
       CASE
         WHEN retired_at IS NOT NULL THEN 'retired'
         WHEN NOT is_enabled OR paused_until > now() THEN 'paused'
         WHEN running_since < now() - max_run_time THEN 'stuck'
         WHEN last_success_at IS NULL THEN 'never_loaded'
         WHEN since_last_success > late_after THEN 'late'
         WHEN consecutive_failures > 0 THEN 'failing'
         WHEN reject_ratio_24h > max_reject_ratio OR open_rejected_rows > 0
              OR (zero_rows_is_suspect AND last_success_rows_received = 0) THEN 'degraded'
         ELSE 'healthy'
       END AS health,
       CASE
         WHEN retired_at IS NOT NULL THEN 'Retired on ' || to_char(retired_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') || ' (UTC).'
         WHEN NOT is_enabled THEN 'Feed is switched off.'
         WHEN paused_until > now() THEN 'Paused until ' || to_char(paused_until AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC.'
         WHEN running_since < now() - max_run_time THEN 'A run has been going for ' || date_trunc('minute', now() - running_since)
                                                         || ', over the limit of ' || max_run_time || '.'
         WHEN last_success_at IS NULL THEN 'No run has ever succeeded.'
         WHEN since_last_success > late_after THEN 'Last success was ' || date_trunc('minute', since_last_success)
                                                    || ' ago; it is late after ' || late_after || '.'
         WHEN consecutive_failures > 0 THEN consecutive_failures || ' failed run(s) since the last success.'
         WHEN reject_ratio_24h > max_reject_ratio THEN 'Rejected ' || round(reject_ratio_24h * 100, 2)
                                                        || '% of rows in the last 24 hours; the limit is ' || round(max_reject_ratio * 100, 2) || '%.'
         WHEN open_rejected_rows > 0 THEN open_rejected_rows || ' rejected row(s) are still unresolved.'
         WHEN zero_rows_is_suspect AND last_success_rows_received = 0 THEN 'The last successful run received no rows.'
         ELSE 'Last success ' || date_trunc('minute', since_last_success) || ' ago.'
       END AS health_reason
FROM f;
