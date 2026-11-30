-- 0006 job control log — who paused, resumed, cancelled or merged into a job, kept forever.
-- Designed with the database-architect skill (2026-11-29); design record:
-- docs/superpowers/specs/2026-11-28-ingest-control-schema.md, section 11.
--
-- NOT YET DEPLOYED: edited in place during the 2026-11-29 cold-review rounds. Any development
-- database that applied an earlier copy must be recreated (alembic sees the revision as applied
-- and would keep the old function bodies and CHECKs). After the first deployment, changes ship as
-- new migrations only.
--
-- The ingest-control design says the job row is the job's history, but pause/resume/cancel only
-- leave transient columns (control_request, control_requested_by) that are cleared when the worker
-- applies the request, so the actor was lost (logging review, 2026-11-29). This adds an append-only
-- log: one row per control call (the operator's action and its immediate outcome) and one row when
-- a worker later applies a pending request (actor = the operator who asked). Deleting or changing a
-- row is refused, like the other job history tables.
--
-- Round 5 (finding G4): a start request that coalesces into a QUEUED job can change it (start
-- watermark, priority, kind scheduled -> manual, not_before) while requested_by stays the first
-- requester. Each merge that changes the job now appends a 'merge' row (outcome 'applied', actor =
-- the merging requester, changed_fields = the NAMES of the changed fields, never their values: a
-- watermark can be a source value). A merge that changes nothing writes no row.
--
-- New table only; no existing object is altered. Locks: the FK to landing.ingest_job takes SHARE ROW
-- EXCLUSIVE on it, held until this migration's transaction commits (one transaction per migration,
-- migrations/env.py): job writers (claims, gates, heartbeats) wait for the rest of this short file.
-- No BEGIN/COMMIT: the Alembic runner owns the transaction.

SET LOCAL lock_timeout = '5s';

CREATE TABLE landing.ingest_job_control (
  control_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id      bigint NOT NULL REFERENCES landing.ingest_job,
  action      text   NOT NULL CHECK (action IN ('pause','resume','cancel','merge')),
  -- applied   : took effect at once (e.g. cancel of a queued job)
  -- requested : recorded on a running job; the worker applies it between pages
  -- honoured  : a worker applied an earlier 'requested' row (actor = who requested it)
  -- noop      : nothing to do (pause of a paused job)
  -- refused   : not allowed (pause of a parity job, resume of a cancelled job, busy job)
  -- dropped   : an earlier 'requested' row that never took effect (the job finished, failed or was
  --             reclaimed out of attempts first; actor = who requested it)
  outcome     text   NOT NULL CHECK (outcome IN ('applied','requested','honoured','noop','refused','dropped')),
  actor       text   NOT NULL,          -- "<app>/<person>", "cli/<person>" or "scheduler"
  error_code  text,                     -- for refused: the API error code (e.g. invalid_job_state)
  request_id  text,                     -- the API request that made the call, when there was one
  at          timestamptz NOT NULL DEFAULT clock_timestamp(),  -- not now(): a transaction that began
                                                              -- earlier must not sort before its cause
  -- merge only: names of the job fields the merge changed (kind, priority, start_watermark,
  -- not_before); never values.
  changed_fields text[],
  CHECK ((outcome = 'refused') = (error_code IS NOT NULL)),
  CHECK (length(actor) BETWEEN 1 AND 200),
  CHECK (request_id IS NULL OR length(request_id) <= 128),
  CHECK ((action = 'merge') = (changed_fields IS NOT NULL)),
  CHECK (action <> 'merge' OR (outcome = 'applied' AND cardinality(changed_fields) BETWEEN 1 AND 4
         AND changed_fields <@ ARRAY['kind','priority','start_watermark','not_before']))
);

-- A job's control history in order (API job detail, audits).
CREATE INDEX ingest_job_control_job_idx ON landing.ingest_job_control (job_id, at, control_id);
-- Everything one person did, newest first (audit questions).
CREATE INDEX ingest_job_control_actor_idx ON landing.ingest_job_control (actor, at DESC);

-- Append-only: rows are never changed or removed.
CREATE FUNCTION landing.refuse_update() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are append-only and cannot be changed', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

CREATE TRIGGER append_only BEFORE UPDATE ON landing.ingest_job_control
FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_update();
CREATE TRIGGER keep_forever BEFORE DELETE ON landing.ingest_job_control
FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();
CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.ingest_job_control
FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();
CREATE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON landing.ingest_job_control
FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();
