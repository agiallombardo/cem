-- 0010 review fixes — five small schema fixes from the 2026-12 architecture review (database-architect). The owner
-- lifted the hold on table changes for these fixes; no feature table and no landing-to-core mapping is added.
-- The target state is docs/superpowers/specs/2026-11-27-cem-schema-draft.sql (edited in the same change).
--
--   1. summary.claim_rebuild(text[]): a new overload that claims only the queue rows of the named scopes, with
--      FOR UPDATE SKIP LOCKED. Two rollup workers with disjoint scopes never take each other's rows, and a row of
--      a scope nobody named stays unprocessed. An unknown scope (not in rebuild_queue_scope_check) or a NULL
--      element raises (SQLSTATE 22023, as does a NULL array); an empty array claims nothing. Same return shape, pinned search_path
--      and volatility as summary.claim_rebuild(), which is NOT changed (it still claims every unprocessed row).
--   2. core.audit_row() can leave columns out of the before/after JSON. Trigger arguments are the primary key
--      columns, as before; a literal '--omit' argument ends the key columns and every argument after it names a
--      column to leave out (the key is still read from the whole row). Every existing trigger has no '--omit' and
--      behaves exactly as before. The three triggers on core.assignee are recreated with
--      ('assignee_id', '--omit', 'email', 'display_name', 'username'): staff e-mail addresses, names and user names
--      (often first.last or an e-mail) no longer reach core.audit_log. A name that is not a column of the table is
--      ignored silently by jsonb '-' (the function does not raise at run time, an audit write must not fail); a
--      test checks every '--omit' name of every trigger against its table. Known leftover: audit rows written
--      before this migration still hold these values; they are
--      not rewritten here (core.audit_log is append-only evidence). Scrub them by a deliberate, separate
--      statement if the owner decides to.
--   3. landing.ingest_job: a finished job (succeeded, failed or cancelled) keeps its attempt record. A new
--      BEFORE UPDATE trigger refuses a change to attempts or last_error when the OLD row is finished. Checked
--      before writing it: every UPDATE in src/cem/ingestion that writes attempts or last_error (jobs.py _RECLAIM,
--      _REQUEUE, _DEFER, _FAIL; store.py _END_JOB) selects a row that is 'running' (or, for the reclaim, locks it
--      first); migrations 0003-0007 never write them; the shadow purge stamps shadow_purge_started_at and
--      shadow_purged_at, which stay updatable on finished rows. The transition INTO a finished state (OLD
--      'running', which also sets attempts / last_error) is not affected. (The batch status 'stopped' belongs to
--      landing.load_batch, not to ingest_job.)
--   4. landing.v_feed_run_daily gets a "stopped" count, appended as the LAST column (CREATE OR REPLACE VIEW can
--      only append). Stopped batches were counted in "runs" and in neither "succeeded" nor "failed".
--   5. core.source_system.key_format ('plain' | 'sf_id', default 'plain'; added by the companion file
--      0010_review_fixes_key_format.sql, see below): the vendor code is gone from identity
--      matching. core.lookup_by_any_id() matched Salesforce ids by testing hs.code = 'salesforce'; it now tests
--      hs.key_format = 'sf_id', so any system registered with that format matches by both the 15- and the
--      18-character form. The existing row whose code is 'salesforce' (if there is one) is set to 'sf_id', so the
--      result for existing data is identical. core.source_system is not audited, so no audit trigger is involved.
--      The literal 'salesforce' appeared in no other function, view, trigger or constraint (grepped over
--      migrations 0001-0009 and the draft: only comments and the loader's own source code in src/ name it).
--      core.shared_key_rule.key_is_salesforce_id is a flag on the rule, not a test of a code, and is left alone.
--
-- TWO TRANSACTIONS, LOCK ORDER. migrations/versions/0010_review_fixes.py runs the companion file
-- 0010_review_fixes_key_format.sql first, in its own transaction, commits it, validates its CHECK in an autocommit
-- block, and only then runs THIS file in a second transaction. Reason: an ingest page transaction holds ROW SHARE /
-- ROW EXCLUSIVE locks on data tables (core.source_system through the foreign keys of the records it writes) and then
-- updates its lease on landing.ingest_job. One transaction that held SHARE ROW EXCLUSIVE on landing.ingest_job and
-- then asked for ACCESS EXCLUSIVE on core.source_system could deadlock with such a page. Now no transaction of this
-- migration holds a lock on ingest_job while it waits for core.source_system. Within this file the order is
-- core.assignee, then landing.ingest_job (nothing in the workers takes assignee after the job row but lookups), and
-- lock_timeout = '3s' bounds every wait: a failed attempt rolls back and is simply run again.
-- DRAIN THE INGEST WORKERS FOR THE WHOLE MIGRATION (both transactions and the VALIDATE step in between), not only
-- for the trigger: the ADD COLUMN on core.source_system queues behind every insert whose foreign key checks a
-- source system, and the inserts and lookups that arrive behind it queue behind it in turn, until it commits.
--
-- Locks and expected duration, per statement of THIS file on an existing table (SET LOCAL lock_timeout = '3s':
-- a statement that cannot get its lock in 3 s fails, the transaction rolls back, nothing is half applied):
--   * CREATE FUNCTION summary.claim_rebuild(text[]), CREATE OR REPLACE FUNCTION core.audit_row(), core.lookup_by_any_id()
--     and landing.ingest_job_refuse_attempt_edit(): no table lock (catalog rows only); instant.
--   * CREATE OR REPLACE TRIGGER on core.assignee (3 triggers): SHARE ROW EXCLUSIVE on core.assignee, blocks its
--     writes (reads go on) for milliseconds; the table has one row per staff member.
--   * CREATE TRIGGER on landing.ingest_job: SHARE ROW EXCLUSIVE, blocks its writes for milliseconds (no scan, no
--     index). It queues behind a transaction that holds a row lock on a job row (a page in flight); lock_timeout
--     aborts it rather than letting every worker's claim and heartbeat queue behind it.
--   * CREATE OR REPLACE VIEW landing.v_feed_run_daily: ACCESS EXCLUSIVE on the view only (not on landing.load_batch),
--     for milliseconds. Readers of the view queue behind it. Its grants stay.
-- The companion file's statements on core.source_system (its header has the locks): ADD COLUMN with a constant
-- default and ADD CONSTRAINT ... NOT VALID are ACCESS EXCLUSIVE and need no rewrite or scan, so each holds the lock
-- for milliseconds once it has it; getting it is the wait described above. VALIDATE CONSTRAINT: SHARE UPDATE
-- EXCLUSIVE, one row per source system.
--
-- Deploy order: none of this needs an application change first, and no application change depends on the order.
--   * claim_rebuild(text[]) is new: nothing calls it yet; the zero-argument function is unchanged.
--   * The assignee audit rows lose two keys; no code reads email / display_name back out of core.audit_log (grep of
--     src/ finds no reader of before_row / after_row for assignees).
--   * The new ingest_job trigger refuses only writes that the code never makes (see 3).
--   * v_feed_run_daily gains a column at the end; a reader that lists its columns by name is unaffected, and cube
--     does not model this view (cube/model/cubes has no reference to it).
--   * lookup_by_any_id returns the same rows for the same data; a system with key_format 'sf_id' is now matched by
--     both id forms whatever its code.
-- Run it before or after the code; the only ordering is inside this migration (the companion file first, see above).
--
-- Re-runnable: every statement is CREATE OR REPLACE, or guarded; a second run changes nothing. If the companion file
-- committed but this one failed, Alembic is still at 0009 and runs both again (the companion file is guarded too).
-- No BEGIN/COMMIT: migrations/versions/0010_review_fixes.py runs this inside Alembic's transaction.

SET LOCAL lock_timeout = '3s';

-- ---- 1. Scoped rebuild claim ----------------------------------------------------------------------------
-- Claims the unprocessed rows of the named scopes only, oldest first, skipping a row that another claim holds
-- (FOR UPDATE SKIP LOCKED: it is claimed by whoever holds it, or by the next call). Same coalescing as
-- summary.claim_rebuild(): one row per scope and target, the earliest from_day (NULL when any row asks for the
-- whole history), and the number of queue rows behind it. The scope list is the one of rebuild_queue_scope_check;
-- a scope added there must be added here (the integration test compares the two).
-- Interplay with claim_rebuild(): a scoped claimer holds its rows until its transaction ends (the job rebuilds in
-- the same transaction), so during a long rebuild a concurrent zero-argument claim_rebuild() WAITS on those rows
-- (it has no SKIP LOCKED) until the scoped claimer commits, then skips them as processed. It never claims a row
-- twice. Use one style of claim per deployment, or accept that wait. SECURITY INVOKER like the
-- original: the caller needs SELECT and UPDATE (processed_at) on summary.rebuild_queue (group job_claim).
CREATE OR REPLACE FUNCTION summary.claim_rebuild(p_scopes text[])
RETURNS TABLE (scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
  v_known text[] := ARRAY['identity', 'customer', 'ticket_day', 'ticket_noid_day', 'ticket_all_day',
                          'alert_day', 'alert_noid_day', 'alert_all_day', 'all_sold'];
  v_bad   text;
BEGIN
  IF p_scopes IS NULL THEN
    RAISE EXCEPTION 'summary.claim_rebuild: the scope list must not be NULL (use claim_rebuild() to claim every scope)'
      USING ERRCODE = '22023';
  END IF;
  SELECT pg_catalog.string_agg(pg_catalog.format('%L', u.s), ', ') INTO v_bad
  FROM (SELECT DISTINCT s FROM pg_catalog.unnest(p_scopes) AS t(s)
        WHERE s IS NULL OR s <> ALL (v_known)) AS u;
  IF v_bad IS NOT NULL THEN
    RAISE EXCEPTION 'summary.claim_rebuild: unknown rebuild scope(s): %', v_bad
      USING ERRCODE = '22023';
  END IF;
  RETURN QUERY
  WITH picked AS (
    SELECT q.rebuild_id
    FROM summary.rebuild_queue q
    WHERE q.processed_at IS NULL AND q.scope = ANY (p_scopes)
    ORDER BY q.rebuild_id
    FOR UPDATE OF q SKIP LOCKED
  ),
  claimed AS (
    UPDATE summary.rebuild_queue q
    SET processed_at = pg_catalog.now()
    FROM picked p
    WHERE q.rebuild_id = p.rebuild_id
    RETURNING q.scope, q.source_identity_id, q.customer_id, q.from_day
  )
  SELECT c.scope,
         c.source_identity_id,
         CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END,
         CASE WHEN pg_catalog.bool_or(c.from_day IS NULL) THEN NULL ELSE pg_catalog.min(c.from_day) END,
         pg_catalog.count(*)
  FROM claimed c
  GROUP BY c.scope, c.source_identity_id, CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END;
END $$;

-- ---- 2. Audit rows without staff PII --------------------------------------------------------------------
-- Trigger args = the primary key column(s); a literal '--omit' ends them and every argument after it is a column
-- left out of the before/after JSON. Rows of fin tables are written to fin.audit_log.
CREATE OR REPLACE FUNCTION core.audit_row() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_before jsonb; v_after jsonb; v_row jsonb; v_pk text := ''; v_col text;
  v_omit text[] := '{}'; v_omitting boolean := false;
  v_actor text := COALESCE(NULLIF(current_setting('cem.actor', true), ''), session_user);
BEGIN
  IF TG_OP <> 'INSERT' THEN v_before := to_jsonb(OLD); END IF;
  IF TG_OP <> 'DELETE' THEN v_after  := to_jsonb(NEW); END IF;
  v_row := COALESCE(v_after, v_before);
  FOREACH v_col IN ARRAY TG_ARGV LOOP
    IF v_col = '--omit' THEN
      v_omitting := true;
    ELSIF v_omitting THEN
      v_omit := v_omit || v_col;
    ELSE
      v_pk := v_pk || CASE WHEN v_pk = '' THEN '' ELSE '|' END || COALESCE(v_row ->> v_col, '');
    END IF;
  END LOOP;
  IF cardinality(v_omit) > 0 THEN
    v_before := v_before - v_omit;
    v_after  := v_after  - v_omit;
  END IF;
  IF TG_TABLE_SCHEMA = 'fin' THEN
    INSERT INTO fin.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  ELSE
    INSERT INTO core.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  END IF;
  RETURN NULL;
END $$;

-- Audited where a steward decides (team_id: on insert when it is set, and when it changes) and on delete; a loader
-- refreshing names, or inserting an assignee with no team, does not write audit rows. The e-mail address and the
-- display name and the user name are staff PII and are left out of the audit row.
CREATE OR REPLACE TRIGGER assignee_audit_ins AFTER INSERT ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS NOT NULL)
  EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE OR REPLACE TRIGGER assignee_audit_upd AFTER UPDATE ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS DISTINCT FROM OLD.team_id)
  EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE OR REPLACE TRIGGER assignee_audit_del AFTER DELETE ON core.assignee
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

-- ---- 3. A finished ingest job keeps its attempt record ---------------------------------------------------
-- landing.ingest_job_refuse_reopen (0002) is BEFORE UPDATE OF status and looks at the status only. This one looks
-- at the attempt record. Other columns of a finished row (shadow_purge_started_at, shadow_purged_at, ...) stay
-- updatable.
CREATE OR REPLACE FUNCTION landing.ingest_job_refuse_attempt_edit() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION 'ingest job % is % and keeps its attempt record (attempts, last_error)', OLD.job_id, OLD.status;
END $$;

-- The WHEN clause keeps the function out of every update that does not touch the record; an UPDATE that sets
-- attempts or last_error to the value it already has changes nothing and passes.
CREATE OR REPLACE TRIGGER ingest_job_refuse_attempt_edit BEFORE UPDATE OF attempts, last_error ON landing.ingest_job
  FOR EACH ROW
  WHEN (OLD.status IN ('succeeded', 'failed', 'cancelled')
        AND (NEW.attempts IS DISTINCT FROM OLD.attempts OR NEW.last_error IS DISTINCT FROM OLD.last_error))
  EXECUTE FUNCTION landing.ingest_job_refuse_attempt_edit();

-- ---- 4. v_feed_run_daily counts stopped batches ----------------------------------------------------------
-- Runs per feed per UTC day for the last 90 days. "stopped" (a batch closed by a worker shutdown) is the last
-- column: CREATE OR REPLACE VIEW can only append.
CREATE OR REPLACE VIEW landing.v_feed_run_daily AS
SELECT fd.feed_id, ss.code AS source_system, fd.entity,
       (b.started_at AT TIME ZONE 'UTC')::date AS run_date,
       count(*)                                  AS runs,
       count(*) FILTER (WHERE b.status = 'succeeded') AS succeeded,
       count(*) FILTER (WHERE b.status = 'failed')    AS failed,
       sum(b.rows_received)                      AS rows_received,
       sum(b.rows_changed)                       AS rows_changed,
       sum(b.rows_rejected)                      AS rows_rejected,
       round(avg(EXTRACT(EPOCH FROM (b.finished_at - b.started_at))))::bigint AS avg_run_seconds,
       round(max(EXTRACT(EPOCH FROM (b.finished_at - b.started_at))))::bigint AS max_run_seconds,
       count(*) FILTER (WHERE b.status = 'stopped')   AS stopped
FROM landing.load_batch b
JOIN landing.feed fd ON fd.source_system_id = b.source_system_id AND fd.entity = b.entity
JOIN core.source_system ss ON ss.source_system_id = fd.source_system_id
WHERE (b.started_at AT TIME ZONE 'UTC')::date >= core.utc_today() - 90
GROUP BY fd.feed_id, ss.code, fd.entity, (b.started_at AT TIME ZONE 'UTC')::date;

-- ---- 5. Identity matching without a vendor code ----------------------------------------------------------
-- core.source_system.key_format is added, checked and filled by 0010_review_fixes_key_format.sql, which the wrapper
-- commits BEFORE this file runs (see the lock-order note above); the function below needs the column.
-- Look up by ANY id from ANY system: returns every identity of the customer that id belongs to.
-- If the id's link was ended (an offboarded customer), the last customer is used and flagged.
-- Ids of a system whose core.source_system.key_format is 'sf_id' (Salesforce ids) match as lower(core.sf_id18(id)) on both sides, stored
-- 15-character keys included: a 15-character id finds its 18-character twin in any case, and two 15-character
-- ids that differ only by case stay apart (the checksum differs). Served by source_identity_sfkey_idx.
-- Keys in every other system ('plain') match case-insensitively.
-- No SET search_path here, by measurement: with the clause, 300 lookups took 5.3 s instead of 1.5 s (the planner no longer
-- sees the key as a constant of the calling query). It applies no polymorphic built-in to a row and names every object
-- with its schema, so a planted function has nothing to take over.
CREATE OR REPLACE FUNCTION core.lookup_by_any_id(p_key text)
RETURNS TABLE (customer_id bigint, customer_name text, lifecycle_status text,
               source_system text, entity_kind text, source_key text, source_name text,
               source_status text, norm_status text, is_live boolean, link_is_current boolean,
               source_url text, matched_input boolean)
LANGUAGE sql STABLE AS $$
  WITH hit AS (
    SELECT si.source_identity_id
    FROM core.source_identity si
    JOIN core.source_system hs ON hs.source_system_id = si.source_system_id
    WHERE (lower(si.source_key) IN (lower(p_key), lower(core.sf_id18(p_key)))      -- candidates: both indexes, one scan
           OR lower(core.sf_id18(si.source_key)) = lower(core.sf_id18(p_key)))
      AND CASE WHEN hs.key_format = 'sf_id'
               THEN lower(core.sf_id18(si.source_key)) = lower(core.sf_id18(p_key))
               ELSE lower(si.source_key) IN (lower(p_key), lower(core.sf_id18(p_key))) END
  ),
  last_link AS (       -- the most recent confirmed link of each hit identity
    SELECT DISTINCT ON (l.source_identity_id) l.source_identity_id, l.customer_id
    FROM core.identity_link l
    WHERE l.source_identity_id IN (SELECT source_identity_id FROM hit) AND l.link_status = 'confirmed'
    ORDER BY l.source_identity_id, l.valid_to DESC NULLS FIRST
  ),
  hit_customer AS (
    SELECT DISTINCT cr.resolved_customer_id AS customer_id
    FROM last_link ll JOIN core.v_customer_resolved cr ON cr.customer_id = ll.customer_id
  ),
  merged_from AS (     -- the survivor plus every customer merged into it
    SELECT cr.customer_id FROM core.v_customer_resolved cr
    WHERE cr.resolved_customer_id IN (SELECT hc.customer_id FROM hit_customer hc)
  ),
  wanted AS (
    SELECT source_identity_id FROM hit
    UNION
    SELECT l.source_identity_id
    FROM core.identity_link l
    WHERE l.customer_id IN (SELECT mf.customer_id FROM merged_from mf) AND l.link_status = 'confirmed'
  )
  SELECT c.customer_id, c.display_name, c.lifecycle_status,
         ss.code, si.entity_kind, si.source_key, si.source_name,
         si.source_status, si.norm_status, (ns.is_live AND si.source_deleted_at IS NULL),
         COALESCE(lc.is_current, false), si.source_url,
         si.source_identity_id IN (SELECT source_identity_id FROM hit)
  FROM wanted w
  JOIN core.source_identity si ON si.source_identity_id = w.source_identity_id
  JOIN core.source_system ss ON ss.source_system_id = si.source_system_id
  JOIN core.norm_identity_status ns ON ns.code = si.norm_status
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = si.source_identity_id
  LEFT JOIN core.customer c ON c.customer_id = lc.customer_id
  WHERE lc.customer_id IS NULL OR lc.customer_id IN (SELECT hc.customer_id FROM hit_customer hc)
$$;

