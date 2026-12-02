-- 0008 schema revision 10 — takes a database at 0007 to the hub design revision 10
-- (docs/superpowers/specs/2026-11-27-cem-schema-draft.sql). Every changed or new function, view, trigger and
-- table is the draft's own text (same comments), with CREATE OR REPLACE / IF NOT EXISTS added and the
-- exceptions listed under "Differs from the draft". Unchanged objects are not repeated; the objects of the
-- ingest service (landing.ingest_job, parity_*, full_compare_*, shadow_record, their functions and views)
-- are not in the draft and are left alone.
--
-- What changes:
--   1. Cut-over windows: three new tables (core.cutover_identity_window, cutover_refresh_request,
--      cutover_refresh_xact), their statement triggers, the refresh functions and the commit-time constraint
--      trigger; new views (v_cutover_pair, v_cutover_default, v_cutover_window_expected, v_cutover_window_drift,
--      v_ticket_chain_head); v_cutover_window and the views that read it are replaced. Dropped: view
--      core.v_cutover_identity, functions core.cutover_window(text), core.ticket_chain_head(bigint),
--      core.ticket_effective_parent(bigint) and the four-argument core.deal_quantity (replaced by the
--      six-argument one).
--   2. Rebuild queue: summary.rebuild_queue gains queued_xid, nine scopes and two target checks; its triggers
--      (core.queue_ticket_rebuild, queue_alert_rebuild, queue_ticket_sla_rebuild, queue_identity_days) now queue
--      per statement, by identity. ticket_rebuild_ins / _upd change from row to statement triggers, the old
--      identity_link_rebuild trigger is replaced by identity_link_rebuild_ins / _upd, and summary.claim_rebuild,
--      purge_rebuild_queue and the two queue guard triggers are new.
--   3. http(s) URL CHECKs on nine columns (see the wrapper, URL_COLUMNS).
--   4. Triggers the draft has and 0007 lacks: audit triggers, no-truncate, id-immutable triggers, the UTC guard
--      on the new tables, no_truncate on the landing.source_record partitions and the alert rebuild triggers
--      on the alert partitions that exist now.
--   5. Indexes (built by the wrapper): identity_link_open_proposal_uq, source_identity_sfkey_idx,
--      rebuild_queue_scope_day_idx, rebuild_queue_done_idx; rebuild_queue_identity_idx, rebuild_queue_customer_idx
--      and load_batch_success_idx are rebuilt under the draft's definitions; rebuild_queue_ticket_day_idx is dropped.
--   6. Data: queue rows of revision 7 are converted, cut-over windows are computed (filled directly: no per-identity
--      rebuild rows), and a full rebuild is queued for the three rollups that were already built: ticket_daily,
--      alert_daily and customer_offering_daily (see the end of the file). customer_risk_daily and alert_step_daily
--      have no queue scope: their owner job must recompute them if their days are needed.
--   7. Behaviour a caller can see (the draft's own rules; the README lists them for operators):
--      * Every writer needs a UTC session with DateStyle exactly 'ISO, MDY' (the guards refuse others).
--      * identity_link.link_status moves one way: proposed -> confirmed or rejected.
--      * Rows of core.source_cutover change only at READ COMMITTED, and core.merge_customer() / marking a customer
--        merged also needs READ COMMITTED; other levels are refused.
--      * A cost entry is marked superseded only by inserting its superseding row (fin.cost_entry_mark_superseded());
--        no session setting authorises it any more.
--      * core.customer.parent_override_origin is a plain column (the merge override origin), not a session state.
--      * core.v_deal_offering gains ends_before_start, placed before needs_review (a reader that reads columns by
--        position sees them shift), and the quantity rule "1 means not stated" changes (core.deal_quantity, six
--        arguments).
--      * Every insert and delete, and every update of a column that counts, on a ticket, an alert or an SLA result
--        queues a rebuild row (summary.rebuild_queue grows from the commit on, before any consumer exists to claim
--        the rows).
--
-- Differs from the draft:
--   * landing.load_batch: 0003 already added the status and finished_at CHECKs and three indexes: not added
--     again, the three indexes stay. Only the column comment of status is the draft's.
--   * landing.v_feed_health is the 0003 view plus ONE change: the consecutive-failures lateral skips backfills
--     ('AND b.load_kind <> ''backfill'''), as the draft does. THIS CHANGES THE HEALTH THE API REPORTS: a failed
--     backfill no longer counts in consecutive_failures and no longer makes a feed 'failing'.
--     The only other difference from the draft's text: its started_at condition reads
--     'b.started_at > COALESCE(ls.started_at, ''-infinity'')' instead of '(ls.started_at IS NULL OR ...)' (same rows).
--   * core.v_partition_horizon lists only tables partitioned by RANGE (year partitions). landing.shadow_record is
--     partitioned by LIST (job_id) and its partitions are dropped by the purge: it must not be flagged.
--   * summary.rebuild_queue.queued_xid is added at the end of the table (the draft has it in the middle).
--   * The URL and queue CHECKs (rebuild_queue_scope_check too) are added NOT VALID here and validated by the
--     wrapper; the draft has them valid.
--
-- Deploy order: pre-flight and file are one unit (migrations/versions/0008_schema_rev10.py). Deploy the code
-- that uses the new objects after 0008 (README "Deploying migrations"). Once committed, going back is a forward
-- fix only.
--
-- Pre-flight (the wrapper, read-only, runs first and again on every re-run): fails with ONE error naming every
-- table.column and count, never a value, when (i) a URL column holds a value that is not http(s), (ii) a
-- rebuild_queue row cannot be converted (a ticket_day / alert_day row without an identity that names a
-- customer, or an all_sold row that names an identity or customer), (iii) core.identity_link has two open
-- proposals for one (identity, customer), (iv) customers sit on a loop of COALESCE(merged_into_customer_id,
-- parent_customer_id) (the cut-over window views stop at 40 levels and would compute wrong windows), (v) objects of the
-- operator's (views, materialized views, functions with a BEGIN ATOMIC body or the row type of a dropped view in their
-- signature, constraints, defaults, policies, triggers, indexes: pg_depend) depend on a view or function this file drops
-- and does not replace, which would stop the DROP below with 2BP01 every time ("N object(s) depend on objects 0008
-- drops: <names>"; the file's own views that read them are left out). Fix those rows and run again. The pre-flight,
-- and the file below, run with search_path = pg_catalog, pg_temp (SET LOCAL).
--
-- Locks (live tables and views): the first statements take every lock the file needs, in one fixed order, so a
-- busy object fails the file (lock_timeout 5s PER LOCK, SET LOCAL) before this file changed anything. Order:
--   1. ACCESS EXCLUSIVE on every hub VIEW (schemas core, fin, landing, summary) that reaches a view this file
--      replaces, drops or creates, or a table locked ACCESS EXCLUSIVE in step 2: the views the file changes (25) and
--      every view that reads them or those tables, through other views and through the functions a view calls
--      (45 views in all; the ones that do not exist yet, or any more, are skipped with IF EXISTS, a re-run finds
--      them), dependents before the views they read (top-down, the order a reader takes its locks). Each is
--      ALTER VIEW IF EXISTS v SET SCHEMA <the view's own schema>: it changes nothing (verified on PostgreSQL 17: the
--      catalog row is not even rewritten; oid, options, column defaults, grants, comments, dependencies and the
--      definition stay; RESET (security_barrier) or DROP DEFAULT would clear an operator's setting on a view this file
--      does not replace), locks only that view and does not recurse (LOCK TABLE on a view locks everything it
--      reads). The role that runs the upgrade needs CREATE on the schema for it, as the file's CREATE OR REPLACE
--      VIEW does anyway. A reader that
--      holds a view and waits for a table the next step locks would otherwise deadlock with the DROP VIEW / CREATE
--      OR REPLACE VIEW further down (the file holds the table locks first, the reader holds the view); with the
--      views locked first, a reader and the file queue on the same lock in the same order. The order counts the
--      views a view reaches through functions too (at 0007 core.cutover_window(text) reads v_cutover_identity and
--      core.ticket_chain_head(bigint) reads v_ticket_live, at run time, after the reader holds its own view): the
--      views that call them are locked before the views those read.
--   2. ACCESS EXCLUSIVE on the tables: core.source_system, source_identity, identity_link, deal, sold_line, ticket,
--      automation_rule, alert (and its partitions), health_finding, journey_event (and its partitions),
--      summary.rebuild_queue: ADD CONSTRAINT / ADD COLUMN / DROP TRIGGER need it.
--   3. SHARE ROW EXCLUSIVE on the tables that only get triggers (core.assignee, customer, identity_xref,
--      measure_definition, shared_key_rule, sku, sla_policy, source_cutover, ticket_sla_result, unit_conversion,
--      fin.cost_entry, fx_rate, sold_line_price, landing.source_record and its partitions): readers are not
--      blocked, writers wait.
--   4. SHARE UPDATE EXCLUSIVE on landing.load_batch (COMMENT ON COLUMN): readers and writers continue.
-- All of them are held until this file's transaction commits (one transaction per migration,
-- migrations/env.py), i.e. through the whole file, including the conversion of the queue rows and the cut-over window
-- fill at its end. The
-- NOT VALID checks skip the table scans, so the time is the DDL plus that fill: run it in a quiet window.
-- A deadlock (40P01) or lock timeout (55P03) rolls the file back and is safe to retry. What this guarantees: a
-- transaction that reads ONE hub view waits for the file and then runs, it cannot deadlock with it. Not covered:
-- several views in one query or transaction (their locks are taken in the order the query names them, which can
-- cross the file's order), a join of the tables with no view, a writer that locks several of the tables in another
-- order than the file, and core.lookup_by_any_id (it reads tables). Such a
-- session can still deadlock with the file; PostgreSQL ends one of the two with 40P01, the file's transaction is
-- rolled back or the reader's query fails, and a retry is safe. Stop such readers (the API included) for the
-- upgrade.
-- The wrapper builds identity_link_open_proposal_uq BEFORE this file (core.merge_customer infers it with
-- ON CONFLICT), and the other indexes and the VALIDATE statements AFTER it, all in autocommit under
-- SHARE UPDATE EXCLUSIVE (no writer blocked; the index builds wait for older transactions, database-wide), and
-- checks at the end, in the transaction that stamps the version, that every index and constraint is there.
-- No session-level SET / RESET anywhere (transaction-mode pooler, see 0003). Views are replaced with CREATE
-- OR REPLACE VIEW wherever the columns allow (grants survive); core.v_deal_review, core.v_deal_offering and
-- summary.v_rebuild_pending are dropped and created again (dependents first, no CASCADE), which loses any
-- grant on those three, and core.v_cutover_identity is dropped.
--
-- Not all-or-nothing: the file's transaction commits BEFORE the wrapper's later steps. If a later step fails,
-- Alembic stays at 0007 while the file's objects are already there. Half state A (the unique index was built, the
-- file failed): 0007 plus identity_link_open_proposal_uq. Until the re-run, the old core.merge_customer fails with
-- 23505 when both customers hold an open proposal for the same identity, and a loader's duplicate open proposal is
-- refused: stop merges and run the upgrade again promptly. Half state B (the file committed, an index or VALIDATE
-- failed): revision 10 code is in place and the NOT VALID checks guard every new or updated row. Writes by a role
-- that lacks the grants below fail with "permission denied" from the file's commit on: those of ticket, alert,
-- SLA-result, assignee, sku and the other audited-table writers, those of the nine tables named below (core.deal ...
-- core.unit_conversion) by a writer whose rights on summary.rebuild_queue are narrower than stated below, core.merge_customer() with
-- column-level UPDATE on core.customer and superseding cost entries with column-level SELECT, unless the "before" groups were made, and those of
-- link, customer and cut-over writers also until the "cutover_new" group is made (their triggers write the new tables
-- as the caller). Run the upgrade again; if it stays stuck after the file, make the "cutover_new" group right away, and the group
-- "queue_xid" for the writers given it instead of "queue". Run
-- one upgrade at a time: the file's transaction and the final check lock the
-- alembic_version row first and stop with "the version is no longer 0007" when another upgrade has finished; two
-- that overlap otherwise stop with "being built by another session", a deadlock or "0008 is not complete" (a re-run
-- repairs it); use one login role for all upgrades (an index build by another role is only recognised while the
-- index is invalid).
--
-- Grants. Every trigger below, and every function it calls, runs with the caller's rights, so a least-privilege writer
-- needs more than at 0007: USAGE on schemas and rights on the relations the new triggers touch (the integration tests
-- derive the list from the catalog and run the README's statements; the README does not derive anything). Groups (a
-- holder keeps what it holds): queue = USAGE on schema summary + SELECT, INSERT on summary.rebuild_queue (writers of
-- core.ticket: insert, delete, update of a column that counts; core.alert and its partitions; core.ticket_sla_result;
-- core.identity_link, core.customer; a core.source_cutover writer held both at 0007 already and needs only cutover_read when those rights are table-level);
-- ticket_read = SELECT ON core.ticket, table level, for EVERY role that writes core.ticket (insert, update or delete),
-- whichever column and whatever it holds: the update branch of core.queue_ticket_rebuild always reads core.ticket, and
-- its insert and delete branches read it for a ticket in a migration chain (core.ticket_chain_start and
-- core.ticket_chain_identities); 0006's triggers read less of it (nothing on a delete, fewer columns on an insert or update), and an unchained ticket never reaches the read, so a quick
-- test can pass while a chained one fails with 42501 from the file's commit on; ticket_read_cols = SELECT on the six
-- columns ticket_id, migrated_from_ticket_id, chain_root_ticket_id, chain_depth, opened_at, source_identity_id of
-- core.ticket, for a ticket writer that must stay column-restricted, instead of ticket_read (leaving out any one of them
-- fails some statement); merge_cols = UPDATE (parent_override_origin) on core.customer, for a role with column-level
-- UPDATE that calls core.merge_customer() (the function now writes that column; a role with table-level UPDATE needs
-- nothing); a writer of core.deal, core.deal_offering_override, core.identity_allocation, core.measure_definition, core.sku,
-- core.sku_offering_map, core.sold_line, core.source_cutover or core.unit_conversion that does not hold table-level SELECT
-- on summary.rebuild_queue (column-level SELECT on the columns of 0006 is not enough) needs queue (0008 reads the new column
-- queued_xid; for the eight tables but core.source_cutover, INSERT on the columns of 0006 is enough for the insert);
-- a core.source_cutover writer needs queue unless it holds table-level SELECT and INSERT on the queue: a cut-over edit runs
-- the cut-over refresh at commit as the caller, which inserts and reads source_identity_id of the queue (a column its 0006
-- triggers never touched), so table-level SELECT with INSERT only on the columns its 0006 trigger wrote (scope, from_day, reason) is refused, and so is queue_xid; sla_result = SELECT on core.ticket
-- (SLA-result writers); cutover_read = SELECT on core.customer,
-- core.identity_link, core.source_cutover, core.ticket and summary.day_state (link, customer and cut-over writers);
-- audit_core = INSERT on core.audit_log (writers of core.assignee, sku, measure_definition, shared_key_rule,
-- sla_policy, unit_conversion, identity_xref); audit_fin = INSERT on fin.audit_log (fin.fx_rate, fin.sold_line_price);
-- cost_entry_read = SELECT (is_superseded, supersedes_entry_id) on fin.cost_entry (a role that inserts superseding cost
-- entries and holds column-level SELECT only, e.g. SELECT (cost_entry_id) as at 0007: fin.cost_entry_mark_superseded()
-- and the guard now read both columns; a role with table-level SELECT needs nothing).
-- These objects exist at 0007: make the grants before the upgrade. After it (the objects are new): cutover_new = SELECT,
-- INSERT, DELETE on core.cutover_refresh_request and cutover_refresh_xact, SELECT, INSERT, UPDATE, DELETE on
-- core.cutover_identity_window and SELECT on core.v_cutover_pair and v_cutover_window_expected (link, customer and
-- cut-over writers); job_refresh, job_purge and job_claim for the roles that call core.refresh_cutover_windows(),
-- summary.purge_rebuild_queue() and summary.claim_rebuild(); queue_xid = SELECT (queued_xid) on summary.rebuild_queue,
-- instead of queue for a writer of the nine tables above but core.source_cutover (it cannot be made before the upgrade: the
-- column is new, so those writers fail with "permission denied" from the file's commit until it is made, and queue before
-- the upgrade is the normal way). The writers of those eight tables that hold table-level SELECT on summary.rebuild_queue need
-- nothing new for the queue (audit_core as listed), nor do fin.cost_entry writers with table-level SELECT, nor a
-- core.source_cutover writer with table-level SELECT and INSERT on summary.rebuild_queue (cutover_read and cutover_new as listed). Ready statements and what a holder of each group can forge: README "Grants" (never UPDATE or DELETE on
-- summary.rebuild_queue for a writer, never on the audit logs; grant only to trusted roles). The new views, and
-- core.v_deal_review, v_deal_offering and summary.v_rebuild_pending (dropped and created again), have no grant; every
-- other relation keeps its grants. The new functions, and the six-argument core.deal_quantity, carry PostgreSQL's
-- default EXECUTE for PUBLIC: apply any REVOKE again. CREATE OR REPLACE VIEW also clears the reloptions
-- (security_barrier, security_invoker, check_option) of the views it replaces, and CREATE OR REPLACE TRIGGER resets the
-- firing mode (ENABLE REPLICA / ALWAYS, DISABLE) of the triggers it replaces: list them, the ACLs of the three views and
-- of the four-argument deal_quantity before the upgrade and set them again afterwards (README runbook).
--
-- Re-runnable: every statement here is a no-op or a replacement the second time (CREATE OR
-- REPLACE, IF NOT EXISTS, DROP ... IF EXISTS; the constraint trigger, which has no OR REPLACE, is dropped
-- and created). The queue rows are converted once (nothing matches the second time), and the rebuild rows at
-- the end are added only while no unprocessed row of the same scope and reason 'migration 0008' exists.
-- No BEGIN/COMMIT: the wrapper runs this inside Alembic's transaction.
--
-- The guards need a UTC session with ISO, MDY dates: set for this transaction first.


-- Every statement of this file reads the rows that exist when it runs: a database or role whose default isolation
-- is REPEATABLE READ or SERIALIZABLE would otherwise take its snapshot at the first lock below, before the file has
-- waited for the writers it blocks, and miss their rows (cut-over rows, queue rows) for the whole file. Must be the
-- first statement of the transaction.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SET LOCAL timezone = 'UTC';
SET LOCAL datestyle = 'ISO, MDY';
SET LOCAL search_path = pg_catalog, pg_temp;

-- All locks first, in one fixed order, so a busy object fails this file before it changed anything (the unique
-- index built before it stays). Views first: every hub view that reaches a view this file replaces, drops or
-- creates, or a table it locks ACCESS EXCLUSIVE below (through views and through the functions they call, at
-- 0007 and at head; see the header), readers before the views they read. SET SCHEMA to the view's own schema
-- changes nothing (options, column defaults, grants, comments and dependencies stay; RESET or DROP DEFAULT would
-- clear an operator's setting on a view this file does not replace) and locks only that view.
ALTER VIEW IF EXISTS core.v_after_cutover_record SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_alert_effective SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_alert_missing_ticket SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_allocation_issue SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_cutover_window SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_cutover_window_drift SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_deal_review SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_deal_unattached SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_health_finding_effective SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_identity_hub SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_link_suggestion SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_offboarding_due SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_offboarding_gap SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_offboarding_suspect SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_partition_horizon SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_audit_mode SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_chain_head SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_quality_issue SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_sla_effective SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_unmapped_product SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_unmapped_sku SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_unmatched_identity SET SCHEMA core;
ALTER VIEW IF EXISTS landing.v_feed_run_daily SET SCHEMA landing;
ALTER VIEW IF EXISTS landing.v_late_feed SET SCHEMA landing;
ALTER VIEW IF EXISTS summary.v_alert_daily_allocated SET SCHEMA summary;
ALTER VIEW IF EXISTS summary.v_alert_daily_customer SET SCHEMA summary;
ALTER VIEW IF EXISTS summary.v_missing_day SET SCHEMA summary;
ALTER VIEW IF EXISTS summary.v_rebuild_pending SET SCHEMA summary;
ALTER VIEW IF EXISTS summary.v_ticket_daily_allocated SET SCHEMA summary;
ALTER VIEW IF EXISTS summary.v_ticket_daily_customer SET SCHEMA summary;
ALTER VIEW IF EXISTS core.v_cutover_window_expected SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_deal_offering SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_family_contract_status SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_identity_component SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_identity_current SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_effective SET SCHEMA core;
ALTER VIEW IF EXISTS landing.v_feed_health SET SCHEMA landing;
ALTER VIEW IF EXISTS core.v_contract SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_identity_edge SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_ticket_live SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_cutover_default SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_cutover_identity SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_identity_last_customer SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_sold_line_offering SET SCHEMA core;
ALTER VIEW IF EXISTS core.v_cutover_pair SET SCHEMA core;
-- Then the tables.
LOCK TABLE core.alert, core.automation_rule, core.deal, core.health_finding, core.identity_link,
           core.journey_event, core.sold_line, core.source_identity, core.source_system, core.ticket,
           summary.rebuild_queue
  IN ACCESS EXCLUSIVE MODE;
LOCK TABLE core.assignee, core.customer, core.identity_xref, core.measure_definition, core.shared_key_rule,
           core.sku, core.sla_policy, core.source_cutover, core.ticket_sla_result, core.unit_conversion,
           fin.cost_entry, fin.fx_rate, fin.sold_line_price, landing.source_record
  IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE landing.load_batch IN SHARE UPDATE EXCLUSIVE MODE;

-- ---- summary.rebuild_queue: queued_xid, the 9 scopes, the old rows converted, the target checks ----
-- Stable default: the column is not stored per row, so no rewrite; the rows already there read as this
-- transaction's id.
ALTER TABLE summary.rebuild_queue ADD COLUMN IF NOT EXISTS queued_xid xid8 NOT NULL DEFAULT pg_current_xact_id();

ALTER TABLE summary.rebuild_queue DROP CONSTRAINT IF EXISTS rebuild_queue_scope_check;
ALTER TABLE summary.rebuild_queue ADD CONSTRAINT rebuild_queue_scope_check CHECK (scope IN
  ('identity', 'customer', 'ticket_day', 'ticket_noid_day', 'ticket_all_day',
   'alert_day', 'alert_noid_day', 'alert_all_day', 'all_sold')) NOT VALID;

-- At revision 7 a ticket_day or alert_day row without an identity meant every identity. Revision 10 has
-- scopes of its own for that (processed rows too, so the table reads one way). Before the two checks
-- below and before the trigger that refuses updates of queue rows. A re-run finds nothing to convert.
UPDATE summary.rebuild_queue SET scope = 'ticket_all_day'
 WHERE scope = 'ticket_day' AND source_identity_id IS NULL AND customer_id IS NULL;
UPDATE summary.rebuild_queue SET scope = 'alert_all_day'
 WHERE scope = 'alert_day' AND source_identity_id IS NULL AND customer_id IS NULL;

-- The scope check above and the two below are NOT VALID: VALIDATE runs in
-- migrations/versions/0008_schema_rev10.py (autocommit, after this commits).
ALTER TABLE summary.rebuild_queue DROP CONSTRAINT IF EXISTS rebuild_queue_check;
ALTER TABLE summary.rebuild_queue ADD CONSTRAINT rebuild_queue_check
  CHECK (scope NOT IN ('ticket_day', 'alert_day') OR source_identity_id IS NOT NULL) NOT VALID;
ALTER TABLE summary.rebuild_queue DROP CONSTRAINT IF EXISTS rebuild_queue_check1;
ALTER TABLE summary.rebuild_queue ADD CONSTRAINT rebuild_queue_check1
  CHECK (scope NOT IN ('ticket_noid_day', 'alert_noid_day', 'ticket_all_day', 'alert_all_day', 'all_sold')
         OR (source_identity_id IS NULL AND customer_id IS NULL)) NOT VALID;

-- ---- http(s) URL checks, NOT VALID (VALIDATE in the wrapper) ----
ALTER TABLE core.source_system DROP CONSTRAINT IF EXISTS source_system_record_url_template_check;
ALTER TABLE core.source_system ADD CONSTRAINT source_system_record_url_template_check
  CHECK (record_url_template IS NULL OR record_url_template ~* '^https?://') NOT VALID;
ALTER TABLE core.source_identity DROP CONSTRAINT IF EXISTS source_identity_source_url_check;
ALTER TABLE core.source_identity ADD CONSTRAINT source_identity_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.ticket DROP CONSTRAINT IF EXISTS ticket_source_url_check;
ALTER TABLE core.ticket ADD CONSTRAINT ticket_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.alert DROP CONSTRAINT IF EXISTS alert_source_url_check;
ALTER TABLE core.alert ADD CONSTRAINT alert_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.deal DROP CONSTRAINT IF EXISTS deal_source_url_check;
ALTER TABLE core.deal ADD CONSTRAINT deal_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.sold_line DROP CONSTRAINT IF EXISTS sold_line_source_url_check;
ALTER TABLE core.sold_line ADD CONSTRAINT sold_line_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.automation_rule DROP CONSTRAINT IF EXISTS automation_rule_source_url_check;
ALTER TABLE core.automation_rule ADD CONSTRAINT automation_rule_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.health_finding DROP CONSTRAINT IF EXISTS health_finding_source_url_check;
ALTER TABLE core.health_finding ADD CONSTRAINT health_finding_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;
ALTER TABLE core.journey_event DROP CONSTRAINT IF EXISTS journey_event_source_url_check;
ALTER TABLE core.journey_event ADD CONSTRAINT journey_event_source_url_check
  CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID;

-- ---- objects the draft replaces under another shape: dropped before the new ones are made ----
-- Dependents first, without CASCADE. v_deal_offering gets a column in the middle, which CREATE OR REPLACE
-- VIEW cannot do. The old four-argument deal_quantity goes now, so that a call with fewer arguments is
-- not ambiguous between it and the new six-argument one.
DROP VIEW IF EXISTS core.v_deal_review;
DROP VIEW IF EXISTS core.v_deal_offering;
DROP VIEW IF EXISTS summary.v_rebuild_pending;
DROP FUNCTION IF EXISTS core.deal_quantity(text, numeric, numeric, numeric);
-- Replaced by identity_link_rebuild_ins / _upd below (rebuilds are queued per statement, by identity).
DROP TRIGGER IF EXISTS identity_link_rebuild ON core.identity_link;

-- ---- objects of revision 10 in the draft's order (changed ones replaced, new ones created) ----


-- ---------------------------------------------------------------------------
-- Shared helpers
-- ---------------------------------------------------------------------------
-- Today as a UTC day, whatever the session's time zone. Unpinned and inlined on purpose (see core.deal_quantity):
-- every call in the body matches pg_catalog signatures exactly, with no implicit cast (the zone is typed text).
CREATE OR REPLACE FUNCTION core.utc_today() RETURNS date
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT (now() AT TIME ZONE 'UTC'::text)::date
$$;

-- Refuses a write from a session that is not in UTC, or whose DateStyle is not exactly ISO, MDY. Attached to every
-- table and partition at the end of this file, and to each partition ensure_year_partitions creates.
-- A zone counts as UTC only if it is on the alias list below AND its offset right now is zero. A zone
-- that merely has offset 0 today (Europe/London in winter) is refused.
CREATE OR REPLACE FUNCTION core.require_utc_session() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF EXTRACT(timezone FROM now()) <> 0
     OR upper(current_setting('TimeZone')) NOT IN
          ('UTC', 'ETC/UTC', 'UCT', 'ETC/UCT', 'ZULU', 'ETC/ZULU', 'UNIVERSAL', 'ETC/UNIVERSAL',
           'GMT', 'ETC/GMT', 'GMT0', 'ETC/GMT0', 'GMT+0', 'GMT-0', 'ETC/GMT+0', 'ETC/GMT-0',
           'GREENWICH', 'ETC/GREENWICH', 'UTC0', 'UTC+0', 'UTC-0',
           '+00', '-00', '+0', '-0', '+00:00', '-00:00',
           '<+00>-00', '<+00>+00', '<-00>-00', '<-00>+00') THEN   -- the last four: how PostgreSQL spells '+00'
    RAISE EXCEPTION 'CEM accepts writes only from a UTC session; this session is in %', current_setting('TimeZone')
      USING HINT = 'SET timezone = ''UTC'' on the connection or the role.';
  END IF;
  IF current_setting('DateStyle') <> 'ISO, MDY' THEN
    RAISE EXCEPTION 'CEM accepts writes only from a session with DateStyle ISO, MDY (one fixed day/month order); this session has %', current_setting('DateStyle')
      USING HINT = 'SET datestyle = ''ISO, MDY'' on the connection or the role.';
  END IF;
  RETURN NULL;
END $$;

-- Refuses TRUNCATE. Attached to the audit logs, the cost table, the identity links, the cut-over rows and the landing
-- change history (parent and every partition), which are never emptied.
CREATE OR REPLACE FUNCTION core.refuse_truncate() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION '%.% is never truncated', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

CREATE OR REPLACE FUNCTION core.touch_updated_at() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;

-- Bumps updated_at only when something actually changed, so a re-pull of unchanged rows
-- does not mark them "changed today".
CREATE OR REPLACE FUNCTION core.set_updated_at() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF NEW IS DISTINCT FROM OLD THEN
    NEW.updated_at := now();
  END IF;
  RETURN NEW;
END $$;

-- Rejects a loop in a single-column self-reference (ticket parent, migration chain, merge chain, ...).
-- Args: 0 = primary key column, 1 = self-referencing column.
-- Attach on UPDATE only, WHEN (NEW.col IS DISTINCT FROM OLD.col), so rows that do not touch the reference
-- never pay for it. There is no INSERT trigger: keys are GENERATED ALWAYS, so no existing row can point at a
-- row that is still being inserted, and a row pointing at itself is refused by a CHECK on each table.
CREATE OR REPLACE FUNCTION core.reject_cycle() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_self  bigint := (to_jsonb(NEW) ->> TG_ARGV[0])::bigint;
  v_start bigint := (to_jsonb(NEW) ->> TG_ARGV[1])::bigint;
  v_hit   boolean;
BEGIN
  IF v_start IS NULL THEN RETURN NEW; END IF;
  EXECUTE format($q$
    WITH RECURSIVE up AS (
      SELECT t.%1$I AS id, t.%2$I AS nxt, 1 AS lvl FROM %3$I.%4$I t WHERE t.%1$I = $1
      UNION ALL
      SELECT t.%1$I, t.%2$I, up.lvl + 1 FROM %3$I.%4$I t JOIN up ON t.%1$I = up.nxt WHERE up.lvl < 200
    )
    SELECT COALESCE(bool_or(id = $2), false) FROM up$q$,
    TG_ARGV[0], TG_ARGV[1], TG_TABLE_SCHEMA, TG_TABLE_NAME)
  INTO v_hit USING v_start, v_self;
  IF v_hit THEN
    RAISE EXCEPTION '%.%: % = % would create a loop', TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_ARGV[1], v_start;
  END IF;
  RETURN NEW;
END $$;

-- Creates missing yearly partitions: UTC year bounds, named <table>_YYYY. There are no default partitions: a
-- row for a year with no partition is rejected at insert, so loaders check the partition range first and
-- record misfits in landing.rejected_row. Each year is attempted on its own and the years that were created are
-- kept: a year that fails is named in a WARNING and the call still returns the count made, so one bad year
-- never rolls back the others. The alarm is core.v_partition_horizon (below_minimum), not this call's status.
-- Schedule it daily, one statement
-- per table, as the table owner. The lock timeout and the search path belong to the function (SET clauses below), so it never
-- leaks into the caller's transaction. Each new partition gets the UTC guard trigger (statement triggers
-- on a parent do not reach its partitions), and each new landing.source_record partition also gets the
-- no-truncate trigger (the parent's trigger does not fire when a partition is truncated directly), and each new
-- core.alert partition also gets the two alert rebuild triggers (the parent's statement triggers do not fire for a
-- write addressed to a partition).
CREATE OR REPLACE FUNCTION core.ensure_year_partitions(p_parent regclass, p_from_year int, p_years int)
RETURNS int
LANGUAGE plpgsql
SET lock_timeout = '5s'
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_nsp text; v_rel text; v_keytype text; v_part text;
  v_year int; v_made int := 0; v_failed text := '';
BEGIN
  SELECT ns.nspname, c.relname, format_type(a.atttypid, NULL)
    INTO v_nsp, v_rel, v_keytype
  FROM pg_class c
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
  JOIN pg_partitioned_table pt ON pt.partrelid = c.oid
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = pt.partattrs[0]
  WHERE c.oid = p_parent;
  IF v_rel IS NULL THEN
    RAISE EXCEPTION '% is not a partitioned table', p_parent;
  END IF;
  FOR i IN 0 .. p_years - 1 LOOP
    v_year := p_from_year + i;
    v_part := v_rel || '_' || lpad(v_year::text, 4, '0');
    CONTINUE WHEN to_regclass(format('%I.%I', v_nsp, v_part)) IS NOT NULL;
    BEGIN
      EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.%I FOR VALUES FROM (%L) TO (%L)',
                     v_nsp, v_part, v_nsp, v_rel,
                     CASE WHEN v_keytype = 'date' THEN lpad(v_year::text, 4, '0') || '-01-01'
                          ELSE lpad(v_year::text, 4, '0') || '-01-01 00:00:00+00' END,
                     CASE WHEN v_keytype = 'date' THEN lpad((v_year + 1)::text, 4, '0') || '-01-01'
                          ELSE lpad((v_year + 1)::text, 4, '0') || '-01-01 00:00:00+00' END);
      EXECUTE format('CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON %I.%I '
                     'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', v_nsp, v_part);
      IF v_nsp = 'landing' AND v_rel = 'source_record' THEN   -- the change history is never truncated, partition by partition
        EXECUTE format('CREATE OR REPLACE TRIGGER no_truncate BEFORE TRUNCATE ON %I.%I '
                       'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', v_nsp, v_part);
      END IF;
      IF v_nsp = 'core' AND v_rel = 'alert' THEN   -- a write addressed to the partition queues the rollup rebuild too
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_ins AFTER INSERT ON %I.%I '
                       'REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                       v_nsp, v_part);
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_upd AFTER UPDATE ON %I.%I '
                       'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows '
                       'FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()', v_nsp, v_part);
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_del AFTER DELETE ON %I.%I '
                       'REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                       v_nsp, v_part);
      END IF;
      v_made := v_made + 1;
    EXCEPTION WHEN OTHERS THEN
      v_failed := v_failed || format(' %s (%s)', v_part, SQLERRM);
    END;
  END LOOP;
  IF v_failed <> '' THEN
    RAISE WARNING 'partition creation failed for:%', v_failed;
  END IF;
  RETURN v_made;
END $$;

-- Autovacuum never analyzes a partitioned parent (only its partitions), so the planner has no statistics for
-- queries that go through the parent. Schedule this nightly. Returns the number of parents analyzed.
CREATE OR REPLACE FUNCTION core.analyze_partitioned_parents() RETURNS int
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE r record; v_n int := 0;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind = 'p' AND n.nspname IN ('landing', 'core')
    ORDER BY n.nspname, c.relname
  LOOP
    EXECUTE format('ANALYZE %I.%I', r.nspname, r.relname);
    v_n := v_n + 1;
  END LOOP;
  RETURN v_n;
END $$;

-- Salesforce 15-character ids are case-sensitive; the 18-character form is not. Loaders store the
-- 18-character form; this converts a 15-character id typed into a lookup.
-- No SET search_path, deliberately: the function is an index expression (source_identity_sfkey_idx) and a
-- clause would stop the planner folding it into the calling query. It is safe unpinned because nothing in the body
-- needs an implicit cast: every operator has int4 or text on both sides, every call (length, ascii, substr,
-- generate_series, string_agg) takes exactly the types it is given, and the literals are typed. A planted
-- operator or function in another schema therefore never beats the pg_catalog one (tests/schema/round6_guards.sql).
CREATE OR REPLACE FUNCTION core.sf_id18(p text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN length(p) <> 15 THEN p ELSE p || (
    SELECT string_agg(
             substr('ABCDEFGHIJKLMNOPQRSTUVWXYZ012345'::text,
                    1 + (SELECT COALESCE(sum(1 << (i - 1)), 0)::int
                         FROM generate_series(1, 5) AS i
                         WHERE ascii(substr(p, c * 5 + i, 1)) BETWEEN 65 AND 90),
                    1),
             ''::text ORDER BY c)
    FROM generate_series(0, 2) AS c)
  END
$$;

-- Trigger args = the primary key column(s). Rows of fin tables are written to fin.audit_log.
CREATE OR REPLACE FUNCTION core.audit_row() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_before jsonb; v_after jsonb; v_row jsonb; v_pk text := ''; v_col text;
  v_actor text := COALESCE(NULLIF(current_setting('cem.actor', true), ''), session_user);
BEGIN
  IF TG_OP <> 'INSERT' THEN v_before := to_jsonb(OLD); END IF;
  IF TG_OP <> 'DELETE' THEN v_after  := to_jsonb(NEW); END IF;
  v_row := COALESCE(v_after, v_before);
  FOREACH v_col IN ARRAY TG_ARGV LOOP
    v_pk := v_pk || CASE WHEN v_pk = '' THEN '' ELSE '|' END || COALESCE(v_row ->> v_col, '');
  END LOOP;
  IF TG_TABLE_SCHEMA = 'fin' THEN
    INSERT INTO fin.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  ELSE
    INSERT INTO core.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER shared_key_rule_audit AFTER INSERT OR UPDATE OR DELETE ON core.shared_key_rule
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_a', 'source_system_b');

-- Keeps the override bookkeeping (who made the override; a merge override gives way when Salesforce
-- moves the parent), sets the parent in effect, then rejects loops, a merged-away parent, and more than
-- 10 levels (counting both the ancestors of the new parent and the subtree being moved).
CREATE OR REPLACE FUNCTION core.customer_hierarchy_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_up int; v_down int := 0; v_cycle boolean; v_parent_merged bigint;
  v_override_touched boolean := true;   -- the override columns were written by this statement
  v_origin_written boolean := NEW.parent_override_origin IS NOT NULL;   -- so was the origin (insert: given)
BEGIN
  IF TG_OP = 'UPDATE' THEN
    v_override_touched := NEW.parent_is_overridden IS DISTINCT FROM OLD.parent_is_overridden
                       OR NEW.override_parent_customer_id IS DISTINCT FROM OLD.override_parent_customer_id;
    v_origin_written := NEW.parent_override_origin IS DISTINCT FROM OLD.parent_override_origin;
    IF NOT v_override_touched AND NOT v_origin_written AND OLD.parent_override_origin = 'merge'
       AND NEW.source_parent_customer_id IS DISTINCT FROM OLD.source_parent_customer_id THEN
      NEW.parent_is_overridden := false;
      NEW.override_parent_customer_id := NULL;
    END IF;
  END IF;
  -- The origin is a plain column: 'merge' only when the statement writes it ('steward' otherwise). Nothing
  -- is authorized by it: a merge-origin override merely gives way to Salesforce, which is the safe direction.
  IF NOT NEW.parent_is_overridden THEN
    NEW.parent_override_origin := NULL;
  ELSIF v_origin_written AND NEW.parent_override_origin = 'merge' THEN
    NULL;
  ELSIF v_override_touched OR v_origin_written THEN
    NEW.parent_override_origin := 'steward';
  ELSE
    NEW.parent_override_origin := COALESCE(OLD.parent_override_origin, 'steward');
  END IF;
  NEW.parent_customer_id := CASE WHEN NEW.parent_is_overridden THEN NEW.override_parent_customer_id
                                 ELSE NEW.source_parent_customer_id END;
  IF NEW.parent_customer_id IS NULL
     OR (TG_OP = 'UPDATE' AND NEW.parent_customer_id IS NOT DISTINCT FROM OLD.parent_customer_id) THEN
    RETURN NEW;
  END IF;
  -- The parent row is read FOR KEY SHARE, whatever its state: a merge mark of that parent in another transaction takes
  -- the row FOR UPDATE before it looks for children (see core.merge_guard), which conflicts with this lock, so a mark
  -- and this re-parent serialize and whichever comes second sees the other's committed state. A tuple lock occupies no
  -- slot in the shared lock table (an advisory lock per parent exhausted it on a bulk load of a few thousand
  -- children) and does not conflict with an ordinary rename of the parent (a non-key update).
  SELECT p.merged_into_customer_id INTO v_parent_merged
  FROM core.customer p WHERE p.customer_id = NEW.parent_customer_id FOR KEY SHARE;
  IF v_parent_merged IS NOT NULL THEN
    RAISE EXCEPTION 'parent % was merged away; use its survivor', NEW.parent_customer_id;
  END IF;
  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl
    FROM core.customer c WHERE c.customer_id = NEW.parent_customer_id
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id
    WHERE up.lvl < 20
  )
  SELECT max(lvl), COALESCE(bool_or(customer_id = NEW.customer_id), false) INTO v_up, v_cycle FROM up;
  IF v_cycle THEN
    RAISE EXCEPTION 'customer % would become its own ancestor', NEW.customer_id;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    WITH RECURSIVE down AS (
      SELECT c.customer_id, 0 AS lvl FROM core.customer c WHERE c.customer_id = NEW.customer_id
      UNION ALL
      SELECT c.customer_id, down.lvl + 1
      FROM core.customer c JOIN down ON c.parent_customer_id = down.customer_id
      WHERE down.lvl < 20
    )
    SELECT max(lvl) INTO v_down FROM down;
  END IF;
  IF v_up + v_down > 9 THEN
    RAISE EXCEPTION 'customer hierarchy would be deeper than 10 levels';
  END IF;
  RETURN NEW;
END $$;

-- A steward's manual evidence is audited; loader-found references refresh last_seen_at on every pull and are not.
-- An UPDATE is audited when the row is manual before or after it, so demoting a manual row to field_reference (a loader
-- upsert) leaves its manual state in the log; a WHEN on an INSERT trigger cannot name OLD, hence two triggers.
CREATE OR REPLACE TRIGGER identity_xref_audit AFTER INSERT ON core.identity_xref
  FOR EACH ROW WHEN (NEW.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE OR REPLACE TRIGGER identity_xref_audit_upd AFTER UPDATE ON core.identity_xref
  FOR EACH ROW WHEN (NEW.evidence = 'manual' OR OLD.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE OR REPLACE TRIGGER identity_xref_audit_del AFTER DELETE ON core.identity_xref
  FOR EACH ROW WHEN (OLD.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE OR REPLACE TRIGGER identity_link_no_truncate BEFORE TRUNCATE ON core.identity_link
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- Guards: a link cannot be repointed; a merged-away customer holds no current links; a customer can only be
-- marked merged once nothing current points at it any more (no open link, no customer with it as the parent in
-- effect; a survivor's own Salesforce parent may still name it, its override having taken over), which is the
-- state core.merge_customer() leaves before it marks. No session setting authorizes any of this.
CREATE OR REPLACE FUNCTION core.merge_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE v_merged_into bigint;
BEGIN
  IF TG_TABLE_NAME = 'identity_link' THEN
    IF TG_OP = 'UPDATE' AND (NEW.customer_id <> OLD.customer_id OR NEW.source_identity_id <> OLD.source_identity_id) THEN
      RAISE EXCEPTION 'a link is never repointed; end it and create a new one';
    END IF;
    IF NEW.valid_to IS NULL AND NEW.link_status <> 'rejected' THEN
      -- The customer row is read FOR KEY SHARE, whatever its state: a merge mark in another transaction takes the row
      -- FOR UPDATE (in the branch below) before it looks for links, which conflicts with this lock, so this waits for
      -- the mark to commit and then reads it (a new statement, a new snapshot, under READ COMMITTED); and once this
      -- link is in, a later mark waits for this transaction. A plain EXISTS would lock nothing and let a pending mark
      -- and a pending link both pass. KEY SHARE does not conflict with an ordinary update of the customer (a
      -- Salesforce rename is a non-key update), nor with another KEY SHARE (two loaders never wait for each other, and
      -- the foreign key check of the link takes the same lock anyway). A tuple lock occupies no slot in the shared lock
      -- table: an advisory lock per customer exhausted it on a load of a few thousand links.
      SELECT c.merged_into_customer_id INTO v_merged_into
      FROM core.customer c WHERE c.customer_id = NEW.customer_id FOR KEY SHARE;
      IF v_merged_into IS NOT NULL THEN
        RAISE EXCEPTION 'customer % was merged away; link to its survivor', NEW.customer_id;
      END IF;
    END IF;
  ELSIF NEW.merged_into_customer_id IS DISTINCT FROM OLD.merged_into_customer_id THEN
    IF OLD.merged_into_customer_id IS NOT NULL OR NEW.merged_into_customer_id IS NULL THEN
      RAISE EXCEPTION 'a merge is never undone or redirected';
    END IF;
    -- The tests below must see every link and child another transaction has committed once this one holds the lock,
    -- which only a fresh snapshot per statement gives: a mark under REPEATABLE READ or SERIALIZABLE could pass on a
    -- stale snapshot while a link or re-parent commits beside it.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'a customer must be marked merged in a READ COMMITTED transaction (this one is %)',
        current_setting('transaction_isolation')
        USING HINT = 'Run core.merge_customer() in a READ COMMITTED transaction, the default.';
    END IF;
    -- The customer row is locked FOR UPDATE BEFORE the tests (the UPDATE itself only holds the weaker lock of a non-key
    -- update, which does not conflict with FOR KEY SHARE): this waits for every pending link to this customer and every
    -- pending child re-parent under it (they hold FOR KEY SHARE until they commit), and holds off new ones until this
    -- commits.
    PERFORM 1 FROM core.customer c WHERE c.customer_id = OLD.customer_id FOR UPDATE;
    IF EXISTS (SELECT 1 FROM core.identity_link l
               WHERE l.customer_id = OLD.customer_id AND l.valid_to IS NULL AND l.link_status <> 'rejected')
       OR EXISTS (SELECT 1 FROM core.customer ch
                  WHERE ch.parent_customer_id = OLD.customer_id AND ch.customer_id <> OLD.customer_id) THEN
      RAISE EXCEPTION 'use core.merge_customer() to merge customers: customer % still has current links or child customers', OLD.customer_id;
    END IF;
  END IF;
  RETURN NEW;
END $$;

-- Link history is append-only: a link is never deleted, and once it has ended its end never moves. Its
-- start may change only while the link is still a proposal (including in the very update that confirms it);
-- once confirmed, the start is frozen. Status moves one way: proposed -> confirmed or rejected. A confirmed
-- link stays confirmed (it is ended by valid_to) and a rejected one is final, so history cannot be re-opened
-- by stepping a link back to proposed, re-dating it and confirming it again, nor hidden by rejecting it. Past
-- quantities and rollups are resolved through these dates, so rewriting them rewrites history; a proposal has
-- not been used yet, so correcting its start is safe.
CREATE OR REPLACE FUNCTION core.identity_link_history_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'a link is never deleted; end it (set valid_to) or reject it';
  END IF;
  IF NEW.link_status IS DISTINCT FROM OLD.link_status AND OLD.link_status <> 'proposed' THEN
    RAISE EXCEPTION 'a % link stays %; a link''s status moves only from proposed to confirmed or rejected',
      OLD.link_status, OLD.link_status;
  END IF;
  IF NEW.valid_from IS DISTINCT FROM OLD.valid_from AND OLD.link_status <> 'proposed' THEN
    RAISE EXCEPTION 'a link''s start moves only while it is a proposal; end it and create a new one';
  END IF;
  IF OLD.valid_to IS NOT NULL AND NEW.valid_to IS DISTINCT FROM OLD.valid_to THEN
    RAISE EXCEPTION 'an ended link''s end never moves; create a new link instead';
  END IF;
  RETURN NEW;
END $$;

-- The only way to merge a duplicate customer into a survivor. One transaction:
-- lifts the survivor out from under the duplicate if needed (the lift is a 'merge' override, which
-- gives way to Salesforce the next time its parent changes; it is skipped when the duplicate itself sits
-- under the survivor, where there is nothing to lift), moves the duplicate's children and current links to
-- the survivor, then marks the duplicate merged last: the guard on that mark accepts it only once no current
-- link and no child still points at the duplicate. A link that has not started yet is ended one microsecond
-- after its start (the end must be later than the start). Ended links and every other reference to the
-- duplicate (costs, service targets, past summaries) are resolved to the survivor when read, through
-- core.v_customer_resolved.
CREATE OR REPLACE FUNCTION core.merge_customer(p_from bigint, p_into bigint, p_actor text)
RETURNS void
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_now        timestamptz := clock_timestamp();
  v_from       core.customer; v_into core.customer;
  v_into_below boolean;      -- the survivor sits under the duplicate
  v_from_below boolean;      -- the duplicate sits under the survivor
  v_marked     bigint[];
  v_moved      bigint[];     -- identities whose confirmed link moved to the survivor
BEGIN
  IF p_from = p_into THEN RAISE EXCEPTION 'cannot merge a customer into itself'; END IF;
  SELECT * INTO v_from FROM core.customer WHERE customer_id = p_from FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'customer % does not exist', p_from; END IF;
  SELECT * INTO v_into FROM core.customer WHERE customer_id = p_into FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'customer % does not exist', p_into; END IF;
  IF v_from.merged_into_customer_id IS NOT NULL THEN RAISE EXCEPTION 'customer % is already merged', p_from; END IF;
  IF v_into.merged_into_customer_id IS NOT NULL THEN RAISE EXCEPTION 'customer % was itself merged away', p_into; END IF;

  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl FROM core.customer c WHERE c.customer_id = p_into
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id WHERE up.lvl < 20
  )
  SELECT COALESCE(bool_or(customer_id = p_from), false) INTO v_into_below FROM up;
  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl FROM core.customer c WHERE c.customer_id = p_from
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id WHERE up.lvl < 20
  )
  SELECT COALESCE(bool_or(customer_id = p_into), false) INTO v_from_below FROM up;

  -- the survivor takes the duplicate's place in the hierarchy when it sits anywhere under it
  -- (child, grandchild, ...) or has no parent; when the duplicate sits under the survivor, the survivor stays
  -- where it is (the duplicate's parent is the survivor or one of its descendants)
  IF NOT v_from_below
     AND (v_into_below OR (v_into.parent_customer_id IS NULL AND v_from.parent_customer_id IS NOT NULL)) THEN
    -- an existing merge-origin override is first stepped to 'steward' so that the write below counts as the
    -- origin being written by this statement
    UPDATE core.customer SET parent_override_origin = 'steward'
     WHERE customer_id = p_into AND parent_override_origin = 'merge';
    UPDATE core.customer
       SET parent_is_overridden = true, override_parent_customer_id = v_from.parent_customer_id,
           parent_override_origin = 'merge'
     WHERE customer_id = p_into;
  END IF;

  -- children move to the survivor; a child's merge-origin override is stepped to 'steward' around the move so
  -- that repointing it is not mistaken for Salesforce moving the parent, then set back
  WITH stepped AS (
    UPDATE core.customer SET parent_override_origin = 'steward'
     WHERE parent_override_origin = 'merge' AND customer_id <> p_into
       AND (source_parent_customer_id = p_from OR override_parent_customer_id = p_from)
    RETURNING customer_id
  )
  SELECT array_agg(customer_id) INTO v_marked FROM stepped;
  UPDATE core.customer
     SET source_parent_customer_id   = CASE WHEN source_parent_customer_id = p_from THEN p_into
                                            ELSE source_parent_customer_id END,
         override_parent_customer_id = CASE WHEN override_parent_customer_id = p_from THEN p_into
                                            ELSE override_parent_customer_id END
   WHERE (source_parent_customer_id = p_from OR override_parent_customer_id = p_from)
     AND customer_id <> p_into;
  IF v_marked IS NOT NULL THEN
    UPDATE core.customer SET parent_override_origin = 'merge'
     WHERE customer_id = ANY (v_marked) AND parent_is_overridden;
  END IF;

  WITH ended AS (
    UPDATE core.identity_link
       SET valid_to = GREATEST(v_now, valid_from + interval '1 microsecond')
    WHERE customer_id = p_from AND valid_to IS NULL AND link_status <> 'rejected'
    RETURNING source_identity_id, confidence, link_status, valid_to
  ), moved AS (
    INSERT INTO core.identity_link
      (source_identity_id, customer_id, match_method, confidence, link_status, valid_from, decided_by, decided_at, note)
    SELECT source_identity_id, p_into, 'merge', confidence, link_status, valid_to, p_actor, v_now,
           'moved by merge of customer ' || p_from
    FROM ended e
    -- a proposal is not moved when the survivor already holds a confirmed open link for that identity, or when the
    -- duplicate's own confirmed link for it moves in this same statement (which the NOT EXISTS on the table cannot see:
    -- it reads the statement's snapshot): it could never be confirmed (one customer per identity at a time); the
    -- duplicate's proposal is still ended above
    WHERE e.link_status <> 'proposed'
       OR (NOT EXISTS (SELECT 1 FROM core.identity_link k
                       WHERE k.source_identity_id = e.source_identity_id AND k.customer_id = p_into
                         AND k.link_status = 'confirmed' AND k.valid_to IS NULL)
           AND NOT EXISTS (SELECT 1 FROM ended c
                           WHERE c.source_identity_id = e.source_identity_id AND c.link_status = 'confirmed'))
    -- a proposal the survivor already holds for the same identity is not repeated (the duplicate's was still ended
    -- above); the conflict target is the open-proposal index only, so any other conflict still raises
    ON CONFLICT (source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL DO NOTHING
    RETURNING source_identity_id, link_status
  )
  SELECT array_agg(m.source_identity_id) FILTER (WHERE m.link_status = 'confirmed') INTO v_moved FROM moved m;
  -- the survivor's own open proposal for an identity whose confirmed link it has just received could never be confirmed
  -- either (the confirmation would overlap the moved link): it is ended, like the duplicate's
  IF v_moved IS NOT NULL THEN
    UPDATE core.identity_link p
       SET valid_to = GREATEST(v_now, p.valid_from + interval '1 microsecond')
     WHERE p.customer_id = p_into AND p.link_status = 'proposed' AND p.valid_to IS NULL
       AND p.source_identity_id = ANY (v_moved);
  END IF;

  UPDATE core.customer SET merged_into_customer_id = p_into WHERE customer_id = p_from;
END $$;

-- Checked at commit: on every day an allocation of this identity starts within this row's dates (and on this
-- row's own start), the shares in force add up to at most 1.
CREATE OR REPLACE FUNCTION core.identity_allocation_share_check() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '5s'
AS $$
DECLARE v_day date; v_total numeric;
BEGIN
  -- The check relies on seeing a concurrent session's committed rows once it holds the lock, which only a fresh
  -- snapshot per statement gives: under REPEATABLE READ or SERIALIZABLE both sessions could pass and together exceed 1.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'identity allocations must be written in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  -- Serialize checks per identity: a concurrent transaction's commit-time check waits here, then sees our
  -- committed rows, so two sessions cannot each pass and together exceed 1. Two-key form: the first key is the CEM
  -- class (1128615217, 'CEM1' = 0x43454D31, the allocation share check), the second the identity folded to int4, so a session that takes advisory locks of its own
  -- on small numbers cannot hold this one; a collision of two identities only serializes them. Waits at most 5 s
  -- (the function's lock_timeout) and then fails, instead of stalling every writer behind a lock someone holds.
  PERFORM pg_advisory_xact_lock(1128615217, hashint8(NEW.source_identity_id));
  FOR v_day IN
    SELECT NEW.valid_from
    UNION
    SELECT a.valid_from FROM core.identity_allocation a
    WHERE a.source_identity_id = NEW.source_identity_id
      AND a.valid_from > NEW.valid_from
      AND (NEW.valid_to IS NULL OR a.valid_from < NEW.valid_to)
  LOOP
    SELECT COALESCE(sum(a.share), 0) INTO v_total
    FROM core.identity_allocation a
    WHERE a.source_identity_id = NEW.source_identity_id
      AND a.valid_from <= v_day AND (a.valid_to IS NULL OR a.valid_to > v_day);
    -- the same tolerance as the views: a total within 0.00001 of 1, the bound included, counts as 1 (three shares of 0.333334)
    IF v_total > 1 + 0.00001 THEN
      RAISE EXCEPTION 'identity %: allocation shares add up to % on %, above 1', NEW.source_identity_id, v_total, v_day;
    END IF;
  END LOOP;
  RETURN NULL;
END $$;

-- The id is GENERATED ALWAYS, which still allows UPDATE ... SET source_cutover_id = DEFAULT (a new id from the sequence). The
-- cut-over statement triggers match the rows of the old and the new transition table on the id, so a row whose id moved
-- matched nothing there: no isolation refusal and no refresh request (and an id-only change can change which
-- row of a pair wins, the lowest id). Like core.ticket and core.alert, the id never changes; the trigger fires before
-- core.source_cutover_updated (names sort). It is an ordinary row trigger (not ENABLE ALWAYS), so, like every trigger of this
-- file, it does not fire in a session with session_replication_role = replica (a privileged setting).
CREATE OR REPLACE FUNCTION core.refuse_cutover_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)', OLD.source_cutover_id, NEW.source_cutover_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE OR REPLACE TRIGGER source_cutover_id_immutable BEFORE UPDATE ON core.source_cutover
  FOR EACH ROW WHEN (NEW.source_cutover_id IS DISTINCT FROM OLD.source_cutover_id)
  EXECUTE FUNCTION core.refuse_cutover_id_change();

-- A TRUNCATE would leave the stored windows stale, queue nothing and write no audit row: delete rows instead.
CREATE OR REPLACE TRIGGER source_cutover_no_truncate BEFORE TRUNCATE ON core.source_cutover
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- Audited where a steward decides (team_id: on insert when it is set, and when it changes) and on delete; a loader
-- refreshing names, or inserting an assignee with no team, does not write audit rows.
CREATE OR REPLACE TRIGGER assignee_audit_ins AFTER INSERT ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS NOT NULL)
  EXECUTE FUNCTION core.audit_row('assignee_id');

CREATE OR REPLACE TRIGGER assignee_audit_upd AFTER UPDATE ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS DISTINCT FROM OLD.team_id)
  EXECUTE FUNCTION core.audit_row('assignee_id');

CREATE OR REPLACE TRIGGER assignee_audit_del AFTER DELETE ON core.assignee
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('assignee_id');

CREATE OR REPLACE TRIGGER unit_conversion_audit AFTER INSERT OR UPDATE OR DELETE ON core.unit_conversion
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('unit_conversion_id');

-- Audited where a steward decides (is_ignored, replaced_by_sku_id: on insert when either is set, and when either
-- changes) and on delete; loader refreshes and plain inserts are not.
CREATE OR REPLACE TRIGGER sku_audit_ins AFTER INSERT ON core.sku
  FOR EACH ROW WHEN (NEW.is_ignored OR NEW.replaced_by_sku_id IS NOT NULL)
  EXECUTE FUNCTION core.audit_row('sku_id');

CREATE OR REPLACE TRIGGER sku_audit_upd AFTER UPDATE ON core.sku
  FOR EACH ROW WHEN ((NEW.is_ignored, NEW.replaced_by_sku_id) IS DISTINCT FROM (OLD.is_ignored, OLD.replaced_by_sku_id))
  EXECUTE FUNCTION core.audit_row('sku_id');

CREATE OR REPLACE TRIGGER sku_audit_del AFTER DELETE ON core.sku
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sku_id');

-- p_bundle and p_lines are the converted quantities (ratio and unit conversion applied). p_bundle_typed and
-- p_lines_typed are the totals as typed on the lines, before any conversion; the "1 means not stated" test
-- looks at those (NULL = same as the converted figure).
-- Unpinned and inlined on purpose. Every literal compared with a numeric is typed (0::numeric, 1::numeric): pg_catalog has no
-- numeric = integer operator, so an untyped 0 would resolve through an implicit cast and an operator planted in another
-- schema with exactly (numeric, integer) would win. With typed literals the exact pg_catalog operator is the only match
-- WHEN pg_catalog is searched first (the default). That is not enough for a caller whose search_path names a schema
-- BEFORE pg_catalog: an operator planted there with exactly (numeric, numeric) or (text, text) would win (proof: a
-- planted numeric = numeric that returns true made core.deal_quantity(NULL, 10, 3) return 3). So every operator and
-- the one function (abs) below is written OPERATOR(pg_catalog.x) / pg_catalog.abs, which no search path can redirect,
-- and the mode is tested with a searched CASE (a simple CASE would use the "=" of the search path). The function is
-- still inlined (an explicit schema on an operator does not stop inlining).
CREATE OR REPLACE FUNCTION core.deal_quantity(p_mode text, p_bundle numeric, p_lines numeric, p_fixed numeric DEFAULT NULL,
                                   p_bundle_typed numeric DEFAULT NULL, p_lines_typed numeric DEFAULT NULL)
RETURNS numeric
LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE
           WHEN p_mode OPERATOR(pg_catalog.=) 'sum'::text         THEN p_bundle OPERATOR(pg_catalog.+) p_lines
           WHEN p_mode OPERATOR(pg_catalog.=) 'bundle_only'::text THEN p_bundle
           WHEN p_mode OPERATOR(pg_catalog.=) 'lines_only'::text  THEN p_lines
           WHEN p_mode OPERATOR(pg_catalog.=) 'fixed'::text       THEN p_fixed
           WHEN p_mode OPERATOR(pg_catalog.=) 'ignore'::text      THEN 0::numeric
           ELSE CASE WHEN p_bundle OPERATOR(pg_catalog.=) 0::numeric THEN p_lines
                     WHEN p_lines  OPERATOR(pg_catalog.=) 0::numeric THEN p_bundle
                     WHEN pg_catalog.abs(COALESCE(p_bundle_typed, p_bundle)) OPERATOR(pg_catalog.=) 1::numeric
                          AND pg_catalog.abs(COALESCE(p_lines_typed, p_lines)) OPERATOR(pg_catalog.>) 1::numeric
                       THEN p_lines                                               -- a 1 typed on the bundle: not stated
                     WHEN pg_catalog.abs(COALESCE(p_lines_typed, p_lines)) OPERATOR(pg_catalog.=) 1::numeric
                          AND pg_catalog.abs(COALESCE(p_bundle_typed, p_bundle)) OPERATOR(pg_catalog.>) 1::numeric
                       THEN p_bundle                                              -- a 1 typed on the lines: not stated
                     ELSE GREATEST(p_bundle, p_lines) END   -- equal, or a mismatch counted provisionally
         END
$$;

-- Keeps chain_root_ticket_id and chain_depth: taken from the legacy ticket on insert and whenever
-- migrated_from_ticket_id changes. The BEFORE triggers sort first by name, so the chain is set before the loop
-- checks run. When a ticket's own root or depth changes, the AFTER trigger passes it down to its later hops
-- (rare: only a re-linked chain). A chain deeper than 20 hops fails the CHECK on chain_depth.
CREATE OR REPLACE FUNCTION core.ticket_set_chain() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE v_root bigint; v_depth int;
BEGIN
  IF NEW.migrated_from_ticket_id IS NULL THEN
    NEW.chain_root_ticket_id := NEW.ticket_id;
    NEW.chain_depth := 0;
  ELSE
    SELECT p.chain_root_ticket_id, p.chain_depth + 1 INTO v_root, v_depth
    FROM core.ticket p WHERE p.ticket_id = NEW.migrated_from_ticket_id;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'legacy ticket % does not exist', NEW.migrated_from_ticket_id USING ERRCODE = 'foreign_key_violation';
    END IF;
    NEW.chain_root_ticket_id := v_root;
    NEW.chain_depth := v_depth;     -- above 20 fails the CHECK
  END IF;
  RETURN NEW;
END $$;

-- Passes a changed root and depth down to the later hops. It writes only rows whose root or depth differ, so the
-- trigger that fires for each updated descendant finds every row already correct and writes nothing: re-pointing a
-- ticket with 4 later hops costs 5 row updates. No session state is involved.
CREATE OR REPLACE FUNCTION core.ticket_propagate_chain() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  WITH RECURSIVE down AS (
    SELECT t.ticket_id, NEW.chain_root_ticket_id AS root, NEW.chain_depth + 1 AS depth
    FROM core.ticket t WHERE t.migrated_from_ticket_id = NEW.ticket_id
    UNION ALL
    SELECT t.ticket_id, d.root, d.depth + 1
    FROM core.ticket t JOIN down d ON t.migrated_from_ticket_id = d.ticket_id
    WHERE d.depth <= 21
  )
  UPDATE core.ticket t SET chain_root_ticket_id = d.root, chain_depth = d.depth
  FROM down d
  WHERE t.ticket_id = d.ticket_id
    AND (t.chain_root_ticket_id, t.chain_depth) IS DISTINCT FROM (d.root, d.depth);
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER sla_policy_audit AFTER INSERT OR UPDATE OR DELETE ON core.sla_policy
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sla_policy_id');

CREATE OR REPLACE TRIGGER measure_definition_audit AFTER INSERT OR UPDATE OR DELETE ON core.measure_definition
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('measure_id');

CREATE OR REPLACE TRIGGER sold_line_price_audit AFTER INSERT OR UPDATE OR DELETE ON fin.sold_line_price
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sold_line_id');

CREATE OR REPLACE TRIGGER fx_rate_audit AFTER INSERT OR UPDATE OR DELETE ON fin.fx_rate
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('currency', 'rate_date');

CREATE OR REPLACE FUNCTION fin.cost_entry_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'cost entries are never deleted; enter a superseding row';
  ELSIF TG_OP = 'INSERT' THEN
    NEW.is_superseded := false;
    RETURN NEW;
  END IF;
  -- UPDATE: only the superseded flag may change, only to true, and only for a row that a superseding row
  -- already points at. The flag is set by fin.cost_entry_mark_superseded() right after that row is inserted;
  -- no session setting can authorize it, so a cost cannot be hidden without a replacement.
  IF (to_jsonb(NEW) - 'is_superseded') IS DISTINCT FROM (to_jsonb(OLD) - 'is_superseded')
     OR (OLD.is_superseded AND NOT NEW.is_superseded) THEN
    RAISE EXCEPTION 'cost entries are immutable; enter a superseding row';
  END IF;
  IF NEW.is_superseded AND NOT OLD.is_superseded
     AND NOT EXISTS (SELECT 1 FROM fin.cost_entry s WHERE s.supersedes_entry_id = NEW.cost_entry_id) THEN
    RAISE EXCEPTION 'a cost entry is superseded only by inserting its superseding row';
  END IF;
  RETURN NEW;
END $$;

-- Marks the row a new entry supersedes. Runs after the insert, so the superseding row exists when the guard
-- above checks the flag change.
CREATE OR REPLACE FUNCTION fin.cost_entry_mark_superseded() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  UPDATE fin.cost_entry SET is_superseded = true
  WHERE cost_entry_id = NEW.supersedes_entry_id AND NOT is_superseded;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER cost_entry_mark_superseded AFTER INSERT ON fin.cost_entry
  FOR EACH ROW WHEN (NEW.supersedes_entry_id IS NOT NULL)
  EXECUTE FUNCTION fin.cost_entry_mark_superseded();

-- The change history is never truncated (parent here; each partition gets its own trigger from
-- core.ensure_year_partitions, and the bootstrap block at the end of this file covers the existing ones).
CREATE OR REPLACE TRIGGER source_record_no_truncate BEFORE TRUNCATE ON landing.source_record
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- A writer cannot choose its de-duplication key: queued_xid is always the writer's own transaction and a new row is
-- always unprocessed. Without this a writer could plant rows carrying the ids of transactions yet to come, and
-- those transactions would skip queuing because they believed they had already queued.
CREATE OR REPLACE FUNCTION summary.rebuild_queue_force_xid() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  NEW.processed_at := NULL;
  RETURN NEW;
END $$;

-- WHEN: the function runs only for a row that was given another id or a processed time. The triggers' own rows carry
-- the defaults and skip it, which keeps a bulk queue insert from paying a function call per row.
CREATE OR REPLACE TRIGGER rebuild_queue_force_xid BEFORE INSERT ON summary.rebuild_queue
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id() OR NEW.processed_at IS NOT NULL)
  EXECUTE FUNCTION summary.rebuild_queue_force_xid();

-- A queue row is immutable once written, except that the job marks it processed (processed_at NULL -> not NULL, which
-- is all summary.claim_rebuild() does). Without this a writer could insert a row and then UPDATE its queued_xid to
-- the id of a transaction yet to come (directly or through INSERT ... ON CONFLICT (rebuild_id) DO UPDATE), and that
-- transaction would believe it had already queued and skip its own rows. WHEN: the function runs only for an update
-- that changes a column other than processed_at, or that changes a processed time already set (un-processing a row, or
-- re-dating it), so the claim itself pays no function call per row.
CREATE OR REPLACE FUNCTION summary.rebuild_queue_refuse_update() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'summary.rebuild_queue rows cannot be changed (only marked processed): rebuild_id %', OLD.rebuild_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE OR REPLACE TRIGGER rebuild_queue_refuse_update BEFORE UPDATE ON summary.rebuild_queue
  FOR EACH ROW WHEN ((NEW.rebuild_id, NEW.scope, NEW.source_identity_id, NEW.customer_id, NEW.from_day, NEW.reason,
                      NEW.requested_at, NEW.queued_xid)
                     IS DISTINCT FROM
                     (OLD.rebuild_id, OLD.scope, OLD.source_identity_id, OLD.customer_id, OLD.from_day, OLD.reason,
                      OLD.requested_at, OLD.queued_xid)
                     OR (OLD.processed_at IS NOT NULL AND NEW.processed_at IS DISTINCT FROM OLD.processed_at))
  EXECUTE FUNCTION summary.rebuild_queue_refuse_update();

-- Deletes rows the job processed more than p_keep ago. Schedule it daily; returns the number of rows deleted.
-- Unprocessed rows are never deleted.
CREATE OR REPLACE FUNCTION summary.purge_rebuild_queue(p_keep interval DEFAULT interval '30 days') RETURNS bigint
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE v_n bigint;
BEGIN
  DELETE FROM summary.rebuild_queue q
  WHERE q.processed_at IS NOT NULL AND q.processed_at < pg_catalog.now() - p_keep;
  GET DIAGNOSTICS v_n = ROW_COUNT;
  RETURN v_n;
END $$;

-- The earliest open time in a ticket's whole migration chain (every hop, earlier and later). A change to any
-- hop can alter the days from the start of the chain onward. Takes the chain root; the root row is read by
-- its primary key and the later hops through ticket_chain_idx.
CREATE OR REPLACE FUNCTION core.ticket_chain_start(p_chain_root bigint) RETURNS timestamptz
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT min(o) FROM (
    SELECT t.opened_at AS o FROM core.ticket t WHERE t.ticket_id = p_chain_root
    UNION ALL
    SELECT t.opened_at FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
  ) x
$$;

-- Every source identity named by a member of a migration chain (NULL once when a member names none). A change to
-- any member can move the chain's counted row from one identity's rollup to another's, so each of them is queued.
CREATE OR REPLACE FUNCTION core.ticket_chain_identities(p_chain_root bigint) RETURNS SETOF bigint
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT t.source_identity_id FROM core.ticket t WHERE t.ticket_id = p_chain_root
  UNION
  SELECT t.source_identity_id FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
$$;

-- Whether a value of this type can be compared with "=" (so IS DISTINCT FROM and EXCEPT work on it) in the way the
-- generated comparison needs. json, xml and point have no equality operator, and box has one that compares AREAS (two
-- different boxes of the same area are "equal", so a real change would go unseen, and EXCEPT cannot hash or sort it).
-- The test is therefore not "an = operator exists" (any schema may hold one: a role with CREATE anywhere could plant
-- x.= (json, json) and make the generated SQL fail under the pinned path) but "the type has a DEFAULT btree or hash
-- operator class in pg_catalog": that class is the type's definition of equality, nobody but the superuser can add to
-- it, and the "=" the generated SQL resolves (pg_catalog is first on the pinned path) is its operator. The answer errs
-- toward false, which is safe: a column judged not comparable is compared as text, and two equal values never differ as
-- text, so the worst case is a spurious change (an extra queue row), never a missed one or an error. The two callers
-- below test the common case (the type has such a class of its own) in one set lookup and call this function only for the
-- rest, which keeps the per-statement catalog cost low. A domain is judged by its base type, an array by its element
-- type; enums, ranges and multiranges always compare; any other type needs such a class.
CREATE OR REPLACE FUNCTION core.type_has_equality(p_type oid) RETURNS boolean
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT CASE
           WHEN t.typtype = 'd' THEN core.type_has_equality(t.typbasetype)
           WHEN t.typcategory = 'A' AND t.typelem <> 0 THEN core.type_has_equality(t.typelem)
           WHEN t.typtype IN ('e', 'r', 'm') THEN true
           ELSE EXISTS (SELECT 1 FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                        WHERE c.opcintype = t.oid AND c.opcdefault AND m.amname IN ('btree', 'hash')
                          AND c.opcnamespace = 'pg_catalog'::regnamespace)
         END
  FROM pg_type t WHERE t.oid = p_type
$$;

-- The comparison the update triggers on tickets and alerts use, written from the CATALOG each time they fire, so a
-- column added later is compared with no change to a trigger. Returns a boolean SQL expression over the aliases n (new
-- row) and o (old row) for every column of p_table except the ones in p_skip: with p_same false, "some column
-- differs"; with p_same true, "every column is the same". Comparing the columns directly costs a fraction of
-- converting both rows to jsonb (measured: 100,000 changed rows, 3.5 s against 0.2 s). A column whose type has no
-- equality operator (json, xml, point, ...; see core.type_has_equality) is compared as text, so an update never errors
-- on one. (core.set_updated_at(), which compares whole rows, would still fail on such a table: such a column is not
-- part of this design.)
CREATE OR REPLACE FUNCTION core.row_compare_sql(p_table regclass, p_skip text[], p_same boolean) RETURNS text
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT COALESCE(
    string_agg(format('n.%1$I%3$s %2$s o.%1$I%3$s', a.attname,
                      CASE WHEN p_same THEN 'IS NOT DISTINCT FROM' ELSE 'IS DISTINCT FROM' END,
                      CASE WHEN a.atttypid IN (SELECT c.opcintype FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                                                 WHERE c.opcdefault AND m.amname IN ('btree', 'hash') AND c.opcnamespace = 'pg_catalog'::regnamespace)
                           OR core.type_has_equality(a.atttypid) THEN '' ELSE '::text' END),
               CASE WHEN p_same THEN ' AND ' ELSE ' OR ' END ORDER BY a.attnum),
    CASE WHEN p_same THEN 'true' ELSE 'false' END)
  FROM pg_attribute a
  WHERE a.attrelid = p_table AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> ALL (p_skip)
$$;

-- The same column list as a select list (a column with no equality operator as text), for EXCEPT: the rows of one
-- transition table with no identical row in the other.
CREATE OR REPLACE FUNCTION core.row_cols_sql(p_table regclass, p_skip text[]) RETURNS text
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT string_agg(format('%I%s', a.attname, CASE WHEN a.atttypid IN (SELECT c.opcintype FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                                                 WHERE c.opcdefault AND m.amname IN ('btree', 'hash') AND c.opcnamespace = 'pg_catalog'::regnamespace)
                           OR core.type_has_equality(a.atttypid) THEN '' ELSE '::text' END),
                    ', ' ORDER BY a.attnum)
  FROM pg_attribute a
  WHERE a.attrelid = p_table AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> ALL (p_skip)
$$;

-- Queues one day-scope row per target for the triggers on tickets and alerts. p_kind is 'ticket' or 'alert'; the
-- arrays are parallel: the source identity (NULL = a record that names none, which gets the _noid_day scope) and
-- the earliest day to rebuild for it. A target is skipped only when THIS transaction already queued it from the
-- same or an earlier day and the row is still unprocessed.
CREATE OR REPLACE FUNCTION core.queue_identity_days(p_kind text, p_ids bigint[], p_days date[], p_reason text) RETURNS void
LANGUAGE sql
SET search_path = pg_catalog, pg_temp
AS $$
  INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason)
  SELECT p_kind || '_day', x.i, x.d, p_reason
  FROM unnest(p_ids, p_days) AS x(i, d)
  WHERE x.i IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                    WHERE q.source_identity_id = x.i AND q.scope = p_kind || '_day'
                      AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id() AND q.from_day <= x.d)
  UNION ALL
  SELECT p_kind || '_noid_day', NULL, x.d, p_reason
  FROM unnest(p_ids, p_days) AS x(i, d)
  WHERE x.i IS NULL
    AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                    WHERE q.scope = p_kind || '_noid_day'
                      AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id() AND q.from_day <= x.d)
$$;

CREATE OR REPLACE FUNCTION core.queue_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_day date; v_deals bigint[];
  v_e text; v_scope text; v_table text; v_cut timestamptz; v_every boolean;
BEGIN
  IF TG_TABLE_NAME = 'identity_link' THEN
    IF NEW.link_status = 'confirmed' OR (TG_OP = 'UPDATE' AND OLD.link_status = 'confirmed') THEN
      -- once per transaction and identity, whichever customer the link names (a merge ends one link and makes another)
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, customer_id, reason)
      SELECT 'identity', NEW.source_identity_id, NEW.customer_id, 'identity link ' || lower(TG_OP)
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = NEW.source_identity_id AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    END IF;
  ELSIF TG_TABLE_NAME = 'identity_allocation' THEN
    INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
    SELECT 'identity', x.i, 'identity allocation ' || lower(TG_OP)
    FROM (SELECT DISTINCT i
          FROM unnest(CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.source_identity_id]
                                 WHEN 'DELETE' THEN ARRAY[OLD.source_identity_id]
                                 ELSE ARRAY[NEW.source_identity_id, OLD.source_identity_id] END) AS i) x
    WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.source_identity_id = x.i AND q.scope = 'identity'
                        AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  ELSIF TG_TABLE_NAME = 'source_cutover' THEN
    v_cut := CASE WHEN TG_OP = 'DELETE' THEN OLD.cutover_at ELSE NEW.cutover_at END;
    FOR v_e IN
      SELECT DISTINCT e FROM unnest(CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.entity]
                                               WHEN 'DELETE' THEN ARRAY[OLD.entity]
                                               ELSE ARRAY[NEW.entity, OLD.entity] END) AS e
    LOOP
      v_scope := CASE v_e WHEN 'ticket' THEN 'ticket_all_day' WHEN 'alert' THEN 'alert_all_day' WHEN 'measure' THEN 'all_sold' END;
      CONTINUE WHEN v_scope IS NULL;      -- health findings have no rollup
      v_table := CASE v_e WHEN 'ticket' THEN 'ticket_daily' WHEN 'alert' THEN 'alert_daily'
                          ELSE 'customer_offering_daily' END;
      IF v_e IN ('ticket', 'alert') THEN
        -- A row for everyone (customer_id NULL) queues every identity from the first completed day: whichever way
        -- the row changed (added, removed, re-pointed, only its date moved), a chain whose successor becomes a
        -- shadow switches its counted row on the chain's start day, which can be as old as history. A row for one
        -- customer queues nothing here while the SET of system pairs stays as it is (core.refresh_cutover_windows()
        -- queues the covered identities). When the change alters that set (the first row of a pair, the last row of
        -- a pair gone, a row moved to another pair or entity) core.v_cutover_default changes for every identity the
        -- row does not cover and for every record with no identity, and neither has a window row, so the whole
        -- entity is queued from the first completed day. An insert counts as the first row of its pair when no row
        -- of the pair has a lower id (the rows of one statement are all visible here, the lowest id queues).
        -- Everything below decides something (the pair tests, the day_state read) and runs after the BEFORE statement trigger
        -- core.source_cutover_edit_lock took the one lock of every cut-over edit (class CEM4, key 0; a BEFORE STATEMENT
        -- trigger fires before the first row is touched, so before any row trigger), and each query of this function gets a
        -- fresh snapshot (READ COMMITTED), so it sees what the previous editor committed: two transactions that delete the
        -- last two rows of a pair cannot each see the other's row and queue nothing, and the day_state read cannot be
        -- older than the wait. Outside READ COMMITTED the lock is not taken and the AFTER statement triggers refuse the
        -- change (see core.cutover_refresh_after_cutover_ins).
        v_every := COALESCE(TG_OP <> 'DELETE' AND NEW.entity = v_e AND NEW.customer_id IS NULL, false)
                   OR COALESCE(TG_OP <> 'INSERT' AND OLD.entity = v_e AND OLD.customer_id IS NULL, false)
                   OR CASE TG_OP
                        WHEN 'INSERT' THEN NEW.entity = v_e AND NOT EXISTS (
                          SELECT 1 FROM core.source_cutover s
                          WHERE s.entity = NEW.entity AND s.legacy_source_system_id = NEW.legacy_source_system_id
                            AND s.successor_source_system_id = NEW.successor_source_system_id
                            AND s.source_cutover_id < NEW.source_cutover_id)
                        WHEN 'DELETE' THEN OLD.entity = v_e AND NOT EXISTS (
                          SELECT 1 FROM core.source_cutover s
                          WHERE s.entity = OLD.entity AND s.legacy_source_system_id = OLD.legacy_source_system_id
                            AND s.successor_source_system_id = OLD.successor_source_system_id)
                        ELSE (NEW.entity, NEW.legacy_source_system_id, NEW.successor_source_system_id)
                             IS DISTINCT FROM (OLD.entity, OLD.legacy_source_system_id, OLD.successor_source_system_id)
                      END;
        CONTINUE WHEN NOT v_every;
        SELECT min(ds.day) INTO v_day FROM summary.day_state ds
        WHERE ds.summary_table = v_table AND ds.status = 'complete';
        CONTINUE WHEN v_day IS NULL;      -- nothing has been built yet, so nothing to rebuild
      ELSIF TG_OP = 'UPDATE'
         AND (NEW.legacy_source_system_id, NEW.successor_source_system_id, NEW.entity, NEW.customer_id)
             IS NOT DISTINCT FROM
             (OLD.legacy_source_system_id, OLD.successor_source_system_id, OLD.entity, OLD.customer_id) THEN
        v_day := (LEAST(OLD.cutover_at, NEW.cutover_at) AT TIME ZONE 'UTC')::date;   -- only the date moved
      ELSE
        -- a row added, removed or re-pointed can change which records count back to the start of history
        v_day := COALESCE((SELECT min(ds.day) FROM summary.day_state ds WHERE ds.summary_table = v_table),
                          (v_cut AT TIME ZONE 'UTC')::date);
      END IF;
      INSERT INTO summary.rebuild_queue (scope, from_day, reason)
      SELECT v_scope, v_day, 'source cut-over ' || lower(TG_OP) || ' (' || v_e || ')'
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.scope = v_scope AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id()
                          AND q.from_day <= v_day);
    END LOOP;
  ELSIF TG_TABLE_NAME = 'customer' THEN
    INSERT INTO summary.rebuild_queue (scope, customer_id, reason)
    SELECT DISTINCT 'customer', c, 'hierarchy or merge change of customer ' || NEW.customer_id
    FROM unnest(ARRAY[NEW.customer_id, OLD.parent_customer_id, NEW.parent_customer_id, NEW.merged_into_customer_id]) AS c
    WHERE c IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.customer_id = c AND q.scope = 'customer'
                        AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  ELSIF TG_TABLE_NAME IN ('deal', 'sold_line') THEN
    IF TG_TABLE_NAME = 'deal' THEN
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
      SELECT 'identity', x.i, 'deal ' || NEW.deal_id || ' changed'
      FROM (SELECT DISTINCT i FROM unnest(ARRAY[NEW.source_identity_id, OLD.source_identity_id]) AS i
            WHERE i IS NOT NULL) x
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = x.i AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    ELSE
      v_deals := CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.deal_id]
                            WHEN 'DELETE' THEN ARRAY[OLD.deal_id]
                            ELSE ARRAY[NEW.deal_id, OLD.deal_id] END;
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
      SELECT DISTINCT 'identity', d.source_identity_id, 'sold line ' || lower(TG_OP)
      FROM core.deal d
      WHERE d.deal_id = ANY (v_deals)
        AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = d.source_identity_id AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    END IF;
  ELSE
    INSERT INTO summary.rebuild_queue (scope, reason)
    SELECT 'all_sold', TG_TABLE_NAME || ' ' || lower(TG_OP)
    WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.scope = 'all_sold' AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER identity_link_rebuild_ins AFTER INSERT ON core.identity_link
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

CREATE OR REPLACE TRIGGER identity_link_rebuild_upd AFTER UPDATE ON core.identity_link
  FOR EACH ROW WHEN ((NEW.customer_id, NEW.link_status, NEW.valid_from, NEW.valid_to)
                     IS DISTINCT FROM
                     (OLD.customer_id, OLD.link_status, OLD.valid_from, OLD.valid_to))
  EXECUTE FUNCTION core.queue_rebuild();

-- Tickets: statement-level triggers with transition tables, so a bulk load queues once per identity and day. Nothing
-- is filtered by date (an insert dated today queues too: a transaction that started before midnight and commits after
-- it can insert rows of a day the job has already completed) and a delete queues like any other change.
--
-- One queue row per (identity, statement), from the earliest day the statement can have changed for that identity.
-- The first day of one ticket is the earliest of its opened, resolved and closed UTC days and, when the ticket is in
-- a migration chain (a later hop, or a legacy ticket with a successor), the start of the whole chain: a migrated
-- ticket is counted at the chain's start (core.v_ticket_effective), and every hop's identity is queued, because the
-- counted row moves between identities when hops name different ones. An update queues the old and the new
-- identity, the old and the new days and both chains.
--
-- An UPDATE row is skipped only when nothing changed outside this list of housekeeping columns, which feed neither a
-- key nor a measure of summary.ticket_daily (its key is the source system, identity, offering, class and severity;
-- its measures come from status, the open, acknowledged, first response, resolved and closed times, reopen count,
-- time worked, the parent, audit mode, the deleted flag and core.ticket_sla_result):
--   updated_at, created_at, source_updated_at   bookkeeping
--   source_url, source_number                   links and labels for people
--   source_product, source_class, source_severity, source_priority, norm_priority
--                                               verbatim or unused: only the normalized class and severity key the rollup
--   assignee_id, team_id, on_hold_seconds, reassignment_count, opened_at_is_estimated
--                                               not in any rollup column
--   source_metrics                              the source's own measures, verbatim
-- Everything else, including every column added later, queues: the columns to compare are read from the catalog each
-- time the trigger fires (core.row_compare_sql), so no list of rollup columns exists to fall out of date.
--
-- EXCEPTION, so that hourly status churn stays cheap: when the only columns that changed outside that list are
-- norm_status, source_status, resolved_at and closed_at, the day is the current UTC day or the old or new resolved or
-- closed day, whichever is earliest, with no chain start.
CREATE OR REPLACE FUNCTION core.queue_ticket_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_ignore text[] := ARRAY['updated_at', 'created_at', 'source_updated_at', 'source_url', 'source_number',
                           'source_product', 'source_class', 'source_severity', 'source_priority', 'norm_priority',
                           'assignee_id', 'team_id', 'on_hold_seconds', 'reassignment_count', 'source_metrics',
                           'opened_at_is_estimated'];
  v_status text[] := ARRAY['norm_status', 'source_status', 'resolved_at', 'closed_at'];
  v_today date := core.utc_today();
  v_ids bigint[]; v_days date[]; v_changed text; v_rest text;
BEGIN
  -- a statement that touched no row (its transition tables are empty) has nothing to queue
  IF TG_OP = 'DELETE' THEN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN RETURN NULL; END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL;     -- an update has old rows exactly when it has new ones
  END IF;
  IF TG_OP = 'INSERT' THEN
    WITH r AS (
      SELECT n.source_identity_id AS i, n.chain_root_ticket_id AS root, n.chain_depth > 0 AS chained,
             (LEAST(n.opened_at, n.resolved_at, n.closed_at,
                    CASE WHEN n.chain_depth > 0 THEN core.ticket_chain_start(n.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM new_rows n
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSIF TG_OP = 'DELETE' THEN
    -- The chain start is read from the rows that remain (core.ticket_chain_start) AND from the deleted rows of the same
    -- chain themselves: when a whole chain goes in one statement nothing remains to read, and each deleted hop's
    -- identity still has to be queued from the start of the chain, because the day its rows were counted on was the
    -- chain's start, not its own opened day.
    WITH r AS (
      SELECT o.source_identity_id AS i, o.chain_root_ticket_id AS root, o.chain_depth > 0 AS chained,
             (LEAST(o.opened_at, o.resolved_at, o.closed_at,
                    min(o.opened_at) OVER (PARTITION BY o.chain_root_ticket_id),
                    CASE WHEN o.chain_depth > 0 THEN core.ticket_chain_start(o.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM old_rows o
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSE
    v_changed := core.row_compare_sql('core.ticket'::regclass, v_ignore, false);
    v_rest := core.row_compare_sql('core.ticket'::regclass, v_ignore || v_status, true);
    EXECUTE format($q$
    WITH j AS MATERIALIZED (            -- the rows that changed outside the housekeeping list
      SELECT n.source_identity_id AS ni, o.source_identity_id AS oi,
             n.chain_root_ticket_id AS nroot, o.chain_root_ticket_id AS oroot,
             n.opened_at AS n_opened, o.opened_at AS o_opened,
             n.resolved_at AS n_res, o.resolved_at AS o_res, n.closed_at AS n_clo, o.closed_at AS o_clo,
             (%2$s) AS status_only,        -- nothing changed but status, resolved and closed (and housekeeping)
             n.chain_depth > 0 OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = n.ticket_id) AS nchained
      FROM new_rows n
      JOIN old_rows o ON o.ticket_id = n.ticket_id
      WHERE %1$s
    ), r AS (
      SELECT j.*,
             CASE WHEN j.status_only
                  THEN LEAST($1, (LEAST(j.o_res, j.n_res, j.o_clo, j.n_clo) AT TIME ZONE 'UTC')::date)
                  ELSE (LEAST(j.o_opened, j.n_opened, j.o_res, j.n_res, j.o_clo, j.n_clo,
                              CASE WHEN j.nchained THEN core.ticket_chain_start(j.nroot) END,
                              CASE WHEN j.oroot IS DISTINCT FROM j.nroot THEN core.ticket_chain_start(j.oroot) END)
                        AT TIME ZONE 'UTC')::date END AS d
      FROM j
    ), c AS (
      SELECT r.ni AS i, r.d FROM r
      UNION ALL
      SELECT r.oi, r.d FROM r WHERE r.oi IS DISTINCT FROM r.ni
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.nroot) AS ci(i)
      WHERE NOT r.status_only AND r.nchained
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.oroot) AS ci(i)
      WHERE NOT r.status_only AND r.oroot IS DISTINCT FROM r.nroot
    )
    SELECT array_agg(x.i), array_agg(x.d)
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x$q$, v_changed, v_rest)
    INTO v_ids, v_days USING v_today;
  END IF;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('ticket', v_ids, v_days, 'ticket ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $$;

-- The key of a ticket and of an alert never changes. An UPDATE that does change it (SET ticket_id = DEFAULT draws a new
-- identity value) would make the old and the new key two rows to the rebuild triggers, which join old and new rows on
-- the key, so it would queue nothing. A row trigger on the parent: for core.alert it is cloned to every partition,
-- existing and created later (a row trigger, unlike the statement triggers below, is inherited), so a write addressed
-- to a partition and a partition-moving update are covered with nothing to attach in core.ensure_year_partitions.
CREATE OR REPLACE FUNCTION core.refuse_ticket_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.ticket.ticket_id cannot be changed (ticket % -> %)', OLD.ticket_id, NEW.ticket_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE OR REPLACE FUNCTION core.refuse_alert_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.alert.alert_id cannot be changed (alert % -> %)', OLD.alert_id, NEW.alert_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE OR REPLACE TRIGGER ticket_id_immutable BEFORE UPDATE ON core.ticket
  FOR EACH ROW WHEN (NEW.ticket_id IS DISTINCT FROM OLD.ticket_id)
  EXECUTE FUNCTION core.refuse_ticket_id_change();

CREATE OR REPLACE TRIGGER alert_id_immutable BEFORE UPDATE ON core.alert
  FOR EACH ROW WHEN (NEW.alert_id IS DISTINCT FROM OLD.alert_id)
  EXECUTE FUNCTION core.refuse_alert_id_change();

CREATE OR REPLACE TRIGGER ticket_rebuild_ins AFTER INSERT ON core.ticket
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

CREATE OR REPLACE TRIGGER ticket_rebuild_upd AFTER UPDATE ON core.ticket
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

CREATE OR REPLACE TRIGGER ticket_rebuild_del AFTER DELETE ON core.ticket
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

-- Service-time results feed sla_met_count and sla_missed_count. A result that is inserted or deleted queues its
-- ticket's identities from the ticket's first day (the earliest of its opened, resolved and closed days and, in a
-- migration chain, the chain's start); so does an update that changes any column but evaluated_at (a re-evaluation
-- that changes nothing else is silent). Columns are compared from the catalog, so a new column queues by default.
CREATE OR REPLACE FUNCTION core.queue_ticket_sla_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_t bigint[]; v_ids bigint[]; v_days date[]; v_cols text;
BEGIN
  IF TG_OP = 'INSERT' THEN
    SELECT array_agg(DISTINCT n.ticket_id) INTO v_t FROM new_rows n;
  ELSIF TG_OP = 'DELETE' THEN
    SELECT array_agg(DISTINCT o.ticket_id) INTO v_t FROM old_rows o;
  ELSE
    -- Every ticket named by an old row with no identical new row, and by a new row with no identical old row (a match
    -- is on the whole row but evaluated_at, never on ticket_id and sla_policy_id alone): an update that moves a result
    -- to another ticket or another policy queues both tickets, and a re-evaluation that changes nothing queues none.
    IF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL; END IF;
    v_cols := core.row_cols_sql('core.ticket_sla_result'::regclass, ARRAY['evaluated_at']);
    EXECUTE format($q$
      SELECT array_agg(DISTINCT x.ticket_id) FROM (
        SELECT d.ticket_id FROM (SELECT %1$s FROM old_rows EXCEPT SELECT %1$s FROM new_rows) d
        UNION ALL
        SELECT d.ticket_id FROM (SELECT %1$s FROM new_rows EXCEPT SELECT %1$s FROM old_rows) d) x$q$, v_cols)
    INTO v_t;
  END IF;
  IF v_t IS NULL THEN RETURN NULL; END IF;
  WITH b AS (
    SELECT t.source_identity_id AS i, t.chain_root_ticket_id AS root, ch.chained,
           (LEAST(t.opened_at, t.resolved_at, t.closed_at,
                  CASE WHEN ch.chained THEN core.ticket_chain_start(t.chain_root_ticket_id) END)
            AT TIME ZONE 'UTC')::date AS d
    FROM unnest(v_t) AS u(ticket_id)
    JOIN core.ticket t ON t.ticket_id = u.ticket_id
    CROSS JOIN LATERAL (SELECT t.chain_depth > 0
                               OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = t.ticket_id) AS chained) ch
  ), c AS (
    SELECT b.i, b.d FROM b
    UNION ALL
    SELECT ci.i, b.d FROM b CROSS JOIN LATERAL core.ticket_chain_identities(b.root) AS ci(i) WHERE b.chained
  )
  SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
  FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('ticket', v_ids, v_days, 'ticket service-time result ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER ticket_sla_result_rebuild_ins AFTER INSERT ON core.ticket_sla_result
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

CREATE OR REPLACE TRIGGER ticket_sla_result_rebuild_upd AFTER UPDATE ON core.ticket_sla_result
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

CREATE OR REPLACE TRIGGER ticket_sla_result_rebuild_del AFTER DELETE ON core.ticket_sla_result
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

-- Alerts: statement-level triggers with transition tables, so a bulk load queues once per identity. Every insert, delete
-- and update queues the identities it touches from the earliest received UTC day involved (an update: the old and the
-- new day, the old and the new identity). Nothing is filtered by date: an insert dated today queues too.
--
-- An UPDATE row is skipped only when nothing changed outside this list of housekeeping columns, which feed neither a
-- key nor a measure of summary.alert_daily (key: source system, identity, offering, severity; measures: received_at,
-- the disposition, its time and the time to it; summary.alert_step_daily is built from core.alert_step, not from
-- these columns):
--   updated_at, source_updated_at   bookkeeping
--   source_url, source_metrics      links and the source's own measures, verbatim
--   source_product, alert_type, source_severity
--                                   verbatim labels: only the normalized severity and the resolved offering key the rollup
--   source_status, norm_status      an alert's status feeds no rollup column
-- Everything else, including every column added later, queues: the columns to compare are read from the catalog each
-- time the trigger fires (core.row_compare_sql), so a column nobody thought of is covered by default.
--
-- Two sets of triggers cover the two ways to write. A write through the partitioned parent (core.alert) fires the
-- parent's statement triggers and only those: the partitions' own statement triggers are not run for rows routed
-- from the parent (verified, for insert, update and delete), so one statement queues once. A write addressed straight to
-- a partition (core.alert_2026) fires that partition's statement triggers, which are the same three triggers:
-- core.ensure_year_partitions attaches them to every alert partition it creates, and the block after the
-- partitions are created attaches them to the ones that exist. A partition added by hand needs them too. Should both
-- ever fire in one transaction, the queue's per-transaction check queues a day once.
CREATE OR REPLACE FUNCTION core.queue_alert_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_ignore text[] := ARRAY['updated_at', 'source_updated_at', 'source_url', 'source_metrics', 'source_product',
                           'alert_type', 'source_severity', 'source_status', 'norm_status'];
  v_ids bigint[]; v_days date[]; v_changed text;
BEGIN
  IF TG_OP = 'DELETE' THEN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN RETURN NULL; END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL;     -- an update has old rows exactly when it has new ones
  END IF;
  IF TG_OP = 'INSERT' THEN
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT n.source_identity_id AS i, min((n.received_at AT TIME ZONE 'UTC')::date) AS d
          FROM new_rows n GROUP BY n.source_identity_id) x;
  ELSIF TG_OP = 'DELETE' THEN
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT o.source_identity_id AS i, min((o.received_at AT TIME ZONE 'UTC')::date) AS d
          FROM old_rows o GROUP BY o.source_identity_id) x;
  ELSE
    v_changed := core.row_compare_sql('core.alert'::regclass, v_ignore, false);
    EXECUTE format($q$
    SELECT array_agg(x.i), array_agg(x.d)
    FROM (SELECT c.i, min(c.d) AS d FROM (
            SELECT n.source_identity_id AS i,
                   LEAST((o.received_at AT TIME ZONE 'UTC')::date, (n.received_at AT TIME ZONE 'UTC')::date) AS d
            FROM new_rows n JOIN old_rows o ON o.alert_id = n.alert_id
            WHERE %1$s
            UNION ALL
            SELECT o.source_identity_id,
                   LEAST((o.received_at AT TIME ZONE 'UTC')::date, (n.received_at AT TIME ZONE 'UTC')::date)
            FROM new_rows n JOIN old_rows o ON o.alert_id = n.alert_id
            WHERE o.source_identity_id IS DISTINCT FROM n.source_identity_id AND (%1$s)
          ) c GROUP BY c.i) x$q$, v_changed)
    INTO v_ids, v_days;
  END IF;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('alert', v_ids, v_days, 'alert ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE OR REPLACE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE OR REPLACE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

-- ---- Identity discovery -----------------------------------------------------------------------
-- Undirected edges between identities: a resolved cross-reference, or the same key in two systems
-- that are declared to share keys. A rule flagged key_is_salesforce_id matches on the 18-character form: a
-- 15-character key is converted first (in its original case, which is where its checksum comes from) and the
-- result is lower-cased, so an id stored in any case meets its twin, while two 15-character ids that differ
-- only by case stay apart (their checksums differ). Any other rule matches case-insensitively.
CREATE OR REPLACE VIEW core.v_identity_edge AS
WITH sf_a AS (        -- the identities on each side of a Salesforce-id rule, keys in 18-character form, lower-cased
  SELECT r.source_system_b AS rule_b, i1.source_identity_id,
         lower(CASE WHEN length(i1.source_key) = 15 THEN core.sf_id18(i1.source_key) ELSE i1.source_key END) AS key18
  FROM core.shared_key_rule r JOIN core.source_identity i1 ON i1.source_system_id = r.source_system_a
  WHERE r.key_is_salesforce_id
),
sf_b AS (
  SELECT i2.source_system_id, i2.source_identity_id,
         lower(CASE WHEN length(i2.source_key) = 15 THEN core.sf_id18(i2.source_key) ELSE i2.source_key END) AS key18
  FROM core.source_identity i2
  WHERE i2.source_system_id IN (SELECT r.source_system_b FROM core.shared_key_rule r WHERE r.key_is_salesforce_id)
),
shared AS (
  SELECT i1.source_identity_id AS a, i2.source_identity_id AS b
  FROM core.shared_key_rule r
  JOIN core.source_identity i1 ON i1.source_system_id = r.source_system_a
  JOIN core.source_identity i2 ON i2.source_system_id = r.source_system_b
                              AND lower(i2.source_key) = lower(i1.source_key)
  WHERE NOT r.key_is_salesforce_id
  UNION ALL
  SELECT ka.source_identity_id, kb.source_identity_id
  FROM sf_a ka JOIN sf_b kb ON kb.source_system_id = ka.rule_b AND kb.key18 = ka.key18
)
SELECT x.source_identity_id AS a, x.ref_identity_id AS b, x.evidence
FROM core.identity_xref x WHERE x.ref_identity_id IS NOT NULL
UNION
SELECT x.ref_identity_id, x.source_identity_id, x.evidence
FROM core.identity_xref x WHERE x.ref_identity_id IS NOT NULL
UNION
SELECT a, b, 'shared_key' FROM shared
UNION
SELECT b, a, 'shared_key' FROM shared;

-- Look up by ANY id from ANY system: returns every identity of the customer that id belongs to.
-- If the id's link was ended (an offboarded customer), the last customer is used and flagged.
-- Salesforce ids (source system code 'salesforce') match as lower(core.sf_id18(id)) on both sides, stored
-- 15-character keys included: a 15-character id finds its 18-character twin in any case, and two 15-character
-- ids that differ only by case stay apart (the checksum differs). Served by source_identity_sfkey_idx.
-- Keys in every other system match case-insensitively.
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
      AND CASE WHEN hs.code = 'salesforce'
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

-- ---- Cut-over ---------------------------------------------------------------------------------
-- The windows are kept in a table, not computed per query. core.cutover_identity_window holds, for every source
-- identity covered by a customer-specific row of core.source_cutover (a row covers the identities whose last
-- customer is in the row's account family: the top of the family, everything below it, and customers merged into
-- any of them), one row per system pair of that entity: the date that applies to the identity. The pair's own
-- customer row wins (the lowest source_cutover_id if several cover the identity); where none of that pair covers
-- the identity, the pair's row for everyone applies; where there is none either, the date is 'infinity' (the
-- customer has not cut over). Identities covered by no customer row have no row here: they follow the pair's row
-- for everyone, which core.v_cutover_default carries (a handful of rows). core.refresh_cutover_windows() keeps the
-- table equal to core.v_cutover_window_expected and applies the difference. Statement triggers on
-- core.source_cutover, core.identity_link and core.customer do not refresh inline: they record in
-- core.cutover_refresh_request WHICH customers the transaction touched (or a full marker), and a deferred constraint
-- trigger on core.cutover_refresh_xact (one row per transaction) runs the refresh once, at commit, for the account families of those customers only, under
-- advisory locks (see there). core.v_cutover_window_drift lists any disagreement (it must be empty); a nightly direct
-- call of core.refresh_cutover_windows(), which recomputes everything, is the safety net.
-- Two things to know when reading the windows. (1) A read inside a transaction sees the windows as of the last
-- commit: this transaction's own changes to cut-over rows, links or the hierarchy show in the views only after it
-- commits (a test may run core.refresh_cutover_windows() or SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE to see them earlier, but both hold the global refresh lock to the end of the transaction and stall every coverage commit: never in application code). (2) The table is writable by
-- every role that can write the core schema, as every core table is (nothing here is SECURITY DEFINER): a direct
-- insert or update can forge a window, and the views and rollups then drop or keep records accordingly until the next
-- full refresh (a commit refreshes only the account families it touched, so a forged row in any other family stays until
-- the nightly full refresh). No audit trigger is added: a trigger cannot tell the refresh's own writes from a loader's direct write
-- (both run as the same role, and the nightly job calls the function outside any trigger, exactly as a loader calls
-- an INSERT) without a session setting, which a loader could set too. So core.v_cutover_window_drift MUST be
-- monitored (alert when it has any row: the alert is mandatory, it is the only thing that tells a forged row from a
-- refresh not yet run); the nightly refresh repairs a tampered row, the audit of who wrote it is not kept.
CREATE TABLE IF NOT EXISTS core.cutover_identity_window (
  entity                     text NOT NULL CHECK (entity IN ('ticket','alert','health_finding','measure')),
  source_identity_id         bigint NOT NULL REFERENCES core.source_identity,
  legacy_source_system_id    smallint NOT NULL REFERENCES core.source_system,
  successor_source_system_id smallint NOT NULL REFERENCES core.source_system,
  cutover_at                 timestamptz NOT NULL,       -- 'infinity' = this pair has not cut over for the identity
  PRIMARY KEY (entity, source_identity_id, legacy_source_system_id, successor_source_system_id)
);

CREATE INDEX IF NOT EXISTS cutover_identity_window_identity_idx ON core.cutover_identity_window (source_identity_id, entity);

-- What a transaction changed that the windows depend on, inserted by the statement triggers below and deleted again
-- by the commit-time refresh, so the table is empty outside a transaction's last moments. One row per touched
-- customer (customer_id: the customer of a confirmed or ended link, a customer whose parent in effect or merge
-- target changed, with its old and new parent and merge target, the customer of a per-customer cut-over row), plus
-- one row with customer_id NULL, the full marker, for a change that can alter windows outside one account family (a
-- cut-over row for everyone, or a per-customer row that adds or removes a system pair). The refresh at commit
-- resolves the customers to account families and recomputes only those. queued_xid is always the writer's own
-- transaction (forced below, like summary.rebuild_queue), so a second insert of the same customer in the same
-- transaction conflicts with the first and does nothing, and a writer cannot plant a row for another transaction. No
-- row is ever updated (a trigger refuses it): ON CONFLICT DO UPDATE or a plain UPDATE could otherwise retarget
-- queued_xid at a future transaction and make that transaction's refresh believe it was already requested.
-- This table carries NO commit-time trigger: a deferred constraint trigger is FOR EACH ROW, and one firing per touched
-- customer made a bulk transaction quadratic (every firing after the first counted the rows the first had deleted).
-- The trigger sits on core.cutover_refresh_xact below, which holds one row per transaction; a statement trigger here
-- arms it, so a direct insert into this table is picked up too.
CREATE TABLE IF NOT EXISTS core.cutover_refresh_request (
  queued_xid  xid8 NOT NULL DEFAULT pg_current_xact_id(),
  customer_id bigint,                 -- NULL = the full marker: recompute everything
  UNIQUE NULLS NOT DISTINCT (queued_xid, customer_id)
);

CREATE OR REPLACE FUNCTION core.cutover_refresh_request_force_xid() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER cutover_refresh_request_force_xid BEFORE INSERT ON core.cutover_refresh_request
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id())
  EXECUTE FUNCTION core.cutover_refresh_request_force_xid();

CREATE OR REPLACE FUNCTION core.cutover_refresh_request_no_update() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are never updated', TG_TABLE_SCHEMA, TG_TABLE_NAME
    USING ERRCODE = 'restrict_violation';
END $$;

CREATE OR REPLACE TRIGGER cutover_refresh_request_no_update BEFORE UPDATE ON core.cutover_refresh_request
  FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();

-- One row per transaction that has request rows waiting: the carrier of the commit-time constraint trigger. The key is
-- the writer's own transaction (forced like the request rows) and the row is never updated.
CREATE TABLE IF NOT EXISTS core.cutover_refresh_xact (
  queued_xid xid8 PRIMARY KEY DEFAULT pg_current_xact_id()
);

CREATE OR REPLACE TRIGGER cutover_refresh_xact_force_xid BEFORE INSERT ON core.cutover_refresh_xact
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id())
  EXECUTE FUNCTION core.cutover_refresh_request_force_xid();

CREATE OR REPLACE TRIGGER cutover_refresh_xact_no_update BEFORE UPDATE ON core.cutover_refresh_xact
  FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();

-- Arms the commit-time refresh: after any insert into the request table, makes sure this transaction has its one row
-- here (a second statement of the same transaction finds it and does nothing, so the constraint trigger below fires
-- once, however many customers were recorded). A statement that wrote no request row (the transition table is empty:
-- a rename, a proposal, an INSERT ... ON CONFLICT DO NOTHING that found its row) arms nothing: no row here, no deferred
-- trigger, no extra heap and index write and WAL per ordinary write transaction.
CREATE OR REPLACE FUNCTION core.cutover_refresh_request_arm() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  INSERT INTO core.cutover_refresh_xact (queued_xid)
  SELECT pg_catalog.pg_current_xact_id() WHERE EXISTS (SELECT 1 FROM new_rows)
  ON CONFLICT DO NOTHING;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER cutover_refresh_request_arm AFTER INSERT ON core.cutover_refresh_request
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_request_arm();

-- Every system pair that has any cut-over row, with the row for everyone (NULL = none).
CREATE OR REPLACE VIEW core.v_cutover_pair AS
SELECT c.entity, c.legacy_source_system_id, c.successor_source_system_id,
       max(c.cutover_at) FILTER (WHERE c.customer_id IS NULL) AS everyone_cutover_at
FROM core.source_cutover c
GROUP BY c.entity, c.legacy_source_system_id, c.successor_source_system_id;

-- The window that applies to a record that no customer row covers (and to a record with no customer reference):
-- for each system on either side of a pair, the dates outside which its records do not count. Records of the system
-- dated before shadow_before are shadows (the system is a successor and the record predates the cut-over, or the
-- customer has not cut over); records dated at or after stop_from are not counted (the system is a legacy system
-- and the customer has cut over). A system on neither side has no row, so its records are never excluded. A pair
-- with no rows at all gives no row (case 1 in core.source_cutover).
CREATE OR REPLACE VIEW core.v_cutover_default AS
SELECT r.entity, r.system_id AS source_system_id, max(r.shadow_before) AS shadow_before, min(r.stop_from) AS stop_from
FROM (
  SELECT p.entity, p.successor_source_system_id AS system_id,
         COALESCE(p.everyone_cutover_at, 'infinity'::timestamptz) AS shadow_before, 'infinity'::timestamptz AS stop_from
  FROM core.v_cutover_pair p
  UNION ALL
  SELECT p.entity, p.legacy_source_system_id, '-infinity'::timestamptz,
         COALESCE(p.everyone_cutover_at, 'infinity'::timestamptz)
  FROM core.v_cutover_pair p
) r
GROUP BY r.entity, r.system_id;

-- What core.cutover_identity_window should hold, computed from the cut-over rows outwards, so its size follows the
-- rows, not the number of identities. Every identity of a covered customer gets a row for every pair of the entity,
-- whatever system the identity is on: a record may carry an identity of another system (a ticket that references the
-- Salesforce account), and it must follow its customer's phased cut-over. The recursion goes up from each customer row to the top of its family, then
-- down through children and merged customers; an identity is covered when its last confirmed link is to one of them.
-- Every cut-over row of a family covers every identity of the whole family, so the rows are reduced FIRST to the one that
-- wins per (family top, entity, system pair) (the lowest source_cutover_id) and only that row is joined to the family's
-- identities: the work is pairs x identities, not cut-over rows x identities (a family of 500 customers with 10,000
-- cut-over rows took 15 s when every row was joined to every identity and the duplicates were dropped afterwards).
CREATE OR REPLACE VIEW core.v_cutover_window_expected AS
WITH RECURSIVE up(source_cutover_id, customer_id, lvl) AS (
  SELECT source_cutover_id, customer_id, 0 FROM core.source_cutover WHERE customer_id IS NOT NULL
  UNION ALL
  SELECT u.source_cutover_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id), u.lvl + 1
  FROM up u JOIN core.customer c ON c.customer_id = u.customer_id
  WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL AND u.lvl < 40
),
root AS (
  SELECT DISTINCT ON (source_cutover_id) source_cutover_id, customer_id
  FROM up ORDER BY source_cutover_id, lvl DESC
),
tops AS (SELECT DISTINCT customer_id AS root FROM root),
down(root, customer_id, lvl) AS (
  SELECT root, root, 0 FROM tops
  UNION ALL
  SELECT d.root, c.customer_id, d.lvl + 1
  FROM down d
  JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                       OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
  WHERE d.lvl < 40
),
win AS (        -- the winning cut-over row of each family top, entity and pair (lowest id wins)
  SELECT DISTINCT ON (r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id)
         r.customer_id AS root, sc.entity, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su,
         sc.cutover_at
  FROM root r
  JOIN core.source_cutover sc ON sc.source_cutover_id = r.source_cutover_id
  ORDER BY r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
),
ids AS (        -- the identities of each family: their last confirmed link is to a customer of it
  SELECT DISTINCT d.root, x.source_identity_id
  FROM down d
  JOIN core.identity_link x ON x.customer_id = d.customer_id AND x.link_status = 'confirmed'
  JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y        -- the identity's last confirmed link
                WHERE y.source_identity_id = x.source_identity_id AND y.link_status = 'confirmed'
                ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
  WHERE last_link.customer_id = d.customer_id
)
SELECT e.entity, i.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
       COALESCE(w.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz) AS cutover_at
FROM (SELECT DISTINCT root, entity FROM win) e
JOIN ids i ON i.root = e.root
JOIN core.v_cutover_pair p ON p.entity = e.entity
LEFT JOIN win w ON w.root = e.root AND w.entity = p.entity
               AND w.lg = p.legacy_source_system_id AND w.su = p.successor_source_system_id;

-- Account families. The advisory locks of the cut-over refresh are class 1128615218 ('CEM2'; the four letters are the
-- class; the allocation share check is 'CEM1' = 1128615217 and the one edit lock of core.source_cutover (the pair-set
-- decisions and the day_state read of the cut-over triggers run under it)
-- 'CEM4' = 1128615220, key 0, see core.cutover_edit_lock; 'CEM3' = 1128615219 was the customer merge/link lock of an earlier
-- draft and is no longer used: the customer row itself is locked with FOR KEY SHARE / FOR UPDATE, which takes no slot in
-- the shared lock table):
-- key 0 is the global lock (a scoped refresh holds it shared, a full recompute exclusive), any other key is the hash
-- of an account family's root customer or of a touched customer (held exclusive by a scoped refresh).
-- core.cutover_family_roots: the top of the family of each customer, found the way core.v_cutover_window_expected
-- finds it (up through the merge target, else the parent in effect), sorted and without duplicates.
CREATE OR REPLACE FUNCTION core.cutover_family_roots(p_customers bigint[]) RETURNS bigint[]
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  WITH RECURSIVE up(origin, customer_id, lvl) AS (
    SELECT DISTINCT x, x, 0 FROM unnest(p_customers) AS x WHERE x IS NOT NULL
    UNION ALL
    SELECT u.origin, COALESCE(c.merged_into_customer_id, c.parent_customer_id), u.lvl + 1
    FROM up u JOIN core.customer c ON c.customer_id = u.customer_id
    WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL AND u.lvl < 40
  ), top AS (
    SELECT DISTINCT ON (origin) customer_id FROM up ORDER BY origin, lvl DESC
  )
  SELECT COALESCE(array_agg(DISTINCT customer_id ORDER BY customer_id), ARRAY[]::bigint[]) FROM top
$$;

-- Every customer of the families with these roots: the root, everything below it, and customers merged into any of
-- them (the same walk as `down` in core.v_cutover_window_expected).
CREATE OR REPLACE FUNCTION core.cutover_family_customers(p_roots bigint[]) RETURNS TABLE (root bigint, customer_id bigint)
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  WITH RECURSIVE down(root, customer_id, lvl) AS (
    SELECT DISTINCT r, r, 0 FROM unnest(p_roots) AS r WHERE r IS NOT NULL
    UNION ALL
    SELECT d.root, c.customer_id, d.lvl + 1
    FROM down d
    JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                         OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
    WHERE d.lvl < 40
  )
  SELECT d.root, d.customer_id FROM down d
$$;

-- Recomputes the windows and applies the difference (insert new, update changed, delete gone). Returns the number of
-- rows changed. p_roots NULL: every window (the expected view against the whole table); otherwise only the identities
-- of the account families with those roots, which gives the same rows a full recompute would, because nothing outside
-- those families changed. The scoped path is the same computation as core.v_cutover_window_expected restricted to the
-- families (an identity is in exactly one family, the one of its last confirmed link, so the cut-over rows of other
-- families cannot cover it; the pairs and the rows for everyone are the global ones), written as ONE statement that
-- resolves each family's customers and identities once and uses only hashable joins: the family sizes are not known
-- to the planner, and a nested loop planned for a handful of rows took 872 ms for 100 families, against 165 ms for a full
-- recompute of the same data (measured in the revision 10 fix round, the same set as design 5.2 items 37 and 54; see
-- core.cutover_refresh_run for the threshold). The caller holds the advisory locks (core.cutover_refresh_run,
-- core.refresh_cutover_windows). For every identity whose
-- ticket or alert window changed, queues a day rebuild of that identity (ticket_day or alert_day, from the earliest
-- completed day of the rollup: which records count has changed, and no day before the first completed one has been
-- built; nothing when no day is complete yet). A ticket window change also queues the identities of every migration
-- chain that has a ticket naming a changed identity (core.ticket_chain_identities): the chain's counted row can move to
-- a hop whose own identity's window did not change.
CREATE OR REPLACE FUNCTION core.cutover_refresh_apply(p_roots bigint[]) RETURNS integer
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_changed integer; v_tix bigint[]; v_alr bigint[]; v_day date;
BEGIN
  WITH fam AS MATERIALIZED (         -- the customers of the families (the scoped path only; empty for NULL)
    SELECT f.root, f.customer_id FROM core.cutover_family_customers(p_roots) f WHERE p_roots IS NOT NULL
  ),
  ids AS MATERIALIZED (              -- the identities of the families: their last confirmed link is to one of the customers
    SELECT DISTINCT f.root, x.source_identity_id
    FROM fam f
    JOIN core.identity_link x ON x.customer_id = f.customer_id AND x.link_status = 'confirmed'
    JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y        -- the identity's last confirmed link
                  WHERE y.source_identity_id = x.source_identity_id AND y.link_status = 'confirmed'
                  ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
    WHERE last_link.customer_id = f.customer_id
  ),
  win AS MATERIALIZED (              -- the winning cut-over row per family, entity and pair (lowest id wins)
    SELECT DISTINCT ON (f.root, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id)
           f.root, sc.entity, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su, sc.cutover_at
    FROM fam f
    JOIN core.source_cutover sc ON sc.customer_id = f.customer_id
    ORDER BY f.root, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
  ),
  want AS MATERIALIZED (
    SELECT w.entity, w.source_identity_id, w.legacy_source_system_id, w.successor_source_system_id, w.cutover_at
    FROM core.v_cutover_window_expected w WHERE p_roots IS NULL
    UNION ALL
    SELECT e.entity, i.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
           COALESCE(w.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz)
    FROM (SELECT DISTINCT x.root, x.entity FROM win x) e
    JOIN ids i ON i.root = e.root
    JOIN core.v_cutover_pair p ON p.entity = e.entity
    LEFT JOIN win w ON w.root = e.root AND w.entity = p.entity
                   AND w.lg = p.legacy_source_system_id AND w.su = p.successor_source_system_id
    WHERE p_roots IS NOT NULL
  ),
  cur AS MATERIALIZED (
    SELECT c.entity, c.source_identity_id, c.legacy_source_system_id, c.successor_source_system_id, c.cutover_at
    FROM core.cutover_identity_window c WHERE p_roots IS NULL
    UNION ALL
    SELECT c.entity, c.source_identity_id, c.legacy_source_system_id, c.successor_source_system_id, c.cutover_at
    FROM core.cutover_identity_window c
    WHERE p_roots IS NOT NULL AND c.source_identity_id IN (SELECT i.source_identity_id FROM ids i)
  ),
  diff AS MATERIALIZED (          -- a full join, so the plan does not depend on the table's statistics
    SELECT COALESCE(w.entity, c.entity) AS entity,
           COALESCE(w.source_identity_id, c.source_identity_id) AS source_identity_id,
           COALESCE(w.legacy_source_system_id, c.legacy_source_system_id) AS legacy_source_system_id,
           COALESCE(w.successor_source_system_id, c.successor_source_system_id) AS successor_source_system_id,
           w.cutover_at AS new_at, (c.entity IS NULL) AS is_new, (w.entity IS NULL) AS is_gone
    FROM want w
    FULL JOIN cur c
           ON c.entity = w.entity AND c.source_identity_id = w.source_identity_id
          AND c.legacy_source_system_id = w.legacy_source_system_id
          AND c.successor_source_system_id = w.successor_source_system_id
    WHERE w.cutover_at IS DISTINCT FROM c.cutover_at
  ),
  ins AS (
    INSERT INTO core.cutover_identity_window
      (entity, source_identity_id, legacy_source_system_id, successor_source_system_id, cutover_at)
    SELECT d.entity, d.source_identity_id, d.legacy_source_system_id, d.successor_source_system_id, d.new_at
    FROM diff d WHERE d.is_new
    RETURNING entity, source_identity_id
  ),
  upd AS (
    UPDATE core.cutover_identity_window c SET cutover_at = d.new_at
    FROM diff d
    WHERE NOT d.is_new AND NOT d.is_gone
      AND c.entity = d.entity AND c.source_identity_id = d.source_identity_id
      AND c.legacy_source_system_id = d.legacy_source_system_id
      AND c.successor_source_system_id = d.successor_source_system_id
    RETURNING c.entity, c.source_identity_id
  ),
  del AS (
    DELETE FROM core.cutover_identity_window c
    USING diff d
    WHERE d.is_gone
      AND c.entity = d.entity AND c.source_identity_id = d.source_identity_id
      AND c.legacy_source_system_id = d.legacy_source_system_id
      AND c.successor_source_system_id = d.successor_source_system_id
    RETURNING c.entity, c.source_identity_id
  )
  SELECT count(*)::integer,
         array_agg(DISTINCT x.source_identity_id) FILTER (WHERE x.entity = 'ticket'),
         array_agg(DISTINCT x.source_identity_id) FILTER (WHERE x.entity = 'alert')
    INTO v_changed, v_tix, v_alr
  FROM (SELECT entity, source_identity_id FROM ins UNION ALL SELECT entity, source_identity_id FROM upd
        UNION ALL SELECT entity, source_identity_id FROM del) x;

  IF v_tix IS NOT NULL THEN
    SELECT min(ds.day) INTO v_day FROM summary.day_state ds
    WHERE ds.summary_table = 'ticket_daily' AND ds.status = 'complete';
    IF v_day IS NOT NULL THEN         -- nothing has been built yet otherwise, so nothing to rebuild
      -- the identities of every chain with a ticket on a changed identity (NULL = a member naming none)
      SELECT array_agg(DISTINCT z.i) INTO v_tix
      FROM (SELECT unnest(v_tix) AS i
            UNION ALL
            SELECT ci.i
            FROM (SELECT DISTINCT t.chain_root_ticket_id AS root
                  FROM core.ticket t
                  WHERE t.source_identity_id = ANY (v_tix)
                    AND (t.chain_depth > 0
                         OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = t.ticket_id))) r
            CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i)) z;
      PERFORM core.queue_identity_days('ticket', v_tix, array_fill(v_day, ARRAY[cardinality(v_tix)]),
                                       'cut-over windows changed (ticket)');
    END IF;
  END IF;
  IF v_alr IS NOT NULL THEN
    SELECT min(ds.day) INTO v_day FROM summary.day_state ds
    WHERE ds.summary_table = 'alert_daily' AND ds.status = 'complete';
    IF v_day IS NOT NULL THEN
      PERFORM core.queue_identity_days('alert', v_alr, array_fill(v_day, ARRAY[cardinality(v_alr)]),
                                       'cut-over windows changed (alert)');
    END IF;
  END IF;
  RETURN v_changed;
END $$;

-- The full recompute, for the nightly safety net and for a person: takes the global lock exclusive (class
-- 1128615218 'CEM2', key 0), so it waits for every scoped refresh in flight and holds every later one off until
-- this transaction ends, waited for at most 5 s.
CREATE OR REPLACE FUNCTION core.refresh_cutover_windows() RETURNS integer
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '5s'
AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(1128615218, 0);
  RETURN core.cutover_refresh_apply(NULL);
END $$;

-- What the commit-time trigger calls: p_full true recomputes everything (global lock exclusive), otherwise only the
-- account families of the customers. A scoped refresh takes the global lock SHARED and then one lock per KEY exclusive,
-- in ascending key order (so two committers cannot deadlock on each other), where the keys are the roots of the
-- families AND the touched customers themselves: a customer that is re-parented or merged away was the top of its own
-- family a moment ago, and a committer that cannot see that change yet resolves it as a root and takes its key, so
-- the two meet on that lock (without the customer's own key they took different locks and ran in parallel, and the
-- stored windows were left wrong until the nightly refresh). The roots are re-resolved after the locks are held:
-- a family that changed while this one waited is locked too (an extra lock can be out
-- of order; a deadlock between two such committers is then detected and one of them fails, the transaction can be
-- retried). A transaction that needs more than 100 keys recomputes everything instead (one lock, and the lock table is
-- not exhausted by one advisory lock per customer or family). The limit comes from the lock table, not from the speed:
-- on a data set of 5,000 customers in families of 5 and 20,000 identities with 4,000 cut-over rows, a full recompute
-- took 80 to 90 ms and the scoped refresh 9 ms for 20 covered families, 19 ms for 100, 31 ms for 200, 52 ms for 400 and 73 ms
-- for 800 (one link confirmed in each; the plan of the earlier revision took 40 ms, 234 ms and 872 ms for 20, 50 and 100
-- families, which is why scoping lost to the full recompute from about 30 families on). Only then does it ask whether any cut-over row is on those families
-- or any identity of them has a stored window, and does nothing when none does: the locks come first for the same
-- reason as always (the answer must come from a snapshot that already holds what the previous holder committed; see the
-- commit-time function). The question is answered by a light test (a cut-over row of a family customer, or a stored
-- window of an identity with any confirmed link to one) that can say yes when the answer is no, never the reverse; the
-- recomputation then finds nothing to change. There is
-- deliberately no lock_timeout: waiting for a lock is the normal cost of a concurrent committer of the same
-- family, and a timeout would roll back the whole business transaction at COMMIT.
CREATE OR REPLACE FUNCTION core.cutover_refresh_run(p_customers bigint[], p_full boolean) RETURNS integer
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_locked bigint[] := ARRAY[]::bigint[]; v_new bigint[]; v_roots bigint[]; v_keys bigint[]; v_r bigint; v_k integer;
  v_has boolean;
  v_max_keys CONSTANT integer := 100;
BEGIN
  IF NOT p_full THEN
    -- A transaction that touched many customers or families (a bulk load) recomputes everything instead: each key is
    -- one advisory lock in the shared lock table, and a few thousand of them would exhaust it.
    v_roots := core.cutover_family_roots(p_customers);
    SELECT count(DISTINCT k) INTO v_k FROM unnest(v_roots || COALESCE(p_customers, ARRAY[]::bigint[])) AS k WHERE k IS NOT NULL;
    IF v_k > v_max_keys THEN p_full := true; END IF;
  END IF;
  IF p_full THEN
    PERFORM pg_advisory_xact_lock(1128615218, 0);
    IF EXISTS (SELECT 1 FROM core.source_cutover) OR EXISTS (SELECT 1 FROM core.cutover_identity_window) THEN
      RETURN core.cutover_refresh_apply(NULL);
    END IF;
    RETURN 0;
  END IF;
  PERFORM pg_advisory_xact_lock_shared(1128615218, 0);
  LOOP
    v_roots := core.cutover_family_roots(p_customers);
    SELECT COALESCE(array_agg(DISTINCT k ORDER BY k), ARRAY[]::bigint[]) INTO v_keys
    FROM unnest(v_roots || COALESCE(p_customers, ARRAY[]::bigint[])) AS k WHERE k IS NOT NULL;
    SELECT COALESCE(array_agg(k ORDER BY k), ARRAY[]::bigint[]) INTO v_new FROM unnest(v_keys) AS k WHERE k <> ALL (v_locked);
    EXIT WHEN cardinality(v_new) = 0;
    FOREACH v_r IN ARRAY v_new LOOP
      v_k := pg_catalog.hashint8(v_r);
      PERFORM pg_advisory_xact_lock(1128615218, CASE WHEN v_k = 0 THEN 1 ELSE v_k END);   -- key 0 is the global lock
    END LOOP;
    v_locked := v_locked || v_new;
  END LOOP;
  IF cardinality(v_roots) = 0 THEN RETURN 0; END IF;
  WITH fam AS MATERIALIZED (SELECT f.customer_id FROM core.cutover_family_customers(v_roots) f)
  SELECT EXISTS (SELECT 1 FROM core.source_cutover s WHERE s.customer_id IN (SELECT customer_id FROM fam))
         OR EXISTS (SELECT 1 FROM core.identity_link l
                    JOIN core.cutover_identity_window w ON w.source_identity_id = l.source_identity_id
                    WHERE l.link_status = 'confirmed' AND l.customer_id IN (SELECT customer_id FROM fam))
    INTO v_has;
  IF v_has THEN
    RETURN core.cutover_refresh_apply(v_roots);
  END IF;
  RETURN 0;
END $$;

-- Rows where the table disagrees with a fresh computation. Must be empty.
CREATE OR REPLACE VIEW core.v_cutover_window_drift AS
SELECT COALESCE(e.entity, c.entity) AS entity, COALESCE(e.source_identity_id, c.source_identity_id) AS source_identity_id,
       COALESCE(e.legacy_source_system_id, c.legacy_source_system_id) AS legacy_source_system_id,
       COALESCE(e.successor_source_system_id, c.successor_source_system_id) AS successor_source_system_id,
       e.cutover_at AS expected_cutover_at, c.cutover_at AS stored_cutover_at
FROM core.v_cutover_window_expected e
FULL JOIN core.cutover_identity_window c
       ON c.entity = e.entity AND c.source_identity_id = e.source_identity_id
      AND c.legacy_source_system_id = e.legacy_source_system_id
      AND c.successor_source_system_id = e.successor_source_system_id
WHERE e.cutover_at IS DISTINCT FROM c.cutover_at;

-- Whether a system pair has any cut-over row left is decided by the triggers below and by core.queue_rebuild with a test
-- over the rows of the pair ("first row of the pair", "last row of the pair gone"), and what to queue for a changed row
-- reads summary.day_state. Two transactions that each change a different row of one pair cannot see each other's
-- uncommitted change, so each can conclude that the other's row keeps the pair alive and neither records the change
-- (proof: two sessions delete the last two rows of a pair; no full marker and no rebuild is queued although the pair is
-- gone). So EVERY statement that changes core.source_cutover takes ONE transaction-scoped exclusive advisory lock
-- (class 1128615220, 'CEM4' = 0x43454D34, key 0) in a BEFORE STATEMENT trigger, before the first row is touched and so
-- before any row trigger reads anything: everything that decides something (the row trigger core.queue_rebuild with its
-- day_state read, the AFTER statement triggers below) runs after it, each query with a fresh snapshot (READ COMMITTED), so
-- it sees whatever the previous editor committed. The lock is held to the end of the transaction, so edits of cut-over
-- rows take turns, a date-only move included (owner decision of revision 10: one lock instead of one per pair; an
-- administrator's cut-over edit is not a bulk load, and per-pair keys needed an ordering that no row trigger could keep).
-- There is nothing to order, so two transactions that each do nothing but edit cut-over rows, at READ COMMITTED, cannot
-- deadlock with each other on this lock (either can still be rolled back by a deadlock that a third transaction causes).
-- Outside READ COMMITTED the snapshot
-- cannot move, so the tests (and the full recompute at commit, which runs on the same old snapshot) could not see what
-- the previous editor committed: the lock is not taken there and every statement that inserts, updates or deletes at
-- least one row is REFUSED by its AFTER statement trigger (P0001); a statement that changes no row passes at every level
-- and records nothing. A "full marker" fallback was tried and is wrong: the recompute at commit on a stale snapshot misses
-- a concurrent writer's committed change and leaves drift. The row that waited behind a committed change of the same row
-- is re-read by the executor (EvalPlanQual) and its trigger sees the new version as OLD. Limits (documented, not fixed;
-- the full statement is design item 55, "Limits that remain"): every transaction that edits cut-over rows must be ready to
-- retry 40P01 (deadlock) and 55P03 (lock timeout), which can roll it back at a statement or at COMMIT; if a transaction
-- holds any lock before its cut-over edit and another transaction that already holds this advisory lock comes to wait for
-- that lock, in its cut-over edit, in a later statement or at commit, the two deadlock and PostgreSQL detects it (which one
-- is rolled back depends on timing; it can be a merge). Make cut-over edits in a transaction of their own. The schema sets
-- no lock_timeout on this lock or on the commit path; a value a session sets applies inside COMMIT too and rolls the whole
-- transaction back with 55P03 (design item 55, limit 7). An edit that waits holds this lock while it waits, so other edits
-- queue behind it. A refused statement (outside READ COMMITTED) takes no advisory lock but can
-- still wait for a row or a unique key and fail 40001, 23505 or 40P01 instead of P0001. Cost: edits take turns; a
-- multi-row DELETE of cut-over rows tests "last row of the pair gone" once per row (a scan each: about 190 ms for 2,000
-- rows, 1.8 to 3.3 s for 10,000, a reviewer's measurement), so a bulk edit should be one statement and is not fast. Other
-- limits: a transaction
-- left open after a cut-over edit holds the lock and blocks every other edit; any role that can connect can take the
-- lock with pg_advisory_xact_lock(1128615220, 0) and hold it (the lock class is a convention, not a permission); a day that
-- completes after a statement queued its rebuild and before its transaction commits is not covered (the queue row is
-- already written; the window existed before this lock).
CREATE OR REPLACE FUNCTION core.cutover_edit_lock() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  -- Not taken outside READ COMMITTED: the AFTER statement triggers refuse a statement that changes a row there, and a
  -- statement that changes none needs no lock. The function sets no wait limit of its own: the caller's own lock wait
  -- setting applies.
  IF current_setting('transaction_isolation') = 'read committed' THEN
    PERFORM pg_catalog.pg_advisory_xact_lock(1128615220, 0);
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER source_cutover_edit_lock BEFORE INSERT OR UPDATE OR DELETE ON core.source_cutover
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_edit_lock();

-- Statement-level triggers. None refreshes inline: each records what the statement touched in
-- core.cutover_refresh_request (ON CONFLICT DO NOTHING) and the refresh runs at commit. A link or hierarchy change
-- records the customers it can affect when it can change coverage (a confirmed link was added, ended or changed, or a
-- customer's parent in effect or merge target changed: the customer of the link, the customer, its old and new parent
-- and its old and new merge target). A cut-over row for one customer records that customer; a cut-over row for
-- everyone, and a per-customer row that adds a system pair or removes the last row of one (a covered identity of
-- any family has a window row for every pair of the entity), record the full marker. There is deliberately no "does any
-- cut-over row exist" shortcut here, because this statement cannot see a cut-over row another transaction has not
-- committed yet (see the commit-time function).
CREATE OR REPLACE FUNCTION core.cutover_refresh_request_add(p_customers bigint[], p_full boolean) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  -- nothing to record (no customer, no full marker): no statement, so no trigger and no write at all
  IF NOT COALESCE(p_full, false)
     AND NOT EXISTS (SELECT 1 FROM unnest(p_customers) AS c WHERE c IS NOT NULL) THEN
    RETURN;
  END IF;
  INSERT INTO core.cutover_refresh_request (customer_id)
  SELECT DISTINCT c FROM unnest(p_customers) AS c WHERE c IS NOT NULL
  UNION ALL
  SELECT NULL::bigint WHERE p_full
  ON CONFLICT DO NOTHING;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_cutover_ins() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  -- Outside READ COMMITTED no lock was taken (core.cutover_edit_lock) and the tests below would run on a snapshot that
  -- cannot see a concurrent editor's committed change: refuse any statement that inserted a row. A statement that
  -- inserted none passes.
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM new_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(n.customer_id) FROM new_rows n),
    EXISTS (SELECT 1 FROM new_rows n
            WHERE n.customer_id IS NULL
               OR NOT EXISTS (SELECT 1 FROM core.source_cutover s     -- the pair had no row before this statement
                              WHERE s.entity = n.entity AND s.legacy_source_system_id = n.legacy_source_system_id
                                AND s.successor_source_system_id = n.successor_source_system_id
                                AND s.source_cutover_id NOT IN (SELECT m.source_cutover_id FROM new_rows m))));
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_cutover_del() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM old_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(o.customer_id) FROM old_rows o),
    EXISTS (SELECT 1 FROM old_rows o
            WHERE o.customer_id IS NULL
               OR NOT EXISTS (SELECT 1 FROM core.source_cutover s     -- no row of the pair is left
                              WHERE s.entity = o.entity AND s.legacy_source_system_id = o.legacy_source_system_id
                                AND s.successor_source_system_id = o.successor_source_system_id)));
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_cutover_upd() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE v_customers bigint[]; v_full boolean;
BEGIN
  -- Every UPDATE that matches a row is refused outside READ COMMITTED, whatever column it changes (the owner's rule: a
  -- refusal that compared some columns would let a note or decided_by change through at a snapshot that cannot see a
  -- concurrent writer). A statement that matches no row passes at any level.
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM new_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  -- One pass over the two transition tables (they have no index and no statistics, so a nested-loop join of them is a
  -- scan of one against the other: FULL JOIN is never planned as a nested loop, only as a hash or merge join, whatever
  -- the planner believes about the size of the tables): per row whether anything changed and whether it moved to another
  -- pair or entity, then the customers of a changed row (old and new) and the full marker.
  -- The id cannot move (core.source_cutover_id_immutable), so the join on it pairs every old row with its new row.
  SELECT array_agg(v.c) FILTER (WHERE m.changed),
         COALESCE(bool_or(m.changed AND (n.customer_id IS NULL OR o.customer_id IS NULL OR m.moved)), false)
    INTO v_customers, v_full
  FROM new_rows n FULL JOIN old_rows o USING (source_cutover_id)
  CROSS JOIN LATERAL (SELECT (n.legacy_source_system_id, n.successor_source_system_id, n.entity, n.customer_id, n.cutover_at)
                             IS DISTINCT FROM
                             (o.legacy_source_system_id, o.successor_source_system_id, o.entity, o.customer_id, o.cutover_at) AS changed,
                             (n.entity, n.legacy_source_system_id, n.successor_source_system_id)
                             IS DISTINCT FROM
                             (o.entity, o.legacy_source_system_id, o.successor_source_system_id) AS moved) m
  CROSS JOIN LATERAL (VALUES (n.customer_id), (o.customer_id)) v(c);
  PERFORM core.cutover_refresh_request_add(v_customers, v_full);
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_link_insert() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(n.customer_id) FROM new_rows n WHERE n.link_status = 'confirmed'), false);
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_link_update() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(c) FROM (
       SELECT n.customer_id AS c FROM new_rows n JOIN old_rows o ON o.identity_link_id = n.identity_link_id
       WHERE (n.link_status = 'confirmed' OR o.link_status = 'confirmed')
         AND (n.link_status, n.valid_from, n.valid_to, n.customer_id)
             IS DISTINCT FROM (o.link_status, o.valid_from, o.valid_to, o.customer_id)
       UNION ALL
       SELECT o.customer_id FROM new_rows n JOIN old_rows o ON o.identity_link_id = n.identity_link_id
       WHERE (n.link_status = 'confirmed' OR o.link_status = 'confirmed')
         AND (n.link_status, n.valid_from, n.valid_to, n.customer_id)
             IS DISTINCT FROM (o.link_status, o.valid_from, o.valid_to, o.customer_id)) x), false);
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION core.cutover_refresh_after_customer_update() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(c) FROM (
       SELECT unnest(ARRAY[n.customer_id, o.parent_customer_id, n.parent_customer_id,
                           o.merged_into_customer_id, n.merged_into_customer_id]) AS c
       FROM new_rows n JOIN old_rows o ON o.customer_id = n.customer_id
       WHERE (n.parent_customer_id, n.merged_into_customer_id)
             IS DISTINCT FROM (o.parent_customer_id, o.merged_into_customer_id)) x), false);
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER source_cutover_windows_ins AFTER INSERT ON core.source_cutover
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_ins();

CREATE OR REPLACE TRIGGER source_cutover_windows_upd AFTER UPDATE ON core.source_cutover
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_upd();

CREATE OR REPLACE TRIGGER source_cutover_windows_del AFTER DELETE ON core.source_cutover
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_del();

CREATE OR REPLACE TRIGGER identity_link_cutover_windows_ins AFTER INSERT ON core.identity_link
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_insert();

CREATE OR REPLACE TRIGGER identity_link_cutover_windows_upd AFTER UPDATE ON core.identity_link
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_update();

CREATE OR REPLACE TRIGGER customer_cutover_windows_upd AFTER UPDATE ON core.customer
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_customer_update();

-- Runs at commit (the constraint trigger on core.cutover_refresh_xact is deferred, and that table holds one row per
-- transaction, so this fires once however many customers, rows and statements there were: a merge_customer is a dozen
-- statements, a batched link load tens of thousands of customers). The request rows of the transaction are read and
-- removed in one pass, together with this transaction's row of core.cutover_refresh_xact. It takes the
-- advisory locks FIRST (inside core.cutover_refresh_run) and only then asks whether any cut-over row or any stored
-- window exists for the families: the locks make committers of the same family take turns, and the check that follows
-- runs on a fresh snapshot (READ COMMITTED) that already contains whatever the previous holder committed. So when two
-- transactions race, one confirming the first cut-over row and the other a link, whichever commits second sees the
-- other's rows and refreshes; neither can skip on a stale "no cut-over row" answer. It needs READ COMMITTED for that
-- reason (as the allocation share check does; under REPEATABLE READ the snapshot would not move). The stored-window
-- test also covers the last cut-over row being deleted: the stale windows are removed. The locks are held only from
-- here to the end of the commit, never during the transaction's own statements, so a session that confirms a link does
-- not wait for another open transaction (SET CONSTRAINTS ... IMMEDIATE takes them mid-transaction and keeps them to
-- its end: do not use it outside tests, and give application roles an idle_in_transaction_session_timeout, because a
-- session left idle after it holds the global key shared and stalls every full recompute). There is no lock_timeout on
-- this path.
CREATE OR REPLACE FUNCTION core.cutover_refresh_at_commit() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE v_n bigint; v_full boolean; v_customers bigint[];
BEGIN
  SELECT count(*), COALESCE(bool_or(r.customer_id IS NULL), false),
         array_agg(r.customer_id) FILTER (WHERE r.customer_id IS NOT NULL)
    INTO v_n, v_full, v_customers
  FROM core.cutover_refresh_request r WHERE r.queued_xid = NEW.queued_xid;
  DELETE FROM core.cutover_refresh_xact WHERE queued_xid = NEW.queued_xid;
  IF v_n = 0 THEN RETURN NULL; END IF;
  DELETE FROM core.cutover_refresh_request WHERE queued_xid = NEW.queued_xid;
  PERFORM core.cutover_refresh_run(v_customers, v_full);
  RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS cutover_refresh_at_commit ON core.cutover_refresh_xact;
CREATE CONSTRAINT TRIGGER cutover_refresh_at_commit AFTER INSERT ON core.cutover_refresh_xact
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_at_commit();

-- The same windows for a person to read: one row per system and covered identity, plus the default row of each
-- system (identity NULL), for every entity.
CREATE OR REPLACE VIEW core.v_cutover_window AS
SELECT d.entity, d.source_system_id, NULL::bigint AS source_identity_id, d.shadow_before, d.stop_from
FROM core.v_cutover_default d
UNION ALL
SELECT r.entity, r.system_id, r.source_identity_id, max(r.shadow_before), min(r.stop_from)
FROM (
  SELECT w.entity, w.source_identity_id, w.successor_source_system_id AS system_id,
         w.cutover_at AS shadow_before, 'infinity'::timestamptz AS stop_from
  FROM core.cutover_identity_window w
  UNION ALL
  SELECT w.entity, w.source_identity_id, w.legacy_source_system_id, '-infinity'::timestamptz, w.cutover_at
  FROM core.cutover_identity_window w
) r
GROUP BY r.entity, r.source_identity_id, r.system_id;

-- Records dated after a cut-over on the legacy system: not counted anywhere, listed here so someone can look
-- at what is still being written to the old system. A record_id is the ticket, alert or finding id.
CREATE OR REPLACE VIEW core.v_after_cutover_record AS
SELECT 'ticket'::text AS entity, t.ticket_id AS record_id, t.source_system_id, t.source_key,
       t.source_identity_id, t.opened_at AS record_at,
       COALESCE(t_l.cutover_at, t_d.stop_from) AS cutover_at
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id))
WHERE t.source_deleted_at IS NULL AND t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamptz)
UNION ALL
SELECT 'alert', a.alert_id, a.source_system_id, a.source_key, a.source_identity_id, a.received_at,
       COALESCE(a_l.cutover_at, a_d.stop_from)
FROM core.alert a
LEFT JOIN core.v_cutover_default a_d ON a_d.entity = 'alert' AND a_d.source_system_id = a.source_system_id
LEFT JOIN core.cutover_identity_window a_s ON a_s.entity = 'alert' AND a_s.source_identity_id = a.source_identity_id
                                  AND a_s.successor_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_s.entity AND x.source_identity_id = a_s.source_identity_id
                                                    AND x.successor_source_system_id = a_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (a_s.cutover_at, a_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window a_l ON a_l.entity = 'alert' AND a_l.source_identity_id = a.source_identity_id
                                  AND a_l.legacy_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_l.entity AND x.source_identity_id = a_l.source_identity_id
                                                    AND x.legacy_source_system_id = a_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (a_l.cutover_at, a_l.successor_source_system_id))
WHERE a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamptz)
UNION ALL
SELECT 'health_finding', f.health_finding_id, f.source_system_id, f.source_key, f.source_identity_id, f.detected_at,
       COALESCE(h_l.cutover_at, h_d.stop_from)
FROM core.health_finding f
LEFT JOIN core.v_cutover_default h_d ON h_d.entity = 'health_finding' AND h_d.source_system_id = f.source_system_id
LEFT JOIN core.cutover_identity_window h_s ON h_s.entity = 'health_finding' AND h_s.source_identity_id = f.source_identity_id
                                  AND h_s.successor_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_s.entity AND x.source_identity_id = h_s.source_identity_id
                                                    AND x.successor_source_system_id = h_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (h_s.cutover_at, h_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window h_l ON h_l.entity = 'health_finding' AND h_l.source_identity_id = f.source_identity_id
                                  AND h_l.legacy_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_l.entity AND x.source_identity_id = h_l.source_identity_id
                                                    AND x.legacy_source_system_id = h_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (h_l.cutover_at, h_l.successor_source_system_id))
WHERE f.source_deleted_at IS NULL AND f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamptz);

-- Health findings that count: not deleted in the source and not excluded by a cut-over (date = detected_at).
CREATE OR REPLACE VIEW core.v_health_finding_effective AS
SELECT f.*
FROM core.health_finding f
LEFT JOIN core.v_cutover_default h_d ON h_d.entity = 'health_finding' AND h_d.source_system_id = f.source_system_id
LEFT JOIN core.cutover_identity_window h_s ON h_s.entity = 'health_finding' AND h_s.source_identity_id = f.source_identity_id
                                  AND h_s.successor_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_s.entity AND x.source_identity_id = h_s.source_identity_id
                                                    AND x.successor_source_system_id = h_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (h_s.cutover_at, h_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window h_l ON h_l.entity = 'health_finding' AND h_l.source_identity_id = f.source_identity_id
                                  AND h_l.legacy_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_l.entity AND x.source_identity_id = h_l.source_identity_id
                                                    AND x.legacy_source_system_id = h_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (h_l.cutover_at, h_l.successor_source_system_id))
WHERE f.source_deleted_at IS NULL
  AND NOT (f.detected_at < COALESCE(h_s.cutover_at, h_d.shadow_before, '-infinity'::timestamptz)
           OR f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamptz));

-- ---- Tickets ----------------------------------------------------------------------------------
-- Every ticket with is_live: not deleted in the source, not in audit mode, and not excluded by a cut-over
-- (core.source_cutover: the successor's tickets before its cut-over date, the legacy system's tickets from it on).
-- The cut-over dates come from core.cutover_identity_window by a plain join, never computed per ticket.
CREATE OR REPLACE VIEW core.v_ticket_live AS
SELECT t.*,
       (t.source_deleted_at IS NULL AND NOT t.is_audit_mode
        AND NOT (t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamptz)
                 OR t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamptz))) AS is_live
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id));

-- The live ticket that stands for each migration chain: the newest live member, one row per chain root (a chain
-- with no live member has no row). Two branches so a join from a chain root reads an index in each: the later
-- hops through ticket_chain_idx, the root through its primary key. For bulk readers such as the summary job.
-- core.v_ticket_effective and core.v_alert_effective do not join it: they find the head of one chain with an
-- inline index probe of core.v_ticket_live, which was measured far faster for one customer or one day.
CREATE OR REPLACE VIEW core.v_ticket_chain_head AS
SELECT l.chain_root_ticket_id, l.ticket_id AS head_ticket_id
FROM core.v_ticket_live l
WHERE l.is_live AND l.chain_depth > 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id
                    AND s.chain_depth > 0 AND s.chain_depth > l.chain_depth AND s.is_live)
UNION ALL
SELECT l.ticket_id, l.ticket_id
FROM core.v_ticket_live l
WHERE l.is_live AND l.chain_depth = 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.ticket_id AND s.chain_depth > 0 AND s.is_live);

-- The tickets that count. A ticket counts when it is live and no later hop of its migration chain is live,
-- however many deleted, audit-mode or excluded hops lie in between. So a migrated ticket is counted once, as
-- its newest live row, and keeps the earliest open time and the total effort of the whole chain. Excluded:
-- audit-mode rows, rows deleted in the source, rows excluded by a cut-over, and every earlier hop that has a
-- live later hop. The chain is stored on the ticket (chain_root_ticket_id, chain_depth), so there is no
-- recursion. The first branch is every ticket with no earlier hop (most of them); the second is the later hops,
-- the only rows that read the rest of their chain. A child filed under any hop of a chain follows that chain's
-- live row (effective_parent_ticket_id: the head of the parent's chain, or the parent itself when no member is
-- live or the parent is in no chain). Only a child whose parent is in a chain looks the head up, by an
-- inline index probe of core.v_ticket_live. is_live is always true here.
CREATE OR REPLACE VIEW core.v_ticket_effective AS
SELECT l.*,
       l.opened_at AS effective_opened_at,
       l.time_worked_seconds AS chain_time_worked_seconds,
       ns.is_open,
       ep.effective_parent_ticket_id,
       (l.parent_ticket_id IS NULL) AS is_top_level
FROM core.v_ticket_live l
JOIN core.norm_status ns ON ns.code = l.norm_status
LEFT JOIN LATERAL (
  SELECT CASE WHEN pt.chain_depth > 0
                OR EXISTS (SELECT 1 FROM core.ticket sx WHERE sx.migrated_from_ticket_id = pt.ticket_id)
              THEN COALESCE((SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = pt.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = pt.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1), l.parent_ticket_id)
              ELSE l.parent_ticket_id END AS effective_parent_ticket_id
  FROM core.ticket pt
  WHERE l.parent_ticket_id IS NOT NULL AND pt.ticket_id = l.parent_ticket_id
  LIMIT 1       -- one probe per child: a query for one customer reads only that customer's rows
) ep ON true
WHERE l.is_live AND l.chain_depth = 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id AND s.chain_depth > 0 AND s.is_live)
UNION ALL
SELECT l.*,
       LEAST(ch.first_opened_at, l.opened_at),
       COALESCE(l.time_worked_seconds, 0) + COALESCE(ch.worked, 0),
       ns.is_open,
       ep.effective_parent_ticket_id,
       (l.parent_ticket_id IS NULL)
FROM core.v_ticket_live l
JOIN core.norm_status ns ON ns.code = l.norm_status
LEFT JOIN LATERAL (
  SELECT CASE WHEN pt.chain_depth > 0
                OR EXISTS (SELECT 1 FROM core.ticket sx WHERE sx.migrated_from_ticket_id = pt.ticket_id)
              THEN COALESCE((SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = pt.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = pt.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1), l.parent_ticket_id)
              ELSE l.parent_ticket_id END AS effective_parent_ticket_id
  FROM core.ticket pt
  WHERE l.parent_ticket_id IS NOT NULL AND pt.ticket_id = l.parent_ticket_id
  LIMIT 1       -- one probe per child: a query for one customer reads only that customer's rows
) ep ON true
CROSS JOIN LATERAL (
  SELECT min(x.opened_at) AS first_opened_at, sum(COALESCE(x.time_worked_seconds, 0))::bigint AS worked
  FROM (SELECT r.opened_at, r.time_worked_seconds FROM core.ticket r WHERE r.ticket_id = l.chain_root_ticket_id
        UNION ALL
        SELECT c.opened_at, c.time_worked_seconds FROM core.ticket c
        WHERE c.chain_root_ticket_id = l.chain_root_ticket_id AND c.chain_depth > 0 AND c.chain_depth < l.chain_depth) x
) ch
WHERE l.is_live AND l.chain_depth > 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id
                    AND s.chain_depth > 0 AND s.chain_depth > l.chain_depth AND s.is_live);

-- Audit-mode tickets, for visibility only: the source says so, or a cut-over makes them shadows (the
-- successor's tickets dated before its cut-over, or of a customer that has not cut over yet).
CREATE OR REPLACE VIEW core.v_ticket_audit_mode AS
SELECT t.ticket_id, t.source_system_id, t.source_key, t.source_number, t.source_identity_id,
       t.migrated_from_ticket_id AS legacy_ticket_id, t.opened_at, t.source_status, t.source_url
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id))
WHERE t.source_deleted_at IS NULL
  AND (t.is_audit_mode OR t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamptz));

-- Alerts that count: not excluded by a cut-over (date = received_at). effective_ticket_id is the ticket that
-- stands for the alert's linked ticket in core.v_ticket_effective: the newest live member of that ticket's
-- migration chain (found by an inline index probe), so an alert linked to a legacy ticket follows it to its successor.
-- NULL when the alert has no ticket or no member of the chain is live. Always filter by received_at: the table
-- is partitioned by time.
CREATE OR REPLACE VIEW core.v_alert_effective AS
SELECT a.*,
       ah.head_ticket_id AS effective_ticket_id
FROM core.alert a
LEFT JOIN core.v_cutover_default a_d ON a_d.entity = 'alert' AND a_d.source_system_id = a.source_system_id
LEFT JOIN core.cutover_identity_window a_s ON a_s.entity = 'alert' AND a_s.source_identity_id = a.source_identity_id
                                  AND a_s.successor_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_s.entity AND x.source_identity_id = a_s.source_identity_id
                                                    AND x.successor_source_system_id = a_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (a_s.cutover_at, a_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window a_l ON a_l.entity = 'alert' AND a_l.source_identity_id = a.source_identity_id
                                  AND a_l.legacy_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_l.entity AND x.source_identity_id = a_l.source_identity_id
                                                    AND x.legacy_source_system_id = a_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (a_l.cutover_at, a_l.successor_source_system_id))
LEFT JOIN LATERAL (
  SELECT (SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = ap.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = ap.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1) AS head_ticket_id
  FROM core.ticket ap
  WHERE a.ticket_id IS NOT NULL AND ap.ticket_id = a.ticket_id
  LIMIT 1
) ah ON true
WHERE NOT (a.received_at < COALESCE(a_s.cutover_at, a_d.shadow_before, '-infinity'::timestamptz)
           OR a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamptz));

-- Each sold line broken down to offerings through the SKU mapping in force when the line started. If
-- the line's SKU has none in force, the replacement chain is walked and the first SKU with a mapping in
-- force on that date is used. A line with no start date uses its deal's close date, then the day the line
-- was created (start_is_fallback = true in that last case); mapping and start_date use the same date.
-- Quantities are converted to the offering's default unit through core.unit_conversion where a conversion
-- exists (an offering's own conversion wins over the general one; the no-overlap rule on the table means each
-- finds at most one row); where none does, the line keeps its own unit. Lines with no mapping appear once with
-- offering_id NULL and their raw quantity, so unmapped quantity is visible and never silently zero.
-- With a day, only the lines in force on that day are broken down (start_date on or before it, end_date on or
-- after it or empty): the work then follows the lines in force instead of every line ever sold. With NULL, every
-- line: that is core.v_sold_line_offering.
CREATE OR REPLACE FUNCTION core.sold_line_offering_as_of(p_day date)
RETURNS TABLE (sold_line_id bigint, deal_id bigint, source_identity_id bigint, sku_id bigint, is_bundle boolean,
               is_ignored boolean, offering_id integer, unit_code text, default_unit_code text, line_quantity numeric,
               offering_quantity numeric, is_mapped boolean, start_date date, end_date date, start_is_fallback boolean)
LANGUAGE sql STABLE PARALLEL SAFE AS $$
WITH line AS (
  SELECT sl.sold_line_id, sl.deal_id, d.source_identity_id, sl.sku_id, s.is_bundle, s.is_ignored,
         sl.quantity, sl.unit_code AS line_unit_code, sl.end_date,
         COALESCE(sl.start_date, d.close_date, (sl.created_at AT TIME ZONE 'UTC'::text)::date) AS start_date,
         (sl.start_date IS NULL AND d.close_date IS NULL) AS start_is_fallback
  FROM core.sold_line sl
  JOIN core.deal d ON d.deal_id = sl.deal_id
  JOIN core.sku s ON s.sku_id = sl.sku_id
  WHERE sl.source_deleted_at IS NULL AND d.source_deleted_at IS NULL AND NOT s.is_ignored
    AND (p_day IS NULL
         OR (COALESCE(sl.start_date, d.close_date, (sl.created_at AT TIME ZONE 'UTC'::text)::date) <= p_day
             AND (sl.end_date IS NULL OR sl.end_date >= p_day)))
),
cm AS (         -- every mapping row reachable from each SKU along its replacement chain
  SELECT c.sku_id, c.lvl, m.offering_id, m.quantity_rule, m.quantity_ratio, m.unit_code, m.valid_from, m.valid_to
  FROM core.v_sku_chain c
  JOIN core.sku_offering_map m ON m.sku_id = c.hop_sku_id
),
hit AS (        -- the mapping rows of the nearest SKU on the chain that has any in force on the line's date
  SELECT l.sold_line_id, cm.offering_id, cm.quantity_rule, cm.quantity_ratio, cm.unit_code
  FROM line l
  JOIN cm ON cm.sku_id = l.sku_id AND daterange(cm.valid_from, cm.valid_to) OPERATOR(pg_catalog.@>) l.start_date
  WHERE NOT EXISTS (SELECT 1 FROM cm nearer
                    WHERE nearer.sku_id = cm.sku_id AND nearer.lvl < cm.lvl
                      AND daterange(nearer.valid_from, nearer.valid_to) OPERATOR(pg_catalog.@>) l.start_date)
)
SELECT l.sold_line_id, l.deal_id, l.source_identity_id, l.sku_id, l.is_bundle, l.is_ignored,
       h.offering_id,
       CASE WHEN h.offering_id IS NULL THEN l.line_unit_code
            WHEN COALESCE(cs.factor, cg.factor) IS NOT NULL THEN o.default_unit_code
            ELSE COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code) END AS unit_code,
       o.default_unit_code,
       l.quantity AS line_quantity,
       CASE WHEN h.offering_id IS NULL THEN l.quantity
            WHEN h.quantity_rule = 'inherit' THEN l.quantity * COALESCE(cs.factor, cg.factor, 1)
            WHEN h.quantity_rule = 'ratio'   THEN l.quantity * h.quantity_ratio * COALESCE(cs.factor, cg.factor, 1)
            ELSE 0 END AS offering_quantity,
       (h.offering_id IS NOT NULL) AS is_mapped,
       l.start_date, l.end_date, l.start_is_fallback
FROM line l
LEFT JOIN hit h ON h.sold_line_id = l.sold_line_id
LEFT JOIN core.offering o ON o.offering_id = h.offering_id
LEFT JOIN core.unit_conversion cs
       ON cs.offering_id = h.offering_id
      AND cs.from_unit_code = COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code)
      AND cs.to_unit_code = o.default_unit_code
      AND daterange(cs.valid_from, cs.valid_to) OPERATOR(pg_catalog.@>) l.start_date
LEFT JOIN core.unit_conversion cg
       ON cg.offering_id IS NULL
      AND cg.from_unit_code = COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code)
      AND cg.to_unit_code = o.default_unit_code
      AND daterange(cg.valid_from, cg.valid_to) OPERATOR(pg_catalog.@>) l.start_date
$$;

-- One row per deal, offering and unit: what the bundle lines imply, what the offering lines
-- say, and what is counted. bundle_quantity and line_quantity are whole-deal totals (for display);
-- the quantity actually in force on a day comes from core.sold_quantity_as_of. A deal that mentions an
-- offering in different units that cannot be converted gets one row per unit.
-- needs_review = any of the three flags below (won deals only; cleared once a steward records a decision
-- for the deal and offering):
--   review_bundle_lines_differ   on any start date of the deal, or the day after any line ends, the bundle lines
--                                and the offering lines in force that day are both typed above 1 in absolute
--                                value and their converted quantities differ (a 1 typed on one side means
--                                "not stated" and is never flagged)
--   ends_before_start            a line's end date is before its start date (its own, else the deal's close
--                                date, else its creation day): the line is never in force and is left out of
--                                the contract term (shown on core.v_deal_review, not part of needs_review)
--   review_several_bundles       more than one bundle SKU of the deal maps this offering (their quantities
--                                are added provisionally)
--   review_unit_disagreement     the offering's lines are in units that cannot be converted
-- The counted quantity of a row that needs review is provisional. For an unmapped offering (NULL) the
-- raw quantities of all lines are added, bundle or not.
CREATE OR REPLACE VIEW core.v_deal_offering AS
WITH lo AS (
  SELECT l.*, ov.mode AS ov_mode, ov.fixed_quantity AS ov_fixed,
         CASE WHEN ov.mode = 'fixed' THEN l.default_unit_code ELSE l.unit_code END AS grp_unit
  FROM core.v_sold_line_offering l
  LEFT JOIN core.deal_offering_override ov ON ov.deal_id = l.deal_id AND ov.offering_id = l.offering_id
),
dated AS (      -- bundle lines against offering lines on each distinct start date and the day after each end date
  SELECT p.deal_id, p.offering_id, p.grp_unit,
         bool_or(abs(p.tbq) > 1 AND abs(p.tlq) > 1 AND p.bq <> p.lq) AS differs   -- typed > 1 on both sides
  FROM (
    SELECT x.deal_id, x.offering_id, x.grp_unit, x.chk_date,
           COALESCE(sum(y.offering_quantity) FILTER (WHERE y.is_bundle), 0)     AS bq,
           COALESCE(sum(y.offering_quantity) FILTER (WHERE NOT y.is_bundle), 0) AS lq,
           COALESCE(sum(y.line_quantity) FILTER (WHERE y.is_bundle), 0)         AS tbq,
           COALESCE(sum(y.line_quantity) FILTER (WHERE NOT y.is_bundle), 0)     AS tlq
    FROM (SELECT q.deal_id, q.offering_id, q.grp_unit, q.start_date AS chk_date          -- only where the deal has both kinds
          FROM lo q WHERE q.offering_id IS NOT NULL AND EXISTS (SELECT 1 FROM lo z WHERE z.deal_id = q.deal_id
                  AND z.offering_id = q.offering_id AND z.grp_unit = q.grp_unit AND z.is_bundle <> q.is_bundle)
          UNION
          SELECT q.deal_id, q.offering_id, q.grp_unit, q.end_date + 1
          FROM lo q WHERE q.offering_id IS NOT NULL AND q.end_date IS NOT NULL AND EXISTS (SELECT 1 FROM lo z WHERE z.deal_id = q.deal_id
                  AND z.offering_id = q.offering_id AND z.grp_unit = q.grp_unit AND z.is_bundle <> q.is_bundle)) x
    JOIN lo y ON y.deal_id = x.deal_id AND y.offering_id = x.offering_id AND y.grp_unit = x.grp_unit
             AND y.start_date <= x.chk_date AND (y.end_date IS NULL OR y.end_date >= x.chk_date)
    GROUP BY x.deal_id, x.offering_id, x.grp_unit, x.chk_date
  ) p
  GROUP BY p.deal_id, p.offering_id, p.grp_unit
),
g AS (
  SELECT lo.deal_id, lo.source_identity_id, lo.offering_id, lo.grp_unit AS unit_code,
         lo.ov_mode, lo.ov_fixed,
         COALESCE(sum(lo.offering_quantity) FILTER (WHERE lo.is_bundle), 0)     AS bundle_quantity,
         COALESCE(sum(lo.offering_quantity) FILTER (WHERE NOT lo.is_bundle), 0) AS line_quantity,
         COALESCE(sum(lo.line_quantity) FILTER (WHERE lo.is_bundle), 0)         AS bundle_typed,
         COALESCE(sum(lo.line_quantity) FILTER (WHERE NOT lo.is_bundle), 0)     AS lines_typed,
         bool_or(lo.end_date < lo.start_date) AS ends_before_start,
         count(DISTINCT lo.sku_id) FILTER (WHERE lo.is_bundle) AS bundle_sku_count,
         min(lo.start_date) AS first_start_date,
         CASE WHEN bool_or(lo.end_date IS NULL) THEN NULL ELSE max(lo.end_date) END AS last_end_date,
         bool_or(lo.start_is_fallback) AS start_date_guessed
  FROM lo
  GROUP BY lo.deal_id, lo.source_identity_id, lo.offering_id, lo.grp_unit, lo.ov_mode, lo.ov_fixed
)
SELECT x.*, (x.review_bundle_lines_differ OR x.review_several_bundles OR x.review_unit_disagreement) AS needs_review
FROM (
SELECT g.deal_id, g.source_identity_id, g.offering_id, g.unit_code,
       g.bundle_quantity, g.line_quantity, COALESCE(g.ov_mode, 'match') AS mode,
       CASE WHEN g.offering_id IS NULL THEN g.bundle_quantity + g.line_quantity
            ELSE core.deal_quantity(g.ov_mode, g.bundle_quantity, g.line_quantity, g.ov_fixed,
                                    g.bundle_typed, g.lines_typed) END AS counted_quantity,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL AND COALESCE(dt.differs, false))
         AS review_bundle_lines_differ,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL AND g.bundle_sku_count > 1)
         AS review_several_bundles,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL
        AND count(*) OVER (PARTITION BY g.deal_id, g.offering_id) > 1)
         AS review_unit_disagreement,
       g.first_start_date, g.last_end_date, g.start_date_guessed,
       d.norm_stage, st.is_won, g.ends_before_start
FROM g
JOIN core.deal d ON d.deal_id = g.deal_id
JOIN core.norm_deal_stage st ON st.code = d.norm_stage
LEFT JOIN dated dt ON dt.deal_id = g.deal_id AND dt.offering_id = g.offering_id AND dt.grp_unit = g.unit_code
) x;

-- Sold quantity in force on a given day, per account, offering and unit. Only won deals count.
-- Within a deal the bundle/lines rule applies to the lines in force that day; across deals the
-- quantities add up (so a negative amendment deal nets off, and a mid-term add-on adds from its
-- own start date). offering_id NULL = quantity on unmapped SKUs, all lines added (bundle or not).
-- A 'fixed' override states the deal's quantity for the offering in its default unit.
CREATE OR REPLACE FUNCTION core.sold_quantity_as_of(p_day date)
RETURNS TABLE (customer_id bigint, source_identity_id bigint, offering_id integer, unit_code text,
               sold_quantity numeric)
LANGUAGE sql STABLE AS $$
  SELECT lc.customer_id, g.source_identity_id, g.offering_id, g.unit_code,
         sum(CASE WHEN g.offering_id IS NULL THEN g.bundle_quantity + g.line_quantity
                  ELSE core.deal_quantity(g.ov_mode, g.bundle_quantity, g.line_quantity, g.ov_fixed,
                                          g.bundle_typed, g.lines_typed) END)
  FROM (
    SELECT lo.deal_id, lo.source_identity_id, lo.offering_id,
           CASE WHEN ov.mode = 'fixed' THEN lo.default_unit_code ELSE lo.unit_code END AS unit_code,
           ov.mode AS ov_mode, ov.fixed_quantity AS ov_fixed,
           COALESCE(sum(lo.offering_quantity) FILTER (WHERE lo.is_bundle), 0)     AS bundle_quantity,
           COALESCE(sum(lo.offering_quantity) FILTER (WHERE NOT lo.is_bundle), 0) AS line_quantity,
           COALESCE(sum(lo.line_quantity) FILTER (WHERE lo.is_bundle), 0)         AS bundle_typed,
           COALESCE(sum(lo.line_quantity) FILTER (WHERE NOT lo.is_bundle), 0)     AS lines_typed
    FROM core.sold_line_offering_as_of(p_day) lo      -- only the lines in force on p_day
    JOIN core.deal d ON d.deal_id = lo.deal_id
    JOIN core.norm_deal_stage st ON st.code = d.norm_stage
    LEFT JOIN core.deal_offering_override ov ON ov.deal_id = lo.deal_id AND ov.offering_id = lo.offering_id
    WHERE st.is_won
    GROUP BY lo.deal_id, lo.source_identity_id, lo.offering_id, 4, ov.mode, ov.fixed_quantity
  ) g
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = g.source_identity_id
  GROUP BY lc.customer_id, g.source_identity_id, g.offering_id, g.unit_code
$$;

-- One row per contract: a won deal that is not attached to another deal, with a counted product line of its
-- own or on a deal attached to it (add-ons and amendments, to any depth up to 10). A deal is attached only to a
-- parent that is itself a live won deal; with no parent_deal_id, or a parent that is deleted or not won, it is
-- unattached and a won add-on or amendment then counts as a contract of its own (core.v_deal_unattached lists
-- them). A deal below an unattached one belongs to that unattached deal's contract, not to a higher one. A won deal with no counted product line is not a contract. The term comes only from product lines:
-- mapped to an offering, not ignored, positive quantity, on a won deal that is not deleted; fees and other
-- non-product lines do not extend it. term_end is 'infinity' when any counted line has no end date.
-- The renewal is the deal whose renews_deal_id is this contract (the latest by close date, then creation time;
-- a renewal with no close date counts from its creation day). Where none is linked, the family's latest renewal
-- deal closed or created after the term end stands in (renewal_is_fallback). contract_status:
--   in_term              term_end is today or later ('infinity' included)
--   needs_stage_mapping  past the end, and the renewal's stage is 'unknown'
--   out_of_compliance    past the end, and the renewal is still open
--   offboard_due         past the end, and the renewal was closed lost
--   renewed              past the end, and the renewal was won (the renewal is its own contract)
--   lapsed_no_renewal    past the end, with no renewal linked and none found for the family after the end
CREATE OR REPLACE VIEW core.v_contract AS
WITH RECURSIVE base AS (
  SELECT d.deal_id, d.source_identity_id, d.deal_type
  FROM core.deal d JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
  WHERE d.source_deleted_at IS NULL
    AND NOT EXISTS (SELECT 1 FROM core.deal p
                    JOIN core.norm_deal_stage ps ON ps.code = p.norm_stage AND ps.is_won
                    WHERE p.deal_id = d.parent_deal_id AND p.source_deleted_at IS NULL)
),
member(base_deal_id, deal_id, lvl) AS (
  SELECT deal_id, deal_id, 0 FROM base
  UNION ALL
  SELECT m.base_deal_id, d.deal_id, m.lvl + 1
  FROM member m
  JOIN core.deal d ON d.parent_deal_id = m.deal_id
  JOIN core.norm_deal_stage ds ON ds.code = d.norm_stage AND ds.is_won   -- only won deals are attached
  WHERE m.lvl < 10 AND d.source_deleted_at IS NULL
),
term AS MATERIALIZED (
  SELECT m.base_deal_id, min(lo.start_date) AS term_start,
         CASE WHEN bool_or(lo.end_date IS NULL) THEN 'infinity'::date ELSE max(lo.end_date) END AS term_end
  FROM member m
  JOIN core.deal d ON d.deal_id = m.deal_id
  JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
  JOIN core.v_sold_line_offering lo ON lo.deal_id = m.deal_id
  WHERE lo.is_mapped AND lo.line_quantity > 0
    AND (lo.end_date IS NULL OR lo.end_date >= lo.start_date)      -- a line that ends before it starts is never in force
  GROUP BY m.base_deal_id
),
c AS MATERIALIZED (
  SELECT b.deal_id, b.source_identity_id, b.deal_type, t.root_customer_id, tm.term_start, tm.term_end
  FROM base b
  JOIN term tm ON tm.base_deal_id = b.deal_id
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = b.source_identity_id
  LEFT JOIN core.v_customer_tree t ON t.customer_id = lc.customer_id
),
linked AS MATERIALIZED (
  SELECT DISTINCT ON (r.renews_deal_id) r.renews_deal_id AS base_deal_id, r.deal_id, r.norm_stage
  FROM core.deal r
  WHERE r.renews_deal_id IS NOT NULL AND r.source_deleted_at IS NULL
  ORDER BY r.renews_deal_id, COALESCE(r.close_date, (r.created_at AT TIME ZONE 'UTC')::date) DESC,
           r.created_at DESC, r.deal_id DESC
),
fam_renewal AS MATERIALIZED (
  SELECT r.deal_id, r.norm_stage, r.close_date, r.created_at, t.root_customer_id
  FROM core.deal r
  JOIN core.v_identity_last_customer lc ON lc.source_identity_id = r.source_identity_id
  JOIN core.v_customer_tree t ON t.customer_id = lc.customer_id
  WHERE r.deal_type = 'renewal' AND r.source_deleted_at IS NULL
),
fallback AS MATERIALIZED (
  SELECT DISTINCT ON (c.deal_id) c.deal_id AS base_deal_id, f.deal_id, f.norm_stage
  FROM c
  JOIN fam_renewal f ON f.root_customer_id = c.root_customer_id AND f.deal_id <> c.deal_id
                    AND (f.close_date > c.term_end OR (f.created_at AT TIME ZONE 'UTC')::date > c.term_end)
  WHERE c.term_end < core.utc_today()
    AND NOT EXISTS (SELECT 1 FROM linked ln WHERE ln.base_deal_id = c.deal_id)
  ORDER BY c.deal_id, COALESCE(f.close_date, (f.created_at AT TIME ZONE 'UTC')::date) DESC, f.created_at DESC, f.deal_id DESC
)
SELECT c.deal_id, c.source_identity_id, c.root_customer_id, c.deal_type, c.term_start, c.term_end,
       COALESCE(ln.deal_id, fb.deal_id) AS renewal_deal_id,
       COALESCE(ln.norm_stage, fb.norm_stage) AS renewal_stage,
       (ln.deal_id IS NULL AND fb.deal_id IS NOT NULL) AS renewal_is_fallback,
       (c.deal_type IN ('expansion', 'amendment')) AS is_unattached_addon,
       CASE WHEN c.term_end >= core.utc_today() THEN 'in_term'
            WHEN COALESCE(ln.norm_stage, fb.norm_stage) = 'unknown' THEN 'needs_stage_mapping'
            WHEN COALESCE(ln.deal_id, fb.deal_id) IS NULL THEN 'lapsed_no_renewal'
            WHEN rs.is_open THEN 'out_of_compliance'
            WHEN rs.code = 'lost' THEN 'offboard_due'
            WHEN rs.is_won THEN 'renewed'
            ELSE 'lapsed_no_renewal' END AS contract_status
FROM c
LEFT JOIN linked ln ON ln.base_deal_id = c.deal_id
LEFT JOIN fallback fb ON fb.base_deal_id = c.deal_id
LEFT JOIN core.norm_deal_stage rs ON rs.code = COALESCE(ln.norm_stage, fb.norm_stage);

-- Add-ons and amendments that are won but attached to no live won deal: parent_deal_id is empty, or the parent
-- is deleted in the source or not won. Each counts as a contract of its own until a steward attaches it.
CREATE OR REPLACE VIEW core.v_deal_unattached AS
SELECT d.deal_id, d.source_system_id, d.source_key, d.source_identity_id, d.deal_type, d.close_date, d.source_url
FROM core.deal d
JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
WHERE d.deal_type IN ('expansion', 'amendment') AND d.source_deleted_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM core.deal p
                  JOIN core.norm_deal_stage ps ON ps.code = p.norm_stage AND ps.is_won
                  WHERE p.deal_id = d.parent_deal_id AND p.source_deleted_at IS NULL);

-- Won deals to check by eye, one row per reason. A quantity reason leaves the list once a steward records
-- a decision for the deal and offering; no_mapping_in_force and no_start_date leave when the data is fixed.
--   bundle_and_lines_differ         the bundle and the offering lines disagree on some start date
--   several_bundles_cover_offering  more than one bundle SKU of the deal maps the offering
--   unit_disagreement               the offering's lines are in units that cannot be converted
--   no_mapping_in_force             quantity on a SKU with no mapping in force on the line's date
--   no_start_date                   a line has neither a start date nor a deal close date, so its
--                                   creation day was used as the start
--   ends_before_start               a line's end date is before its start date (its own, else the deal's close
--                                   date, else its creation day); it is never in force and is left out of the
--                                   contract term
CREATE OR REPLACE VIEW core.v_deal_review AS
SELECT o.deal_id, o.source_identity_id, o.offering_id, o.unit_code, o.bundle_quantity, o.line_quantity,
       o.counted_quantity, r.reason
FROM core.v_deal_offering o
CROSS JOIN LATERAL (VALUES
  ('bundle_and_lines_differ'::text,        o.review_bundle_lines_differ),
  ('several_bundles_cover_offering',       o.review_several_bundles),
  ('unit_disagreement',                    o.review_unit_disagreement),
  ('no_mapping_in_force',                  o.offering_id IS NULL AND o.is_won),
  ('no_start_date',                        o.start_date_guessed AND o.is_won),
  ('ends_before_start',                    o.ends_before_start AND o.is_won)
) AS r(reason, hit)
WHERE r.hit;

-- Identities whose allocation needs a look: the shares in force today do not add up to 1, or an allocated
-- customer is not the identity's linked customer or one of its descendants. Identities with no allocation in
-- force today are not listed.
CREATE OR REPLACE VIEW core.v_allocation_issue AS
WITH today AS (
  SELECT a.source_identity_id, sum(a.share) AS share_total
  FROM core.identity_allocation a
  WHERE a.valid_from <= core.utc_today() AND (a.valid_to IS NULL OR a.valid_to > core.utc_today())
  GROUP BY a.source_identity_id
)
SELECT t.source_identity_id, 'shares_not_one'::text AS issue, t.share_total, NULL::bigint AS customer_id
FROM today t
WHERE abs(1 - t.share_total) > 0.00001   -- a total within 0.00001 of 1, the bound included, counts as 1 (three thirds: 0.999999)
UNION ALL
SELECT a.source_identity_id, 'customer_outside_linked_family', NULL::numeric, a.customer_id
FROM core.identity_allocation a
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = a.source_identity_id
LEFT JOIN core.v_customer_tree t ON t.customer_id = cr.resolved_customer_id
WHERE a.valid_from <= core.utc_today() AND (a.valid_to IS NULL OR a.valid_to > core.utc_today())
  AND (lc.customer_id IS NULL OR t.customer_id IS NULL OR NOT (lc.customer_id = ANY (t.path)));

-- The daily rows split across customers by core.identity_allocation. Each row is divided by the shares in force
-- on its activity date, one row per allocated customer; whatever share is not allocated (all of it, where the
-- identity has no allocation in force) stays with the identity's resolved customer (customer_id is NULL when
-- the row has none), as in the *_customer views, which stay as they are. Counts are numeric because a share is a
-- fraction; the totals over all customers equal the unallocated totals.
CREATE OR REPLACE VIEW summary.v_ticket_daily_allocated AS
SELECT d.ticket_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_class, d.norm_severity,
       cr.resolved_customer_id AS customer_id, a.share,
       d.opened_count * a.share AS opened_count,
       d.top_level_opened_count * a.share AS top_level_opened_count,
       d.resolved_count * a.share AS resolved_count,
       d.closed_count * a.share AS closed_count,
       d.open_backlog_count * a.share AS open_backlog_count,
       d.reopened_count * a.share AS reopened_count,
       d.sla_met_count * a.share AS sla_met_count,
       d.sla_missed_count * a.share AS sla_missed_count,
       d.sum_ack_seconds * a.share AS sum_ack_seconds,
       d.sum_first_response_seconds * a.share AS sum_first_response_seconds,
       d.sum_resolve_seconds * a.share AS sum_resolve_seconds,
       d.sum_time_worked_seconds * a.share AS sum_time_worked_seconds,
       d.audit_mode_opened_count * a.share AS audit_mode_opened_count
FROM summary.ticket_daily d
JOIN core.identity_allocation a ON a.source_identity_id = d.source_identity_id
                               AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
UNION ALL
SELECT d.ticket_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_class, d.norm_severity,
       lc.customer_id, 1 - r.total AS share,
       d.opened_count * (1 - r.total) AS opened_count,
       d.top_level_opened_count * (1 - r.total) AS top_level_opened_count,
       d.resolved_count * (1 - r.total) AS resolved_count,
       d.closed_count * (1 - r.total) AS closed_count,
       d.open_backlog_count * (1 - r.total) AS open_backlog_count,
       d.reopened_count * (1 - r.total) AS reopened_count,
       d.sla_met_count * (1 - r.total) AS sla_met_count,
       d.sla_missed_count * (1 - r.total) AS sla_missed_count,
       d.sum_ack_seconds * (1 - r.total) AS sum_ack_seconds,
       d.sum_first_response_seconds * (1 - r.total) AS sum_first_response_seconds,
       d.sum_resolve_seconds * (1 - r.total) AS sum_resolve_seconds,
       d.sum_time_worked_seconds * (1 - r.total) AS sum_time_worked_seconds,
       d.audit_mode_opened_count * (1 - r.total) AS audit_mode_opened_count
FROM summary.ticket_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id
CROSS JOIN LATERAL (SELECT COALESCE(sum(a.share), 0) AS total FROM core.identity_allocation a
                    WHERE a.source_identity_id = d.source_identity_id
                      AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)) r
WHERE 1 - r.total > 0.00001;

CREATE OR REPLACE VIEW summary.v_alert_daily_allocated AS
SELECT d.alert_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_severity,
       cr.resolved_customer_id AS customer_id, a.share,
       d.received_count * a.share AS received_count,
       d.routed_to_customer_count * a.share AS routed_to_customer_count,
       d.excluded_by_rule_count * a.share AS excluded_by_rule_count,
       d.closed_by_automation_count * a.share AS closed_by_automation_count,
       d.handed_to_person_count * a.share AS handed_to_person_count,
       d.pending_count * a.share AS pending_count,
       d.sum_to_disposition_ms * a.share AS sum_to_disposition_ms
FROM summary.alert_daily d
JOIN core.identity_allocation a ON a.source_identity_id = d.source_identity_id
                               AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
UNION ALL
SELECT d.alert_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_severity,
       lc.customer_id, 1 - r.total AS share,
       d.received_count * (1 - r.total) AS received_count,
       d.routed_to_customer_count * (1 - r.total) AS routed_to_customer_count,
       d.excluded_by_rule_count * (1 - r.total) AS excluded_by_rule_count,
       d.closed_by_automation_count * (1 - r.total) AS closed_by_automation_count,
       d.handed_to_person_count * (1 - r.total) AS handed_to_person_count,
       d.pending_count * (1 - r.total) AS pending_count,
       d.sum_to_disposition_ms * (1 - r.total) AS sum_to_disposition_ms
FROM summary.alert_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id
CROSS JOIN LATERAL (SELECT COALESCE(sum(a.share), 0) AS total FROM core.identity_allocation a
                    WHERE a.source_identity_id = d.source_identity_id
                      AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)) r
WHERE 1 - r.total > 0.00001;

-- Read-only monitor: the work still waiting for the rollup job, one row per scope and target (an identity, a
-- customer, the records that name no identity, or everything), with the earliest day to rebuild from (NULL when any of the rows asks for the whole
-- history) and how many queue rows it stands for. It does not claim anything: the job calls
-- summary.claim_rebuild() below, which marks and returns the rows in one statement.
CREATE OR REPLACE VIEW summary.v_rebuild_pending AS
SELECT x.scope,
       CASE WHEN x.source_identity_id IS NOT NULL THEN 'identity'
            WHEN x.customer_id IS NOT NULL THEN 'customer'
            WHEN x.scope IN ('ticket_noid_day', 'alert_noid_day') THEN 'no_identity' ELSE 'all' END AS target,
       x.source_identity_id, x.customer_id,
       CASE WHEN bool_or(x.from_day IS NULL) THEN NULL ELSE min(x.from_day) END AS from_day,
       count(*) AS queued_rows,
       min(x.requested_at) AS oldest_requested_at
FROM (SELECT q.scope, q.source_identity_id,
             CASE WHEN q.source_identity_id IS NULL THEN q.customer_id END AS customer_id,
             q.from_day, q.requested_at
      FROM summary.rebuild_queue q
      WHERE q.processed_at IS NULL) x
GROUP BY x.scope, x.source_identity_id, x.customer_id;

-- The job's claim. ONE statement marks every unprocessed row processed and returns what it marked, coalesced
-- to one row per scope and target (customer_id is set only for the 'customer' scope; an identity is one target
-- whatever customer its link named, and the ticket_day and alert_day scopes carry the identity to rebuild) with the earliest from_day (NULL when any row asks for the whole history)
-- and the number of rows behind it. Only rows already committed are seen, so a writer's row that commits later
-- is claimed by the next call, and a writer never has to look at the queue. The job rebuilds from what this
-- returns, in the same transaction.
-- Supersession: a ticket_all_day (alert_all_day) row rebuilds every identity from its from_day, so it covers every
-- ticket_day and ticket_noid_day (alert_day, alert_noid_day) row of the same entity whose from_day is on or after its
-- own; the job may drop those rows from what it rebuilds. A row for an earlier from_day is not covered.
CREATE OR REPLACE FUNCTION summary.claim_rebuild()
RETURNS TABLE (scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
LANGUAGE sql
SET search_path = pg_catalog, pg_temp
AS $$
  WITH claimed AS (
    UPDATE summary.rebuild_queue q
    SET processed_at = pg_catalog.now()
    WHERE q.processed_at IS NULL
    RETURNING q.scope, q.source_identity_id, q.customer_id, q.from_day
  )
  SELECT c.scope,
         c.source_identity_id,
         CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END,
         CASE WHEN pg_catalog.bool_or(c.from_day IS NULL) THEN NULL ELSE pg_catalog.min(c.from_day) END,
         pg_catalog.count(*)
  FROM claimed c
  GROUP BY c.scope, c.source_identity_id, CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END
$$;

-- Days in the last 400 that a summary has not completed. A missing day is not a zero day.
-- A summary that has never been built has no day_state row at all: it is listed once, with day NULL and
-- never_built true.
CREATE OR REPLACE VIEW summary.v_missing_day AS
SELECT s.summary_table, g.day::date AS day, false AS never_built
FROM (VALUES ('ticket_daily'), ('alert_daily'), ('alert_step_daily'),
             ('customer_offering_daily'), ('customer_risk_daily')) AS s(summary_table)
CROSS JOIN generate_series(core.utc_today() - 400, core.utc_today() - 1, interval '1 day') AS g(day)
WHERE NOT EXISTS (SELECT 1 FROM summary.day_state ds
                  WHERE ds.summary_table = s.summary_table AND ds.day = g.day::date AND ds.status = 'complete')
  AND g.day::date >= (SELECT min(day) FROM summary.day_state ds2 WHERE ds2.summary_table = s.summary_table)
UNION ALL
SELECT s.summary_table, NULL::date, true
FROM (VALUES ('ticket_daily'), ('alert_daily'), ('alert_step_daily'),
             ('customer_offering_daily'), ('customer_risk_daily')) AS s(summary_table)
WHERE NOT EXISTS (SELECT 1 FROM summary.day_state ds3 WHERE ds3.summary_table = s.summary_table);

-- How many years of partitions exist, counting only the CONTIGUOUS years from the current UTC year forward,
-- so a hole shows up as a short count; a partitioned table with no partitions shows 0. below_minimum is true when fewer than 2 are left: alert on it.
-- Only tables partitioned by RANGE (one partition per year). landing.shadow_record is partitioned by LIST (job_id) and its
-- partitions are dropped by the purge: it is not a table that needs a next year, so it is not listed.
CREATE OR REPLACE VIEW core.v_partition_horizon AS
WITH part AS (
  SELECT pn.nspname || '.' || p.relname AS partitioned_table, right(c.relname, 4)::int AS yr
  FROM pg_inherits i
  JOIN pg_class p ON p.oid = i.inhparent
  JOIN pg_partitioned_table ppt ON ppt.partrelid = p.oid
  JOIN pg_namespace pn ON pn.oid = p.relnamespace
  JOIN pg_class c ON c.oid = i.inhrelid
  WHERE pn.nspname IN ('core', 'landing') AND p.relkind = 'p' AND ppt.partstrat = 'r' AND c.relname ~ '_[0-9]{4}$'
),
cur AS (SELECT extract(year FROM core.utc_today())::int AS yr),
grp AS (
  SELECT pn.nspname || '.' || p.relname AS partitioned_table,
         count(part.yr) AS partition_count, max(part.yr) AS last_year
  FROM pg_partitioned_table pt
  JOIN pg_class p ON p.oid = pt.partrelid
  JOIN pg_namespace pn ON pn.oid = p.relnamespace
  LEFT JOIN part ON part.partitioned_table = pn.nspname || '.' || p.relname
  WHERE pn.nspname IN ('core', 'landing') AND pt.partstrat = 'r'
  GROUP BY pn.nspname, p.relname
)
SELECT g.partitioned_table, g.partition_count, g.last_year,
       COALESCE((SELECT min(y) FROM generate_series(cur.yr, COALESCE(g.last_year, cur.yr) + 1) AS y
                 WHERE NOT EXISTS (SELECT 1 FROM part q WHERE q.partitioned_table = g.partitioned_table AND q.yr = y)),
                cur.yr) - cur.yr AS contiguous_years_ahead,
       (COALESCE((SELECT min(y) FROM generate_series(cur.yr, COALESCE(g.last_year, cur.yr) + 1) AS y
                  WHERE NOT EXISTS (SELECT 1 FROM part q WHERE q.partitioned_table = g.partitioned_table AND q.yr = y)),
                 cur.yr) - cur.yr) < 2 AS below_minimum
FROM grp g CROSS JOIN cur;

-- ---- Feed health --------------------------------------------------------------------------------
-- One row per feed with its last run, last success, 24-hour volumes and a single health status.
-- First match wins: retired, paused, stuck, never_loaded, late, failing, degraded, healthy.
-- Only tens of feeds, so each column is a LATERAL probe of the load_batch indexes.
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
                       AND b.load_kind <> 'backfill'      -- a backfill neither resets nor adds to the failure count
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


-- ---- UTC guard on the three new tables (every other table has it) ----
CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON core.cutover_identity_window
  FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();
CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON core.cutover_refresh_request
  FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();
CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON core.cutover_refresh_xact
  FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

-- No-truncate trigger on the partitions that exist now (the parent's trigger does not fire when a partition
-- is truncated directly).
DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.inhparent = 'landing.source_record'::regclass
  LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER no_truncate BEFORE TRUNCATE ON %I.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', r.nspname, r.relname);
  END LOOP;
END $$;

-- The alert rebuild triggers on the alert partitions that exist now (the parent's statement triggers do not fire for a
-- write addressed to a partition).
DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.inhparent = 'core.alert'::regclass
  LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_ins AFTER INSERT ON %I.%I '
                   'REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                   r.nspname, r.relname);
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_upd AFTER UPDATE ON %I.%I '
                   'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()', r.nspname, r.relname);
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_del AFTER DELETE ON %I.%I '
                   'REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                   r.nspname, r.relname);
  END LOOP;
END $$;

-- ---- objects of the old shape, no longer used by anything above ----
DROP FUNCTION IF EXISTS core.cutover_window(text);
DROP VIEW IF EXISTS core.v_cutover_identity;
DROP FUNCTION IF EXISTS core.ticket_chain_head(bigint);
DROP FUNCTION IF EXISTS core.ticket_effective_parent(bigint);

COMMENT ON COLUMN landing.load_batch.status IS
  'running | succeeded | failed | stopped (ended by pause or cancel before the end of its data; neither success nor failure)';

-- ---- data: cut-over windows, and a rebuild of the rollups that exist ----
-- Windows for the cut-over rows already there. First run (rows, no windows yet): fill the table directly, under the
-- same advisory lock that core.refresh_cutover_windows() takes (CEM2), from the expected-windows view. Refresh
-- would queue one 'cut-over windows changed' rebuild row per identity, inside this transaction's lock window; the
-- *_all_day rows queued below already cover every identity from the same first complete day. A re-run (windows
-- exist) and a database whose windows were filled earlier go through the refresh, which changes only what drifted.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM core.source_cutover) THEN
    IF NOT EXISTS (SELECT 1 FROM core.cutover_identity_window) THEN
      PERFORM pg_advisory_xact_lock(1128615218, 0);
      INSERT INTO core.cutover_identity_window
        (entity, source_identity_id, legacy_source_system_id, successor_source_system_id, cutover_at)
      SELECT entity, source_identity_id, legacy_source_system_id, successor_source_system_id, cutover_at
      FROM core.v_cutover_window_expected;
    ELSE
      PERFORM core.refresh_cutover_windows();
    END IF;
  END IF;
END $$;

-- Which rows count changed with revision 10, and the old triggers never queued ordinary changes: queue one
-- full rebuild for each rollup that has a complete day, from its first complete day. Nothing when no day
-- is complete. A re-run adds nothing while the first row is still waiting.
DO $$
BEGIN
  INSERT INTO summary.rebuild_queue (scope, from_day, reason)
  SELECT m.scope, d.first_day, 'migration 0008'
  FROM (VALUES ('ticket_daily', 'ticket_all_day'),
               ('alert_daily', 'alert_all_day'),
               ('customer_offering_daily', 'all_sold')) AS m(summary_table, scope)
  JOIN (SELECT summary_table, min(day) AS first_day
        FROM summary.day_state WHERE status = 'complete' GROUP BY summary_table) d USING (summary_table)
  WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                    WHERE q.scope = m.scope AND q.reason = 'migration 0008' AND q.processed_at IS NULL);
END $$;
