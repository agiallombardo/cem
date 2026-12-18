-- Round 6 (the cut-over window refresh runs once at commit, per identity): run against a fresh database loaded with
-- the schema, session in UTC. dblink is created here, in the TEST database only (never in the schema file).
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round6_cutover.sql
-- Items N3 (the first-cut-over-row race, both orders), P8 (no wait on another open transaction, one refresh per
-- transaction), P7 (the day rebuild is queued per changed identity, only for the entity that changed, nothing when no
-- day is complete), P9 reverted (every identity of a covered customer keeps its window, so a record that carries another system's identity follows the phased cut-over), S8 (the lock and the request table), and
-- that the cut-over views answer as they did with the old window definition. Every "ok_*" column must be true.
-- The script runs in autocommit mode on purpose: what matters is what happens at commit, and what one transaction
-- does or does not see of another's. Dates are relative to core.utc_today().
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

-- Runs a statement; returns the SQLSTATE and message of its error, or NULL when it succeeded.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ': ' || SQLERRM; END $$;
-- Request rows waiting (-1 when the table does not exist, so an assertion on 0 fails instead of erroring).
CREATE FUNCTION pg_temp.reqs() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  IF to_regclass('core.cutover_refresh_request') IS NULL THEN RETURN -1; END IF;
  EXECUTE 'SELECT count(*) FROM core.cutover_refresh_request' INTO n; RETURN n;
END $$;
-- How often the commit-time refresh (core.cutover_refresh_run) has run in this session (track_functions; stats flushed on demand).
CREATE FUNCTION pg_temp.refresh_calls() RETURNS bigint LANGUAGE sql AS $$
  SELECT COALESCE((SELECT calls FROM pg_stat_user_functions WHERE funcid = 'core.cutover_refresh_run(bigint[], boolean)'::regprocedure), 0)
$$;
-- Day rebuild work waiting, for reading.
CREATE VIEW pg_temp.pend AS
  SELECT scope, source_identity_id AS i, from_day AS d, reason FROM summary.rebuild_queue
  WHERE processed_at IS NULL AND scope IN ('ticket_day', 'alert_day', 'ticket_all_day', 'alert_all_day', 'ticket_noid_day', 'alert_noid_day');
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;
-- A new identity on a system, linked (confirmed) to a customer; returns its id.
CREATE FUNCTION pg_temp.ident(p_system text, p_key text, p_customer bigint) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v bigint;
BEGIN
  INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT source_system_id, p_key, p_key, 'active' FROM core.source_system WHERE code = p_system RETURNING source_identity_id INTO v;
  INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (v, p_customer, 'manual', 1, 'confirmed', 'r6', '2020-01-01');
  RETURN v;
END $$;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),
 ('alert_a','AA','alerting'),('alert_b','AB','alerting'),('health_a','HA','health'),('health_b','HB','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code = 'tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
SELECT source_system_id AS alb FROM core.source_system WHERE code = 'alert_b' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code = 'health_a' \gset
SELECT source_system_id AS hlb FROM core.source_system WHERE code = 'health_b' \gset
SELECT core.utc_today() AS today \gset
-- families: F1 = p1 (top) with child c1; F2 = p2 alone; p3 loose
INSERT INTO core.customer (display_name) VALUES ('R6C F1 top') RETURNING customer_id AS p1 \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('R6C F1 child', :p1) RETURNING customer_id AS c1 \gset
INSERT INTO core.customer (display_name) VALUES ('R6C F2 top') RETURNING customer_id AS p2 \gset
INSERT INTO core.customer (display_name) VALUES ('R6C loose') RETURNING customer_id AS p3 \gset
-- identities sit on whichever system holds their records; a covered customer's identities get windows on every pair of the
-- entity whatever their own system is (there is no filter to the pair's own systems)
SELECT pg_temp.ident('tix_a',    'p1-ta', :p1) AS p1ta \gset
SELECT pg_temp.ident('tix_b',    'p1-tb', :p1) AS p1tb \gset
SELECT pg_temp.ident('tix_c',    'p1-tc', :p1) AS p1tc \gset
SELECT pg_temp.ident('tix_a',    'c1-ta', :c1) AS c1ta \gset
SELECT pg_temp.ident('tix_b',    'c1-tb', :c1) AS c1tb \gset
SELECT pg_temp.ident('alert_a',  'p1-al', :p1) AS p1al \gset
SELECT pg_temp.ident('alert_b',  'p1-alb', :p1) AS p1alb \gset
SELECT pg_temp.ident('health_a', 'p1-hl', :p1) AS p1hl \gset
SELECT pg_temp.ident('health_b', 'p1-hlb', :p1) AS p1hlb \gset
SELECT pg_temp.ident('salesforce', 'p1-sf', :p1) AS p1sf \gset
SELECT pg_temp.ident('tix_a',    'p2-ta', :p2) AS p2ta \gset
SELECT pg_temp.ident('tix_b',    'p2-tb', :p2) AS p2tb \gset
SELECT pg_temp.ident('alert_a',  'p2-al', :p2) AS p2al \gset
SELECT pg_temp.ident('alert_b',  'p2-alb', :p2) AS p2alb \gset
SELECT pg_temp.ident('tix_a',    'p3-ta', :p3) AS p3ta \gset
SELECT pg_temp.ident('tix_b',    'p3-tb', :p3) AS p3tb \gset
SELECT pg_temp.ident('alert_a',  'p3-al', :p3) AS p3al \gset
SELECT pg_temp.ident('health_a', 'p3-hl', :p3) AS p3hl \gset
SELECT pg_temp.clear();
SELECT count(*) = 0 AS ok_no_windows_without_cutover_rows, pg_temp.reqs() = 0 AS ok_no_request_row_left_behind FROM core.cutover_identity_window;

\echo ######## the guard and the table: v_missing_utc_guard stays empty; a writer cannot choose the request key; the lock settings
\echo 'EXPECT the new table has the UTC guard, a request row is always the writer''s own transaction, the direct refresh waits at most 5 s for its lock and the commit path never times out'
SELECT count(*) = 0 AS ok_no_table_lacks_the_utc_guard FROM core.v_missing_utc_guard;
BEGIN;
INSERT INTO core.cutover_refresh_request VALUES ('999999999'::xid8);
SELECT (SELECT count(*) = 1 AND min(queued_xid) = pg_current_xact_id() FROM core.cutover_refresh_request) AS ok_request_key_is_the_writers_own_transaction;
ROLLBACK;
SELECT (SELECT proconfig @> ARRAY['lock_timeout=5s', 'search_path=pg_catalog, pg_temp'] FROM pg_proc WHERE oid = 'core.refresh_cutover_windows()'::regprocedure) AS ok_direct_refresh_keeps_its_lock_timeout,
       (SELECT NOT EXISTS (SELECT 1 FROM unnest(proconfig) c WHERE c LIKE 'lock_timeout=%') AND proconfig @> ARRAY['search_path=pg_catalog, pg_temp'] FROM pg_proc WHERE oid = 'core.cutover_refresh_at_commit()'::regprocedure) AS ok_commit_function_has_no_lock_timeout,
       (SELECT NOT EXISTS (SELECT 1 FROM unnest(proconfig) c WHERE c LIKE 'lock_timeout=%') AND proconfig @> ARRAY['search_path=pg_catalog, pg_temp'] FROM pg_proc WHERE oid = 'core.cutover_refresh_run(bigint[], boolean)'::regprocedure) AS ok_run_function_has_no_lock_timeout;
-- the direct refresh holds the CEM2-class advisory lock (1128615218) on the global key 0, exclusive
BEGIN;
SELECT core.refresh_cutover_windows() AS _ \gset
SELECT count(*) = 1 AS ok_refresh_takes_the_two_key_lock FROM pg_locks
WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218 AND objid = 0 AND objsubid = 2 AND mode = 'ExclusiveLock';
ROLLBACK;

\echo ######## N3 the first cut-over row races a link confirm: drift must be empty after both commit, in both orders
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'race-1', 'race 1', 'active') RETURNING source_identity_id AS race1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'race-2', 'race 2', 'active') RETURNING source_identity_id AS race2 \gset
SELECT dblink_connect('c1', :'conn');
SELECT dblink_connect('c2', :'conn');
\echo 'EXPECT order 1: session 1 confirms the first cut-over row, session 2 confirms a link and commits first, session 1 commits last: the new link gets its window'
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, DATE '%s' - 30, 'r6')$q$, :ta, :tb, :p1, :'today'));
SELECT dblink_exec('c2', 'BEGIN');
SELECT dblink_exec('c2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r6', now())$q$, :race1, :p1));
SELECT dblink_exec('c2', 'COMMIT');
SELECT dblink_exec('c1', 'COMMIT');
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_order1_drift_empty,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :race1 AND entity = 'ticket') = 1 AS ok_order1_the_new_link_has_its_window,
       pg_temp.reqs() = 0 AS ok_order1_no_request_row_left;
\echo 'EXPECT removing the last cut-over row removes every window (the stored-window test of the commit-time check)'
DELETE FROM core.source_cutover;
SELECT count(*) = 0 AS ok_last_row_deleted_windows_gone, (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_delete
FROM core.cutover_identity_window;
\echo 'EXPECT order 2: session 2 confirms a link first and stays open, session 1 confirms the first cut-over row and commits, session 2 commits last'
SELECT dblink_exec('c2', 'BEGIN');
SELECT dblink_exec('c2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r6', now())$q$, :race2, :p1));
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, DATE '%s' - 30, 'r6')$q$, :ta, :tb, :p1, :'today'));
SELECT dblink_exec('c1', 'COMMIT');
SELECT dblink_exec('c2', 'COMMIT');
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_order2_drift_empty,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :race2 AND entity = 'ticket') = 1 AS ok_order2_the_new_link_has_its_window,
       pg_temp.reqs() = 0 AS ok_order2_no_request_row_left
FROM core.cutover_identity_window LIMIT 1;

\echo ######## P8 a link confirm does not wait for another open transaction that confirmed a different link
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'wait-1', 'w1', 'active') RETURNING source_identity_id AS w1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'wait-2', 'w2', 'active') RETURNING source_identity_id AS w2 \gset
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r6', now())$q$, :w1, :p2));
SET lock_timeout = '3s';
SELECT clock_timestamp() AS t0 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:w2, :p1, 'manual', 1, 'confirmed', 'r6', now());
SELECT clock_timestamp() AS t1 \gset
RESET lock_timeout;
SELECT (:'t1'::timestamptz - :'t0'::timestamptz) AS waited, (:'t1'::timestamptz - :'t0'::timestamptz) < interval '1 second' AS ok_the_confirm_did_not_wait_for_the_open_transaction;
SELECT dblink_exec('c1', 'COMMIT');
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_both_commit,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :w2 AND entity = 'ticket') = 1 AS ok_the_confirmed_link_has_its_window;
SELECT dblink_disconnect('c1');
SELECT dblink_disconnect('c2');

\echo ######## P8 one refresh per transaction (core.refresh_cutover_windows() calls counted through track_functions)
SET track_functions = 'all';
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.refresh_calls() AS c0 \gset
BEGIN;
SELECT pg_temp.ident('tix_b', 'one-1', :p1) AS _ \gset
SELECT pg_temp.ident('tix_b', 'one-2', :p1) AS _ \gset
UPDATE core.customer SET source_parent_customer_id = :p2 WHERE customer_id = :p3;
UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = :p3;
UPDATE core.identity_link SET valid_to = now() + interval '1 second' WHERE source_identity_id = :w2 AND valid_to IS NULL;
COMMIT;
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.refresh_calls() - :c0 AS calls, pg_temp.refresh_calls() - :c0 = 1 AS ok_five_statements_one_refresh, (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
-- merge_customer: a dozen statements on identity_link and customer, one refresh
SELECT pg_temp.ident('tix_a', 'mg-a', (SELECT customer_id FROM core.customer WHERE display_name = 'R6C F2 top')) AS mga \gset
INSERT INTO core.customer (display_name) VALUES ('R6C merge dup') RETURNING customer_id AS md \gset
SELECT pg_temp.ident('tix_a', 'mg-d', :md) AS mgd \gset
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.refresh_calls() AS c1 \gset
SELECT core.merge_customer(:md, :p1, 'r6') AS _ \gset
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.refresh_calls() - :c1 AS calls, pg_temp.refresh_calls() - :c1 = 1 AS ok_merge_customer_one_refresh,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :mgd AND entity = 'ticket') = :'today'::date - 30 AS ok_the_merged_identity_follows_the_survivor_family,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
-- the nightly job calls the function directly: it still works, and repairs a tampered row
UPDATE core.cutover_identity_window SET cutover_at = '2031-01-01' WHERE source_identity_id = :p1ta;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 1 AS ok_drift_sees_the_tampered_row, core.refresh_cutover_windows() = 1 AS ok_direct_call_repairs_it;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_again;
RESET track_functions;

\echo ######## a rolled-back transaction leaves no request row and no window change; reads inside a transaction see the windows as of the last commit
SELECT count(*) AS w0, md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) AS h0 FROM core.cutover_identity_window t \gset
BEGIN;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', :p2, :'today'::date - 20, 'r6');
SELECT pg_temp.ident('tix_a', 'rb-1', :p2) AS _ \gset
SELECT pg_temp.reqs() = 1 AS ok_one_request_row_inside_the_transaction,
       (SELECT count(*) FROM core.cutover_identity_window) = :w0 AS ok_the_windows_inside_are_as_of_the_last_commit;
ROLLBACK;
SELECT pg_temp.reqs() = 0 AS ok_rollback_leaves_no_request_row,
       (SELECT count(*) = :w0 AND md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) = :'h0' FROM core.cutover_identity_window t) AS ok_rollback_leaves_the_windows_unchanged,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;

\echo ######## every identity of a covered customer has a window row for the pair, whatever system it is on
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :p1sf AND entity = 'ticket') = 1 AS ok_the_crm_identity_has_its_row,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :p1al AND entity = 'ticket') = 1 AS ok_an_alert_identity_has_a_ticket_row,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :p1tc AND entity = 'ticket') = 1 AS ok_a_third_ticket_system_identity_has_its_row,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :p1ta AND entity = 'ticket') = 1 AS ok_a_pair_member_has_its_row,
       (SELECT count(*) FROM core.cutover_identity_window w JOIN core.source_identity si USING (source_identity_id)
        WHERE si.source_system_id NOT IN (w.legacy_source_system_id, w.successor_source_system_id)) > 0 AS ok_rows_exist_for_identities_outside_their_pair,
       (SELECT count(*) FROM core.cutover_identity_window) > 0 AS ok_the_table_is_not_empty;

\echo ######## fixture for the view comparison and the queue items: records on the systems that hold them, three pairs and an everyone row
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:tb, :tc, 'ticket', :p1, :'today'::date - 20, 'r6'),
  (:ta, :tb, 'ticket', NULL, :'today'::date - 45, 'r6'),
  (:al, :alb, 'alert', :p2, :'today'::date - 30, 'r6'),
  (:hl, :hlb, 'health_finding', :p1, :'today'::date - 30, 'r6'),
  (:hl, :hlb, 'health_finding', NULL, :'today'::date - 40, 'r6');
-- tickets: legacy and successor records before and after the date, a migrated pair, an audit-mode ticket, a deleted one
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, is_audit_mode, source_deleted_at)
SELECT s, k || '_' || x.tag, i, :'today'::date - d, a, del
FROM (VALUES (:ta, :p1ta, 'p1ta'), (:tb, :p1tb, 'p1tb'), (:tc, :p1tc, 'p1tc'), (:ta, :c1ta, 'c1ta'), (:tb, :c1tb, 'c1tb'), (:ta, :p2ta, 'p2ta'), (:tb, :p2tb, 'p2tb'),
             (:ta, :p3ta, 'p3ta'), (:tb, :p3tb, 'p3tb')) AS x(s, i, tag),
     (VALUES ('B', 70, false, NULL::timestamptz), ('M', 25, false, NULL), ('A', 5, false, NULL), ('AUD', 3, true, NULL), ('DEL', 4, false, now())) AS y(k, d, a, del);
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id)
SELECT :tb, 'MIG_' || t.source_key, :p1tb, t.opened_at + interval '1 hour', t.ticket_id FROM core.ticket t WHERE t.source_key = 'M_p1ta';
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id)
SELECT :'today'::date - d + time '10:00', s, 'AL_' || k || '_' || tag, i
FROM (VALUES (:al, :p2al, 'p2al'), (:alb, :p2alb, 'p2alb'), (:al, :p3al, 'p3al'), (:al, :p1al, 'p1al'), (:alb, :p1alb, 'p1alb')) AS x(s, i, tag),
     (VALUES ('B', 70), ('M', 25), ('A', 5)) AS y(k, d);
INSERT INTO core.health_finding (source_system_id, source_key, source_identity_id, finding_type, detected_at)
SELECT s, 'H_' || k || '_' || tag, i, 't', :'today'::date - d
FROM (VALUES (:hl, :p1hl, 'p1hl'), (:hlb, :p1hlb, 'p1hlb'), (:hl, :p3hl, 'p3hl')) AS x(s, i, tag),
     (VALUES ('B', 70), ('M', 35), ('A', 5)) AS y(k, d);
-- records that carry a Salesforce identity (another system's) of a cut-over customer: a ServiceNow-style loader mapping
SELECT pg_temp.ident('salesforce', 'p2-sf', :p2) AS p2sf \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES
  (:ta, 'X_TA_B', :p1sf, :'today'::date - 70), (:ta, 'X_TA_M', :p1sf, :'today'::date - 38), (:ta, 'X_TA_A', :p1sf, :'today'::date - 5),
  (:tb, 'X_TB_B', :p1sf, :'today'::date - 70), (:tb, 'X_TB_M', :p1sf, :'today'::date - 38), (:tb, 'X_TB_A', :p1sf, :'today'::date - 25);
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id) VALUES
  (:'today'::date - 70 + time '10:00', :al,  'X_AL_B',  :p2sf), (:'today'::date - 5 + time '10:00', :al,  'X_AL_A',  :p2sf),
  (:'today'::date - 70 + time '10:00', :alb, 'X_ALB_B', :p2sf), (:'today'::date - 5 + time '10:00', :alb, 'X_ALB_A', :p2sf);
SELECT pg_temp.clear();
\echo 'EXPECT a ticket or alert with a Salesforce identity follows the customer''s cut-over: legacy counts before the date (the family row, 30 days back, not the everyone row, 45 back) and not after, successor is a shadow before and counts after'
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key) FROM core.v_ticket_effective WHERE source_key LIKE 'X\_T%') = 'X_TA_B,X_TA_M,X_TB_A' AS ok_ticket_with_a_crm_identity_follows_the_window,
       (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_alert_effective WHERE source_key LIKE 'X\_AL%') = 'X_ALB_A,X_AL_B' AS ok_alert_with_a_crm_identity_follows_the_window,
       (SELECT string_agg(source_key, ',' ORDER BY source_key) FROM core.v_after_cutover_record WHERE source_key LIKE 'X\_%') = 'X_AL_A,X_TA_A' AS ok_the_after_cutover_records_are_listed;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty,
       (SELECT count(*) FROM core.v_ticket_effective) < (SELECT count(*) FROM core.ticket) AS ok_the_fixture_excludes_some_tickets,
       (SELECT count(*) FROM core.v_after_cutover_record) > 0 AS ok_the_fixture_has_after_cutover_records,
       (SELECT count(*) FROM core.v_alert_effective) < (SELECT count(*) FROM core.alert) AS ok_the_fixture_excludes_some_alerts,
       (SELECT count(*) FROM core.v_health_finding_effective) < (SELECT count(*) FROM core.health_finding) AS ok_the_fixture_excludes_some_findings;

\echo ######## the cut-over views give the same answers as with the old window definition (every identity of a covered customer, every pair)
-- the definition of core.v_cutover_window_expected before this change, kept here as a temp view
CREATE VIEW pg_temp.v_old_expected AS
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
down(source_cutover_id, customer_id, lvl) AS (
  SELECT source_cutover_id, customer_id, 0 FROM root
  UNION ALL
  SELECT d.source_cutover_id, c.customer_id, d.lvl + 1
  FROM down d
  JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                       OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
  WHERE d.lvl < 40
),
cover AS (      -- identity, pair and the date of the customer row that covers it (lowest id wins)
  SELECT DISTINCT ON (sc.entity, c.source_identity_id, sc.legacy_source_system_id, sc.successor_source_system_id)
         sc.entity, c.source_identity_id, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su,
         sc.cutover_at
  FROM down d
  JOIN core.source_cutover sc ON sc.source_cutover_id = d.source_cutover_id
  JOIN LATERAL (SELECT x.source_identity_id FROM core.identity_link x
                WHERE x.customer_id = d.customer_id AND x.link_status = 'confirmed') c ON true
  JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y        -- the identity's last confirmed link
                WHERE y.source_identity_id = c.source_identity_id AND y.link_status = 'confirmed'
                ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
  WHERE last_link.customer_id = d.customer_id
  ORDER BY sc.entity, c.source_identity_id, sc.legacy_source_system_id, sc.successor_source_system_id,
           sc.source_cutover_id
),
covered AS (SELECT DISTINCT entity, source_identity_id FROM cover)
SELECT cv.entity, cv.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
       COALESCE(c.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz) AS cutover_at
FROM covered cv
JOIN core.v_cutover_pair p ON p.entity = cv.entity
LEFT JOIN cover c ON c.entity = cv.entity AND c.source_identity_id = cv.source_identity_id
                 AND c.lg = p.legacy_source_system_id AND c.su = p.successor_source_system_id;
CREATE FUNCTION pg_temp.snap() RETURNS text LANGUAGE sql AS $$
  SELECT concat_ws(' ',
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_ticket_live t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_ticket_effective t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_ticket_audit_mode t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_alert_effective t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_health_finding_effective t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_after_cutover_record t),
    (SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY t::text), '')) FROM core.v_cutover_window t))
$$;
SELECT pg_temp.snap() AS s_new \gset
SELECT count(*) AS n_new FROM core.cutover_identity_window \gset
BEGIN;
DELETE FROM core.cutover_identity_window;
INSERT INTO core.cutover_identity_window SELECT * FROM pg_temp.v_old_expected;
SELECT (SELECT count(*) FROM core.cutover_identity_window) AS n_old,
       (SELECT count(*) FROM core.cutover_identity_window) = :n_new AS ok_the_old_definition_stores_the_same_rows,
       split_part(pg_temp.snap(), ' ', 1) = split_part(:'s_new', ' ', 1) AS ok_v_ticket_live_identical,
       split_part(pg_temp.snap(), ' ', 2) = split_part(:'s_new', ' ', 2) AS ok_v_ticket_effective_identical,
       split_part(pg_temp.snap(), ' ', 3) = split_part(:'s_new', ' ', 3) AS ok_v_ticket_audit_mode_identical,
       split_part(pg_temp.snap(), ' ', 4) = split_part(:'s_new', ' ', 4) AS ok_v_alert_effective_identical,
       split_part(pg_temp.snap(), ' ', 5) = split_part(:'s_new', ' ', 5) AS ok_v_health_finding_effective_identical,
       split_part(pg_temp.snap(), ' ', 6) = split_part(:'s_new', ' ', 6) AS ok_v_after_cutover_record_identical;
ROLLBACK;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_the_comparison;

\echo ######## P7 the day rebuild is queued per changed identity, for the entity that changed only, from the earliest completed day
INSERT INTO summary.day_state (summary_table, day, status, completed_at)
SELECT t, d::date, 'complete', now() FROM unnest(ARRAY['ticket_daily', 'alert_daily']) t, generate_series(:'today'::date - 90, :'today'::date - 2, interval '1 day') d
ON CONFLICT DO NOTHING;
SELECT pg_temp.clear();
\echo 'EXPECT moving the date of one family''s ticket row queues ticket_day for exactly the identities whose window changed, and nothing for alerts'
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '3 days' WHERE entity = 'ticket' AND customer_id = :p1 AND legacy_source_system_id = :ta;
SELECT count(*) = (SELECT count(*) FROM core.cutover_identity_window WHERE entity = 'ticket' AND legacy_source_system_id = :ta AND cutover_at = :'today'::date - 27)
       AND count(*) >= 4 AS ok_one_row_per_changed_identity,
       count(*) FILTER (WHERE scope <> 'ticket_day') = 0 AS ok_nothing_but_ticket_day,
       count(DISTINCT i) = count(*) AS ok_each_identity_once,
       min(d) = :'today'::date - 90 AND max(d) = :'today'::date - 90 AS ok_from_the_earliest_completed_day,
       count(*) FILTER (WHERE i IN (:p2ta, :p2tb, :p3ta, :p3tb, :p2al, :p2alb)) = 0 AS ok_no_identity_of_another_family
FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT moving the date of the alert row queues alert_day for every identity of that family (any system) and nothing for tickets'
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '3 days' WHERE entity = 'alert' AND customer_id = :p2;
SELECT count(*) = (SELECT count(*) FROM core.cutover_identity_window WHERE entity = 'alert' AND cutover_at = :'today'::date - 27) AND count(*) >= 3 AS ok_one_row_per_changed_alert_identity,
       count(*) FILTER (WHERE scope = 'alert_day' AND i IN (:p2al, :p2alb, :p2sf)) = 3 AS ok_the_alert_and_crm_identities_of_the_family,
       count(*) FILTER (WHERE scope <> 'alert_day') = 0 AS ok_nothing_for_tickets
FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT a confirmed link of a new ticket identity queues that identity alone; a new identity of any system queues itself for the entity that changed (a CRM identity too); the health window it also gets queues nothing'
SELECT pg_temp.ident('tix_b', 'q-new', :p1) AS qn \gset
SELECT count(*) = 1 AS ok_one_row, min(scope) = 'ticket_day' AND min(i) = :qn AS ok_the_new_identity, min(d) = :'today'::date - 90 AS ok_from_the_earliest_completed_day FROM pg_temp.pend;
SELECT pg_temp.clear();
SELECT pg_temp.ident('salesforce', 'q-sf', :p1) AS qsf \gset
SELECT pg_temp.ident('alert_a', 'q-al', :p1) AS qal \gset
SELECT pg_temp.ident('health_a', 'q-hl', :p1) AS qhl \gset
SELECT count(*) = 3 AND count(*) FILTER (WHERE scope = 'ticket_day' AND i IN (:qsf, :qal, :qhl)) = 3 AS ok_each_new_identity_of_a_ticket_cut_over_customer_queues_itself,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :qhl AND entity = 'health_finding') = 1 AS ok_a_health_identity_gets_its_window_but_no_rollup_work FROM pg_temp.pend;
\echo 'EXPECT nothing is queued while no day is complete (the window still changes)'
DELETE FROM summary.day_state;
SELECT pg_temp.clear();
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '1 day' WHERE entity = 'ticket' AND customer_id = :p1 AND legacy_source_system_id = :ta;
SELECT count(*) = 0 AS ok_nothing_queued_without_a_complete_day,
       (SELECT count(*) FROM core.cutover_identity_window WHERE entity = 'ticket' AND cutover_at = :'today'::date - 26 AND legacy_source_system_id = :ta) >= 4 AS ok_the_windows_changed_all_the_same,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty
FROM pg_temp.pend;
\echo 'EXPECT a day that is only building does not count'
INSERT INTO summary.day_state (summary_table, day, status) VALUES ('ticket_daily', :'today'::date - 1, 'building');
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '1 day' WHERE entity = 'ticket' AND customer_id = :p1 AND legacy_source_system_id = :ta;
SELECT count(*) = 0 AS ok_a_building_day_queues_nothing FROM pg_temp.pend;
DELETE FROM summary.day_state;

\echo ######## S8 the table is writable by loaders, which the schema comments say; the drift view is the monitor
-- A superuser can write anything, so the write is made as a plain role that holds only what a loader of core would get
-- (usage on the schema, select and insert on its tables; it owns nothing): if a trigger, a rule or a missing grant stopped
-- a direct write the INSERT below would fail and so would the drift check after it.
-- (a role is cluster-wide: the name carries the database name, so two runs of the suite in parallel, each in its own
-- database, do not meet)
SELECT 'r6c_' || substr(md5(current_database()), 1, 12) AS ldr \gset
DROP ROLE IF EXISTS :"ldr";
CREATE ROLE :"ldr" NOLOGIN;
GRANT USAGE ON SCHEMA core TO :"ldr";
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA core TO :"ldr";
SET ROLE :"ldr";
SELECT NOT r.rolsuper AS ok_the_writing_role_is_not_a_superuser FROM pg_roles r WHERE r.rolname = current_user;
INSERT INTO core.cutover_identity_window VALUES ('ticket', :p3ta, :ta, :tb, '-infinity');
RESET ROLE;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 1 AS ok_the_drift_view_shows_a_forged_row;
SELECT core.refresh_cutover_windows() = 1 AS ok_the_refresh_removes_it;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_at_the_end, pg_temp.reqs() = 0 AS ok_no_request_row_left_at_the_end;
DROP OWNED BY :"ldr";
DROP ROLE :"ldr";
\echo END_OF_SCRIPT
