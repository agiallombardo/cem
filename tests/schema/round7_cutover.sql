-- Round 7, slice A (the cut-over refresh is scoped to the families a transaction touched): run against a fresh database
-- loaded with the schema, session in UTC. dblink is created here, in the TEST database only (never in the schema file).
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round7_cutover.sql
-- Items F1 (what a transaction touched is recorded; the refresh at commit recomputes only those families, skips when
-- nothing there is covered; the lock classes; no lock_timeout on the commit path; a randomized check that the scoped
-- refresh gives what a full recompute gives; concurrent committers), F3 (a per-customer cut-over row that changes the
-- set of system pairs queues the whole entity), F5 (core.cutover_refresh_request rows are never updated), F7 (a chain
-- that has a ticket on a changed identity is queued whole). Every "ok_*" column must be true. The script runs in
-- autocommit mode on purpose: what matters is what happens at commit and what one transaction does or does not see of
-- another's. Dates are relative to core.utc_today().
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

-- Runs a statement; returns the SQLSTATE and message of its error, or NULL when it succeeded.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ': ' || SQLERRM; END $$;
-- Request rows waiting, as a sorted array (the full marker, customer NULL, last).
CREATE FUNCTION pg_temp.rq() RETURNS bigint[] LANGUAGE sql AS $$
  SELECT COALESCE(array_agg(customer_id ORDER BY customer_id NULLS LAST), ARRAY[]::bigint[]) FROM core.cutover_refresh_request $$;
-- How often a function has run in this session (track_functions; stats flushed on demand).
CREATE FUNCTION pg_temp.calls(p_fn regprocedure) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_stat_force_next_flush();
  RETURN COALESCE((SELECT calls FROM pg_stat_user_functions WHERE funcid = p_fn), 0);
END $$;
CREATE VIEW pg_temp.pend AS
  SELECT scope, source_identity_id AS i, from_day AS d, reason FROM summary.rebuild_queue
  WHERE processed_at IS NULL AND scope IN ('ticket_day', 'alert_day', 'ticket_all_day', 'alert_all_day', 'ticket_noid_day', 'alert_noid_day');
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;
-- A new identity on a system, linked (confirmed) to a customer (NULL = no link); returns its id.
CREATE FUNCTION pg_temp.ident(p_system text, p_key text, p_customer bigint) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v bigint;
BEGIN
  INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT source_system_id, p_key, p_key, 'active' FROM core.source_system WHERE code = p_system RETURNING source_identity_id INTO v;
  IF p_customer IS NOT NULL THEN
    INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
    VALUES (v, p_customer, 'manual', 1, 'confirmed', 'r7', '2020-01-01');
  END IF;
  RETURN v;
END $$;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),
 ('alert_a','AA','alerting'),('alert_b','AB','alerting');
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code = 'tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
SELECT source_system_id AS alb FROM core.source_system WHERE code = 'alert_b' \gset
SELECT core.utc_today() AS today \gset
-- families: F1 = p1 (top) with child c1; F2 = p2 alone; F3 = p3 alone; loose p4 (never covered)
INSERT INTO core.customer (display_name) VALUES ('R7C F1 top') RETURNING customer_id AS p1 \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('R7C F1 child', :p1) RETURNING customer_id AS c1 \gset
INSERT INTO core.customer (display_name) VALUES ('R7C F2 top') RETURNING customer_id AS p2 \gset
INSERT INTO core.customer (display_name) VALUES ('R7C F3 top') RETURNING customer_id AS p3 \gset
INSERT INTO core.customer (display_name) VALUES ('R7C loose') RETURNING customer_id AS p4 \gset
SELECT pg_temp.ident('tix_a', 'p1-ta', :p1) AS p1ta \gset
SELECT pg_temp.ident('tix_b', 'p1-tb', :p1) AS p1tb \gset
SELECT pg_temp.ident('tix_a', 'c1-ta', :c1) AS c1ta \gset
SELECT pg_temp.ident('tix_a', 'p2-ta', :p2) AS p2ta \gset
SELECT pg_temp.ident('tix_b', 'p2-tb', :p2) AS p2tb \gset
SELECT pg_temp.ident('tix_a', 'p3-ta', :p3) AS p3ta \gset
SELECT pg_temp.ident('tix_a', 'p4-ta', :p4) AS p4ta \gset
SELECT pg_temp.clear();

\echo ######## F5 core.cutover_refresh_request: no row is ever updated, so a writer cannot retarget queued_xid
\echo 'EXPECT a plain UPDATE and an ON CONFLICT DO UPDATE are both refused with restrict_violation (23001), and an insert for a future xid is still forced to the writer''s own'
SELECT pg_temp.err(format($q$INSERT INTO core.cutover_refresh_request (customer_id) VALUES (%s); UPDATE core.cutover_refresh_request SET queued_xid = ('99999999999'::text)::xid8$q$, :p1))
       = '23001: rows of core.cutover_refresh_request are never updated' AS ok_plain_update_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.cutover_refresh_request (customer_id) VALUES (%s); INSERT INTO core.cutover_refresh_request (customer_id) VALUES (%s) ON CONFLICT (queued_xid, customer_id) DO UPDATE SET queued_xid = ('99999999999'::text)::xid8$q$, :p1, :p1))
       = '23001: rows of core.cutover_refresh_request are never updated' AS ok_on_conflict_do_update_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.cutover_refresh_request (customer_id) VALUES (%s); UPDATE core.cutover_refresh_request SET customer_id = NULL$q$, :p1))
       = '23001: rows of core.cutover_refresh_request are never updated' AS ok_changing_the_customer_refused_too;
BEGIN;
INSERT INTO core.cutover_refresh_request VALUES (('99999999999'::text)::xid8, :p1);
SELECT (SELECT count(*) = 1 AND min(queued_xid) = pg_current_xact_id() FROM core.cutover_refresh_request) AS ok_a_future_xid_is_forced_to_the_writers_own;
ROLLBACK;
BEGIN;
INSERT INTO core.cutover_refresh_request (customer_id) VALUES (:p1);
INSERT INTO core.cutover_refresh_request (customer_id) VALUES (:p1) ON CONFLICT DO NOTHING;
INSERT INTO core.cutover_refresh_request (customer_id) VALUES (NULL), (NULL) ON CONFLICT DO NOTHING;
SELECT pg_temp.rq() = ARRAY[:p1, NULL]::bigint[] AS ok_one_row_per_customer_and_one_full_marker_per_transaction;
ROLLBACK;

\echo ######## F1 what a transaction touched is recorded: customers for customer-scoped changes, one full marker for an everyone-row change
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p1, :'today'::date - 30, 'r7');       -- first row of the pair (full): windows built, then reset below
SELECT pg_temp.clear();
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_nothing_left_after_commit,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id IN (:p1ta, :p1tb, :c1ta)) = 3 AS ok_the_family_has_windows;
BEGIN;   -- a confirmed link records its customer only
SELECT pg_temp.ident('tix_a', 'rq-1', :p2) AS _ \gset
SELECT pg_temp.rq() = ARRAY[:p2]::bigint[] AS ok_a_confirmed_link_records_its_customer;
ROLLBACK;
BEGIN;   -- a proposed link records nothing
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'rq-prop', 'x', 'active') RETURNING source_identity_id AS prop \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) VALUES (:prop, :p2, 'name_suggested', 0.5, 'proposed');
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_a_proposed_link_records_nothing;
ROLLBACK;
BEGIN;   -- ending a link records its customer
UPDATE core.identity_link SET valid_to = now() WHERE source_identity_id = :p2ta AND valid_to IS NULL;
SELECT pg_temp.rq() = ARRAY[:p2]::bigint[] AS ok_ending_a_link_records_its_customer;
ROLLBACK;
BEGIN;   -- a second per-customer row for an existing pair: that customer only, no full marker
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p2, :'today'::date - 20, 'r7');
SELECT pg_temp.rq() = ARRAY[:p2]::bigint[] AS ok_a_second_row_of_an_existing_pair_records_its_customer_only;
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '1 day' WHERE customer_id = :p2;
UPDATE core.source_cutover SET note = 'x' WHERE customer_id = :p1;
SELECT pg_temp.rq() = ARRAY[:p2]::bigint[] AS ok_a_date_move_or_a_note_adds_no_full_marker;
ROLLBACK;
BEGIN;   -- a per-customer row for a NEW pair: the customer and the full marker
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:tb, :tc, 'ticket', :p2, :'today'::date - 20, 'r7');
SELECT pg_temp.rq() = ARRAY[:p2, NULL]::bigint[] AS ok_the_first_row_of_a_pair_adds_the_full_marker;
ROLLBACK;
BEGIN;   -- two rows of a new pair in one statement: still one full marker
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:tb, :tc, 'ticket', :p2, :'today'::date - 20, 'r7'), (:tb, :tc, 'ticket', :p3, :'today'::date - 20, 'r7');
SELECT pg_temp.rq() = ARRAY[:p2, :p3, NULL]::bigint[] AS ok_two_rows_of_a_new_pair_in_one_statement;
ROLLBACK;
BEGIN;   -- a row for everyone: the full marker alone
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, :'today'::date - 45, 'r7');
SELECT pg_temp.rq() = ARRAY[NULL]::bigint[] AS ok_a_row_for_everyone_is_the_full_marker_alone;
ROLLBACK;
BEGIN;   -- deleting the only row of a pair: the customer and the full marker; deleting one of two: the customer only
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p2, :'today'::date - 20, 'r7');
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;     -- run the refresh now, so the request table is empty again
SET CONSTRAINTS core.cutover_refresh_at_commit DEFERRED;
DELETE FROM core.source_cutover WHERE customer_id = :p2;
SELECT pg_temp.rq() = ARRAY[:p2]::bigint[] AS ok_deleting_one_of_two_rows_of_a_pair_records_the_customer;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SET CONSTRAINTS core.cutover_refresh_at_commit DEFERRED;
DELETE FROM core.source_cutover WHERE customer_id = :p1;
SELECT pg_temp.rq() = ARRAY[:p1, NULL]::bigint[] AS ok_deleting_the_last_row_of_a_pair_adds_the_full_marker;
ROLLBACK;
BEGIN;   -- moving a row to another pair: the full marker; to another customer of the same pair: both customers
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p2, :'today'::date - 20, 'r7');
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SET CONSTRAINTS core.cutover_refresh_at_commit DEFERRED;
UPDATE core.source_cutover SET customer_id = :p3 WHERE customer_id = :p2;
SELECT pg_temp.rq() = ARRAY[:p2, :p3]::bigint[] AS ok_moving_a_row_to_another_customer_records_both;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SET CONSTRAINTS core.cutover_refresh_at_commit DEFERRED;
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :p3;
SELECT pg_temp.rq() = ARRAY[:p3, NULL]::bigint[] AS ok_moving_a_row_to_another_pair_adds_the_full_marker;
ROLLBACK;
BEGIN;   -- a re-parent records the customer, its old and new parent; a merge target too
UPDATE core.customer SET source_parent_customer_id = :p2 WHERE customer_id = :c1;
SELECT pg_temp.rq() = ARRAY[:p1, :c1, :p2]::bigint[] AS ok_a_reparent_records_the_customer_and_both_parents;
ROLLBACK;
BEGIN;
UPDATE core.customer SET display_name = display_name || ' x' WHERE customer_id = :p3;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_a_rename_records_nothing;
ROLLBACK;

\echo ######## F1 the refresh at commit works on the touched families only, and skips when nothing there is covered
-- (function call counts come from track_functions; the stats are flushed at the end of a transaction, so each reading is
-- preceded by a flush and a trivial statement)
CREATE FUNCTION pg_temp.apply_calls() RETURNS bigint LANGUAGE sql AS $$
  SELECT COALESCE((SELECT calls FROM pg_stat_user_functions WHERE funcid = 'core.cutover_refresh_apply(bigint[])'::regprocedure), 0) $$;
CREATE FUNCTION pg_temp.run_calls() RETURNS bigint LANGUAGE sql AS $$
  SELECT COALESCE((SELECT calls FROM pg_stat_user_functions WHERE funcid = 'core.cutover_refresh_run(bigint[], boolean)'::regprocedure), 0) $$;
SET track_functions = 'all';
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a0, pg_temp.run_calls() AS r0 \gset
\echo 'EXPECT a link to an uncovered customer runs the check once and recomputes nothing'
SELECT pg_temp.ident('tix_a', 'sk-1', :p4) AS sk1 \gset
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a1, pg_temp.run_calls() AS r1 \gset
SELECT :a1 = :a0 AS ok_uncovered_link_recomputes_nothing,
       :r1 = :r0 + 1 AS ok_one_check_at_commit,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :sk1) = 0 AS ok_no_window_for_it;
\echo 'EXPECT a link to a covered customer recomputes once, and only its own family changes'
SELECT COALESCE(md5(string_agg(w::text, '|' ORDER BY w::text)), '') AS other_before FROM core.cutover_identity_window w WHERE source_identity_id NOT IN (SELECT source_identity_id FROM core.identity_link WHERE customer_id IN (:p1, :c1)) \gset
SELECT count(*) AS other_n FROM core.cutover_identity_window w WHERE source_identity_id NOT IN (SELECT source_identity_id FROM core.identity_link WHERE customer_id IN (:p1, :c1)) \gset
SELECT pg_temp.ident('tix_b', 'cv-1', :c1) AS cv1 \gset
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a2 \gset
SELECT :a2 = :a1 + 1 AS ok_covered_link_recomputes_once,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :cv1 AND entity = 'ticket') = :'today'::date - 30 AS ok_the_new_identity_has_the_family_date,
       (SELECT COALESCE(md5(string_agg(w::text, '|' ORDER BY w::text)), '') FROM core.cutover_identity_window w WHERE source_identity_id NOT IN (SELECT source_identity_id FROM core.identity_link WHERE customer_id IN (:p1, :c1))) = :'other_before' AS ok_other_families_are_untouched,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
\echo 'EXPECT a customer outside every cut-over family that becomes a child of a covered one is covered, and one that leaves loses its windows'
UPDATE core.customer SET source_parent_customer_id = :p1 WHERE customer_id = :p4;
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a3 \gset
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id IN (:p4ta, :sk1)) = 2 AS ok_a_new_child_family_member_is_covered,
       :a3 = :a2 + 1 AS ok_one_recompute,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = :p4;
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id IN (:p4ta, :sk1)) = 0 AS ok_a_moved_out_member_loses_its_windows,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_again;
\echo 'EXPECT a row for everyone recomputes everything (the full marker)'
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a4 \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, :'today'::date - 45, 'r7');
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.apply_calls() AS a5 \gset
SELECT :a5 = :a4 + 1 AS ok_one_full_recompute,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :p1ta AND entity = 'ticket') = 1 AS ok_windows_still_there,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
DELETE FROM core.source_cutover WHERE customer_id IS NULL;
RESET track_functions;
-- a transaction that needs more than 100 lock keys (family roots plus touched customers) recomputes everything, with one lock
INSERT INTO core.customer (display_name) SELECT 'R7 bulk ' || g FROM generate_series(1, 130) g;
BEGIN;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT :ta, 'bulk-' || c.customer_id, 'b', 'active' FROM core.customer c WHERE c.display_name LIKE 'R7 bulk %';
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, substr(si.source_key, 6)::bigint, 'manual', 1, 'confirmed', 'r7', '2020-01-01' FROM core.source_identity si WHERE si.source_key LIKE 'bulk-%';
SELECT cardinality(core.cutover_family_roots((SELECT array_agg(customer_id) FROM core.cutover_refresh_request))) = 130 AS ok_the_bulk_transaction_touched_130_families;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 1 AND bool_and(mode = 'ExclusiveLock' AND objid = 0) AS ok_a_bulk_transaction_takes_the_one_global_lock_exclusive
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
DELETE FROM core.identity_link WHERE source_identity_id IN (SELECT source_identity_id FROM core.source_identity WHERE source_key LIKE 'bulk-%') AND false;

\echo ######## F1 locks: class 1128615218 (CEM2): the global key 0 shared, then the family root and each touched customer exclusive, for a scoped refresh, key 0 exclusive for a full one
BEGIN;
SELECT pg_temp.ident('tix_a', 'lk-1', :c1) AS _ \gset
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ShareLock') = 1 AS ok_global_key_held_shared,
       count(*) FILTER (WHERE objid = hashint8(:p1) AND mode = 'ExclusiveLock') = 1 AS ok_the_family_root_key_held_exclusive,
       count(*) FILTER (WHERE objid = hashint8(:c1) AND mode = 'ExclusiveLock') = 1 AS ok_the_touched_customers_own_key_held_exclusive,
       count(*) = 3 AS ok_nothing_else,
       count(*) FILTER (WHERE objsubid <> 2) = 0 AS ok_all_two_key_form
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
BEGIN;
SELECT pg_temp.ident('tix_a', 'lk-2', :p4) AS _ \gset
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 2 AS ok_an_uncovered_customer_takes_the_same_locks_before_looking
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
SELECT NOT EXISTS (SELECT 1 FROM pg_proc p WHERE p.pronamespace = 'core'::regnamespace AND (p.proname LIKE 'cutover\_%' OR p.proname = 'refresh_cutover_windows') AND p.prosrc LIKE '%1128746289%') AS ok_the_old_label_is_gone_from_the_refresh_functions;

\echo ######## F1 no wait on another open transaction of another family; the same family waits (and never times out on its own)
SELECT dblink_connect('c1', :'conn');
SELECT dblink_connect('c2', :'conn');
SELECT pg_temp.ident('tix_a', 'wt-1', NULL) AS wt1 \gset
SELECT pg_temp.ident('tix_a', 'wt-4', NULL) AS wt4 \gset
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now())$q$,
                                :wt1, :p2));
SELECT dblink_exec('c1', 'SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE');     -- holds the locks of family F2 until it ends
SELECT pg_temp.ident('tix_a', 'wt-2', NULL) AS wt2 \gset
SELECT pg_temp.ident('tix_a', 'wt-3', NULL) AS wt3 \gset
SET lock_timeout = '1s';
SELECT clock_timestamp() AS t0 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:wt2, :p3, 'manual', 1, 'confirmed', 'r7', now());
SELECT clock_timestamp() AS t1 \gset
SELECT (:'t1'::timestamptz - :'t0'::timestamptz) < interval '500 milliseconds' AS ok_another_family_does_not_wait;
SELECT pg_temp.err(format($q$SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now())$q$, :wt3, :p2)) LIKE '55P03:%' AS ok_the_same_family_waits_for_the_open_one;
RESET lock_timeout;
SELECT dblink_exec('c1', 'COMMIT');
-- with no lock_timeout of its own, the commit path waits as long as it takes: the waiter below finishes once c1 commits
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now())$q$,
                                :wt4, :p2));
SELECT dblink_exec('c1', 'SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE');
SELECT dblink_send_query('c2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now())$q$,
                                      :wt3, :p2));
SELECT pg_sleep(6);          -- longer than the 5 s the commit path used to give up after
SELECT dblink_is_busy('c2') = 1 AS ok_the_waiter_is_still_waiting_after_six_seconds;
SELECT dblink_exec('c1', 'COMMIT');
SELECT count(*) AS n_res FROM dblink_get_result('c2', false) AS t(r text) \gset
SELECT count(*) AS n_res FROM dblink_get_result('c2', false) AS t(r text) \gset
SELECT (SELECT count(*) FROM core.identity_link WHERE source_identity_id = :wt3) = 1 AS ok_the_waiter_committed_when_the_lock_came_free,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_row_left;
SELECT dblink_disconnect('c1');
SELECT dblink_disconnect('c2');

\echo ######## F1 concurrent committers: 12 on 12 different families all succeed; 12 on one family all succeed (serialized)
-- Waits for every result of an asynchronous query on a dblink connection (a multi-statement string gives one result per statement).
CREATE FUNCTION pg_temp.drain(p_conn text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  LOOP
    SELECT count(*) INTO n FROM dblink_get_result(p_conn, false) AS t(r text);
    EXIT WHEN n = 0;
  END LOOP;
END $$;
INSERT INTO core.customer (display_name) SELECT 'R7 conc ' || g FROM generate_series(1, 12) g;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT :ta, :tb, 'ticket', customer_id, :'today'::date - 30, 'r7' FROM core.customer WHERE display_name LIKE 'R7 conc %';
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) SELECT :ta, 'cc-' || g, 'cc', 'active' FROM generate_series(1, 28) g;
SELECT array_agg(customer_id ORDER BY customer_id) AS conc FROM core.customer WHERE display_name LIKE 'R7 conc %' \gset
SELECT array_agg(source_identity_id ORDER BY source_identity_id) AS ccids FROM core.source_identity WHERE source_key LIKE 'cc-%' \gset
SELECT count(*) AS n_conn FROM (SELECT dblink_connect('k' || g, :'conn') FROM generate_series(1, 12) g) x \gset
-- different families: each session links one identity to its own family
SELECT count(*) AS n_sent FROM (SELECT dblink_send_query('k' || g, format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now()); COMMIT$q$,
                                          (:'ccids'::bigint[])[g], (:'conc'::bigint[])[g])) FROM generate_series(1, 12) g) x \gset
SELECT count(*) AS n_done FROM (SELECT pg_temp.drain('k' || g) FROM generate_series(1, 12) g) x \gset
SELECT (SELECT count(*) FROM core.identity_link WHERE source_identity_id = ANY ((:'ccids'::bigint[])[1:12])) = 12 AS ok_all_twelve_committed_on_different_families,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_the_twelve,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = ANY ((:'ccids'::bigint[])[1:12])) = 12 AS ok_each_new_identity_has_its_window;
-- one family: every session links one identity to the same customer
SELECT count(*) AS n_sent FROM (SELECT dblink_send_query('k' || g, format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now()); COMMIT$q$,
                                          (:'ccids'::bigint[])[12 + g], (:'conc'::bigint[])[1])) FROM generate_series(1, 12) g) x \gset
SELECT count(*) AS n_done FROM (SELECT pg_temp.drain('k' || g) FROM generate_series(1, 12) g) x \gset
SELECT (SELECT count(*) FROM core.identity_link WHERE source_identity_id = ANY ((:'ccids'::bigint[])[13:24])) = 12 AS ok_all_twelve_committed_on_one_family,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_the_twelve_on_one_family,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = ANY ((:'ccids'::bigint[])[13:24])) = 12 AS ok_each_new_identity_has_its_window_too,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_row_left_after_the_concurrent_commits;
-- two sessions touching two families in opposite orders cannot deadlock (locks are taken in ascending root order)
SELECT count(*) AS n_sent FROM (
  SELECT dblink_send_query('k1', format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now()), (%s, %s, 'manual', 1, 'confirmed', 'r7', now()); COMMIT$q$,
                                        (:'ccids'::bigint[])[25], (:'conc'::bigint[])[1], (:'ccids'::bigint[])[26], (:'conc'::bigint[])[2]))
  UNION ALL
  SELECT dblink_send_query('k2', format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r7', now()), (%s, %s, 'manual', 1, 'confirmed', 'r7', now()); COMMIT$q$,
                                        (:'ccids'::bigint[])[27], (:'conc'::bigint[])[2], (:'ccids'::bigint[])[28], (:'conc'::bigint[])[1]))) x \gset
SELECT count(*) AS n_done FROM (SELECT pg_temp.drain('k1') UNION ALL SELECT pg_temp.drain('k2')) x \gset
SELECT (SELECT count(*) FROM core.identity_link WHERE source_identity_id = ANY ((:'ccids'::bigint[])[25:28])) = 4 AS ok_both_opposite_order_transactions_committed,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_opposite_orders;
SELECT count(*) AS n_disc FROM (SELECT dblink_disconnect('k' || g) FROM generate_series(1, 12) g) x \gset
DELETE FROM core.source_cutover WHERE customer_id = ANY (:'conc'::bigint[]);

\echo ######## F3 a per-customer cut-over row that changes the set of system pairs changes v_cutover_default for everyone else: the whole entity is queued
-- tickets on the successor system tb for an identity no customer covers and for no identity at all
DELETE FROM core.source_cutover;
SELECT pg_temp.ident('tix_b', 'f3-unlinked', NULL) AS f3u \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES
  (:tb, 'F3-UNLINKED', :f3u, :'today'::date - 10), (:tb, 'F3-NOID', NULL, :'today'::date - 10), (:ta, 'F3-LEGACY', :f3u, :'today'::date - 10);
INSERT INTO summary.day_state (summary_table, day, status, completed_at)
SELECT t, d::date, 'complete', now() FROM unnest(ARRAY['ticket_daily', 'alert_daily']) t, generate_series(:'today'::date - 90, :'today'::date - 2, interval '1 day') d ON CONFLICT DO NOTHING;
SELECT pg_temp.clear();
SELECT count(*) = 2 AS ok_before_both_successor_tickets_count FROM core.v_ticket_effective WHERE source_key IN ('F3-UNLINKED', 'F3-NOID');
\echo 'EXPECT the first row of a pair queues ticket_all_day from the first completed day, and the two tickets stop counting'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p1, :'today'::date - 30, 'r7');
SELECT count(*) = 0 AS ok_after_neither_successor_ticket_counts FROM core.v_ticket_effective WHERE source_key IN ('F3-UNLINKED', 'F3-NOID');
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day' AND d = :'today'::date - 90) = 1 AS ok_ticket_all_day_from_the_first_complete_day,
       count(*) FILTER (WHERE scope = 'alert_all_day' OR scope = 'alert_day') = 0 AS ok_nothing_for_alerts
FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT a second row of an existing pair (another customer, or only another date) queues no *_all_day'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p2, :'today'::date - 20, 'r7');
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '1 day' WHERE customer_id = :p2;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') = 0 AS ok_an_existing_pair_queues_no_whole_entity FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT deleting one of two rows of the pair queues no *_all_day; deleting the last one does'
DELETE FROM core.source_cutover WHERE customer_id = :p2;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') = 0 AS ok_deleting_one_of_two_queues_no_whole_entity FROM pg_temp.pend;
SELECT pg_temp.clear();
DELETE FROM core.source_cutover WHERE customer_id = :p1;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day' AND d = :'today'::date - 90) = 1 AS ok_deleting_the_last_row_queues_the_whole_entity,
       count(*) = 1 + count(*) FILTER (WHERE scope = 'ticket_day') AS ok_plus_only_identity_rows FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT moving a row to another pair queues the whole entity; the first alert row queues alert_all_day, not ticket_all_day'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p1, :'today'::date - 30, 'r7');
SELECT pg_temp.clear();
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :p1;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') = 1 AS ok_moving_a_row_to_another_pair_queues_the_whole_entity FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:al, :alb, 'alert', :p1, :'today'::date - 30, 'r7');
SELECT count(*) FILTER (WHERE scope = 'alert_all_day' AND d = :'today'::date - 90) = 1 AS ok_the_first_alert_row_queues_alert_all_day,
       count(*) FILTER (WHERE scope = 'ticket_all_day') = 0 AS ok_and_not_ticket_all_day FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT two rows of a new pair in one statement queue the whole entity once'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:tb, :tc, 'ticket', :p2, :'today'::date - 20, 'r7'), (:tb, :tc, 'ticket', :p3, :'today'::date - 20, 'r7');
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') = 1 AS ok_two_new_rows_of_one_pair_queue_once FROM pg_temp.pend;
SELECT pg_temp.clear();
DELETE FROM core.source_cutover;
DELETE FROM core.ticket WHERE source_key LIKE 'F3-%';
SELECT pg_temp.clear();

\echo ######## F7 a window change queues the identities of every chain that has a ticket naming a changed identity
-- chain: L on legacy ta (identity f7a, no customer, no window), S on successor tb (identity p1tb, covered), S migrated from L
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p1, :'today'::date - 10, 'r7');
SELECT pg_temp.ident('tix_a', 'f7-a', NULL) AS f7a \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (:ta, 'F7-L', :f7a, :'today'::date - 40) RETURNING ticket_id AS f7l \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id) VALUES (:tb, 'F7-S', :p1tb, :'today'::date - 20, :f7l);
SELECT pg_temp.clear();
SELECT (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'F7-L') = 1 AS ok_before_the_legacy_ticket_counts,
       (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'F7-S') = 0 AS ok_before_the_successor_is_a_shadow;
UPDATE core.source_cutover SET cutover_at = :'today'::date - 30 WHERE customer_id = :p1;
SELECT (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'F7-L') = 0 AS ok_after_the_legacy_ticket_stops_counting,
       (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'F7-S') = 1 AS ok_after_the_successor_counts;
SELECT count(*) FILTER (WHERE scope = 'ticket_day' AND i = :p1tb) = 1 AS ok_the_changed_identity_is_queued,
       count(*) FILTER (WHERE scope = 'ticket_day' AND i = :f7a) = 1 AS ok_the_other_identity_of_the_chain_is_queued_too,
       min(d) FILTER (WHERE i = :f7a) = :'today'::date - 90 AS ok_from_the_first_complete_day
FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT the full recompute (the nightly call) queues the chain too'
UPDATE core.cutover_identity_window SET cutover_at = :'today'::date - 15 WHERE source_identity_id = :p1tb AND entity = 'ticket';   -- tampered: drift
SELECT pg_temp.clear();
SELECT core.refresh_cutover_windows() = 1 AS ok_the_direct_call_repairs_the_row;
SELECT count(*) FILTER (WHERE scope = 'ticket_day' AND i = :p1tb) = 1 AS ok_the_full_refresh_queues_the_changed_identity,
       count(*) FILTER (WHERE scope = 'ticket_day' AND i = :f7a) = 1 AS ok_and_the_chain_s_other_identity FROM pg_temp.pend;
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE source_key LIKE 'F7-%';
DELETE FROM core.source_cutover;
SELECT pg_temp.clear();


\echo ######## F1 randomized: after many link, parent, merge and cut-over changes, each in its own transaction, the windows equal a full recompute
-- A pool of 14 customers and 40 identities on five systems. Each call of pg_temp.rop is one autocommit transaction of 1 to 3
-- random changes (a failed change, such as a loop in the hierarchy or a duplicate cut-over row, is rolled back alone), so
-- the refresh runs at its commit; the drift view is read after every call. pg_temp.rlog counts the changes that took effect.
SELECT setseed(0.4242);
INSERT INTO core.customer (display_name) SELECT 'R7 rnd ' || g FROM generate_series(1, 14) g;
CREATE TABLE pg_temp.rc AS SELECT row_number() OVER (ORDER BY customer_id) AS n, customer_id AS id FROM core.customer WHERE display_name LIKE 'R7 rnd %';
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT (ARRAY[:ta, :tb, :tc, :al, :alb])[1 + g % 5], 'rnd-' || g, 'rnd', 'active' FROM generate_series(1, 40) g;
CREATE TABLE pg_temp.ri AS SELECT row_number() OVER (ORDER BY source_identity_id) AS n, source_identity_id AS id FROM core.source_identity WHERE source_key LIKE 'rnd-%';
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT i.id, c.id, 'manual', 1, 'confirmed', 'r7', '2020-01-01' FROM pg_temp.ri i JOIN pg_temp.rc c ON c.n = 1 + i.n % 14;
CREATE TABLE pg_temp.pairs (n int, lg smallint, su smallint, e text);
INSERT INTO pg_temp.pairs VALUES (0, :ta, :tb, 'ticket'), (1, :tb, :tc, 'ticket'), (2, :al, :alb, 'alert');
CREATE TABLE pg_temp.rlog (op text);
CREATE TABLE pg_temp.rdrift (n int, drift bigint);
CREATE FUNCTION pg_temp.rop(p_k int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_op int; v_i bigint; v_a bigint; v_b bigint; v_t timestamptz; v_pair int; v_row bigint; j int;
BEGIN
  FOR j IN 1 .. 1 + floor(random() * 3)::int LOOP
    v_op := floor(random() * 12)::int;
    BEGIN
      IF v_op <= 4 THEN                                   -- move an identity to another customer (end its link, start a new one)
        SELECT id INTO v_i FROM pg_temp.ri ORDER BY random() LIMIT 1;
        SELECT c.customer_id INTO v_a FROM core.customer c
        WHERE c.display_name LIKE 'R7 rnd %' AND c.merged_into_customer_id IS NULL ORDER BY random() LIMIT 1;
        v_t := clock_timestamp();
        UPDATE core.identity_link SET valid_to = v_t WHERE source_identity_id = v_i AND link_status = 'confirmed' AND valid_to IS NULL;
        INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
        VALUES (v_i, v_a, 'manual', 1, 'confirmed', 'r7', v_t);
        INSERT INTO pg_temp.rlog VALUES ('link');
      ELSIF v_op = 5 THEN                                 -- change a customer's Salesforce parent (or remove it)
        SELECT c.customer_id INTO v_a FROM core.customer c WHERE c.display_name LIKE 'R7 rnd %' AND c.merged_into_customer_id IS NULL ORDER BY random() LIMIT 1;
        SELECT CASE WHEN random() < 0.3 THEN NULL ELSE c.customer_id END INTO v_b FROM core.customer c
        WHERE c.display_name LIKE 'R7 rnd %' AND c.merged_into_customer_id IS NULL AND c.customer_id <> v_a ORDER BY random() LIMIT 1;
        UPDATE core.customer SET source_parent_customer_id = v_b WHERE customer_id = v_a;
        INSERT INTO pg_temp.rlog VALUES ('parent');
      ELSIF v_op = 6 AND random() < 0.4 THEN              -- merge one customer into another
        SELECT c.customer_id INTO v_a FROM core.customer c WHERE c.display_name LIKE 'R7 rnd %' AND c.merged_into_customer_id IS NULL ORDER BY random() LIMIT 1;
        SELECT c.customer_id INTO v_b FROM core.customer c WHERE c.display_name LIKE 'R7 rnd %' AND c.merged_into_customer_id IS NULL AND c.customer_id <> v_a ORDER BY random() LIMIT 1;
        PERFORM core.merge_customer(v_a, v_b, 'r7');
        INSERT INTO pg_temp.rlog VALUES ('merge');
      ELSIF v_op IN (6, 7, 8) THEN                        -- a cut-over row, for a customer (or, now and then, for everyone)
        SELECT n INTO v_pair FROM pg_temp.pairs ORDER BY random() LIMIT 1;
        SELECT CASE WHEN random() < 0.12 THEN NULL ELSE c.customer_id END INTO v_a FROM core.customer c
        WHERE c.display_name LIKE 'R7 rnd %' ORDER BY random() LIMIT 1;
        INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
        SELECT p.lg, p.su, p.e, v_a, core.utc_today() - 5 - floor(random() * 55)::int, 'r7' FROM pg_temp.pairs p WHERE p.n = v_pair
        ON CONFLICT DO NOTHING;
        INSERT INTO pg_temp.rlog VALUES ('cutover insert');
      ELSIF v_op = 9 THEN                                 -- move a cut-over row's date, or its customer
        SELECT source_cutover_id INTO v_row FROM core.source_cutover ORDER BY random() LIMIT 1;
        IF random() < 0.5 THEN
          UPDATE core.source_cutover SET cutover_at = core.utc_today() - 5 - floor(random() * 55)::int WHERE source_cutover_id = v_row;
          INSERT INTO pg_temp.rlog VALUES ('cutover date');
        ELSE
          SELECT c.customer_id INTO v_a FROM core.customer c WHERE c.display_name LIKE 'R7 rnd %' ORDER BY random() LIMIT 1;
          UPDATE core.source_cutover SET customer_id = v_a WHERE source_cutover_id = v_row;
          INSERT INTO pg_temp.rlog VALUES ('cutover customer');
        END IF;
      ELSIF v_op = 10 THEN                                -- delete a cut-over row
        SELECT source_cutover_id INTO v_row FROM core.source_cutover ORDER BY random() LIMIT 1;
        DELETE FROM core.source_cutover WHERE source_cutover_id = v_row;
        INSERT INTO pg_temp.rlog VALUES ('cutover delete');
      ELSE                                                -- a change that cannot touch a window
        UPDATE core.customer SET display_name = display_name WHERE customer_id = (SELECT id FROM pg_temp.rc ORDER BY random() LIMIT 1);
        INSERT INTO pg_temp.rlog VALUES ('noop');
      END IF;
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
  END LOOP;
END $$;
\o /dev/null
SELECT s FROM (
  SELECT g, 1 AS o, format('SELECT pg_temp.rop(%s)', g) AS s FROM generate_series(1, 180) g
  UNION ALL
  SELECT g, 2, format('INSERT INTO pg_temp.rdrift SELECT %s, count(*) FROM core.v_cutover_window_drift', g) FROM generate_series(1, 180) g) x
ORDER BY g, o \gexec
\o
SELECT count(*) = 180 AS ok_the_drift_view_was_read_after_each_of_180_transactions,
       count(*) FILTER (WHERE drift > 0) = 0 AS ok_the_windows_equalled_a_full_recompute_after_every_transaction
FROM pg_temp.rdrift;
SELECT count(*) FILTER (WHERE op = 'link') >= 30 AS ok_many_link_changes, count(*) FILTER (WHERE op = 'parent') >= 5 AS ok_parent_changes,
       count(*) FILTER (WHERE op = 'merge') >= 1 AS ok_at_least_one_merge, count(*) FILTER (WHERE op = 'cutover insert') >= 10 AS ok_cutover_inserts,
       count(*) FILTER (WHERE op IN ('cutover date', 'cutover customer')) >= 5 AS ok_cutover_updates, count(*) FILTER (WHERE op = 'cutover delete') >= 3 AS ok_cutover_deletes
FROM pg_temp.rlog;
SELECT count(*) AS w_n, md5(COALESCE(string_agg(w::text, '|' ORDER BY w::text), '')) AS w_h FROM core.cutover_identity_window w \gset
SELECT :w_n > 20 AS ok_the_random_run_ended_with_a_real_set_of_windows,
       (SELECT count(*) FROM core.source_cutover) > 0 AS ok_and_cutover_rows;
SELECT core.refresh_cutover_windows() = 0 AS ok_a_full_recompute_changes_nothing,
       (SELECT count(*) = :w_n AND md5(COALESCE(string_agg(w::text, '|' ORDER BY w::text), '')) = :'w_h' FROM core.cutover_identity_window w) AS ok_the_window_table_is_byte_for_byte_what_the_full_recompute_gives,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_row_left_at_the_end;
\echo END_OF_SCRIPT
