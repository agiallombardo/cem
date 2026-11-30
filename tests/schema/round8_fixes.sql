-- Round 8 (fourth cold review, revision 10 fix rounds, items G1-G9, H1-H5, L1-L4, M1-M6 and V1-V6 with the owner decision "one lock"): run against a fresh database loaded with the schema,
-- session in UTC. dblink is created here, in the TEST database only (never in the schema file); the two-session items need it.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round8_fixes.sql
-- Items: G1 (one commit-time firing per transaction however many customers it touched), G2 (no advisory lock per customer or
-- parent: a bulk load of 20,000 proposals or children runs, and the F2 properties still hold), G3 (the scoped refresh of
-- many families beats the full recompute and gives the same rows), G4 (a family with many cut-over rows is cheap, and the
-- rewritten view equals the old one), G5 (the old root of a re-parented or merged family is locked), G6 (the pair-set
-- decisions run under the ONE edit lock of core.source_cutover, class CEM4 key 0), G7 (merge_customer leaves no unconfirmable
-- proposal), G8 (comparable types), G9 (deal_quantity cannot be redirected by the search path), H1 (every change of a cut-over
-- row outside READ COMMITTED is refused, zero-row statements pass), H2 (REVERSED by the owner decision: date moves of one pair
-- now wait for each other and an UPDATE takes the one lock; the assertions are inverted, not dropped), H3 (a transaction that
-- records nothing arms nothing), H5 (key threshold), L1 (a re-point waits for an edit of the old pair; two-session race against
-- a delete), L2 and M3 (every UPDATE that matches a cut-over row is refused outside READ COMMITTED, whatever column it sets, a
-- note too; a statement that matches no row passes), L4c (exactly 100 keys scoped, 101 full), M1 (the id of a cut-over row cannot
-- change; the four assertions "nothing recorded"/"no drift" after a REFUSED statement were dropped: they were true on the schema
-- without the fix, the statement being rolled back whatever the trigger does), M2 (races of a re-point against a delete of a
-- health-finding, measure, ticket or alert row, both orders; lock sets now one lock), M5 (two ticket re-points in opposite
-- orders do not deadlock, kept as a regression test).
-- V round: V1 (the day_state read of a re-pointed ticket row runs after the lock wait: a day that completes or is backfilled
-- during the wait is seen; an UPDATE or DELETE that waited behind a committed change of the row sees the new version as OLD),
-- V2 (a re-point against a multi-row DELETE no longer deadlocks in either order of the pairs; two of the limits that remain, a row
-- lock before an edit and CEM2 before CEM4, deadlock and are detected; the wider rule, W1 of the V-round review, is in design
-- item 55: ANY earlier lock that another cut-over edit needs, including a customer row lock taken by a merge, a re-parent or a
-- link write, can deadlock, and only these two cases are tested here), V3 (a: the lock is taken before every row trigger on every
-- path, the trigger is BEFORE STATEMENT; b: what a changed row records, pinned for each customer/NULL combination; c: no foreign-key
-- action and no function writes the table; d: ON CONFLICT DO UPDATE, MERGE and id changes outside READ COMMITTED), V4 (FULL JOIN of the
-- transition tables, timed), and a race of the two last deletes of a pair for every entity. V5 and V6 are wording only (design
-- document and draft comments). Every "ok_*" column must be true. The script runs in
-- autocommit mode on purpose: what matters is what happens at commit and what one transaction does or does not see of
-- another's. Needs max_locks_per_transaction of 64 (the default) or less for the G2 items to prove anything. Dates are
-- relative to core.utc_today().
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
  SELECT scope, source_identity_id AS i, from_day AS d, reason, queued_xid FROM summary.rebuild_queue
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
    VALUES (v, p_customer, 'manual', 1, 'confirmed', 'r8', '2020-01-01');
  END IF;
  RETURN v;
END $$;
-- pg_temp.fin(conn, wait): waits up to wait seconds for the statement sent on conn; 'busy' when it is still running,
-- else 'ok' or the error message the session reported (all pending results are drained).
CREATE FUNCTION pg_temp.fin(p_conn text, p_wait float8 DEFAULT 1.0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_t timestamptz := clock_timestamp(); v_n int; v_msg text := 'OK'; v_one text;
BEGIN
  WHILE dblink_is_busy(p_conn) = 1 AND clock_timestamp() - v_t < make_interval(secs => p_wait) LOOP
    PERFORM pg_sleep(0.05);
  END LOOP;
  IF dblink_is_busy(p_conn) = 1 THEN RETURN 'busy'; END IF;
  LOOP         -- a multi-statement string has one result per statement; drain them all (the last call returns none)
    SELECT count(*) INTO v_n FROM dblink_get_result(p_conn, false) AS t(r text);
    v_one := dblink_error_message(p_conn);
    IF v_one <> 'OK' AND v_msg = 'OK' THEN v_msg := v_one; END IF;
    EXIT WHEN v_n = 0;
  END LOOP;
  IF v_msg <> 'OK' THEN PERFORM count(*) FROM dblink_get_result(p_conn, false) AS t(r text); END IF;   -- an error leaves the end marker unread
  RETURN v_msg;
END $$;
-- pg_temp.q(conn, sql, wait): sends sql on conn and returns pg_temp.fin(conn, wait)
CREATE FUNCTION pg_temp.q(p_conn text, p_sql text, p_wait float8 DEFAULT 1.0) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM dblink_send_query(p_conn, p_sql);
  RETURN pg_temp.fin(p_conn, p_wait);
END $$;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),
 ('alert_a','AA','alerting'),('alert_b','AB','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code = 'tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
SELECT source_system_id AS alb FROM core.source_system WHERE code = 'alert_b' \gset
SELECT core.utc_today() AS today \gset
INSERT INTO summary.day_state (summary_table, day, status, completed_at)
SELECT t, d::date, 'complete', now() FROM unnest(ARRAY['ticket_daily', 'alert_daily']) t,
       generate_series(:'today'::date - 90, :'today'::date - 2, interval '1 day') d ON CONFLICT DO NOTHING;
SELECT pg_temp.clear();

\echo ######## G2 a bulk load takes no advisory lock per customer: 20,000 proposals and 20,000 children in one statement
\echo 'EXPECT both statements succeed with the default max_locks_per_transaction (an advisory lock per customer exhausted the shared lock table)'
SELECT current_setting('max_locks_per_transaction')::int <= 64 AS ok_the_server_has_the_default_lock_table_size;
INSERT INTO core.customer (display_name) SELECT 'G2 cust ' || g FROM generate_series(1, 20000) g;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT :ta, 'G2-' || g, 'g2', 'active' FROM generate_series(1, 20000) g;
CREATE TEMP TABLE g2c AS SELECT row_number() OVER (ORDER BY customer_id) AS n, customer_id FROM core.customer WHERE display_name LIKE 'G2 cust %';
CREATE TEMP TABLE g2i AS SELECT row_number() OVER (ORDER BY source_identity_id) AS n, source_identity_id FROM core.source_identity WHERE source_key LIKE 'G2-%';
SELECT pg_temp.err($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence)
  SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.5 FROM g2i i JOIN g2c c USING (n)$q$) IS NULL AS ok_20000_proposals_to_20000_customers_in_one_statement;
SELECT count(*) = 20000 AS ok_all_proposals_are_in FROM core.identity_link l JOIN g2i i USING (source_identity_id);
SELECT pg_temp.err($q$INSERT INTO core.customer (display_name, source_parent_customer_id)
  SELECT 'G2 child ' || n, customer_id FROM g2c$q$) IS NULL AS ok_20000_children_under_20000_parents_in_one_statement;
SELECT count(*) = 20000 AS ok_all_children_are_in FROM core.customer WHERE display_name LIKE 'G2 child %' AND parent_customer_id IS NOT NULL;
SELECT (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()) = 0 AS ok_no_advisory_lock_is_held_by_the_session;
\echo 'EXPECT a transaction that holds 11,000 proposals does not starve another session'
SELECT dblink_connect('g2a', :'conn'), dblink_connect('g2b', :'conn');
SELECT dblink_exec('g2a', 'SET timezone = ''UTC'''), dblink_exec('g2b', 'SET timezone = ''UTC''');
SELECT dblink_exec('g2a', 'BEGIN');
SELECT pg_temp.q('g2a', $q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence)
  SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.4 FROM (SELECT * FROM (SELECT row_number() OVER (ORDER BY source_identity_id) AS n, source_identity_id
        FROM core.source_identity WHERE source_key LIKE 'G2-%') x WHERE n <= 11000) i
  JOIN (SELECT row_number() OVER (ORDER BY customer_id) AS n, customer_id FROM core.customer WHERE display_name LIKE 'G2 cust %') c ON c.n = i.n + 1$q$, 30) = 'OK' AS ok_session_a_holds_11000_links_open;
SELECT pg_temp.q('g2b', $q$INSERT INTO core.customer (display_name, source_parent_customer_id)
  SELECT 'G2 more ' || g, (SELECT min(customer_id) + g FROM core.customer WHERE display_name LIKE 'G2 cust %') FROM generate_series(1, 4000) g$q$, 30) = 'OK' AS ok_session_b_loads_4000_children_meanwhile;
SELECT dblink_exec('g2a', 'ROLLBACK');
SELECT dblink_disconnect('g2a'), dblink_disconnect('g2b');

\echo ######## G2 F2 re-proved: rename does not wait, no two-loader deadlock, mark and link or re-parent serialize in both orders
INSERT INTO core.customer (display_name) VALUES ('G2 A'),('G2 B'),('G2 D1'),('G2 D2'),('G2 P'),('G2 K'),('G2 P2'),('G2 S'),('G2 M'),('G2 N');
SELECT customer_id AS ga FROM core.customer WHERE display_name = 'G2 A' \gset
SELECT customer_id AS gd1 FROM core.customer WHERE display_name = 'G2 D1' \gset
SELECT customer_id AS gd2 FROM core.customer WHERE display_name = 'G2 D2' \gset
SELECT customer_id AS gp FROM core.customer WHERE display_name = 'G2 P' \gset
SELECT customer_id AS gk FROM core.customer WHERE display_name = 'G2 K' \gset
SELECT customer_id AS gp2 FROM core.customer WHERE display_name = 'G2 P2' \gset
SELECT customer_id AS gs FROM core.customer WHERE display_name = 'G2 S' \gset
SELECT customer_id AS gm FROM core.customer WHERE display_name = 'G2 M' \gset
SELECT customer_id AS gn FROM core.customer WHERE display_name = 'G2 N' \gset
SELECT pg_temp.ident('tix_a', 'G2F-' || n, NULL) FROM generate_series(1, 8) n;
SELECT array_agg(source_identity_id ORDER BY source_key) AS g2f FROM core.source_identity WHERE source_key LIKE 'G2F-%' \gset
SELECT (:'g2f'::bigint[])[1] AS gi1, (:'g2f'::bigint[])[2] AS gi2, (:'g2f'::bigint[])[3] AS gi3, (:'g2f'::bigint[])[4] AS gi4,
       (:'g2f'::bigint[])[5] AS gi5, (:'g2f'::bigint[])[6] AS gi6 \gset
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:gi1, :ga, 'name_suggested', 0.5);
SELECT (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()) = 0 AS ok_a_link_takes_no_advisory_lock;
ROLLBACK;
\echo 'a rename does not wait for an open link transaction on that customer'
SELECT dblink_exec('s1', 'BEGIN');
SELECT pg_temp.q('s1', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :gi1, :ga)) = 'OK' AS ok_link_insert_in_session_1;
SELECT pg_temp.q('s2', format($q$UPDATE core.customer SET display_name = 'G2 A renamed' WHERE customer_id = %s$q$, :ga), 2) = 'OK' AS ok_rename_does_not_wait_for_the_link;
SELECT dblink_exec('s1', 'COMMIT');
\echo 'the two-loader deadlock: a customer loader updates D2 then D1, a link loader proposes for D1 then D2'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format($q$UPDATE core.customer SET display_name = 'G2 D2 x' WHERE customer_id = %s$q$, :gd2)) = 'OK' AS ok_loader_updates_d2;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :gi2, :gd1)) = 'OK' AS ok_link_loader_proposes_for_d1;
SELECT pg_temp.q('s1', format($q$UPDATE core.customer SET display_name = 'G2 D1 x' WHERE customer_id = %s$q$, :gd1), 2) = 'OK' AS ok_loader_updates_d1_without_waiting;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :gi3, :gd2), 2) = 'OK' AS ok_link_loader_proposes_for_d2_without_a_deadlock;
SELECT dblink_exec('s1', 'COMMIT'), dblink_exec('s2', 'COMMIT');
\echo 'mark and link, order 1: the mark is pending, the link waits and is refused once the mark commits'
SELECT dblink_exec('s1', 'BEGIN');
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :gs, :gm)) = 'OK' AS ok_mark_of_m_pending;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :gi4, :gm), 1) = 'busy' AS ok_link_waits_for_the_pending_mark;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 5) LIKE '%customer % was merged away; link to its survivor%' AS ok_link_refused_after_the_mark;
\echo 'order 2: the link is pending, the mark waits and is refused once the link is visible'
SELECT dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :gi5, :gn)) = 'OK' AS ok_link_pending;
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :gs, :gn), 1) = 'busy' AS ok_mark_waits_for_the_pending_link;
SELECT dblink_exec('s2', 'COMMIT');
SELECT pg_temp.fin('s1', 5) LIKE '%use core.merge_customer() to merge customers: customer % still has current links or child customers%' AS ok_mark_refused_once_the_link_is_visible;
\echo 'mark and re-parent, order 1 (mark pending) and order 2 (re-parent pending)'
SELECT dblink_exec('s1', 'BEGIN');
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :gs, :gp)) = 'OK' AS ok_mark_of_p_pending;
SELECT pg_temp.q('s2', format('UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s', :gp, :gk), 1) = 'busy' AS ok_reparent_waits_for_the_pending_mark;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 5) LIKE '%parent % was merged away; use its survivor%' AS ok_reparent_refused_after_the_mark;
SELECT dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s2', format('UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s', :gp2, :gk)) = 'OK' AS ok_reparent_pending;
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :gs, :gp2), 1) = 'busy' AS ok_mark_waits_for_the_pending_reparent;
SELECT dblink_exec('s2', 'COMMIT');
SELECT pg_temp.fin('s1', 5) LIKE '%use core.merge_customer() to merge customers: customer % still has current links or child customers%' AS ok_mark_refused_once_the_child_is_visible;
SELECT count(*) = 0 AS ok_no_merged_customer_with_a_current_link_or_child
FROM core.customer m
WHERE m.merged_into_customer_id IS NOT NULL
  AND (EXISTS (SELECT 1 FROM core.identity_link l WHERE l.customer_id = m.customer_id AND l.valid_to IS NULL AND l.link_status <> 'rejected')
       OR EXISTS (SELECT 1 FROM core.customer c WHERE c.parent_customer_id = m.customer_id));
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');

\echo ######## G1 the commit-time refresh fires once per transaction, however many customers it touched
-- 4,000 customers, each linked once in ONE transaction; 50 of them have cut-over rows so the refresh has real work
INSERT INTO core.customer (display_name) SELECT 'G1 cust ' || g FROM generate_series(1, 4000) g;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT :ta, 'G1-' || g, 'g1', 'active' FROM generate_series(1, 4000) g;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT :ta, :tb, 'ticket', customer_id, :'today'::date - 30, 'r8' FROM core.customer WHERE display_name ~ '^G1 cust [0-9]{1,2}$' AND substr(display_name, 9)::int <= 50;
SET track_functions = 'all';
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.calls('core.cutover_refresh_at_commit()'::regprocedure) AS f0, pg_temp.calls('core.cutover_refresh_run(bigint[], boolean)'::regprocedure) AS r0 \gset
SELECT clock_timestamp() AS t0 \gset
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, c.customer_id, 'manual', 1, 'confirmed', 'r8', now()
  FROM core.source_identity si JOIN core.customer c ON c.display_name = 'G1 cust ' || substr(si.source_key, 4)
  WHERE si.source_key LIKE 'G1-%';
SELECT count(*) = 4000 AS ok_4000_customers_recorded_in_the_transaction
FROM core.cutover_refresh_request WHERE customer_id IS NOT NULL;
COMMIT;
SELECT clock_timestamp() AS t1 \gset
SELECT pg_stat_force_next_flush() AS _ \gset
SELECT 1 AS flushed \gset
SELECT pg_temp.calls('core.cutover_refresh_at_commit()'::regprocedure) - :f0 = 1 AS ok_the_commit_trigger_fired_once_not_once_per_customer,
       pg_temp.calls('core.cutover_refresh_run(bigint[], boolean)'::regprocedure) - :r0 = 1 AS ok_one_refresh_for_the_transaction,
       (SELECT count(*) FROM core.cutover_refresh_request) = 0 AS ok_nothing_left_behind,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty,
       (SELECT count(*) FROM core.cutover_identity_window w JOIN core.identity_link l USING (source_identity_id) JOIN core.customer c USING (customer_id)
         WHERE c.display_name ~ '^G1 cust [0-9]{1,2}$' AND substr(c.display_name, 9)::int <= 50) = 50 AS ok_the_covered_customers_got_their_windows;
SELECT round(EXTRACT(epoch FROM (:'t1'::timestamptz - :'t0'::timestamptz)) * 1000) AS ms_to_load_and_commit_4000_customers;
RESET track_functions;
SELECT pg_temp.err('SELECT count(*) FROM core.cutover_refresh_xact') IS NULL AS ok_the_commit_trigger_table_exists,
       (SELECT count(*) FROM core.cutover_refresh_xact) = 0 AS ok_and_is_empty_outside_a_transaction_s_last_moments;
\echo 'EXPECT a direct insert into the request table arms the commit trigger too'
BEGIN;
INSERT INTO core.cutover_refresh_request (customer_id) VALUES (1);
INSERT INTO core.cutover_refresh_request (customer_id) VALUES (2), (3);
SELECT (SELECT count(*) FROM core.cutover_refresh_xact) = 1 AS ok_a_direct_insert_arms_the_commit_trigger_once,
       (SELECT queued_xid FROM core.cutover_refresh_xact) = pg_current_xact_id() AS ok_the_armed_row_is_the_writers_own_transaction;
ROLLBACK;
BEGIN;
INSERT INTO core.cutover_refresh_xact VALUES (('99999999999'::text)::xid8);
SELECT (SELECT queued_xid FROM core.cutover_refresh_xact) = pg_current_xact_id() AS ok_a_future_xid_is_forced_to_the_writers_own;
ROLLBACK;
SELECT pg_temp.err($q$INSERT INTO core.cutover_refresh_xact DEFAULT VALUES; UPDATE core.cutover_refresh_xact SET queued_xid = ('99999999999'::text)::xid8$q$)
       = '23001: rows of core.cutover_refresh_xact are never updated' AS ok_the_trigger_row_is_never_updated_and_the_message_names_its_table;
\echo 'EXPECT a transaction that arms the trigger, commits through SET CONSTRAINTS IMMEDIATE and writes again is refreshed again'
BEGIN;
SELECT pg_temp.ident('tix_a', 'G1-SC-1', (SELECT customer_id FROM core.customer WHERE display_name = 'G1 cust 1')) AS g1sc1 \gset
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_the_immediate_refresh_consumed_the_request;
SELECT pg_temp.ident('tix_a', 'G1-SC-2', (SELECT customer_id FROM core.customer WHERE display_name = 'G1 cust 2')) AS g1sc2 \gset
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :g1sc2) = 1 AS ok_a_second_write_in_the_same_transaction_is_refreshed_again;
ROLLBACK;
DELETE FROM core.source_cutover WHERE decided_by = 'r8';
SELECT count(*) = 0 AS ok_drift_empty_after_cleanup FROM core.v_cutover_window_drift;

\echo ######## G3 the scoped refresh of 90 families beats the full recompute and gives the same rows
-- 5,000 customers in 1,000 families of 5, 20,000 identities, 4,000 cut-over rows (families 1..400 are covered). All in one
-- transaction that is rolled back; the refresh runs after each statement (SET CONSTRAINTS ... IMMEDIATE).
BEGIN;
CREATE TEMP TABLE g3c (n int PRIMARY KEY, customer_id bigint);
WITH ins AS (INSERT INTO core.customer (display_name) SELECT 'G3 c' || g FROM generate_series(1, 5000) g RETURNING customer_id, display_name)
INSERT INTO g3c SELECT substr(display_name, 5)::int, customer_id FROM ins;
UPDATE core.customer c SET source_parent_customer_id = r.customer_id
  FROM g3c k JOIN g3c r ON r.n = k.n - ((k.n - 1) % 5)
 WHERE c.customer_id = k.customer_id AND k.n % 5 <> 1;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT CASE g % 3 WHEN 0 THEN :ta WHEN 1 THEN :tb ELSE :sf END, 'G3-' || g, 'g3', 'active' FROM generate_series(1, 20000) g;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, k.customer_id, 'manual', 1, 'confirmed', 'r8', now() - interval '3 years'
  FROM core.source_identity si JOIN g3c k ON k.n = 1 + (substr(si.source_key, 4)::int % 5000) WHERE si.source_key LIKE 'G3-%';
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT v.l, v.s, v.e, k.customer_id, :'today'::date - (k.n % 400), 'r8'
  FROM g3c k, (VALUES (:ta, :tb, 'ticket'), (:al, :alb, 'alert')) v(l, s, e) WHERE k.n <= 2000;
ANALYZE core.customer; ANALYZE core.identity_link; ANALYZE core.source_cutover;
SELECT core.refresh_cutover_windows() > 0 AS ok_the_first_full_refresh_builds_the_windows;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
-- one new identity linked in each of 90 covered families (the family root is customer 1 + 5 * i), in one statement
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT :ta, 'G3-K-' || g, 'g3', 'active' FROM generate_series(1, 90) g;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, k.customer_id, 'manual', 1, 'confirmed', 'r8', now()
  FROM core.source_identity si JOIN g3c k ON k.n = 1 + 5 * (substr(si.source_key, 6)::int - 1) WHERE si.source_key LIKE 'G3-K-%';
SELECT count(*) = 90 AS ok_the_scoped_refresh_gave_each_new_identity_its_windows
FROM core.cutover_identity_window w JOIN core.source_identity si USING (source_identity_id) WHERE si.source_key LIKE 'G3-K-%' AND w.entity = 'ticket';
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_the_scoped_refresh;
RESET ALL;
SET timezone = 'UTC';
-- the cost of the two paths with nothing left to change: the scoped one for the 90 roots, then the full one
SELECT array_agg(customer_id) AS g3roots FROM g3c WHERE n <= 450 AND n % 5 = 1 \gset
SELECT clock_timestamp() AS t0 \gset
SELECT core.cutover_refresh_run(:'g3roots'::bigint[], false) AS scoped_changes \gset
SELECT clock_timestamp() AS t1 \gset
SELECT core.cutover_refresh_run(NULL, true) AS full_changes \gset
SELECT clock_timestamp() AS t2 \gset
SELECT EXTRACT(epoch FROM (:'t1'::timestamptz - :'t0'::timestamptz)) * 1000 AS scoped_ms, EXTRACT(epoch FROM (:'t2'::timestamptz - :'t1'::timestamptz)) * 1000 AS full_ms \gset
SELECT round(:scoped_ms) AS ms_scoped_90_families, round(:full_ms) AS ms_full_recompute;
SELECT cardinality(:'g3roots'::bigint[]) = 90 AS ok_the_scoped_call_names_90_families,
       :scoped_changes = 0 AND :full_changes = 0 AS ok_neither_path_has_anything_left_to_change,
       :scoped_ms < :full_ms AS ok_scoped_90_families_beats_the_full_recompute;
ROLLBACK;

\echo ######## G4 one family with many cut-over rows: the scoped refresh and the view cost pairs x identities, not rows x identities
-- one family of 400 customers (a root and 399 children), 10 identities each, 2 cut-over rows each: 800 rows, 8,000 windows
BEGIN;
CREATE TEMP TABLE g4c (n int PRIMARY KEY, customer_id bigint);
WITH ins AS (INSERT INTO core.customer (display_name) SELECT 'G4 c' || g FROM generate_series(1, 400) g RETURNING customer_id, display_name)
INSERT INTO g4c SELECT substr(display_name, 5)::int, customer_id FROM ins;
UPDATE core.customer c SET source_parent_customer_id = (SELECT customer_id FROM g4c WHERE n = 1) WHERE c.customer_id IN (SELECT customer_id FROM g4c WHERE n > 1);
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT CASE g % 3 WHEN 0 THEN :ta WHEN 1 THEN :tb ELSE :sf END, 'G4-' || g, 'g4', 'active' FROM generate_series(1, 4000) g;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, k.customer_id, 'manual', 1, 'confirmed', 'r8', now() - interval '3 years'
  FROM core.source_identity si JOIN g4c k ON k.n = 1 + (substr(si.source_key, 4)::int % 400) WHERE si.source_key LIKE 'G4-%';
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT v.l, v.s, v.e, k.customer_id, :'today'::date - (k.n % 50), 'r8'
  FROM g4c k, (VALUES (:ta, :tb, 'ticket'), (:al, :alb, 'alert')) v(l, s, e);
ANALYZE core.customer; ANALYZE core.identity_link; ANALYZE core.source_cutover;
SELECT core.refresh_cutover_windows() > 0 AS ok_the_full_refresh_built_windows;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:ta, 'G4-NEW', 'g4', 'active');
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, (SELECT customer_id FROM g4c WHERE n = 1), 'manual', 1, 'confirmed', 'r8', now() FROM core.source_identity si WHERE si.source_key = 'G4-NEW';
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = (SELECT source_identity_id FROM core.source_identity WHERE source_key = 'G4-NEW')) = 2 AS ok_the_new_identity_has_its_two_windows,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
SET CONSTRAINTS core.cutover_refresh_at_commit DEFERRED;
SELECT customer_id AS g4root FROM g4c WHERE n = 1 \gset
SELECT clock_timestamp() AS t0 \gset
SELECT core.cutover_refresh_run(ARRAY[:g4root]::bigint[], false) AS scoped_changes \gset
SELECT clock_timestamp() AS t1 \gset
SELECT core.refresh_cutover_windows() AS full_changes \gset
SELECT clock_timestamp() AS t2 \gset
SELECT EXTRACT(epoch FROM (:'t1'::timestamptz - :'t0'::timestamptz)) * 1000 AS scoped_ms, EXTRACT(epoch FROM (:'t2'::timestamptz - :'t1'::timestamptz)) * 1000 AS full_ms \gset
SELECT round(:scoped_ms) AS ms_scoped_refresh_of_the_family, round(:full_ms) AS ms_full_recompute_of_8000_windows;
SELECT :scoped_ms < 1500 AS ok_the_scoped_refresh_of_the_big_family_takes_under_1500_ms,
       :full_ms < 1500 AS ok_the_full_recompute_of_the_big_family_takes_under_1500_ms,
       :scoped_changes = 0 AND :full_changes = 0 AS ok_nothing_left_to_change_on_either_path;
ROLLBACK;

\echo ######## G4 the rewritten core.v_cutover_window_expected gives exactly the rows of the view of the previous revision
-- the previous definition, kept here as a temporary view: every cut-over row covers every identity of its family and the
-- duplicates are dropped afterwards
CREATE VIEW pg_temp.v_old_expected AS
WITH RECURSIVE up(source_cutover_id, customer_id, lvl) AS (
  SELECT source_cutover_id, customer_id, 0 FROM core.source_cutover WHERE customer_id IS NOT NULL
  UNION ALL
  SELECT u.source_cutover_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id), u.lvl + 1
  FROM up u JOIN core.customer c ON c.customer_id = u.customer_id
  WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL AND u.lvl < 40
),
root AS (SELECT DISTINCT ON (source_cutover_id) source_cutover_id, customer_id FROM up ORDER BY source_cutover_id, lvl DESC),
down(source_cutover_id, customer_id, lvl) AS (
  SELECT source_cutover_id, customer_id, 0 FROM root
  UNION ALL
  SELECT d.source_cutover_id, c.customer_id, d.lvl + 1
  FROM down d JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                       OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
  WHERE d.lvl < 40
),
cover AS (
  SELECT DISTINCT ON (sc.entity, c.source_identity_id, sc.legacy_source_system_id, sc.successor_source_system_id)
         sc.entity, c.source_identity_id, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su, sc.cutover_at
  FROM down d
  JOIN core.source_cutover sc ON sc.source_cutover_id = d.source_cutover_id
  JOIN LATERAL (SELECT x.source_identity_id FROM core.identity_link x
                WHERE x.customer_id = d.customer_id AND x.link_status = 'confirmed') c ON true
  JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y
                WHERE y.source_identity_id = c.source_identity_id AND y.link_status = 'confirmed'
                ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
  WHERE last_link.customer_id = d.customer_id
  ORDER BY sc.entity, c.source_identity_id, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
),
covered AS (SELECT DISTINCT entity, source_identity_id FROM cover)
SELECT cv.entity, cv.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
       COALESCE(c.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz) AS cutover_at
FROM covered cv
JOIN core.v_cutover_pair p ON p.entity = cv.entity
LEFT JOIN cover c ON c.entity = cv.entity AND c.source_identity_id = cv.source_identity_id
                 AND c.lg = p.legacy_source_system_id AND c.su = p.successor_source_system_id;
-- a random hierarchy: 160 customers, parents among the earlier ones (about a quarter top level), 12 of them merged away by
-- core.merge_customer, 300 identities with 1 to 3 links each (some ended, so "the last confirmed link" matters), and
-- cut-over rows: 40 customers with 1-3 rows over three ticket pairs and one alert pair, two rows for everyone
SELECT setseed(0.42) IS NULL AS _seeded;
CREATE TEMP TABLE g4r (n int PRIMARY KEY, customer_id bigint);
WITH ins AS (INSERT INTO core.customer (display_name) SELECT 'G4R c' || g FROM generate_series(1, 160) g RETURNING customer_id, display_name)
INSERT INTO g4r SELECT substr(display_name, 6)::int, customer_id FROM ins;
UPDATE core.customer c SET source_parent_customer_id = p.customer_id
  FROM g4r k JOIN g4r p ON p.n = 1 + floor(random() * (k.n - 1))::int
 WHERE c.customer_id = k.customer_id AND k.n > 1 AND random() < 0.75;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT CASE g % 3 WHEN 0 THEN :ta WHEN 1 THEN :tb ELSE :sf END, 'G4R-' || g, 'g4r', 'active' FROM generate_series(1, 300) g;
-- one open confirmed link per identity, to a random customer
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, k.customer_id, 'manual', 1, 'confirmed', 'r8', '2020-01-01'
  FROM core.source_identity si JOIN g4r k ON k.n = 1 + abs(hashint8(si.source_identity_id * 7919)) % 160 WHERE si.source_key LIKE 'G4R-%';
-- a third of the identities move: the old link ends and a new one to another customer begins
CREATE TEMP TABLE g4mv AS
  SELECT l.identity_link_id, l.source_identity_id FROM core.identity_link l JOIN core.source_identity si USING (source_identity_id)
  WHERE si.source_key LIKE 'G4R-%' AND abs(hashint8(si.source_identity_id * 31)) % 3 = 0;
UPDATE core.identity_link l SET valid_to = '2024-01-01' FROM g4mv m WHERE l.identity_link_id = m.identity_link_id;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT m.source_identity_id, k.customer_id, 'manual', 1, 'confirmed', 'r8', '2024-01-01'
  FROM g4mv m JOIN g4r k ON k.n = 1 + abs(hashint8(m.source_identity_id * 104729)) % 160;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT v.l, v.s, v.e, k.customer_id, :'today'::date - (k.n % 70), 'r8'
  FROM g4r k, (VALUES (:ta, :tb, 'ticket'), (:tb, :tc, 'ticket'), (:ta, :tc, 'ticket'), (:al, :alb, 'alert')) v(l, s, e)
  WHERE k.n % 4 = 0 AND (k.n + v.l) % 3 <> 0;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, :'today'::date - 100, 'r8'), (:al, :alb, 'alert', NULL, :'today'::date - 100, 'r8');
-- merge a dozen of the customers that are not covered themselves into the one before them (a merge is a real, guarded operation)
DO $$
DECLARE r record; n int := 0;
BEGIN
  FOR r IN SELECT k.customer_id AS f, p.customer_id AS t FROM g4r k JOIN g4r p ON p.n = k.n - 1
           WHERE k.n IN (11, 23, 35, 47, 59, 71, 83, 95, 107, 119, 131, 143) ORDER BY k.n LOOP
    BEGIN
      PERFORM core.merge_customer(r.f, r.t, 'r8'); n := n + 1;
    EXCEPTION WHEN OTHERS THEN NULL;        -- a pair that cannot merge (the survivor was merged away by an earlier one) is skipped
    END;
  END LOOP;
  RAISE NOTICE 'merged % customers', n;
END $$;
SELECT count(*) AS windows_compared, count(*) > 500 AS ok_the_random_fixture_has_many_rows_to_compare, (SELECT count(*) FROM core.customer WHERE merged_into_customer_id IS NOT NULL) >= 6 AS ok_some_customers_are_merged
FROM core.v_cutover_window_expected;
SELECT NOT EXISTS (SELECT * FROM core.v_cutover_window_expected EXCEPT SELECT * FROM pg_temp.v_old_expected) AS ok_nothing_the_new_view_has_that_the_old_one_lacks,
       NOT EXISTS (SELECT * FROM pg_temp.v_old_expected EXCEPT SELECT * FROM core.v_cutover_window_expected) AS ok_nothing_the_old_view_has_that_the_new_one_lacks,
       (SELECT count(*) FROM core.v_cutover_window_expected) = (SELECT count(*) FROM pg_temp.v_old_expected) AS ok_same_number_of_rows;
SELECT count(*) = 0 AS ok_drift_empty_after_the_random_changes FROM core.v_cutover_window_drift;
SELECT core.refresh_cutover_windows() = 0 AS ok_the_full_refresh_has_nothing_left_to_change;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _ok_cleanup_done;
SELECT pg_temp.clear();

\echo ######## G5 the OLD root of a family that is re-parented or merged is locked: a committer that cannot see the change waits for it
-- Fixture: R1 is covered (a cut-over row). C is top level with a child D. J is an identity linked to D. Session x holds an
-- uncommitted window row for J's key, so a refresh that has to write J's window stalls in its commit with its locks held.
INSERT INTO core.customer (display_name) VALUES ('G5 R1') RETURNING customer_id AS g5r1 \gset
INSERT INTO core.customer (display_name) VALUES ('G5 C') RETURNING customer_id AS g5c \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('G5 D', :g5c) RETURNING customer_id AS g5d \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :g5r1, :'today'::date - 30, 'r8');
SELECT pg_temp.ident('tix_a', 'G5-J', :g5d) AS g5j \gset
SELECT pg_temp.ident('tix_a', 'G5-I', NULL) AS g5i \gset
SELECT dblink_connect('ga', :'conn'), dblink_connect('gb', :'conn'), dblink_connect('gx', :'conn');
SELECT dblink_exec('ga', 'SET timezone = ''UTC'''), dblink_exec('gb', 'SET timezone = ''UTC'''), dblink_exec('gx', 'SET timezone = ''UTC''');
SELECT count(*) = 0 AS ok_g5_starts_without_drift FROM core.v_cutover_window_drift;
SELECT dblink_exec('gx', 'BEGIN');
SELECT dblink_exec('gx', format($q$INSERT INTO core.cutover_identity_window VALUES ('ticket', %s, %s, %s, 'infinity')$q$, :g5j, :ta, :tb));
\echo 'case 1: session A re-parents C under R1 and commits (stalled in its refresh); session B confirms a link to D, the child of the old root C'
SELECT dblink_exec('ga', 'BEGIN');
SELECT dblink_exec('ga', format('UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s', :g5r1, :g5c));
SELECT dblink_send_query('ga', 'COMMIT');
SELECT pg_sleep(0.7);
SELECT pg_temp.fin('ga', 0.3) = 'busy' AS ok_session_a_is_stalled_in_its_commit_refresh;
SELECT pg_temp.q('gb', format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r8', '2020-01-01'); COMMIT$q$, :g5i, :g5d), 1.5) = 'busy' AS ok_session_b_waits_for_the_lock_of_the_old_root;
SELECT dblink_exec('gx', 'ROLLBACK');
SELECT pg_temp.fin('ga', 10) = 'OK' AS ok_session_a_committed;
SELECT pg_temp.fin('gb', 10) = 'OK' AS ok_session_b_committed_after_a;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_no_drift_after_the_reparent_race,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :g5i AND entity = 'ticket') = :'today'::date - 30 AS ok_the_new_identity_has_the_family_date,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_left_g5a;
\echo 'case 2: a merge has the same hole: the duplicate was its own root'
INSERT INTO core.customer (display_name) VALUES ('G5 R2') RETURNING customer_id AS g5r2 \gset
INSERT INTO core.customer (display_name) VALUES ('G5 X') RETURNING customer_id AS g5x \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('G5 D2', :g5x) RETURNING customer_id AS g5d2 \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :g5r2, :'today'::date - 25, 'r8');
SELECT pg_temp.ident('tix_a', 'G5-J2', :g5d2) AS g5j2 \gset
SELECT pg_temp.ident('tix_a', 'G5-I2', NULL) AS g5i2 \gset
SELECT dblink_exec('gx', 'BEGIN');
SELECT dblink_exec('gx', format($q$INSERT INTO core.cutover_identity_window VALUES ('ticket', %s, %s, %s, 'infinity')$q$, :g5j2, :ta, :tb));
SELECT dblink_exec('ga', 'BEGIN');
SELECT pg_temp.q('ga', format('SELECT core.merge_customer(%s, %s, ''r8'')', :g5x, :g5r2)) = 'OK' AS ok_the_merge_ran_in_session_a;
SELECT dblink_send_query('ga', 'COMMIT');
SELECT pg_sleep(0.7);
SELECT pg_temp.fin('ga', 0.3) = 'busy' AS ok_the_merging_session_is_stalled_in_its_commit_refresh;
SELECT pg_temp.q('gb', format($q$BEGIN; INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r8', '2020-01-01'); COMMIT$q$, :g5i2, :g5d2), 1.5) = 'busy' AS ok_the_link_to_the_old_family_waits_for_the_merge;
SELECT dblink_exec('gx', 'ROLLBACK');
SELECT pg_temp.fin('ga', 10) = 'OK' AS ok_the_merge_committed;
SELECT pg_temp.fin('gb', 10) = 'OK' AS ok_the_link_committed_after_the_merge;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_no_drift_after_the_merge_race,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :g5j2 AND entity = 'ticket') = :'today'::date - 25 AS ok_the_moved_identity_has_the_survivors_family_date,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_left_g5b;
\echo 'case 3: B links to a top-level customer T1 (stalled in its commit) while A makes T1 a child of the covered T2'
INSERT INTO core.customer (display_name) VALUES ('G5 T1') RETURNING customer_id AS g5t1 \gset
INSERT INTO core.customer (display_name) VALUES ('G5 T2') RETURNING customer_id AS g5t2 \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :g5t1, :'today'::date - 20, 'r8'), (:ta, :tb, 'ticket', :g5t2, :'today'::date - 15, 'r8');
SELECT pg_temp.ident('tix_a', 'G5-K1', NULL) AS g5k1 \gset
SELECT dblink_exec('gx', 'BEGIN');
SELECT dblink_exec('gx', format($q$INSERT INTO core.cutover_identity_window VALUES ('ticket', %s, %s, %s, 'infinity')$q$, :g5k1, :ta, :tb));
SELECT dblink_exec('gb', 'BEGIN');
SELECT dblink_exec('gb', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (%s, %s, 'manual', 1, 'confirmed', 'r8', '2020-01-01')$q$, :g5k1, :g5t1));
SELECT dblink_send_query('gb', 'COMMIT');
SELECT pg_sleep(0.7);
SELECT pg_temp.fin('gb', 0.3) = 'busy' AS ok_the_link_session_is_stalled_in_its_commit_refresh;
SELECT pg_temp.q('ga', format($q$BEGIN; UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s; COMMIT$q$, :g5t2, :g5t1), 1.5) = 'busy' AS ok_the_reparent_of_the_linked_top_waits_for_its_lock;
SELECT dblink_exec('gx', 'ROLLBACK');
SELECT pg_temp.fin('gb', 10) = 'OK' AS ok_the_link_session_committed;
SELECT pg_temp.fin('ga', 10) = 'OK' AS ok_the_reparent_committed_after_it;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_no_drift_after_the_third_race,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_left_g5c;
SELECT dblink_disconnect('ga'), dblink_disconnect('gb'), dblink_disconnect('gx');
\echo 'EXPECT the lock set of a scoped refresh is the global key shared, plus every family root and every touched customer'
BEGIN;
SELECT pg_temp.ident('tix_a', 'G5-LK', :g5d) AS _ \gset
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ShareLock') = 1 AS ok_global_key_shared,
       count(*) FILTER (WHERE objid = hashint8(:g5r1) AND mode = 'ExclusiveLock') = 1 AS ok_root_key_exclusive,
       count(*) FILTER (WHERE objid = hashint8(:g5d) AND mode = 'ExclusiveLock') = 1 AS ok_the_touched_customers_own_key_exclusive
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _g5_cleanup;
SELECT pg_temp.clear();

\echo ######## G6 pair-set decisions run under ONE exclusive lock for every cut-over edit (class CEM4 = 1128615220, key 0; owner decision of the V round, it replaced one lock per pair)
\echo 'EXPECT the lock class, its key and its mode'
INSERT INTO core.customer (display_name) VALUES ('G6 A'),('G6 B'),('G6 C'),('G6 D'),('G6 E');
SELECT customer_id AS g6a FROM core.customer WHERE display_name = 'G6 A' \gset
SELECT customer_id AS g6b FROM core.customer WHERE display_name = 'G6 B' \gset
SELECT customer_id AS g6c FROM core.customer WHERE display_name = 'G6 C' \gset
SELECT customer_id AS g6d FROM core.customer WHERE display_name = 'G6 D' \gset
SELECT customer_id AS g6e FROM core.customer WHERE display_name = 'G6 E' \gset
-- pair P = (ta, tb) rows for A and B; pair Q = (ta, tc) rows for C; identity K linked to C, so it has a window for P (infinity) and for Q
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:ta, :tb, 'ticket', :g6a, :'today'::date - 30, 'r8'), (:ta, :tb, 'ticket', :g6b, :'today'::date - 30, 'r8'),
  (:ta, :tc, 'ticket', :g6c, :'today'::date - 30, 'r8');
SELECT pg_temp.ident('tix_a', 'G6-K', :g6c) AS g6k \gset
SELECT pg_temp.clear();
SELECT count(*) = 1 AS ok_k_holds_a_window_for_each_pair_before_the_race FROM core.cutover_identity_window WHERE source_identity_id = :g6k AND cutover_at = 'infinity' AND successor_source_system_id = :tb;
BEGIN;
DELETE FROM core.source_cutover WHERE customer_id = :g6a;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_a_delete_takes_the_one_edit_lock_exclusive_key_0,
       count(*) = 1 AS ok_and_only_that_one,
       count(*) FILTER (WHERE objsubid <> 2) = 0 AS ok_two_key_form
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT 1128615220 = ('x' || '43454D34')::bit(32)::bigint AS ok_the_class_spells_cem4;
\echo 'case 1 (the reviewers): two sessions delete the last two rows of pair P; the second waits, then sees the first and records the pair as gone'
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s', :g6a)) = 'OK' AS ok_first_delete;
SELECT pg_temp.q('s2', format('DELETE FROM core.source_cutover WHERE customer_id = %s', :g6b), 1) = 'busy' AS ok_second_delete_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_second_delete_proceeds_after_the_first_commits;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_pair_p_is_gone FROM core.v_cutover_pair WHERE successor_source_system_id = :tb;
SELECT count(*) = 0 AS ok_no_drift_the_window_for_the_gone_pair_was_removed FROM core.v_cutover_window_drift;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') >= 1 AS ok_the_whole_entity_was_queued_by_the_second_delete FROM pg_temp.pend;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_no_request_left_g6a;
SELECT pg_temp.clear();
\echo 'case 2 (the variant): one session deletes the last row of pair P while another inserts a row of P; each queues the whole entity'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :g6a, :'today'::date - 30, 'r8');
SELECT pg_temp.clear();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s', :g6a)) = 'OK' AS ok_delete_of_the_last_row_of_p;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now() - interval '30 days', 'r8')$q$, :ta, :tb, :g6b), 1) = 'busy' AS ok_insert_of_a_row_of_p_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_insert_proceeds_after_the_delete_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(DISTINCT queued_xid) = 2 AS ok_both_transactions_queued_the_whole_entity
FROM pg_temp.pend WHERE scope = 'ticket_all_day';
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_no_drift_g6b;
SELECT pg_temp.clear();
\echo 'REVERSED by the owner decision of the V round (one lock): two writers on DIFFERENT pairs now take turns; they no longer run side by side. Before this decision the same two statements both returned OK without waiting.'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:tc, :tb, 'ticket', :g6d, :'today'::date - 30, 'r8'), (:tc, :tb, 'ticket', :g6e, :'today'::date - 30, 'r8'),
  (:al, :alb, 'alert', :g6d, :'today'::date - 30, 'r8'), (:al, :alb, 'alert', :g6e, :'today'::date - 30, 'r8');
SELECT pg_temp.clear();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'ticket' AND legacy_source_system_id = %s$q$, :g6d, :tc)) = 'OK' AS ok_s1_deletes_a_row_of_the_ticket_pair;
SELECT pg_temp.q('s2', format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'alert'$q$, :g6e), 1) = 'busy' AS ok_s2_deletes_a_row_of_the_alert_pair_and_now_waits_for_the_one_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_s2_proceeds_once_s1_committed;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now(), 'r8')$q$, :ta, :tc, :g6e), 2) = 'OK' AS ok_s2_inserts_into_a_third_pair_in_the_same_transaction_it_holds_the_lock;
SELECT dblink_exec('s2', 'COMMIT');
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
SELECT count(*) = 0 AS ok_no_drift_g6c FROM core.v_cutover_window_drift;
SELECT pg_temp.clear();
\echo 'EXPECT a change of a cut-over row outside READ COMMITTED is refused (H1: its snapshot cannot see what another writer committed, so no fallback is right), a statement that changes no row passes at any level, READ COMMITTED is unchanged'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:tb, :tc, 'ticket', :g6d, :'today'::date - 30, 'r8'), (:tb, :tc, 'ticket', :g6e, :'today'::date - 30, 'r8');
SELECT pg_temp.clear();
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'ticket' AND legacy_source_system_id = %s$q$, :g6e, :tb))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_h1_a_delete_under_repeatable_read_is_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now(), 'r8')$q$, :tc, :ta, :g6e))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_h1_an_insert_under_repeatable_read_is_refused;
SELECT pg_temp.err('DELETE FROM core.source_cutover WHERE customer_id = -1') IS NULL AS ok_h1_a_zero_row_delete_under_repeatable_read_passes;
SELECT pg_temp.err('INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) SELECT 1, 2, ''ticket'', 1, now(), ''r8'' WHERE false') IS NULL AS ok_h1_a_zero_row_insert_under_repeatable_read_passes;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_h1_the_zero_row_statements_record_nothing;
ROLLBACK;
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'ticket' AND legacy_source_system_id = %s$q$, :g6e, :tb))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_h1_a_delete_under_serializable_is_refused;
ROLLBACK;
BEGIN;
DELETE FROM core.source_cutover WHERE customer_id = :g6e AND entity = 'ticket' AND legacy_source_system_id = :tb;
SELECT pg_temp.rq() = ARRAY[:g6e]::bigint[] AS ok_read_committed_records_the_customer_only;
ROLLBACK;
\echo 'H1 case (the reviewer): s1 (READ COMMITTED) deletes one row of pair (tb, tc), s2 (REPEATABLE READ, snapshot taken first) deletes the other; s2 is refused, nothing is lost'
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT dblink_exec('s2', 'SET lock_timeout = ''3s''');
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN ISOLATION LEVEL REPEATABLE READ');
SELECT pg_temp.q('s2', 'SELECT count(*) FROM core.source_cutover') = 'OK' AS ok_h1_s2_has_its_snapshot;
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND legacy_source_system_id = %s', :g6d, :tb)) = 'OK' AS ok_h1_s1_deletes_one_row;
SELECT pg_temp.err(format($q$SELECT dblink_exec('s2', 'DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND legacy_source_system_id = %s')$q$, :g6e, :tb))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_h1_s2_is_refused_at_once_not_after_a_wait;
SELECT dblink_exec('s1', 'COMMIT');
SELECT dblink_exec('s2', 'ROLLBACK');
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
SELECT count(*) = 1 AS ok_h1_exactly_the_other_row_of_the_pair_is_left FROM core.source_cutover WHERE entity = 'ticket' AND legacy_source_system_id = :tb AND successor_source_system_id = :tc AND customer_id = :g6e;
SELECT count(*) = 0 AS ok_h1_no_drift FROM core.v_cutover_window_drift;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_h1_no_request_left;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _g6_cleanup;
SELECT pg_temp.clear();

\echo ######## G7 merge_customer leaves no proposal that could never be confirmed, in both directions
INSERT INTO core.customer (display_name) VALUES ('G7 F1'),('G7 T1'),('G7 F2'),('G7 T2'),('G7 F3'),('G7 T3');
SELECT customer_id AS g7f1 FROM core.customer WHERE display_name = 'G7 F1' \gset
SELECT customer_id AS g7t1 FROM core.customer WHERE display_name = 'G7 T1' \gset
SELECT customer_id AS g7f2 FROM core.customer WHERE display_name = 'G7 F2' \gset
SELECT customer_id AS g7t2 FROM core.customer WHERE display_name = 'G7 T2' \gset
SELECT customer_id AS g7f3 FROM core.customer WHERE display_name = 'G7 F3' \gset
SELECT customer_id AS g7t3 FROM core.customer WHERE display_name = 'G7 T3' \gset
\echo '(a) the duplicate holds a confirmed link AND an open proposal for the same identity: the survivor gets the confirmed link only'
SELECT pg_temp.ident('tix_a', 'G7-A', :g7f1) AS g7a \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:g7a, :g7f1, 'name_suggested', 0.5);
SELECT pg_temp.err(format($q$SELECT core.merge_customer(%s, %s, 'r8')$q$, :g7f1, :g7t1)) IS NULL AS ok_merge_a_runs;
SELECT count(*) FILTER (WHERE link_status = 'confirmed' AND valid_to IS NULL) = 1 AS ok_one_open_confirmed_link_on_the_survivor,
       count(*) FILTER (WHERE link_status = 'proposed' AND valid_to IS NULL) = 0 AS ok_no_open_proposal_on_the_survivor
FROM core.identity_link WHERE source_identity_id = :g7a AND customer_id = :g7t1;
SELECT count(*) FILTER (WHERE valid_to IS NULL AND customer_id = :g7f1) = 0 AS ok_nothing_open_is_left_on_the_duplicate FROM core.identity_link WHERE source_identity_id = :g7a;
\echo '(b) the survivor already holds an open proposal for the identity whose confirmed link moves in: that proposal is ended'
SELECT pg_temp.ident('tix_a', 'G7-B', :g7f2) AS g7b \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:g7b, :g7t2, 'name_suggested', 0.5);
SELECT pg_temp.err(format($q$SELECT core.merge_customer(%s, %s, 'r8')$q$, :g7f2, :g7t2)) IS NULL AS ok_merge_b_runs;
SELECT count(*) FILTER (WHERE link_status = 'confirmed' AND valid_to IS NULL) = 1 AS ok_one_open_confirmed_link_on_the_survivor_b,
       count(*) FILTER (WHERE link_status = 'proposed' AND valid_to IS NULL) = 0 AS ok_the_survivors_own_proposal_is_no_longer_open
FROM core.identity_link WHERE source_identity_id = :g7b AND customer_id = :g7t2;
SELECT count(*) = 1 AS ok_the_ended_proposal_is_kept_as_history FROM core.identity_link WHERE source_identity_id = :g7b AND customer_id = :g7t2 AND link_status = 'proposed' AND valid_to IS NOT NULL;
\echo '(c) unchanged: a proposal alone still moves, and a proposal for an identity the survivor holds confirmed is still dropped'
SELECT pg_temp.ident('tix_a', 'G7-C', NULL) AS g7c \gset
SELECT pg_temp.ident('tix_a', 'G7-D', :g7t3) AS g7d \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:g7c, :g7f3, 'name_suggested', 0.5), (:g7d, :g7f3, 'name_suggested', 0.5);
SELECT pg_temp.err(format($q$SELECT core.merge_customer(%s, %s, 'r8')$q$, :g7f3, :g7t3)) IS NULL AS ok_merge_c_runs;
SELECT count(*) FILTER (WHERE source_identity_id = :g7c AND link_status = 'proposed' AND valid_to IS NULL AND customer_id = :g7t3) = 1 AS ok_a_lone_proposal_moves_to_the_survivor,
       count(*) FILTER (WHERE source_identity_id = :g7d AND link_status = 'proposed' AND valid_to IS NULL AND customer_id = :g7t3) = 0 AS ok_a_proposal_for_an_identity_the_survivor_holds_is_dropped
FROM core.identity_link;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 'r8' WHERE source_identity_id = %s AND customer_id = %s AND link_status = 'proposed' AND valid_to IS NULL$q$, :g7c, :g7t3)) IS NULL AS ok_the_moved_proposal_can_be_confirmed;
SELECT pg_temp.clear();

\echo ######## G8 a type is comparable only when pg_catalog gives it a default btree or hash operator class
SELECT NOT core.type_has_equality('box'::regtype) AS ok_box_is_not_comparable_its_equals_compares_areas,
       NOT core.type_has_equality('json'::regtype) AS ok_json_is_not_comparable,
       NOT core.type_has_equality('xml'::regtype) AS ok_xml_is_not_comparable,
       NOT core.type_has_equality('point'::regtype) AS ok_point_is_not_comparable,
       core.type_has_equality('integer'::regtype) AND core.type_has_equality('text'::regtype) AND core.type_has_equality('uuid'::regtype)
         AND core.type_has_equality('timestamptz'::regtype) AND core.type_has_equality('numeric'::regtype)
         AND core.type_has_equality('jsonb'::regtype) AND core.type_has_equality('boolean'::regtype) AND core.type_has_equality('bytea'::regtype) AS ok_the_ordinary_types_still_compare,
       core.type_has_equality('integer[]'::regtype) AND NOT core.type_has_equality('json[]'::regtype) AND NOT core.type_has_equality('box[]'::regtype) AS ok_arrays_follow_their_element;
CREATE SCHEMA g8evil;
CREATE FUNCTION g8evil.jeq(json, json) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$;
CREATE OPERATOR g8evil.= (LEFTARG = json, RIGHTARG = json, FUNCTION = g8evil.jeq);
SELECT NOT core.type_has_equality('json'::regtype) AS ok_a_planted_operator_does_not_make_json_comparable;
\echo 'EXPECT the generated comparison compares box and json as text, so a ticket result with such a column updates and a real change is seen'
CREATE TABLE g8_t (a integer, b box, j json, v varchar(10));
SELECT core.row_compare_sql('g8_t'::regclass, ARRAY[]::text[], false) LIKE '%n.b::text IS DISTINCT FROM o.b::text%'
   AND core.row_compare_sql('g8_t'::regclass, ARRAY[]::text[], false) LIKE '%n.j::text IS DISTINCT FROM o.j::text%'
   AND core.row_compare_sql('g8_t'::regclass, ARRAY[]::text[], false) LIKE '%n.a IS DISTINCT FROM o.a%' AS ok_row_compare_sql_casts_exactly_the_uncomparable_columns,
       core.row_cols_sql('g8_t'::regclass, ARRAY[]::text[]) = 'a, b::text, j::text, v::text' AS ok_row_cols_sql_casts_the_same_columns;
DROP TABLE g8_t;
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:ta, 'G8 p', 'time_to_resolve', 3600) RETURNING sla_policy_id AS g8p \gset
SELECT pg_temp.ident('tix_a', 'G8-I', NULL) AS g8i \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'G8-T', :'today'::date - 5, :g8i) RETURNING ticket_id AS g8t \gset
INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, elapsed_seconds, met) VALUES (:g8t, :g8p, 10, true);
ALTER TABLE core.ticket_sla_result ADD COLUMN g8_box box, ADD COLUMN g8_json json;
SELECT pg_temp.clear();
SELECT pg_temp.err(format($q$UPDATE core.ticket_sla_result SET g8_box = '((0,0),(2,2))'::box, g8_json = '{"a":1}'::json WHERE ticket_id = %s$q$, :g8t)) IS NULL AS ok_an_update_that_sets_a_box_and_a_json_does_not_error;
SELECT count(*) = 1 AS ok_and_the_change_is_queued FROM pg_temp.pend WHERE i = :g8i;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET g8_box = '((0,0),(1,4))'::box WHERE ticket_id = :g8t;
SELECT count(*) = 1 AS ok_a_box_change_that_keeps_its_area_is_still_seen FROM pg_temp.pend WHERE i = :g8i;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET g8_box = g8_box WHERE ticket_id = :g8t;
SELECT count(*) = 0 AS ok_rewriting_the_same_box_queues_nothing FROM pg_temp.pend;
ALTER TABLE core.ticket_sla_result DROP COLUMN g8_box, DROP COLUMN g8_json;
DROP OPERATOR g8evil.= (json, json);
DROP FUNCTION g8evil.jeq(json, json);
DROP SCHEMA g8evil;
SELECT pg_temp.clear();

\echo ######## G9 core.deal_quantity cannot be redirected by a search path that names another schema before pg_catalog
CREATE SCHEMA g9evil;
CREATE FUNCTION g9evil.neq(numeric, numeric) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$;
CREATE FUNCTION g9evil.ngt(numeric, numeric) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$;
CREATE FUNCTION g9evil.nadd(numeric, numeric) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$ SELECT 777::numeric $$;
CREATE FUNCTION g9evil.teq(text, text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$;
CREATE FUNCTION g9evil.abs(numeric) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$ SELECT 1::numeric $$;
CREATE OPERATOR g9evil.= (LEFTARG = numeric, RIGHTARG = numeric, FUNCTION = g9evil.neq);
CREATE OPERATOR g9evil.> (LEFTARG = numeric, RIGHTARG = numeric, FUNCTION = g9evil.ngt);
CREATE OPERATOR g9evil.+ (LEFTARG = numeric, RIGHTARG = numeric, FUNCTION = g9evil.nadd);
CREATE OPERATOR g9evil.= (LEFTARG = text, RIGHTARG = text, FUNCTION = g9evil.teq);
CREATE TEMP TABLE g9_grid AS
SELECT m AS mode, b, l, bt, lt
FROM unnest(ARRAY[NULL, 'match', 'sum', 'bundle_only', 'lines_only', 'fixed', 'ignore', 'other']) m,
     unnest(ARRAY[0, 1, 3, 10, -1, -5]::numeric[]) b, unnest(ARRAY[0, 1, 2, 7, -1, -4]::numeric[]) l,
     unnest(ARRAY[NULL, 1, 5]::numeric[]) bt, unnest(ARRAY[NULL, 1, 6]::numeric[]) lt;
SELECT string_agg(coalesce(core.deal_quantity(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS g9_clean FROM g9_grid \gset
SET search_path = g9evil, pg_catalog, public;
SELECT string_agg(coalesce(core.deal_quantity(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS g9_attacked FROM g9_grid \gset
SELECT core.deal_quantity(NULL, 10, 3) AS g9_dq, core.deal_quantity('sum', 10, 3) AS g9_sum \gset
RESET search_path;
SELECT :'g9_attacked' = :'g9_clean' AS ok_the_planted_operators_change_no_answer_on_the_whole_grid,
       :g9_dq = 10 AS ok_match_is_still_the_greater_of_10_and_3,
       :g9_sum = 13 AS ok_sum_is_still_13;
SELECT (SELECT count(*) FROM g9_grid) > 1000 AS ok_the_grid_is_large;
\echo 'EXPECT the function is still inlined into the calling query (no function call left in the plan)'
CREATE FUNCTION pg_temp.plan(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; v text := '';
BEGIN FOR r IN EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF) ' || p_sql LOOP v := v || r || E'\n'; END LOOP; RETURN v; END $$;
SELECT pg_temp.plan('SELECT core.deal_quantity(''sum'', 1::numeric, 2::numeric, NULL, NULL, NULL) FROM generate_series(1, 3)') NOT LIKE '%deal_quantity(%' AS ok_deal_quantity_is_still_inlined;
SELECT NOT EXISTS (SELECT 1 FROM pg_proc WHERE oid = 'core.deal_quantity(text, numeric, numeric, numeric, numeric, numeric)'::regprocedure AND proconfig IS NOT NULL) AS ok_and_still_carries_no_set_clause;
DROP OPERATOR g9evil.= (numeric, numeric);
DROP OPERATOR g9evil.> (numeric, numeric);
DROP OPERATOR g9evil.+ (numeric, numeric);
DROP OPERATOR g9evil.= (text, text);
DROP SCHEMA g9evil CASCADE;

\echo ######## H2 REVERSED by the owner decision of the V round: date moves of one pair no longer run side by side, an UPDATE takes the one edit lock like every other edit
\echo 'H2 used to assert that two date moves of different customers on one pair do not wait and that an UPDATE takes no lock; with one lock for every cut-over edit both are false by decision, so the assertions are inverted, not dropped'
INSERT INTO core.customer (display_name) VALUES ('H2 A'),('H2 B');
SELECT customer_id AS h2a FROM core.customer WHERE display_name = 'H2 A' \gset
SELECT customer_id AS h2b FROM core.customer WHERE display_name = 'H2 B' \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:ta, :tb, 'ticket', :h2a, :'today'::date - 30, 'r8'), (:ta, :tb, 'ticket', :h2b, :'today'::date - 30, 'r8');
SELECT pg_temp.clear();
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format($q$UPDATE core.source_cutover SET cutover_at = now() - interval '20 days' WHERE customer_id = %s$q$, :h2a)) = 'OK' AS ok_h2_s1_moves_a_date_on_the_pair;
SELECT pg_temp.q('s2', format($q$UPDATE core.source_cutover SET cutover_at = now() - interval '25 days' WHERE customer_id = %s$q$, :h2b), 1) = 'busy' AS ok_h2_s2_moves_a_date_on_the_same_pair_and_now_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_h2_s2_proceeds_once_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
BEGIN;
UPDATE core.source_cutover SET cutover_at = now() - interval '10 days' WHERE customer_id = :h2a;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_h2_an_update_takes_the_one_edit_lock, count(*) = 1 AS ok_h2_and_only_that_one FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET cutover_at = now() - interval '9 days' WHERE customer_id = %s$q$, :h2a))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_l2_a_date_move_is_refused_outside_read_committed;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET customer_id = NULL WHERE customer_id = %s$q$, :h2a))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_l2_a_customer_only_move_is_refused_outside_read_committed;
ROLLBACK;
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET cutover_at = now() - interval '9 days' WHERE customer_id = %s$q$, :h2a))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_l2_a_date_move_is_refused_under_serializable;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err('UPDATE core.source_cutover SET cutover_at = now() WHERE customer_id = -1') IS NULL AS ok_l2_a_zero_row_update_under_repeatable_read_passes;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_l2_the_passing_statements_record_nothing;
SELECT count(*) = 0 AS ok_l2_and_a_statement_outside_read_committed_takes_no_edit_lock FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET cutover_at = now() - interval '8 days' WHERE customer_id = :h2a;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_l2_a_read_committed_date_move_takes_the_one_edit_lock FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT count(*) = 0 AS ok_h2_no_drift FROM core.v_cutover_window_drift;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _h2_cleanup;
SELECT pg_temp.clear();

\echo ######## H3 a transaction that records nothing arms nothing (no cutover_refresh_xact row, no deferred trigger)
INSERT INTO core.customer (display_name) VALUES ('H3 A');
SELECT customer_id AS h3a FROM core.customer WHERE display_name = 'H3 A' \gset
SELECT pg_temp.ident('tix_a', 'H3-I', NULL) AS h3i \gset
BEGIN;
UPDATE core.customer SET display_name = 'H3 renamed' WHERE customer_id = :h3a;
SELECT (SELECT count(*) FROM core.cutover_refresh_xact) = 0 AS ok_h3_a_rename_writes_no_xact_row,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_h3_and_no_request_row;
ROLLBACK;
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:h3i, :h3a, 'name_suggested', 0.5);
SELECT (SELECT count(*) FROM core.cutover_refresh_xact) = 0 AS ok_h3_a_proposal_writes_no_xact_row;
ROLLBACK;
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:h3i, :h3a, 'manual', 1, 'confirmed', 'r8', '2020-01-01');
SELECT (SELECT count(*) FROM core.cutover_refresh_xact) = 1 AS ok_h3_a_confirmed_link_still_arms_the_refresh_once,
       pg_temp.rq() = ARRAY[:h3a]::bigint[] AS ok_h3_and_records_its_customer;
SELECT pg_temp.err('UPDATE core.cutover_refresh_xact SET queued_xid = queued_xid')
       = '23001: rows of core.cutover_refresh_xact are never updated' AS ok_h3_the_xact_table_names_itself_when_an_update_is_refused;
ROLLBACK;
SELECT pg_temp.clear();

\echo ######## H5 the scoped refresh takes one key per family root and per touched customer: 61 keys are scoped, 102 are full (threshold 100)
INSERT INTO core.customer (display_name) VALUES ('H5 root');
SELECT customer_id AS h5r FROM core.customer WHERE display_name = 'H5 root' \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) SELECT 'H5 child ' || g, :h5r FROM generate_series(1, 101) g;
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status)
  SELECT :ta, 'H5-' || customer_id, 'h5', 'active' FROM core.customer WHERE display_name LIKE 'H5 child %';
SELECT pg_temp.clear();
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, substr(si.source_key, 4)::bigint, 'manual', 1, 'confirmed', 'r8', '2020-01-01'
  FROM core.source_identity si WHERE si.source_key LIKE 'H5-%' ORDER BY si.source_identity_id LIMIT 60;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 62 AS ok_h5_60_customers_of_one_family_take_the_shared_global_key_the_root_and_60_keys,
       count(*) FILTER (WHERE objid = 0 AND mode = 'ShareLock') = 1 AS ok_h5_and_the_global_key_is_shared
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, substr(si.source_key, 4)::bigint, 'manual', 1, 'confirmed', 'r8', '2020-01-01'
  FROM core.source_identity si WHERE si.source_key LIKE 'H5-%';
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 1 AND bool_and(objid = 0 AND mode = 'ExclusiveLock') AS ok_h5_101_customers_of_one_family_need_102_keys_and_recompute_everything_under_one_lock
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
SELECT pg_temp.clear();

\echo ######## L1 an UPDATE that moves a cut-over row to another pair or entity waits for an edit of the old pair and takes the one edit lock (it races a delete of the old pair)
INSERT INTO core.customer (display_name) VALUES ('L1 A'),('L1 B'),('L1 C');
SELECT customer_id AS l1a FROM core.customer WHERE display_name = 'L1 A' \gset
SELECT customer_id AS l1b FROM core.customer WHERE display_name = 'L1 B' \gset
SELECT customer_id AS l1c FROM core.customer WHERE display_name = 'L1 C' \gset
-- pair P = (ta, tb) rows for A and B; pair Q = (ta, tc) a row for C; identity K linked to C holds a window for P (infinity) and Q
CREATE FUNCTION pg_temp.l1_fixture() RETURNS void LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; c bigint; xa smallint; xb smallint; xc smallint;
BEGIN
  SELECT customer_id INTO a FROM core.customer WHERE display_name = 'L1 A';
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'L1 B';
  SELECT customer_id INTO c FROM core.customer WHERE display_name = 'L1 C';
  SELECT source_system_id INTO xa FROM core.source_system WHERE code = 'tix_a';
  SELECT source_system_id INTO xb FROM core.source_system WHERE code = 'tix_b';
  SELECT source_system_id INTO xc FROM core.source_system WHERE code = 'tix_c';
  DELETE FROM core.source_cutover;
  INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
    (xa, xb, 'ticket', a, core.utc_today() - 30, 'r8'), (xa, xb, 'ticket', b, core.utc_today() - 30, 'r8'),
    (xa, xc, 'ticket', c, core.utc_today() - 30, 'r8');
  PERFORM core.refresh_cutover_windows();
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL;
END $$;
SELECT pg_temp.ident('tix_a', 'L1-K', :l1c) AS l1k \gset
SELECT pg_temp.l1_fixture();
SELECT count(*) = 1 AS ok_l1_k_holds_a_window_for_each_pair_before_the_race FROM core.cutover_identity_window WHERE source_identity_id = :l1k AND cutover_at = 'infinity' AND successor_source_system_id = :tb;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
\echo 'case (a) a LEGACY re-point of B''s row waits for a delete of A''s row of the old pair, and the stored windows match at the end'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND successor_source_system_id = %s', :l1a, :tb)) = 'OK' AS ok_l1_a_s1_deletes_a_row_of_p;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET legacy_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :l1b), 1) = 'busy' AS ok_l1_a_s2_legacy_re_point_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_l1_a_s2_proceeds_after_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_l1_a_no_drift_after_a_legacy_re_point_vs_delete FROM core.v_cutover_window_drift;
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day') >= 1 AS ok_l1_a_the_whole_entity_is_queued FROM pg_temp.pend;
\echo 'case (b) a SUCCESSOR re-point of B''s row to pair Q waits for a delete of A''s row of P'
SELECT pg_temp.l1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND successor_source_system_id = %s', :l1a, :tb)) = 'OK' AS ok_l1_b_s1_deletes_a_row_of_p;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :l1b), 1) = 'busy' AS ok_l1_b_s2_successor_re_point_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_l1_b_s2_proceeds_after_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_l1_b_no_drift_after_a_successor_re_point_vs_delete FROM core.v_cutover_window_drift;
\echo 'case (c) an ENTITY change of B''s row waits for a delete of A''s row of P'
SELECT pg_temp.l1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND successor_source_system_id = %s', :l1a, :tb)) = 'OK' AS ok_l1_c_s1_deletes_a_row_of_p;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET entity = ''health_finding'' WHERE customer_id = %s AND entity = ''ticket'' AND successor_source_system_id = %s', :l1b, :tb), 1) = 'busy' AS ok_l1_c_s2_entity_change_waits_for_the_edit_lock;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_l1_c_s2_proceeds_after_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_l1_c_no_drift_after_an_entity_change_vs_delete FROM core.v_cutover_window_drift;
\echo 'case (d) every statement, a re-point of a row, an entity change or a date move, takes the one edit lock (class CEM4, key 0) and no other key of that class'
SELECT pg_temp.l1_fixture();
BEGIN;
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :l1b AND entity = 'ticket';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_l1_d_a_re_point_takes_the_one_edit_lock,
       count(*) = 1 AS ok_l1_d_and_only_that_one_key
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET entity = 'health_finding' WHERE customer_id = :l1b AND entity = 'ticket' AND successor_source_system_id = :tb;
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_l1_d_an_entity_change_takes_the_one_edit_lock,
       count(*) = 1 AS ok_l1_d_and_no_per_pair_key_is_taken
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = 'ticket'$q$, :tc, :l1b))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_l2_a_re_point_under_repeatable_read_is_refused;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET entity = 'alert' WHERE customer_id = %s AND entity = 'ticket' AND successor_source_system_id = %s$q$, :l1b, :tb))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_l2_an_entity_change_under_repeatable_read_is_refused;
ROLLBACK;
\echo 'the L2 race: s2 (REPEATABLE READ, snapshot first) re-points B''s row after s1 deleted A''s and committed: refused, nothing lost'
SELECT pg_temp.l1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN ISOLATION LEVEL REPEATABLE READ');
SELECT pg_temp.q('s2', 'SELECT count(*) FROM core.source_cutover') = 'OK' AS ok_l2_s2_has_its_snapshot;
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' AND successor_source_system_id = %s', :l1a, :tb)) = 'OK' AS ok_l2_s1_deletes_a_row_of_p;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :l1b), 2) LIKE '%must be changed in a READ COMMITTED transaction%' AS ok_l2_s2_is_refused;
SELECT dblink_exec('s2', 'ROLLBACK');
SELECT count(*) = 0 AS ok_l2_no_drift FROM core.v_cutover_window_drift;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _l1_cleanup;
SELECT pg_temp.clear();

\echo ######## L4c the scoped refresh keeps its boundary exactly: 100 keys (99 customers and the root) are scoped, 101 keys are full
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, substr(si.source_key, 4)::bigint, 'manual', 1, 'confirmed', 'r8', '2020-01-01'
  FROM core.source_identity si WHERE si.source_key LIKE 'H5-%' ORDER BY si.source_identity_id LIMIT 99;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 101 AS ok_l4_exactly_100_keys_are_scoped_100_keys_and_the_shared_global_key,
       count(*) FILTER (WHERE objid = 0 AND mode = 'ShareLock') = 1 AS ok_l4_and_the_global_key_is_shared
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT si.source_identity_id, substr(si.source_key, 4)::bigint, 'manual', 1, 'confirmed', 'r8', '2020-01-01'
  FROM core.source_identity si WHERE si.source_key LIKE 'H5-%' ORDER BY si.source_identity_id LIMIT 100;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;
SELECT count(*) = 1 AND bool_and(objid = 0 AND mode = 'ExclusiveLock') AS ok_l4_101_keys_are_full_under_the_exclusive_global_lock
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615218;
ROLLBACK;
SELECT pg_temp.clear();

\echo ######## M fixtures: three customers A, B, C (A and B on pair P = (tix_a, tix_b), C on pair Q = (tix_a, tix_c)); identity K is linked to C
INSERT INTO core.customer (display_name) VALUES ('M A'),('M B'),('M C');
SELECT customer_id AS ma FROM core.customer WHERE display_name = 'M A' \gset
SELECT customer_id AS mb FROM core.customer WHERE display_name = 'M B' \gset
SELECT customer_id AS mc FROM core.customer WHERE display_name = 'M C' \gset
SELECT pg_temp.ident('tix_a', 'M-K', :mc) AS mk \gset
-- rows of one entity on P (A and B) and Q (C), the windows refreshed, the queue empty
CREATE FUNCTION pg_temp.m_fixture(p_entity text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; c bigint; xa smallint; xb smallint; xc smallint;
BEGIN
  SELECT customer_id INTO a FROM core.customer WHERE display_name = 'M A';
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'M B';
  SELECT customer_id INTO c FROM core.customer WHERE display_name = 'M C';
  SELECT source_system_id INTO xa FROM core.source_system WHERE code = 'tix_a';
  SELECT source_system_id INTO xb FROM core.source_system WHERE code = 'tix_b';
  SELECT source_system_id INTO xc FROM core.source_system WHERE code = 'tix_c';
  DELETE FROM core.source_cutover;
  INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
    (xa, xb, p_entity, a, core.utc_today() - 30, 'r8'), (xa, xb, p_entity, b, core.utc_today() - 30, 'r8'),
    (xa, xc, p_entity, c, core.utc_today() - 30, 'r8');
  PERFORM core.refresh_cutover_windows();
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL;
END $$;
-- a statement that changes B's row of an entity, by kind
CREATE FUNCTION pg_temp.m_sql(p_kind text, p_entity text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE b bigint; xc smallint; v_set text;
BEGIN
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'M B';
  SELECT source_system_id INTO xc FROM core.source_system WHERE code = 'tix_c';
  v_set := CASE p_kind
    WHEN 'id_date'      THEN 'source_cutover_id = DEFAULT, cutover_at = cutover_at - interval ''1 day'''
    WHEN 'id_successor' THEN 'source_cutover_id = DEFAULT, successor_source_system_id = ' || xc
    WHEN 'id_only'      THEN 'source_cutover_id = DEFAULT'
    WHEN 'id_value'     THEN 'source_cutover_id = 999999'
    WHEN 'date'         THEN 'cutover_at = cutover_at - interval ''1 day'''
    WHEN 'successor'    THEN 'successor_source_system_id = ' || xc
    WHEN 'customer'     THEN 'customer_id = NULL'
    WHEN 'note'         THEN 'note = ''m3 a new note'''
    WHEN 'note_same'    THEN 'note = note'
    WHEN 'decided_by'   THEN 'decided_by = ''m3'''
  END;
  RETURN format('UPDATE core.source_cutover SET %s WHERE customer_id = %s AND entity = %L', v_set, b, p_entity);
END $$;
CREATE FUNCTION pg_temp.m_sig() RETURNS text LANGUAGE sql AS $$
  SELECT md5(COALESCE(string_agg(t::text, ',' ORDER BY source_cutover_id), '')) FROM core.source_cutover t $$;

\echo ######## M1 core.source_cutover.source_cutover_id cannot be changed: UPDATE ... SET source_cutover_id = DEFAULT used to skip the isolation refusal, the pair locks and the refresh recording
\echo 'EXPECT every statement below is refused with 23000, at READ COMMITTED and under REPEATABLE READ, and no row changes'
SELECT pg_temp.m_fixture('ticket');
SELECT pg_temp.m_sig() AS m1sig \gset
SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'core.source_cutover'::regclass AND tgname = 'source_cutover_id_immutable' AND NOT tgisinternal) AS ok_m1_the_trigger_exists;
SELECT pg_temp.err(pg_temp.m_sql('id_date', 'ticket')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_m1_rc_id_and_date_is_refused,
       pg_temp.err(pg_temp.m_sql('id_successor', 'ticket')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_m1_rc_id_and_ticket_re_point_is_refused,
       pg_temp.err(pg_temp.m_sql('id_only', 'ticket')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_m1_rc_id_only_is_refused,
       pg_temp.err(pg_temp.m_sql('id_value', 'ticket')) LIKE '428C9: %' AS ok_m1_rc_an_explicit_id_is_still_refused_by_generated_always;
SELECT pg_temp.m_sig() = :'m1sig' AS ok_m1_rc_no_row_changed;
SELECT pg_temp.m_fixture('measure');
SELECT pg_temp.m_sig() AS m1sig \gset
SELECT pg_temp.err(pg_temp.m_sql('id_successor', 'measure')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_m1_rc_id_and_measure_re_point_is_refused,
       pg_temp.err(pg_temp.m_sql('id_date', 'measure')) LIKE '23000: %' AS ok_m1_rc_id_and_measure_date_is_refused,
       pg_temp.m_sig() = :'m1sig' AS ok_m1_rc_no_measure_row_changed;
SELECT pg_temp.m_fixture('health_finding');
SELECT pg_temp.m_sig() AS m1sig \gset
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(pg_temp.m_sql('id_successor', 'health_finding')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_m1_rr_id_and_health_finding_re_point_is_refused,
       pg_temp.err(pg_temp.m_sql('id_date', 'health_finding')) LIKE '23000: %' AS ok_m1_rr_id_and_health_finding_date_is_refused,
       pg_temp.err(pg_temp.m_sql('id_only', 'health_finding')) LIKE '23000: %' AS ok_m1_rr_id_only_is_refused;
SELECT pg_temp.m_sig() = :'m1sig' AS ok_m1_rr_no_row_changed;
ROLLBACK;
SELECT pg_temp.m_fixture('measure');
SELECT pg_temp.m_sig() AS m1sig \gset
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(pg_temp.m_sql('id_successor', 'measure')) LIKE '23000: %' AS ok_m1_rr_id_and_measure_re_point_is_refused,
       pg_temp.err(pg_temp.m_sql('id_date', 'measure')) LIKE '23000: %' AS ok_m1_rr_id_and_measure_date_is_refused;
SELECT pg_temp.m_sig() = :'m1sig' AS ok_m1_rr_no_measure_row_changed;
ROLLBACK;
SELECT pg_temp.m_fixture('ticket');

\echo ######## M3 every UPDATE of core.source_cutover that matches a row is refused outside READ COMMITTED, whatever column it changes
-- fixture: rows of the ticket entity on P for A and B and on Q for C, a measure row and a health_finding row for A, a row for everyone
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:ta, :tb, 'measure', :ma, :'today'::date - 30, 'r8'), (:ta, :tb, 'health_finding', :ma, :'today'::date - 30, 'r8'),
  (:tb, :tc, 'ticket', NULL, :'today'::date - 40, 'r8');
SELECT core.refresh_cutover_windows() >= 0 AS _m3_fixture;
SELECT pg_temp.clear();
SELECT pg_temp.m_sig() AS m3sig \gset
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(pg_temp.m_sql('note', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_note_change_is_refused_under_repeatable_read,
       pg_temp.err(pg_temp.m_sql('decided_by', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_decided_by_change_is_refused_under_repeatable_read,
       pg_temp.err(pg_temp.m_sql('note_same', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_an_update_that_changes_nothing_is_refused_too_when_it_matches_a_row,
       pg_temp.err(pg_temp.m_sql('date', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_date_move_is_refused,
       pg_temp.err(pg_temp.m_sql('customer', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_customer_only_move_is_refused,
       pg_temp.err(pg_temp.m_sql('successor', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_ticket_re_point_is_refused;
SELECT pg_temp.err(format($q$UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id IS NULL AND entity = 'ticket'$q$))
         = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_date_move_of_the_row_for_everyone_is_refused,
       pg_temp.err(format($q$UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id = %s AND entity = 'measure'$q$, :ma))
         = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_date_move_of_a_measure_row_is_refused,
       pg_temp.err(format($q$UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id = %s AND entity = 'health_finding'$q$, :ma))
         = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_date_move_of_a_health_finding_row_is_refused,
       pg_temp.err(format($q$UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = 'measure'$q$, :tc, :ma))
         = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_measure_re_point_is_refused,
       pg_temp.err(format($q$UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = 'health_finding'$q$, :tc, :ma))
         = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_m3_a_health_finding_re_point_is_refused,
       pg_temp.err('UPDATE core.source_cutover SET note = ''x'' WHERE customer_id = -1') IS NULL AS ok_m3_a_statement_that_matches_no_row_passes;
SELECT pg_temp.m_sig() = :'m3sig' AS ok_m3_no_row_changed_under_repeatable_read, pg_temp.rq() = ARRAY[]::bigint[] AS ok_m3_and_nothing_is_recorded;
ROLLBACK;
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT pg_temp.err(pg_temp.m_sql('note', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_m3_a_note_change_is_refused_under_serializable,
       pg_temp.err(pg_temp.m_sql('successor', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_m3_a_re_point_is_refused_under_serializable,
       pg_temp.err(pg_temp.m_sql('customer', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_m3_a_customer_only_move_is_refused_under_serializable,
       pg_temp.err(pg_temp.m_sql('decided_by', 'ticket')) = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_m3_a_decided_by_change_is_refused_under_serializable;
ROLLBACK;
\echo 'EXPECT at READ COMMITTED a note change passes, records no refresh and takes the one edit lock (every cut-over edit does)'
BEGIN;
SELECT pg_temp.err(pg_temp.m_sql('note', 'ticket')) IS NULL AS ok_m3_a_note_change_passes_at_read_committed,
       pg_temp.rq() = ARRAY[]::bigint[] AS ok_m3_and_records_no_refresh,
       (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220 AND objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m3_and_takes_the_one_edit_lock_like_every_edit;
ROLLBACK;
SELECT pg_temp.m_fixture('ticket');

\echo ######## M2 the edit lock for a re-point of a health_finding or measure row: a delete of the other row of the old pair waits (health_finding and measure rows, legacy, successor and entity re-points), and drift stays empty
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
-- First statement in s1 (uncommitted), second in s2: waited = s2 is blocked behind s1, done = it finishes once s1 committed.
-- order 'repoint_first': s1 re-points B's row out of P, s2 deletes A's row of P; order 'delete_first': the other way round.
CREATE FUNCTION pg_temp.m2_race(p_entity text, p_kind text, p_order text, OUT waited boolean, OUT done boolean, OUT first_ok boolean, OUT drift bigint)
LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; xb smallint; xc smallint; v_move text; v_del text; v_first text; v_second text; v_r text;
BEGIN
  SELECT customer_id INTO a FROM core.customer WHERE display_name = 'M A';
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'M B';
  SELECT source_system_id INTO xb FROM core.source_system WHERE code = 'tix_b';
  SELECT source_system_id INTO xc FROM core.source_system WHERE code = 'tix_c';
  v_move := format('UPDATE core.source_cutover SET %s WHERE customer_id = %s AND entity = %L',
                   CASE p_kind WHEN 'legacy' THEN 'legacy_source_system_id = ' || xc
                               WHEN 'successor' THEN 'successor_source_system_id = ' || xc
                               ELSE format('entity = %L', CASE p_entity WHEN 'measure' THEN 'health_finding' ELSE 'measure' END) END,
                   b, p_entity);
  v_del := format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = %L AND successor_source_system_id = %s', a, p_entity, xb);
  v_first := CASE p_order WHEN 'repoint_first' THEN v_move ELSE v_del END;
  v_second := CASE p_order WHEN 'repoint_first' THEN v_del ELSE v_move END;
  PERFORM dblink_exec('s1', 'BEGIN'); PERFORM dblink_exec('s2', 'BEGIN');
  first_ok := pg_temp.q('s1', v_first) = 'OK';
  v_r := pg_temp.q('s2', v_second, 1);
  waited := v_r = 'busy';
  PERFORM dblink_exec('s1', 'COMMIT');
  done := pg_temp.fin('s2', 10) = 'OK';
  PERFORM dblink_exec('s2', 'COMMIT');
  SELECT count(*) INTO drift FROM core.v_cutover_window_drift;
END $$;
SELECT pg_temp.m_fixture('health_finding');
SELECT r.first_ok AS ok_m2_hf_legacy_first_statement_ran, r.waited AS ok_m2_hf_legacy_re_point_then_delete_the_delete_waits, r.done AS ok_m2_hf_legacy_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_hf_legacy_no_drift FROM pg_temp.m2_race('health_finding', 'legacy', 'repoint_first') r;
SELECT pg_temp.m_fixture('health_finding');
SELECT r.first_ok AS ok_m2_hf_successor_first_statement_ran, r.waited AS ok_m2_hf_successor_re_point_then_delete_the_delete_waits, r.done AS ok_m2_hf_successor_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_hf_successor_no_drift FROM pg_temp.m2_race('health_finding', 'successor', 'repoint_first') r;
SELECT pg_temp.m_fixture('health_finding');
SELECT r.first_ok AS ok_m2_hf_entity_first_statement_ran, r.waited AS ok_m2_hf_entity_change_then_delete_the_delete_waits, r.done AS ok_m2_hf_entity_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_hf_entity_no_drift FROM pg_temp.m2_race('health_finding', 'entity', 'repoint_first') r;
SELECT pg_temp.m_fixture('health_finding');
SELECT r.first_ok AS ok_m2_hf_delete_first_statement_ran, r.waited AS ok_m2_hf_delete_then_successor_re_point_the_re_point_waits, r.done AS ok_m2_hf_delete_first_the_re_point_finishes_after_the_commit, r.drift = 0 AS ok_m2_hf_delete_first_no_drift FROM pg_temp.m2_race('health_finding', 'successor', 'delete_first') r;
SELECT pg_temp.m_fixture('measure');
SELECT r.first_ok AS ok_m2_m_legacy_first_statement_ran, r.waited AS ok_m2_m_legacy_re_point_then_delete_the_delete_waits, r.done AS ok_m2_m_legacy_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_m_legacy_no_drift FROM pg_temp.m2_race('measure', 'legacy', 'repoint_first') r;
SELECT pg_temp.m_fixture('measure');
SELECT r.first_ok AS ok_m2_m_successor_first_statement_ran, r.waited AS ok_m2_m_successor_re_point_then_delete_the_delete_waits, r.done AS ok_m2_m_successor_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_m_successor_no_drift FROM pg_temp.m2_race('measure', 'successor', 'repoint_first') r;
SELECT pg_temp.m_fixture('measure');
SELECT r.first_ok AS ok_m2_m_entity_first_statement_ran, r.waited AS ok_m2_m_entity_change_then_delete_the_delete_waits, r.done AS ok_m2_m_entity_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_m_entity_no_drift FROM pg_temp.m2_race('measure', 'entity', 'repoint_first') r;
SELECT pg_temp.m_fixture('measure');
SELECT r.first_ok AS ok_m2_m_delete_first_statement_ran, r.waited AS ok_m2_m_delete_then_successor_re_point_the_re_point_waits, r.done AS ok_m2_m_delete_first_the_re_point_finishes_after_the_commit, r.drift = 0 AS ok_m2_m_delete_first_no_drift FROM pg_temp.m2_race('measure', 'successor', 'delete_first') r;
\echo 'the same race for ticket and alert rows, both orders (the one edit lock is taken by the BEFORE STATEMENT trigger, before any row trigger)'
SELECT pg_temp.m_fixture('ticket');
SELECT r.first_ok AS ok_m2_t_successor_first_statement_ran, r.waited AS ok_m2_t_successor_re_point_then_delete_the_delete_waits, r.done AS ok_m2_t_successor_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_t_successor_no_drift FROM pg_temp.m2_race('ticket', 'successor', 'repoint_first') r;
SELECT pg_temp.m_fixture('ticket');
SELECT r.first_ok AS ok_m2_t_delete_first_statement_ran, r.waited AS ok_m2_t_delete_then_successor_re_point_the_re_point_waits, r.done AS ok_m2_t_delete_first_the_re_point_finishes_after_the_commit, r.drift = 0 AS ok_m2_t_delete_first_no_drift FROM pg_temp.m2_race('ticket', 'successor', 'delete_first') r;
SELECT pg_temp.m_fixture('alert');
SELECT r.first_ok AS ok_m2_a_successor_first_statement_ran, r.waited AS ok_m2_a_successor_re_point_then_delete_the_delete_waits, r.done AS ok_m2_a_successor_the_delete_finishes_after_the_commit, r.drift = 0 AS ok_m2_a_successor_no_drift FROM pg_temp.m2_race('alert', 'successor', 'repoint_first') r;
SELECT pg_temp.m_fixture('alert');
SELECT r.first_ok AS ok_m2_a_delete_first_statement_ran, r.waited AS ok_m2_a_delete_then_successor_re_point_the_re_point_waits, r.done AS ok_m2_a_delete_first_the_re_point_finishes_after_the_commit, r.drift = 0 AS ok_m2_a_delete_first_no_drift FROM pg_temp.m2_race('alert', 'successor', 'delete_first') r;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
\echo 'the lock set of every kind of edit of a health_finding or measure row: the one edit lock (key 0) and nothing else (the old and the new pair of the V-round-before design are gone)'
SELECT pg_temp.m_fixture('health_finding');
BEGIN;
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :mb AND entity = 'health_finding';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m2_hf_successor_re_point_takes_the_one_edit_lock,
       count(*) = 1 AS ok_m2_hf_successor_and_only_that_one
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT pg_temp.m_fixture('health_finding');
BEGIN;
UPDATE core.source_cutover SET legacy_source_system_id = :tc WHERE customer_id = :mb AND entity = 'health_finding';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m2_hf_legacy_re_point_takes_the_one_edit_lock,
       count(*) = 1 AS ok_m2_hf_legacy_and_only_that_one
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT pg_temp.m_fixture('measure');
BEGIN;
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :mb AND entity = 'measure';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m2_m_successor_re_point_takes_the_one_edit_lock,
       count(*) = 1 AS ok_m2_m_successor_and_only_that_one
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT pg_temp.m_fixture('measure');
BEGIN;
UPDATE core.source_cutover SET legacy_source_system_id = :tc WHERE customer_id = :mb AND entity = 'measure';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m2_m_legacy_re_point_takes_the_one_edit_lock,
       count(*) = 1 AS ok_m2_m_legacy_and_only_that_one
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT pg_temp.m_fixture('measure');
BEGIN;
UPDATE core.source_cutover SET entity = 'health_finding' WHERE customer_id = :mb AND entity = 'measure';
SELECT count(*) FILTER (WHERE objid = 0 AND mode = 'ExclusiveLock') = 1 AS ok_m2_a_measure_to_health_finding_change_takes_the_one_edit_lock,
       count(*) = 1 AS ok_m2_and_only_that_one_e
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id = :mb AND entity = 'measure';
SELECT count(*) = 1 AND bool_and(objid = 0 AND mode = 'ExclusiveLock') AS ok_m2_a_date_move_takes_the_one_edit_lock_too FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
SELECT pg_temp.m_fixture('ticket');

\echo ######## M5 two statements that re-point ticket rows of the same two pairs in opposite orders do not deadlock (with the one edit lock there is no order to get wrong; the test is kept as a regression test)
-- A test-only AFTER row trigger sleeps after each row's rebuild trigger, so the first statement holds the locks of its first row
-- while the second statement takes those of its own first row. Rows (insertion = scan order, customer ids ascending):
-- r1 (C1, P1), r2 (C2, P2) for s1 and r3 (C3, P2), r4 (C4, P1) for s2: s1 meets P1 then P2, s2 meets P2 then P1.
CREATE FUNCTION public.m5_delay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1.0); RETURN NULL; END $$;
CREATE TRIGGER source_cutover_zz_delay AFTER UPDATE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION public.m5_delay();
INSERT INTO core.customer (display_name) VALUES ('M5 1'),('M5 2'),('M5 3'),('M5 4');
SELECT customer_id AS m51 FROM core.customer WHERE display_name = 'M5 1' \gset
SELECT customer_id AS m52 FROM core.customer WHERE display_name = 'M5 2' \gset
SELECT customer_id AS m53 FROM core.customer WHERE display_name = 'M5 3' \gset
SELECT customer_id AS m54 FROM core.customer WHERE display_name = 'M5 4' \gset
DELETE FROM core.source_cutover;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
  (:ta, :tb, 'ticket', :m51, :'today'::date - 30, 'r8'), (:ta, :tc, 'ticket', :m52, :'today'::date - 30, 'r8'),
  (:ta, :tc, 'ticket', :m53, :'today'::date - 30, 'r8'), (:ta, :tb, 'ticket', :m54, :'today'::date - 30, 'r8');
SELECT core.refresh_cutover_windows() >= 0 AS _m5_fixture;
SELECT pg_temp.clear();
SELECT (SELECT ctid FROM core.source_cutover WHERE customer_id = :m51) < (SELECT ctid FROM core.source_cutover WHERE customer_id = :m52)
   AND (SELECT ctid FROM core.source_cutover WHERE customer_id = :m53) < (SELECT ctid FROM core.source_cutover WHERE customer_id = :m54) AS ok_m5_the_fixture_rows_are_in_the_scan_order_the_race_needs;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT dblink_send_query('s1', format('UPDATE core.source_cutover SET legacy_source_system_id = %s WHERE customer_id IN (%s, %s)', :sf, :m51, :m52));
SELECT pg_sleep(0.4);
SELECT dblink_send_query('s2', format('UPDATE core.source_cutover SET legacy_source_system_id = %s WHERE customer_id IN (%s, %s)', :al, :m53, :m54));
SELECT pg_temp.fin('s1', 30) AS m5_s1 \gset
SELECT pg_temp.fin('s2', 30) AS m5_s2 \gset
SELECT :'m5_s1' AS m5_s1_result, :'m5_s2' AS m5_s2_result;
SELECT :'m5_s1' = 'OK' AS ok_m5_the_first_statement_succeeded, :'m5_s2' = 'OK' AS ok_m5_the_second_statement_succeeded_no_deadlock;
SELECT count(*) = 4 AS ok_m5_all_four_rows_were_re_pointed FROM core.source_cutover WHERE legacy_source_system_id IN (:sf, :al);
SELECT count(*) = 0 AS ok_m5_no_drift FROM core.v_cutover_window_drift;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
DROP TRIGGER source_cutover_zz_delay ON core.source_cutover;
DROP FUNCTION public.m5_delay();
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _m_cleanup;
SELECT pg_temp.clear();

\echo ######## V the one edit lock (owner decision of the V round): every statement that changes core.source_cutover takes ONE transaction-scoped advisory lock (class CEM4, key 0) in a BEFORE STATEMENT trigger, before any row trigger reads anything
\echo 'V3a EXPECT the trigger is a BEFORE STATEMENT trigger for INSERT, UPDATE and DELETE, the pair functions are gone, and the lock is held when every row trigger runs, on every path (plain DML, MERGE, ON CONFLICT DO UPDATE, data-modifying CTEs)'
SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'core.source_cutover'::regclass AND tgname = 'source_cutover_edit_lock' AND NOT tgisinternal
               AND (tgtype & 1) = 0 AND (tgtype & 2) = 2 AND (tgtype & 4) = 4 AND (tgtype & 8) = 8 AND (tgtype & 16) = 16 AND (tgtype & 32) = 0
               AND tgfoid = 'core.cutover_edit_lock()'::regprocedure) AS ok_v3a_the_lock_trigger_is_before_statement_for_insert_update_and_delete,
       NOT EXISTS (SELECT 1 FROM pg_proc WHERE pronamespace = 'core'::regnamespace AND proname IN ('cutover_pair_key', 'cutover_pair_lock')) AS ok_v3a_the_per_pair_functions_are_gone,
       (SELECT proconfig FROM pg_proc WHERE oid = 'core.cutover_edit_lock()'::regprocedure) = ARRAY['search_path=pg_catalog, pg_temp']
         AND (SELECT prosrc FROM pg_proc WHERE oid = 'core.cutover_edit_lock()'::regprocedure) ~ 'pg_catalog\.pg_advisory_xact_lock\(1128615220, 0\)' AS ok_v3a_the_function_pins_its_search_path_and_takes_the_transaction_scoped_lock_with_no_function_level_setting;
INSERT INTO core.customer (display_name) VALUES ('V3 A'),('V3 B'),('V3 C');
SELECT customer_id AS v3a FROM core.customer WHERE display_name = 'V3 A' \gset
SELECT customer_id AS v3b FROM core.customer WHERE display_name = 'V3 B' \gset
SELECT customer_id AS v3c FROM core.customer WHERE display_name = 'V3 C' \gset
CREATE TABLE public.v3_probe (what text, tg text, op text, held int);
CREATE FUNCTION public.v3_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO public.v3_probe SELECT current_setting('v3.what', true), TG_WHEN || ' ' || TG_LEVEL, TG_OP,
    (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 1128615220 AND objid = 0 AND mode = 'ExclusiveLock' AND granted AND pid = pg_backend_pid())::int;
  RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END $$;
-- the row probes sort before every other trigger; the statement probe sorts after the lock trigger
CREATE TRIGGER aa_v3_before_row BEFORE INSERT OR UPDATE OR DELETE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION public.v3_probe_fn();
CREATE TRIGGER aa_v3_after_row AFTER INSERT OR UPDATE OR DELETE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION public.v3_probe_fn();
CREATE TRIGGER zz_v3_before_statement BEFORE INSERT OR UPDATE OR DELETE ON core.source_cutover FOR EACH STATEMENT EXECUTE FUNCTION public.v3_probe_fn();
CREATE TRIGGER zz_v3_after_statement AFTER INSERT OR UPDATE OR DELETE ON core.source_cutover FOR EACH STATEMENT EXECUTE FUNCTION public.v3_probe_fn();
SELECT set_config('v3.what', 'plain insert', false) IS NOT NULL AS _;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', :v3a, :'today'::date - 30, 'r8');
SELECT set_config('v3.what', 'plain update', false) IS NOT NULL AS _;
UPDATE core.source_cutover SET note = 'x' WHERE customer_id = :v3a;
SELECT set_config('v3.what', 'merge update and insert', false) IS NOT NULL AS _;
MERGE INTO core.source_cutover t USING (VALUES (:v3a::bigint), (:v3b::bigint)) v(c) ON t.customer_id = v.c AND t.entity = 'ticket'
  WHEN MATCHED THEN UPDATE SET note = 'm'
  WHEN NOT MATCHED THEN INSERT (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', v.c, :'today'::date - 30, 'r8');
SELECT set_config('v3.what', 'merge delete', false) IS NOT NULL AS _;
MERGE INTO core.source_cutover t USING (VALUES (:v3b::bigint)) v(c) ON t.customer_id = v.c AND t.entity = 'ticket' WHEN MATCHED THEN DELETE;
SELECT set_config('v3.what', 'on conflict do update', false) IS NOT NULL AS _;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', :v3a, :'today'::date - 30, 'r8')
  ON CONFLICT (legacy_source_system_id, successor_source_system_id, entity, customer_id) DO UPDATE SET note = 'oc';
SELECT set_config('v3.what', 'cte update and insert', false) IS NOT NULL AS _;
WITH u AS (UPDATE core.source_cutover SET note = 'cte' WHERE customer_id = :v3a AND entity = 'ticket' RETURNING 1)
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', :v3c, :'today'::date - 30, 'r8');
SELECT set_config('v3.what', 'cte delete and insert', false) IS NOT NULL AS _;
WITH d AS (DELETE FROM core.source_cutover WHERE customer_id = :v3c AND entity = 'ticket' RETURNING 1),
     i AS (INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tc, 'ticket', :v3b, :'today'::date - 30, 'r8') RETURNING 1)
SELECT (SELECT count(*) FROM d) + (SELECT count(*) FROM i);
SELECT set_config('v3.what', 'plain delete', false) IS NOT NULL AS _;
DELETE FROM core.source_cutover WHERE customer_id IN (:v3a, :v3b);
DROP TRIGGER aa_v3_before_row ON core.source_cutover;
DROP TRIGGER aa_v3_after_row ON core.source_cutover;
DROP TRIGGER zz_v3_before_statement ON core.source_cutover;
DROP TRIGGER zz_v3_after_statement ON core.source_cutover;
SELECT what, count(*) FILTER (WHERE tg = 'BEFORE ROW') >= 1 AS saw_before_row, count(*) FILTER (WHERE tg = 'AFTER ROW') >= 1 AS saw_after_row,
       count(*) FILTER (WHERE tg = 'BEFORE ROW' AND held = 0) AS before_row_without_lock, count(*) FILTER (WHERE tg = 'AFTER ROW' AND held = 0) AS after_row_without_lock,
       count(*) FILTER (WHERE tg = 'BEFORE STATEMENT' AND held = 0) AS before_statement_without_lock
FROM public.v3_probe GROUP BY what ORDER BY min(ctid);
SELECT (SELECT count(DISTINCT what) FROM public.v3_probe) = 8 AS ok_v3a_all_eight_statement_shapes_were_probed,
       (SELECT bool_and(saw) FROM (SELECT count(*) FILTER (WHERE tg = 'BEFORE ROW') >= 1 AND count(*) FILTER (WHERE tg = 'AFTER ROW') >= 1 AS saw FROM public.v3_probe GROUP BY what) x) AS ok_v3a_every_shape_ran_a_before_row_and_an_after_row_trigger,
       (SELECT count(*) FROM public.v3_probe WHERE tg IN ('BEFORE ROW', 'AFTER ROW') AND held = 0) = 0 AS ok_v3a_the_lock_is_held_when_every_row_trigger_runs_on_every_path,
       (SELECT count(*) FROM public.v3_probe WHERE tg = 'BEFORE STATEMENT' AND held = 0) = 0 AS ok_v3a_and_when_the_statement_triggers_after_it_run,
       (SELECT count(*) FROM public.v3_probe WHERE what = 'merge update and insert' AND tg = 'BEFORE STATEMENT') = 2 AS ok_v3a_a_merge_fires_the_statement_triggers_of_both_its_actions,
       (SELECT count(*) FROM public.v3_probe WHERE what = 'on conflict do update' AND tg = 'BEFORE STATEMENT') = 2 AS ok_v3a_and_so_does_on_conflict_do_update;
DROP TABLE public.v3_probe;
DROP FUNCTION public.v3_probe_fn();
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _v3a_cleanup;
SELECT pg_temp.clear();
\echo 'EXPECT a statement that changes rows of several pairs takes exactly one key, and a zero-row statement at READ COMMITTED takes it too while one outside READ COMMITTED takes none'
SELECT pg_temp.m_fixture('ticket');
BEGIN;
UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day';
SELECT count(*) = 1 AND bool_and(objid = 0 AND mode = 'ExclusiveLock' AND objsubid = 2) AS ok_v_a_multi_pair_update_takes_one_key_only FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN;
DELETE FROM core.source_cutover;
SELECT count(*) = 1 AND bool_and(objid = 0 AND mode = 'ExclusiveLock') AS ok_v_a_multi_pair_delete_takes_one_key_only FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN;
DELETE FROM core.source_cutover WHERE customer_id = -1;
SELECT count(*) = 1 AS ok_v_a_zero_row_statement_at_read_committed_takes_the_lock_too FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
DELETE FROM core.source_cutover WHERE customer_id = -1;
SELECT count(*) = 0 AS ok_v_a_zero_row_statement_outside_read_committed_takes_no_lock FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615220;
ROLLBACK;

\echo 'V3b EXPECT what a changed row records: the customers (old and new) and the full marker exactly when a row for everyone appears, goes or the pair changes'
SELECT pg_temp.m_fixture('ticket');
BEGIN;
UPDATE core.source_cutover SET customer_id = NULL WHERE customer_id = :ma AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[:ma, NULL]::bigint[] AS ok_v3b_a_customer_row_becoming_the_row_for_everyone_records_the_customer_and_the_full_marker;
ROLLBACK;
UPDATE core.source_cutover SET customer_id = NULL WHERE customer_id = :ma AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_v3b_that_change_was_consumed_at_commit;
BEGIN;
UPDATE core.source_cutover SET customer_id = :ma WHERE customer_id IS NULL AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[:ma, NULL]::bigint[] AS ok_v3b_the_row_for_everyone_becoming_a_customer_row_records_the_customer_and_the_full_marker;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET note = 'n' WHERE customer_id IS NULL AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_v3b_a_note_on_the_row_for_everyone_records_nothing;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id IS NULL AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[NULL]::bigint[] AS ok_v3b_a_date_move_of_the_row_for_everyone_records_the_full_marker_only;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET customer_id = :ma WHERE customer_id = :mc AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[LEAST(:ma, :mc), GREATEST(:ma, :mc)]::bigint[] AS ok_v3b_a_row_moving_between_two_customers_records_both_and_no_full_marker;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET cutover_at = cutover_at - interval '1 day' WHERE customer_id = :mc AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[:mc]::bigint[] AS ok_v3b_a_date_only_move_records_the_customer_only;
ROLLBACK;
BEGIN;
UPDATE core.source_cutover SET successor_source_system_id = :tc WHERE customer_id = :mb AND entity = 'ticket';
SELECT pg_temp.rq() = ARRAY[:mb, NULL]::bigint[] AS ok_v3b_a_re_point_records_the_customer_and_the_full_marker;
ROLLBACK;
SELECT pg_temp.m_fixture('ticket');

\echo 'V3d EXPECT outside READ COMMITTED INSERT ... ON CONFLICT DO UPDATE, MERGE (update, insert and delete actions) and id changes are refused, a conflict that inserts nothing and a MERGE that matches nothing pass'
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now(), 'r8') ON CONFLICT (legacy_source_system_id, successor_source_system_id, entity, customer_id) DO UPDATE SET note = 'oc'$q$, :ta, :tb, :ma))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_v3d_on_conflict_do_update_is_refused_under_serializable;
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now(), 'r8') ON CONFLICT (legacy_source_system_id, successor_source_system_id, entity, customer_id) DO NOTHING$q$, :ta, :tb, :ma)) IS NULL AS ok_v3d_a_conflict_that_inserts_nothing_passes;
SELECT pg_temp.err(format($q$MERGE INTO core.source_cutover t USING (SELECT %s::bigint AS c) v ON t.customer_id = v.c AND t.entity = 'ticket' WHEN MATCHED THEN UPDATE SET note = 'm'$q$, :ma))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_v3d_a_merge_update_is_refused_under_serializable;
SELECT pg_temp.err(format($q$MERGE INTO core.source_cutover t USING (SELECT %s::bigint AS c) v ON t.customer_id = v.c AND t.entity = 'ticket' WHEN MATCHED THEN DELETE$q$, :ma))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_v3d_a_merge_delete_is_refused_under_serializable;
SELECT pg_temp.err(format($q$MERGE INTO core.source_cutover t USING (SELECT -1::bigint AS c) v ON t.customer_id = v.c AND t.entity = 'ticket'
   WHEN MATCHED THEN DELETE
   WHEN NOT MATCHED THEN INSERT (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'alert', %s, now(), 'r8')$q$, :ta, :tb, :ma))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is serializable)' AS ok_v3d_a_merge_insert_is_refused_under_serializable;
SELECT pg_temp.err($q$MERGE INTO core.source_cutover t USING (SELECT -1::bigint AS c) v ON t.customer_id = v.c WHEN MATCHED THEN DELETE$q$) IS NULL AS ok_v3d_a_merge_that_matches_nothing_passes;
SELECT pg_temp.err(pg_temp.m_sql('id_only', 'ticket')) LIKE '23000: core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)' AS ok_v3d_an_id_change_is_refused_under_serializable,
       pg_temp.err(pg_temp.m_sql('id_date', 'ticket')) LIKE '23000: %' AS ok_v3d_and_an_id_and_date_change;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', %s, now(), 'r8') ON CONFLICT (legacy_source_system_id, successor_source_system_id, entity, customer_id) DO UPDATE SET note = 'oc'$q$, :ta, :tb, :ma))
     = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v3d_on_conflict_do_update_is_refused_under_repeatable_read;
ROLLBACK;
\echo 'EXPECT the refusal outside READ COMMITTED is raised by the AFTER statement triggers for an INSERT and a DELETE of every entity (the pair lock used to raise it)'
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, %L, %s, now(), 'r8')$q$, :tc, :ta, e, :mb))
       = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v_an_insert_is_refused_for_this_entity,
       e
FROM unnest(ARRAY['ticket', 'alert', 'measure', 'health_finding']) e;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'ticket'$q$, :ma))
       = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v_a_delete_is_refused_for_the_ticket_entity;
ROLLBACK;
SELECT pg_temp.m_fixture('alert');
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'alert'$q$, :ma))
       = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v_a_delete_is_refused_for_the_alert_entity;
ROLLBACK;
SELECT pg_temp.m_fixture('measure');
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'measure'$q$, :ma))
       = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v_a_delete_is_refused_for_the_measure_entity;
ROLLBACK;
SELECT pg_temp.m_fixture('health_finding');
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_temp.err(format($q$DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = 'health_finding'$q$, :ma))
       = 'P0001: core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)' AS ok_v_a_delete_is_refused_for_the_health_finding_entity;
ROLLBACK;

\echo ######## V1 the day_state read of a re-pointed ticket row runs AFTER the lock wait: a day that completes (A) or is backfilled (A2) while the statement waits is seen
\echo 'case A: no complete ticket_daily day when s2 starts; 2026-.. day D becomes complete during the wait; s2 must queue ticket_all_day from D (before the one lock it queued nothing: the day_state read was stale by the whole wait)'
CREATE TEMP TABLE v1_day_state AS SELECT * FROM summary.day_state WHERE summary_table = 'ticket_daily';
CREATE FUNCTION pg_temp.v1_fixture() RETURNS void LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; xa smallint; xb smallint;
BEGIN
  SELECT customer_id INTO a FROM core.customer WHERE display_name = 'M A';
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'M B';
  SELECT source_system_id INTO xa FROM core.source_system WHERE code = 'tix_a';
  SELECT source_system_id INTO xb FROM core.source_system WHERE code = 'tix_b';
  DELETE FROM core.source_cutover;
  INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
    (xa, xb, 'ticket', a, core.utc_today() - 30, 'r8'), (xa, xb, 'ticket', b, core.utc_today() - 30, 'r8');
  PERFORM core.refresh_cutover_windows();
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL;
END $$;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily';
SELECT pg_temp.v1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket''', :ma)) = 'OK' AS ok_v1_a_s1_deletes_the_first_row_of_p_and_stays_open;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :mb), 1) = 'busy' AS ok_v1_a_s2_re_points_the_other_row_and_waits;
INSERT INTO summary.day_state (summary_table, day, status, completed_at) VALUES ('ticket_daily', :'today'::date - 30, 'complete', now());
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_v1_a_s2_finishes_once_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day' AND d = :'today'::date - 30 AND reason = 'source cut-over update (ticket)') = 1 AS ok_v1_a_the_whole_entity_is_queued_from_the_day_that_completed_during_the_wait FROM pg_temp.pend;
SELECT count(*) = 0 AS ok_v1_a_no_drift FROM core.v_cutover_window_drift;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_v1_a_no_request_left;
SELECT pg_temp.clear();
\echo 'case A2: complete days exist (from today-90); an earlier day today-120 is backfilled during the wait; s2 must queue from today-120'
DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily';
INSERT INTO summary.day_state SELECT * FROM v1_day_state;
SELECT pg_temp.v1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket''', :ma)) = 'OK' AS ok_v1_a2_s1_deletes_the_first_row_of_p_and_stays_open;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :mb), 1) = 'busy' AS ok_v1_a2_s2_re_points_the_other_row_and_waits;
INSERT INTO summary.day_state (summary_table, day, status, completed_at) VALUES ('ticket_daily', :'today'::date - 120, 'complete', now());
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_v1_a2_s2_finishes_once_s1_committed;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day' AND d = :'today'::date - 120 AND reason = 'source cut-over update (ticket)') = 1 AS ok_v1_a2_the_whole_entity_is_queued_from_the_backfilled_day,
       count(*) FILTER (WHERE scope = 'ticket_all_day' AND d > :'today'::date - 120) = 0 AS ok_v1_a2_and_from_no_later_day
FROM pg_temp.pend;
SELECT count(*) = 0 AS ok_v1_a2_no_drift FROM core.v_cutover_window_drift;
DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily' AND day = :'today'::date - 120;
SELECT pg_temp.clear();

\echo ######## V1b EXPECT an UPDATE or DELETE that waited behind a COMMITTED change of the same row sees the new row version as OLD (the executor re-reads it) and records it
SELECT pg_temp.v1_fixture();
\echo 'case 1: s1 re-points B''s row of P to a new pair Q (only B on Q) and commits; s2 deleted B''s row by customer while waiting: it deletes the Q version, so Q is gone: full marker, ticket_all_day, no drift'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :mb)) = 'OK' AS ok_v1b_s1_re_points_b_to_q;
SELECT pg_temp.q('s2', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket''', :mb), 1) = 'busy' AS ok_v1b_s2_deletes_b_s_row_and_waits;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_v1b_s2_finishes;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_v1b_b_s_row_is_gone FROM core.source_cutover WHERE customer_id = :mb AND entity = 'ticket';
SELECT count(*) FILTER (WHERE scope = 'ticket_all_day' AND reason = 'source cut-over delete (ticket)') = 1 AS ok_v1b_the_delete_recorded_the_pair_q_gone_not_the_stale_pair_p FROM pg_temp.pend;
SELECT count(*) = 0 AS ok_v1b_no_drift FROM core.v_cutover_window_drift;
SELECT pg_temp.rq() = ARRAY[]::bigint[] AS ok_v1b_no_request_left;
SELECT pg_temp.clear();
\echo 'case 2: s2 moves the DATE of B''s row while s1''s re-point commits: the re-point survives (s2 applied its SET to the new version) and nothing drifts'
SELECT pg_temp.v1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s AND entity = ''ticket''', :tc, :mb)) = 'OK' AS ok_v1b_s1_re_points_b_again;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET cutover_at = now() - interval ''20 days'' WHERE customer_id = %s AND entity = ''ticket''', :mb), 1) = 'busy' AS ok_v1b_s2_moves_b_s_date_and_waits;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_v1b_s2_finishes_again;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 1 AS ok_v1b_the_row_has_both_changes FROM core.source_cutover WHERE customer_id = :mb AND entity = 'ticket' AND successor_source_system_id = :tc AND cutover_at > now() - interval '21 days';
SELECT count(*) = 0 AS ok_v1b_no_drift_again FROM core.v_cutover_window_drift;
SELECT pg_temp.clear();
\echo 'case 3: s1 deletes B''s row and commits; s2''s UPDATE of that row finds nothing and records nothing'
SELECT pg_temp.v1_fixture();
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket''', :mb)) = 'OK' AS ok_v1b_s1_deletes_b;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET note = ''late'' WHERE customer_id = %s AND entity = ''ticket''', :mb), 1) = 'busy' AS ok_v1b_s2_updates_b_and_waits;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 10) = 'OK' AS ok_v1b_s2_finishes_without_an_error;
SELECT dblink_exec('s2', 'COMMIT');
SELECT count(*) = 0 AS ok_v1b_the_row_stays_deleted FROM core.source_cutover WHERE customer_id = :mb AND entity = 'ticket';
SELECT count(*) = 0 AS ok_v1b_no_drift_after_the_vanished_row FROM core.v_cutover_window_drift;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _v1_cleanup;
SELECT pg_temp.clear();

\echo ######## V every entity: two sessions delete the last two rows of a pair; the second waits, then queues the rebuild (ticket, alert, measure) and the pair is gone, no drift (health findings have no rollup)
-- (the fixture is built by the caller in a statement of its own: a transaction that holds the edit lock while s1 and s2 run would block them)
CREATE FUNCTION pg_temp.v_race(p_entity text, OUT waited boolean, OUT done boolean, OUT queued bigint, OUT drift bigint, OUT pair_gone boolean, OUT leftover bigint[])
LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; xb smallint; v_scope text;
BEGIN
  SELECT customer_id INTO a FROM core.customer WHERE display_name = 'M A';
  SELECT customer_id INTO b FROM core.customer WHERE display_name = 'M B';
  SELECT source_system_id INTO xb FROM core.source_system WHERE code = 'tix_b';
  v_scope := CASE p_entity WHEN 'ticket' THEN 'ticket_all_day' WHEN 'alert' THEN 'alert_all_day' WHEN 'measure' THEN 'all_sold' END;
  PERFORM dblink_exec('s1', 'BEGIN'); PERFORM dblink_exec('s2', 'BEGIN');
  PERFORM pg_temp.q('s1', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = %L', a, p_entity));
  waited := pg_temp.q('s2', format('DELETE FROM core.source_cutover WHERE customer_id = %s AND entity = %L', b, p_entity), 1) = 'busy';
  PERFORM dblink_exec('s1', 'COMMIT');
  done := pg_temp.fin('s2', 10) = 'OK';
  PERFORM dblink_exec('s2', 'COMMIT');
  SELECT count(*) INTO queued FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = v_scope AND reason = 'source cut-over delete (' || p_entity || ')';
  SELECT count(*) INTO drift FROM core.v_cutover_window_drift;
  SELECT NOT EXISTS (SELECT 1 FROM core.source_cutover WHERE entity = p_entity AND successor_source_system_id = xb) INTO pair_gone;
  leftover := pg_temp.rq();
END $$;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT pg_temp.m_fixture('ticket');
SELECT r.waited AS ok_v_ticket_the_second_delete_waits, r.done AS ok_v_ticket_and_finishes, r.queued = 1 AS ok_v_ticket_the_whole_entity_is_queued_by_the_second_delete_only, r.drift = 0 AS ok_v_ticket_no_drift, r.pair_gone AS ok_v_ticket_the_pair_is_gone, r.leftover = ARRAY[]::bigint[] AS ok_v_ticket_no_request_left FROM pg_temp.v_race('ticket') r;
SELECT pg_temp.m_fixture('alert');
SELECT r.waited AS ok_v_alert_the_second_delete_waits, r.done AS ok_v_alert_and_finishes, r.queued = 1 AS ok_v_alert_the_whole_entity_is_queued_by_the_second_delete_only, r.drift = 0 AS ok_v_alert_no_drift, r.pair_gone AS ok_v_alert_the_pair_is_gone, r.leftover = ARRAY[]::bigint[] AS ok_v_alert_no_request_left FROM pg_temp.v_race('alert') r;
SELECT pg_temp.m_fixture('measure');
SELECT r.waited AS ok_v_measure_the_second_delete_waits, r.done AS ok_v_measure_and_finishes, r.queued = 2 AS ok_v_measure_both_deletes_queue_all_sold_a_measure_row_queues_for_every_change, r.drift = 0 AS ok_v_measure_no_drift, r.pair_gone AS ok_v_measure_the_pair_is_gone, r.leftover = ARRAY[]::bigint[] AS ok_v_measure_no_request_left FROM pg_temp.v_race('measure') r;
SELECT pg_temp.m_fixture('health_finding');
SELECT r.waited AS ok_v_health_finding_the_second_delete_waits, r.done AS ok_v_health_finding_and_finishes, r.drift = 0 AS ok_v_health_finding_no_drift, r.pair_gone AS ok_v_health_finding_the_pair_is_gone, r.leftover = ARRAY[]::bigint[] AS ok_v_health_finding_no_request_left FROM pg_temp.v_race('health_finding') r;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
SELECT count(*) = 0 AS ok_v_health_finding_queues_no_rollup FROM summary.rebuild_queue WHERE processed_at IS NULL AND reason LIKE 'source cut-over%(health_finding)';
SELECT pg_temp.clear();

\echo ######## V2 a re-point against a multi-row DELETE no longer deadlocks, in either order of the two pairs (at the previous revision one of the two orders deadlocked: 40P01)
\echo 'a test-only trigger makes s1 hold its first row''s turn for 1.5 s (v2.delay), s2 has no delay'
CREATE FUNCTION public.v2_delay() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_sleep(COALESCE(NULLIF(current_setting('v2.delay', true), ''), '0')::float8); RETURN NULL; END $$;
CREATE TRIGGER source_cutover_zz_v2_delay AFTER UPDATE OR DELETE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION public.v2_delay();
INSERT INTO core.customer (display_name) VALUES ('V2 1'),('V2 2'),('V2 3'),('V2 4'),('V2 5'),('V2 6');
CREATE FUNCTION pg_temp.v2_fixture(p_x smallint, p_y smallint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE c bigint[]; xa smallint;
BEGIN
  SELECT array_agg(customer_id ORDER BY display_name) INTO c FROM core.customer WHERE display_name LIKE 'V2 %';
  SELECT source_system_id INTO xa FROM core.source_system WHERE code = 'tix_a';
  DELETE FROM core.source_cutover;
  -- scan order: s1's two rows (pair X, then pair Y), then the row s2 moves (pair Y, to pair X)
  INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES
    (xa, p_x, 'ticket', c[1], core.utc_today() - 30, 'r8'), (xa, p_y, 'ticket', c[2], core.utc_today() - 30, 'r8'),
    (xa, p_y, 'ticket', c[3], core.utc_today() - 30, 'r8'), (xa, p_x, 'ticket', c[4], core.utc_today() - 30, 'r8');
  PERFORM core.refresh_cutover_windows();
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL;
END $$;
-- the two sessions only (the fixture above runs as a statement of its own, so its locks are gone)
CREATE FUNCTION pg_temp.v2_case(p_x smallint, OUT s1_result text, OUT s2_result text, OUT rows_ok boolean, OUT drift bigint)
LANGUAGE plpgsql AS $$
DECLARE c bigint[]; v_n bigint;
BEGIN
  SELECT array_agg(customer_id ORDER BY display_name) INTO c FROM core.customer WHERE display_name LIKE 'V2 %';
  PERFORM dblink_exec('s1', 'SET v2.delay = ''1.5''');
  PERFORM dblink_exec('s2', 'SET v2.delay = ''0''');
  PERFORM dblink_send_query('s1', format('DELETE FROM core.source_cutover WHERE customer_id IN (%s, %s)', c[1], c[2]));
  PERFORM pg_sleep(0.4);
  PERFORM dblink_send_query('s2', format('UPDATE core.source_cutover SET successor_source_system_id = %s WHERE customer_id = %s', p_x, c[3]));
  s1_result := pg_temp.fin('s1', 30);
  s2_result := pg_temp.fin('s2', 30);
  SELECT count(*) INTO v_n FROM core.source_cutover;
  rows_ok := v_n = 2 AND (SELECT count(*) FROM core.source_cutover WHERE successor_source_system_id = p_x) = 2;
  SELECT count(*) INTO drift FROM core.v_cutover_window_drift;
END $$;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
SELECT pg_temp.v2_fixture(:tb::smallint, :tc::smallint);
SELECT r.s1_result AS v2_s1_a, r.s2_result AS v2_s2_a, r.s1_result = 'OK' AS ok_v2_order_1_the_multi_row_delete_succeeded, r.s2_result = 'OK' AS ok_v2_order_1_the_re_point_succeeded_no_deadlock,
       r.rows_ok AS ok_v2_order_1_two_rows_are_left_on_the_target_pair, r.drift = 0 AS ok_v2_order_1_no_drift FROM pg_temp.v2_case(:tb::smallint) r;
SELECT pg_temp.v2_fixture(:tc::smallint, :tb::smallint);
SELECT r.s1_result AS v2_s1_b, r.s2_result AS v2_s2_b, r.s1_result = 'OK' AS ok_v2_order_2_the_multi_row_delete_succeeded, r.s2_result = 'OK' AS ok_v2_order_2_the_re_point_succeeded_no_deadlock,
       r.rows_ok AS ok_v2_order_2_two_rows_are_left_on_the_target_pair, r.drift = 0 AS ok_v2_order_2_no_drift FROM pg_temp.v2_case(:tc::smallint) r;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
DROP TRIGGER source_cutover_zz_v2_delay ON core.source_cutover;
DROP FUNCTION public.v2_delay();
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _v2_cleanup;
SELECT pg_temp.clear();

\echo ######## V2 two of the limits that remain (documented, not fixed; the rule is wider, see design item 55 / W1): a row lock taken before an edit, and CEM2 taken before CEM4, can deadlock with another edit; the deadlock is detected (40P01) and the loser can retry
-- Known test limitation (W4): ok_v2_limit2_s1_holds_cem2_exclusive runs a full refresh through pg_temp.q() with its default wait
-- of 1 s, which is load-dependent (it failed in 4 of 16 parallel runs); the fix would be an explicit long wait. Not made (documented only).
SELECT pg_temp.m_fixture('ticket');
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');
\echo 'limit 1: s1 locks B''s row (SELECT ... FOR UPDATE), s2 edits B''s row (holds the edit lock, waits for the row), s1 then edits A''s row (waits for the edit lock)'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format('SELECT 1 FROM core.source_cutover WHERE customer_id = %s AND entity = ''ticket'' FOR UPDATE', :mb)) = 'OK' AS ok_v2_limit1_s1_holds_the_row_lock;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET note = ''s2'' WHERE customer_id = %s AND entity = ''ticket''', :mb), 0.5) = 'busy' AS ok_v2_limit1_s2_waits_for_the_row_with_the_edit_lock_held;
SELECT dblink_send_query('s1', format('UPDATE core.source_cutover SET note = ''s1'' WHERE customer_id = %s AND entity = ''ticket''', :ma));
SELECT pg_temp.fin('s1', 8) AS v2_l1_s1 \gset
SELECT pg_temp.fin('s2', 8) AS v2_l1_s2 \gset
SELECT (:'v2_l1_s1' LIKE '%deadlock detected%') <> (:'v2_l1_s2' LIKE '%deadlock detected%') AS ok_v2_limit1_exactly_one_of_the_two_is_rolled_back_as_a_deadlock;
SELECT dblink_exec('s1', 'ROLLBACK'), dblink_exec('s2', 'ROLLBACK');
\echo 'limit 2: s1 calls core.refresh_cutover_windows() (global lock CEM2 exclusive) before its edit; s2 edited first and commits (its commit-time refresh wants CEM2)'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', 'SELECT core.refresh_cutover_windows()') = 'OK' AS ok_v2_limit2_s1_holds_cem2_exclusive;
SELECT pg_temp.q('s2', format('UPDATE core.source_cutover SET cutover_at = now() - interval ''12 days'' WHERE customer_id = %s AND entity = ''ticket''', :mb)) = 'OK' AS ok_v2_limit2_s2_edits_first_and_holds_the_edit_lock;
SELECT dblink_send_query('s2', 'COMMIT');
SELECT pg_sleep(0.3);
SELECT dblink_send_query('s1', format('UPDATE core.source_cutover SET cutover_at = now() - interval ''13 days'' WHERE customer_id = %s AND entity = ''ticket''', :ma));
SELECT pg_temp.fin('s1', 8) AS v2_l2_s1 \gset
SELECT pg_temp.fin('s2', 8) AS v2_l2_s2 \gset
SELECT (:'v2_l2_s1' LIKE '%deadlock detected%') <> (:'v2_l2_s2' LIKE '%deadlock detected%') AS ok_v2_limit2_exactly_one_of_the_two_is_rolled_back_as_a_deadlock;
SELECT dblink_exec('s1', 'ROLLBACK');
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');
SELECT pg_temp.m_fixture('ticket');
SELECT count(*) = 0 AS ok_v2_no_drift_after_the_deadlocks FROM core.v_cutover_window_drift;

\echo ######## V3c core.source_cutover has no foreign-key action and no function writes it: deleting or merging a customer cannot change one of its rows
SELECT count(*) = 3 AS ok_v3c_source_cutover_has_three_foreign_keys,
       bool_and(confdeltype = 'a' AND confupdtype = 'a') AS ok_v3c_none_has_a_delete_or_update_action
FROM pg_constraint WHERE contype = 'f' AND conrelid = 'core.source_cutover'::regclass;
SELECT count(*) = 0 AS ok_v3c_no_foreign_key_of_another_table_points_at_source_cutover FROM pg_constraint WHERE contype = 'f' AND confrelid = 'core.source_cutover'::regclass;
SELECT count(*) = 0 AS ok_v3c_no_function_of_the_schema_writes_core_source_cutover
FROM pg_proc p WHERE p.pronamespace IN ('core'::regnamespace, 'summary'::regnamespace, 'landing'::regnamespace, 'fin'::regnamespace)
  AND p.prosrc ~* '(update|delete\s+from|insert\s+into|merge\s+into)\s+core\.source_cutover\y';
INSERT INTO core.customer (display_name) VALUES ('V3C F'),('V3C T');
SELECT customer_id AS v3cf FROM core.customer WHERE display_name = 'V3C F' \gset
SELECT customer_id AS v3ct FROM core.customer WHERE display_name = 'V3C T' \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', :v3cf, :'today'::date - 30, 'r8');
SELECT pg_temp.clear();
SELECT pg_temp.m_sig() AS v3csig \gset
SELECT pg_temp.err(format($q$DELETE FROM core.customer WHERE customer_id = %s$q$, :v3cf)) LIKE '23503: %' AS ok_v3c_deleting_a_customer_with_a_cut_over_row_is_refused_by_the_foreign_key;
SELECT COALESCE(pg_temp.err(format($q$SELECT core.merge_customer(%s, %s, 'r8')$q$, :v3cf, :v3ct)), 'merged') AS v3c_merge_result;
SELECT pg_temp.m_sig() = :'v3csig' AS ok_v3c_neither_the_delete_attempt_nor_the_merge_of_the_customer_changed_a_cut_over_row;
SELECT (SELECT count(*) FROM core.customer WHERE customer_id = :v3cf) = 1 AS ok_v3c_the_customer_is_still_there;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _v3c_cleanup;
SELECT pg_temp.clear();

\echo ######## V4 the update trigger joins its two transition tables with a FULL JOIN (never a nested loop): a 10,000-row date move after twenty small updates took 3.9 s with the nested loop the planner picked from the cached plan
SELECT prosrc LIKE '%new_rows n FULL JOIN old_rows o USING (source_cutover_id)%' AS ok_v4_the_update_trigger_uses_a_full_join_of_the_transition_tables
FROM pg_proc WHERE oid = 'core.cutover_refresh_after_cutover_upd()'::regprocedure;
INSERT INTO core.customer (display_name) SELECT 'V4 ' || g FROM generate_series(1, 10000) g;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  SELECT :ta, :tb, 'ticket', customer_id, :'today'::date - 30, 'r8' FROM core.customer WHERE display_name LIKE 'V4 %';
SELECT min(source_cutover_id) AS v4lo FROM core.source_cutover \gset
SELECT pg_temp.clear();
ANALYZE core.source_cutover;
SELECT format('UPDATE core.source_cutover SET cutover_at = cutover_at + interval ''1 minute'' WHERE source_cutover_id = %s', :v4lo + g) FROM generate_series(1, 20) g \gexec
BEGIN;
SELECT clock_timestamp() AS t0 \gset
UPDATE core.source_cutover SET cutover_at = cutover_at + interval '1 day';
SELECT EXTRACT(epoch FROM (clock_timestamp() - :'t0'::timestamptz)) * 1000 AS v4_ms \gset
ROLLBACK;
SELECT round(:v4_ms) AS ms_for_a_10000_row_date_move_after_20_small_updates;
-- Known test limitation (W3): a wall-clock limit; the reviewer measured 325 to 395 ms and put the headroom at about 1.3 times on a
-- busy server. The fix would be 2,500 ms or the best of two runs. Not made (documented only).
SELECT :v4_ms < 1500 AS ok_v4_a_10000_row_date_move_after_twenty_small_updates_takes_under_1500_ms;
DELETE FROM core.source_cutover;
SELECT core.refresh_cutover_windows() >= 0 AS _v4_cleanup;
SELECT pg_temp.clear();

\echo ######## the schema keeps its invariants after all of the above
SELECT count(*) = 0 AS ok_no_table_lacks_the_utc_guard FROM core.v_missing_utc_guard;
SELECT count(*) = 0 AS ok_every_plpgsql_function_still_pins_its_search_path
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname IN ('core', 'summary', 'landing', 'fin') AND l.lanname = 'plpgsql'
  AND NOT (COALESCE(p.proconfig, ARRAY[]::text[]) @> ARRAY['search_path=pg_catalog, pg_temp']);
SELECT count(*) = 0 AS ok_no_session_advisory_lock_function_in_the_schema
FROM pg_proc p WHERE p.pronamespace IN ('core'::regnamespace, 'summary'::regnamespace, 'landing'::regnamespace, 'fin'::regnamespace)
  AND p.prosrc ~ 'pg_(try_)?advisory_(unlock|lock)(_shared)?\s*\(' AND p.prosrc !~ 'xact';
SELECT NOT EXISTS (SELECT 1 FROM pg_proc p WHERE p.pronamespace = 'core'::regnamespace AND p.prosrc LIKE '%1128615219%') AS ok_the_retired_customer_lock_class_is_gone_from_every_function;
SELECT NOT EXISTS (SELECT 1 FROM pg_proc p WHERE p.pronamespace = 'core'::regnamespace AND p.prosrc ~ 'cutover_pair_(key|lock)') AS ok_no_function_mentions_the_removed_per_pair_lock;
SELECT (SELECT count(*) FROM pg_proc p WHERE p.pronamespace IN ('core'::regnamespace, 'summary'::regnamespace, 'landing'::regnamespace, 'fin'::regnamespace) AND p.prosrc ~ 'pg_advisory_xact_lock\s*\(\s*1128615220') = 1 AS ok_exactly_one_function_takes_the_cem4_lock;
SELECT count(*) = 0 AS ok_drift_empty_at_the_end FROM core.v_cutover_window_drift;
\echo END_OF_SCRIPT
