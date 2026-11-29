-- Round 7 slice G (third cold review, items F2, F6, F7 merge_customer, F8 share tolerance and feed health): run against a
-- fresh database loaded with the schema, session in UTC. It builds its own data. dblink is created here, in the TEST
-- database only; the two-session items need it. Autocommit mode on purpose: fixtures the second session must see are
-- committed.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round7_guards.sql
-- Every "ok_*" column must be true. An expected failure is asserted through pg_temp.err() by SQLSTATE and message.
\set ON_ERROR_STOP 0
\set VERBOSITY terse
\pset footer off
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  BEGIN
    EXECUTE p_sql;
    RAISE EXCEPTION 'statement did not fail' USING ERRCODE = 'ZZ001';
  EXCEPTION WHEN OTHERS THEN
    IF SQLSTATE = 'ZZ001' THEN RETURN 'none'; END IF;
    RETURN SQLSTATE || ' ' || SQLERRM;
  END;
END $$;

-- pg_temp.fin(conn, wait): waits up to wait seconds for the statement sent on conn; 'busy' when it is still running,
-- else 'ok' or the error message the session reported (all pending results are drained).
CREATE FUNCTION pg_temp.fin(p_conn text, p_wait float8 DEFAULT 1.0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_t timestamptz := clock_timestamp(); v_n int; v_msg text;
BEGIN
  WHILE dblink_is_busy(p_conn) = 1 AND clock_timestamp() - v_t < make_interval(secs => p_wait) LOOP
    PERFORM pg_sleep(0.05);
  END LOOP;
  IF dblink_is_busy(p_conn) = 1 THEN RETURN 'busy'; END IF;
  SELECT count(*) INTO v_n FROM dblink_get_result(p_conn, false) AS t(r text);
  v_msg := dblink_error_message(p_conn);
  PERFORM count(*) FROM dblink_get_result(p_conn, false) AS t(r text);   -- drain the end-of-results marker
  RETURN v_msg;
END $$;
-- pg_temp.q(conn, sql, wait): sends sql on conn and returns pg_temp.fin(conn, wait)
CREATE FUNCTION pg_temp.q(p_conn text, p_sql text, p_wait float8 DEFAULT 1.0) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM dblink_send_query(p_conn, p_sql);
  RETURN pg_temp.fin(p_conn, p_wait);
END $$;

INSERT INTO core.source_system (code,name,domain) VALUES
  ('salesforce','Salesforce','crm'),('tix','Ticketing','ticketing');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS tix FROM core.source_system WHERE code = 'tix' \gset

\echo ######## F2 the link guard locks the customer with an advisory lock, not the row
INSERT INTO core.customer (display_name) VALUES ('F2 A'),('F2 B'),('F2 D1'),('F2 D2'),('F2 P'),('F2 K'),('F2 P2'),('F2 S');
SELECT customer_id AS f2a FROM core.customer WHERE display_name = 'F2 A' \gset
SELECT customer_id AS f2b FROM core.customer WHERE display_name = 'F2 B' \gset
SELECT customer_id AS f2d1 FROM core.customer WHERE display_name = 'F2 D1' \gset
SELECT customer_id AS f2d2 FROM core.customer WHERE display_name = 'F2 D2' \gset
SELECT customer_id AS f2p FROM core.customer WHERE display_name = 'F2 P' \gset
SELECT customer_id AS f2k FROM core.customer WHERE display_name = 'F2 K' \gset
SELECT customer_id AS f2p2 FROM core.customer WHERE display_name = 'F2 P2' \gset
SELECT customer_id AS f2s FROM core.customer WHERE display_name = 'F2 S' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status)
  SELECT :tix, 'F2-' || n, 'active' FROM generate_series(1, 12) n;
SELECT array_agg(source_identity_id ORDER BY source_key) AS f2ids FROM core.source_identity WHERE source_key LIKE 'F2-%' \gset
SELECT (:'f2ids'::bigint[])[1] AS i1, (:'f2ids'::bigint[])[2] AS i2, (:'f2ids'::bigint[])[3] AS i3, (:'f2ids'::bigint[])[4] AS i4 \gset
-- note: array order is by source_key text, so the four ids are simply four distinct identities
BEGIN;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:i1, :f2a, 'name_suggested', 0.5);
SELECT (SELECT mode FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615219
          AND objid = hashint8(:f2a)::oid AND objsubid = 2) = 'ShareLock' AS ok_link_takes_the_customer_lock_shared;
ROLLBACK;
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');

\echo 'a customer rename does not wait for an open link transaction on that customer'
SELECT dblink_exec('s1', 'BEGIN');
SELECT pg_temp.q('s1', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :i1, :f2a)) = 'OK' AS ok_link_insert_in_session_1;
SELECT pg_temp.q('s2', format($q$UPDATE core.customer SET display_name = 'F2 A renamed' WHERE customer_id = %s$q$, :f2a), 2) = 'OK' AS ok_rename_does_not_wait_for_the_link;
SELECT dblink_exec('s1', 'COMMIT');

\echo 'the two-loader deadlock: customer loader updates D2 then D1, link loader proposes for D1 then D2'
SELECT dblink_exec('s1', 'BEGIN'), dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s1', format($q$UPDATE core.customer SET display_name = 'F2 D2 x' WHERE customer_id = %s$q$, :f2d2)) = 'OK' AS ok_loader_updates_d2;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :i2, :f2d1)) = 'OK' AS ok_link_loader_proposes_for_d1;
SELECT pg_temp.q('s1', format($q$UPDATE core.customer SET display_name = 'F2 D1 x' WHERE customer_id = %s$q$, :f2d1), 2) = 'OK' AS ok_loader_updates_d1_without_waiting;
SELECT pg_temp.q('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s, %s, 'name_suggested', 0.5)$q$, :i3, :f2d2), 2) = 'OK' AS ok_link_loader_proposes_for_d2_without_a_deadlock;
SELECT dblink_exec('s1', 'COMMIT'), dblink_exec('s2', 'COMMIT');

\echo 'merge mark in READ COMMITTED only'
SET default_transaction_isolation = 'repeatable read';
SELECT pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :f2s, :f2b))
         = 'P0001 a customer must be marked merged in a READ COMMITTED transaction (this one is repeatable read)' AS ok_mark_refused_under_repeatable_read;
SET default_transaction_isolation = 'serializable';
SELECT pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :f2s, :f2b))
         = 'P0001 a customer must be marked merged in a READ COMMITTED transaction (this one is serializable)' AS ok_mark_refused_under_serializable;
RESET default_transaction_isolation;
SELECT pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :f2s, :f2b)) = 'none' AS ok_mark_accepted_under_read_committed;
SELECT pg_temp.err(format('SELECT core.merge_customer(%s, %s, ''t'')', :f2d1, :f2s)) = 'none' AS ok_merge_customer_runs_under_read_committed;

\echo 'a pending mark and a pending child re-parent, order 1: the mark is pending, the re-parent waits and is refused'
SELECT dblink_exec('s1', 'BEGIN');
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :f2s, :f2p)) = 'OK' AS ok_mark_of_p_pending;
SELECT pg_temp.q('s2', format('UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s', :f2p, :f2k), 1) = 'busy' AS ok_reparent_waits_for_the_pending_mark;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_temp.fin('s2', 3) LIKE '%parent % was merged away; use its survivor%' AS ok_reparent_refused_after_the_mark;
SELECT parent_customer_id IS NULL AS ok_child_not_moved_under_the_merged_parent FROM core.customer WHERE customer_id = :f2k;

\echo 'order 2: the re-parent is pending, the mark waits and is refused; no merged customer is left with a child'
SELECT dblink_exec('s2', 'BEGIN');
SELECT pg_temp.q('s2', format('UPDATE core.customer SET source_parent_customer_id = %s WHERE customer_id = %s', :f2p2, :f2k)) = 'OK' AS ok_reparent_pending;
SELECT pg_temp.q('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :f2s, :f2p2), 1) = 'busy' AS ok_mark_waits_for_the_pending_reparent;
SELECT dblink_exec('s2', 'COMMIT');
SELECT pg_temp.fin('s1', 3) LIKE '%use core.merge_customer() to merge customers: customer % still has current links or child customers%' AS ok_mark_refused_once_the_child_is_visible;
SELECT parent_customer_id = :f2p2 AS ok_child_under_the_unmerged_parent FROM core.customer WHERE customer_id = :f2k;
SELECT merged_into_customer_id IS NULL AS ok_p2_not_marked FROM core.customer WHERE customer_id = :f2p2;

\echo 'end state: no merged customer anywhere holds a current link or a child'
SELECT count(*) = 0 AS ok_no_merged_customer_with_a_current_link_or_child
FROM core.customer m
WHERE m.merged_into_customer_id IS NOT NULL
  AND (EXISTS (SELECT 1 FROM core.identity_link l WHERE l.customer_id = m.customer_id AND l.valid_to IS NULL AND l.link_status <> 'rejected')
       OR EXISTS (SELECT 1 FROM core.customer c WHERE c.parent_customer_id = m.customer_id));
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');

\echo ######## F6 identity_xref audit: a demotion from manual is audited
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'F6-A','active'),(:tix,'F6-B','active');
SELECT source_identity_id AS f6a FROM core.source_identity WHERE source_key = 'F6-A' \gset
SELECT source_identity_id AS f6b FROM core.source_identity WHERE source_key = 'F6-B' \gset
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, evidence) VALUES (:f6a, :sf, 'REF-1', 'manual') RETURNING identity_xref_id AS f6x \gset
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, evidence) VALUES (:f6b, :sf, 'REF-2', 'field_reference') RETURNING identity_xref_id AS f6y \gset
UPDATE core.identity_xref SET evidence = 'field_reference' WHERE identity_xref_id = :f6x;
SELECT (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6x' AND action = 'INSERT') = 1 AS ok_manual_insert_audited,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6x' AND action = 'UPDATE'
          AND before_row ->> 'evidence' = 'manual' AND after_row ->> 'evidence' = 'field_reference') = 1 AS ok_demotion_audited_with_the_manual_state;
UPDATE core.identity_xref SET last_seen_at = now() WHERE identity_xref_id = :f6x;
UPDATE core.identity_xref SET evidence = 'manual' WHERE identity_xref_id = :f6y;
DELETE FROM core.identity_xref WHERE identity_xref_id = :f6x;
SELECT (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6x') = 2 AS ok_demoted_row_no_longer_audited_on_update_or_delete,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6y' AND action = 'UPDATE'
          AND before_row ->> 'evidence' = 'field_reference' AND after_row ->> 'evidence' = 'manual') = 1 AS ok_promotion_to_manual_audited;
DELETE FROM core.identity_xref WHERE identity_xref_id = :f6y;
SELECT (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6y' AND action = 'DELETE') = 1 AS ok_manual_delete_audited;
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, evidence) VALUES (:f6a, :sf, 'REF-3', 'field_reference') RETURNING identity_xref_id AS f6z \gset
UPDATE core.identity_xref SET last_seen_at = now() WHERE identity_xref_id = :f6z;
SELECT count(*) = 0 AS ok_loader_refresh_of_a_field_reference_not_audited FROM core.audit_log WHERE table_name = 'core.identity_xref' AND row_pk = :'f6z';

\echo ######## F7 merge_customer does not move a proposal the survivor cannot confirm
INSERT INTO core.customer (display_name) VALUES ('F7 survivor'),('F7 dup');
SELECT customer_id AS f7s FROM core.customer WHERE display_name = 'F7 survivor' \gset
SELECT customer_id AS f7d FROM core.customer WHERE display_name = 'F7 dup' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'F7-HELD','active'),(:tix,'F7-FREE','active');
SELECT source_identity_id AS f7held FROM core.source_identity WHERE source_key = 'F7-HELD' \gset
SELECT source_identity_id AS f7free FROM core.source_identity WHERE source_key = 'F7-FREE' \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:f7held, :f7s, 'manual', 1, 'confirmed', 't', '2020-01-01');
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) VALUES
  (:f7held, :f7d, 'name_suggested', 0.6, 'proposed'), (:f7free, :f7d, 'name_suggested', 0.6, 'proposed');
SELECT pg_temp.err(format('SELECT core.merge_customer(%s, %s, ''steward'')', :f7d, :f7s)) = 'none' AS ok_merge_succeeds;
SELECT core.merge_customer(:f7d, :f7s, 'steward');
SELECT (SELECT count(*) = 0 FROM core.identity_link WHERE source_identity_id = :f7held AND customer_id = :f7s AND link_status = 'proposed') AS ok_no_proposal_beside_the_survivors_confirmed_link,
       (SELECT count(*) = 1 FROM core.identity_link WHERE source_identity_id = :f7held AND customer_id = :f7s AND link_status = 'confirmed' AND valid_to IS NULL) AS ok_survivors_confirmed_link_untouched,
       (SELECT count(*) = 0 FROM core.identity_link WHERE customer_id = :f7d AND valid_to IS NULL) AS ok_duplicates_proposals_ended,
       (SELECT count(*) = 1 FROM core.identity_link WHERE source_identity_id = :f7free AND customer_id = :f7s AND link_status = 'proposed' AND valid_to IS NULL) AS ok_other_proposal_still_moved;

\echo ######## F8 share check: tolerance 0.00001 as in the views, lock class CEM1
INSERT INTO core.customer (display_name) VALUES ('F8 A'),('F8 B'),('F8 C');
SELECT min(customer_id) AS f8a, min(customer_id) + 1 AS f8b, max(customer_id) AS f8c FROM core.customer WHERE display_name LIKE 'F8 %' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'F8-3','active'),(:tix,'F8-OVER','active'),(:tix,'F8-EDGE','active');
SELECT source_identity_id AS f8i3 FROM core.source_identity WHERE source_key = 'F8-3' \gset
SELECT source_identity_id AS f8io FROM core.source_identity WHERE source_key = 'F8-OVER' \gset
SELECT source_identity_id AS f8ie FROM core.source_identity WHERE source_key = 'F8-EDGE' \gset
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (%1$s, %2$s, 0.333334, '2026-01-01', 't'), (%1$s, %3$s, 0.333334, '2026-01-01', 't'), (%1$s, %4$s, 0.333334, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :f8i3, :f8a, :f8b, :f8c)) = 'none' AS ok_three_shares_of_0_333334_accepted;
-- 1.000010 exactly: the bound is included
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (%1$s, %2$s, 0.500005, '2026-01-01', 't'), (%1$s, %3$s, 0.500005, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :f8ie, :f8a, :f8b)) = 'none' AS ok_total_of_exactly_1_00001_accepted;
-- 1.000011: one step past the bound
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (%1$s, %2$s, 0.500005, '2026-01-01', 't'), (%1$s, %3$s, 0.500006, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :f8io, :f8a, :f8b))
         = format('P0001 identity %s: allocation shares add up to 1.000011 on 2026-01-01, above 1', :f8io) AS ok_total_of_1_000011_refused;
SELECT pg_get_functiondef('core.identity_allocation_share_check'::regproc) NOT LIKE '%1128746289%' AS ok_old_lock_class_gone;

\echo ######## F8 feed health: a backfill neither resets nor adds to consecutive_failures, and is not the last success
INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after) VALUES
  (:tix, 'fh_ok_backfill', 'x', 'landing', '1 hour', '2 hours'),
  (:tix, 'fh_failed_backfill', 'x', 'landing', '1 hour', '2 hours');
-- fh_ok_backfill: delta success, then a failed delta, then a SUCCESSFUL backfill: still 1 failure, success still the delta
INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at, error) VALUES
  (:tix, 'fh_ok_backfill', 'delta',    'succeeded', now() - interval '50 min', now() - interval '45 min', NULL),
  (:tix, 'fh_ok_backfill', 'delta',    'failed',    now() - interval '40 min', now() - interval '39 min', 'boom'),
  (:tix, 'fh_ok_backfill', 'backfill', 'succeeded', now() - interval '30 min', now() - interval '20 min', NULL);
-- fh_failed_backfill: delta success, then two FAILED backfills: no failures counted
INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at, error) VALUES
  (:tix, 'fh_failed_backfill', 'delta',    'succeeded', now() - interval '50 min', now() - interval '45 min', NULL),
  (:tix, 'fh_failed_backfill', 'backfill', 'failed',    now() - interval '40 min', now() - interval '39 min', 'bf1'),
  (:tix, 'fh_failed_backfill', 'backfill', 'failed',    now() - interval '30 min', now() - interval '29 min', 'bf2');
SELECT (SELECT consecutive_failures = 1 FROM landing.v_feed_health WHERE entity = 'fh_ok_backfill') AS ok_successful_backfill_does_not_reset_the_failures,
       (SELECT last_success_at BETWEEN now() - interval '46 min' AND now() - interval '44 min' FROM landing.v_feed_health WHERE entity = 'fh_ok_backfill') AS ok_successful_backfill_is_not_the_last_success,
       (SELECT health = 'failing' FROM landing.v_feed_health WHERE entity = 'fh_ok_backfill') AS ok_feed_still_failing,
       (SELECT consecutive_failures = 0 FROM landing.v_feed_health WHERE entity = 'fh_failed_backfill') AS ok_failed_backfills_not_counted,
       (SELECT health = 'healthy' FROM landing.v_feed_health WHERE entity = 'fh_failed_backfill') AS ok_feed_with_only_failed_backfills_healthy;

\echo END_OF_SCRIPT
