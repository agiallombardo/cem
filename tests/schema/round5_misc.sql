-- Round 5 (feeds, partitions, allocation, small guards): run against a fresh database loaded with the schema,
-- session in UTC. dblink is created here, in the TEST database only (never in the schema file).
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round5_misc.sql
-- Every "ok_*" column must be true. An expected failure is asserted through pg_temp.err(), never eyeballed.
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

-- Runs a statement; returns its error text, or NULL when it succeeded. Leaves no trace of a failed statement.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END $$;

\echo ######## E5 two sessions both inside the share check at once
INSERT INTO core.source_system (code,name,domain) VALUES ('salesforce','SF','crm');
INSERT INTO core.customer (display_name) VALUES ('E5 A'),('E5 B');
INSERT INTO core.source_identity (source_system_id, source_key, norm_status)
  SELECT source_system_id, 'E5-ID', 'active' FROM core.source_system WHERE code = 'salesforce';
SELECT source_identity_id AS e5i FROM core.source_identity WHERE source_key = 'E5-ID' \gset
SELECT min(customer_id) AS e5a, max(customer_id) AS e5b FROM core.customer WHERE display_name LIKE 'E5 %' \gset
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format('INSERT INTO core.identity_allocation (source_identity_id,customer_id,share,valid_from,decided_by) VALUES (%s,%s,0.6,''2026-01-01'',''s1'')', :e5i, :e5a));
BEGIN;
INSERT INTO core.identity_allocation (source_identity_id,customer_id,share,valid_from,decided_by) VALUES (:e5i, :e5b, 0.6, '2026-01-01', 's2');
SET CONSTRAINTS ALL IMMEDIATE;        -- this session runs its check now: the other 0.6 is uncommitted, so it passes
SELECT dblink_send_query('c1', 'SET CONSTRAINTS ALL IMMEDIATE');   -- the other session's check starts while ours is open
SELECT pg_sleep(1);
SELECT dblink_is_busy('c1') = 1 AS ok_second_check_waits_for_the_first;
COMMIT;
SELECT pg_sleep(0.5);
SELECT count(*) AS n_result_rows FROM dblink_get_result('c1', false) AS t(r text) \gset
SELECT dblink_error_message('c1') AS e5msg \gset
-- end of results
SELECT count(*) AS n_drain FROM dblink_get_result('c1', false) AS t(r text) \gset
SELECT dblink_exec('c1', 'COMMIT');
\echo 'EXPECT: stored total is 0.6 (the second session refused), never 1.2'
SELECT sum(share) <= 1 AS ok_total_never_above_one, sum(share) = 0.6 AS ok_stored_total_is_point_six, sum(share) AS stored_total FROM core.identity_allocation WHERE source_identity_id = :e5i;
SELECT :'e5msg' LIKE '%allocation shares add up to%' AS ok_second_session_refused;
SELECT dblink_disconnect('c1');
DELETE FROM core.identity_allocation;

BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES ('tix','T','ticketing'),('alert_a','AA','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS tix FROM core.source_system WHERE code = 'tix' \gset
SELECT source_system_id AS aa FROM core.source_system WHERE code = 'alert_a' \gset

\echo ######## E6 load_batch: status and finished_at agree, and health looks at the latest real success
INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after)
  VALUES (:tix,'e6','x','landing','1 hour','2 hours');
SELECT pg_temp.err(format($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at) VALUES (%s,'e6','delta','succeeded',now())$q$, :tix)) LIKE '%violates check constraint "load_batch_check"%' AS ok_success_without_finish_refused;
SELECT pg_temp.err(format($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at) VALUES (%s,'e6','delta','running',now(),now())$q$, :tix)) LIKE '%violates check constraint "load_batch_check"%' AS ok_running_with_finish_refused;
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received) VALUES
  (:tix,'e6','delta','succeeded',now()-interval '30 min',now()-interval '25 min',7);
SELECT health = 'healthy' AS ok_health_sees_the_success FROM landing.v_feed_health WHERE entity = 'e6';
SELECT pg_get_viewdef('landing.v_feed_health'::regclass) LIKE '%finished_at DESC NULLS LAST%' AS ok_view_orders_nulls_last,
       (SELECT indexdef FROM pg_indexes WHERE indexname = 'load_batch_success_idx') LIKE '%finished_at DESC NULLS LAST%' AS ok_index_matches;

\echo ######## E8 one open proposed link per (identity, customer)
INSERT INTO core.customer (display_name) VALUES ('E8 A'),('E8 B');
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:sf,'E8-ID','active') RETURNING source_identity_id AS e8i \gset
SELECT customer_id AS e8a FROM core.customer WHERE display_name = 'E8 A' \gset
SELECT customer_id AS e8b FROM core.customer WHERE display_name = 'E8 B' \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (:e8i,:e8a,'name_suggested',0.5);
SELECT pg_temp.err(format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s,%s,'name_suggested',0.5)$q$, :e8i, :e8a)) LIKE '%duplicate key%' AS ok_duplicate_proposal_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s,%s,'name_suggested',0.5)$q$, :e8i, :e8b)) IS NULL AS ok_other_customer_allowed;
UPDATE core.identity_link SET link_status = 'rejected', decided_by = 't', valid_to = now() + interval '1 second' WHERE source_identity_id = :e8i AND customer_id = :e8a;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence) VALUES (%s,%s,'name_suggested',0.5)$q$, :e8i, :e8a)) IS NULL AS ok_new_proposal_after_the_old_one_ended;

\echo ######## E9 + E10 allocated views: merged customer resolves; thirds are one
INSERT INTO core.customer (display_name) VALUES ('E9 old'),('E9 surv'),('E9 x'),('E9 y');
SELECT customer_id AS e9o FROM core.customer WHERE display_name = 'E9 old' \gset
SELECT customer_id AS e9s FROM core.customer WHERE display_name = 'E9 surv' \gset
SELECT customer_id AS e9x FROM core.customer WHERE display_name = 'E9 x' \gset
SELECT customer_id AS e9y FROM core.customer WHERE display_name = 'E9 y' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:aa,'E9-ID','active') RETURNING source_identity_id AS e9i \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:e9i, :e9s, 'manual', 1, 'confirmed', 't', '2020-01-01');
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:e9i, :e9o, 0.5, '2020-01-01', 't');
INSERT INTO summary.alert_daily (activity_date, source_system_id, source_identity_id, norm_severity, received_count)
  VALUES ('2026-06-01', :aa, :e9i, 'unknown', 10);
SELECT core.merge_customer(:e9o, :e9s, 'steward') \gset
\echo 'EXPECT every allocated row names the survivor (the merged-away id appears nowhere)'
SELECT bool_and(customer_id = :e9s) AS ok_survivor_everywhere, count(*) = 2 AS ok_two_rows, sum(received_count) = 10 AS ok_total_kept
FROM summary.v_alert_daily_allocated WHERE source_identity_id = :e9i;
DELETE FROM core.identity_allocation WHERE source_identity_id = :e9i;
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (:e9i,:e9s,0.333333,'2020-01-01','t'),(:e9i,:e9x,0.333333,'2020-01-01','t'),(:e9i,:e9y,0.333333,'2020-01-01','t');
SELECT count(*) = 0 AS ok_thirds_not_listed FROM core.v_allocation_issue WHERE source_identity_id = :e9i AND issue = 'shares_not_one';
SELECT count(*) = 3 AS ok_no_remainder_row FROM summary.v_alert_daily_allocated WHERE source_identity_id = :e9i;
DELETE FROM core.identity_allocation WHERE source_identity_id = :e9i;
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (:e9i,:e9s,0.333333,'2020-01-01','t'),(:e9i,:e9x,0.333333,'2020-01-01','t');
SELECT count(*) = 1 AS ok_real_gap_still_listed FROM core.v_allocation_issue WHERE source_identity_id = :e9i AND issue = 'shares_not_one';
SELECT count(*) = 3 AS ok_real_gap_still_a_remainder_row FROM summary.v_alert_daily_allocated WHERE source_identity_id = :e9i;

\echo ######## E11 a summary that was never built is listed
SELECT count(*) = 5 AS ok_all_five_never_built, bool_and(day IS NULL AND never_built) AS ok_marked
FROM summary.v_missing_day;
INSERT INTO summary.day_state (summary_table, day, status, completed_at) VALUES ('ticket_daily', core.utc_today() - 3, 'complete', now());
SELECT count(*) FILTER (WHERE never_built) = 4 AS ok_four_never_built,
       count(*) FILTER (WHERE summary_table = 'ticket_daily' AND never_built) = 0 AS ok_built_one_not_flagged,
       count(*) FILTER (WHERE summary_table = 'ticket_daily' AND day IS NOT NULL) = 2 AS ok_missing_days_still_listed
FROM summary.v_missing_day;

\echo ######## E12 DateStyle must be exactly ISO, MDY
SET LOCAL datestyle = 'ISO, DMY';
SELECT pg_temp.err($q$INSERT INTO core.customer (display_name) VALUES ('ds')$q$) LIKE '%DateStyle%' AS ok_iso_dmy_refused;
SET LOCAL datestyle = 'SQL, MDY';
SELECT pg_temp.err($q$INSERT INTO core.customer (display_name) VALUES ('ds')$q$) LIKE '%DateStyle%' AS ok_sql_mdy_refused;
SET LOCAL datestyle = 'ISO, MDY';
SELECT pg_temp.err($q$INSERT INTO core.customer (display_name) VALUES ('ds')$q$) IS NULL AS ok_iso_mdy_accepted;

\echo ######## E15 a partitioned table with no partitions shows 0 and below_minimum
CREATE TABLE core.w1_empty (id int, ts timestamptz) PARTITION BY RANGE (ts);
SELECT partition_count = 0 AS ok_zero_partitions, contiguous_years_ahead = 0 AS ok_zero_years, below_minimum AS ok_alarm
FROM core.v_partition_horizon WHERE partitioned_table = 'core.w1_empty';

\echo ######## B8 a failing year no longer rolls back the years created in the same call
CREATE TABLE core.alert_overlap PARTITION OF core.alert FOR VALUES FROM ('2051-01-01 00:00:00+00') TO ('2052-01-01 00:00:00+00');
SELECT core.ensure_year_partitions('core.alert'::regclass, 2050, 3) AS made \gset
SELECT :made = 2 AS ok_returns_count_made,
       to_regclass('core.alert_2050') IS NOT NULL AS ok_2050_kept, to_regclass('core.alert_2052') IS NOT NULL AS ok_2052_kept,
       to_regclass('core.alert_2051') IS NULL AS ok_failed_year_absent;
\echo 'EXPECT a WARNING above naming alert_2051'

\echo ######## P5 a ticket-chain change walks the descendants once, not once per hop
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:tix,'P5-0','in_progress','2026-01-01') RETURNING ticket_id AS p0 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:tix,'P5-1','in_progress','2026-01-01') RETURNING ticket_id AS p1 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tix,'P5-2','in_progress','2026-01-01',:p1) RETURNING ticket_id AS p2 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tix,'P5-3','in_progress','2026-01-01',:p2) RETURNING ticket_id AS p3 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tix,'P5-4','in_progress','2026-01-01',:p3) RETURNING ticket_id AS p4 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tix,'P5-5','in_progress','2026-01-01',:p4) RETURNING ticket_id AS p5 \gset
CREATE TEMP TABLE p5_updates (n int);
CREATE FUNCTION pg_temp.p5_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO p5_updates VALUES (1); RETURN NULL; END $$;
CREATE TRIGGER p5_count AFTER UPDATE ON core.ticket FOR EACH ROW EXECUTE FUNCTION pg_temp.p5_count();
UPDATE core.ticket SET migrated_from_ticket_id = :p0 WHERE ticket_id = :p1;
\echo 'EXPECT 5 updates (the ticket plus its 4 descendants), not 11 (every hop re-walked)'
SELECT (SELECT count(*) FROM p5_updates) = 5 AS ok_one_walk_only;
SELECT chain_root_ticket_id = :p0 AND chain_depth = 5 AS ok_chain_still_correct FROM core.ticket WHERE ticket_id = :p5;
ROLLBACK;
\echo END_OF_SCRIPT
