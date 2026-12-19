-- Round 6 (the rebuild queue queues every change per identity): run against a fresh database loaded with the schema,
-- session in UTC. dblink is created here, in the TEST database only (never in the schema file).
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round6_queue.sql
-- Items N1 N2 N5 N6 N7 S9 P10-purge, the status-only exception (P3), "a new column is covered by default", old and
-- new identity, direct partition writes and partition-moving updates, the claim and the monitor with the new scopes.
-- Every "ok_*" column must be true. The script runs in autocommit mode on purpose: what matters in most items is
-- what one transaction does or does not see of another's queue rows. Dates are relative to core.utc_today().
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

-- Runs a statement; returns the SQLSTATE and message of its error, or NULL when it succeeded.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ': ' || SQLERRM; END $$;
-- Marks every pending queue row done (a between-items reset that does not go through the function under test).
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;
-- What is waiting, for reading.
CREATE VIEW pg_temp.pend AS
  SELECT scope, source_identity_id AS i, from_day AS d, reason FROM summary.rebuild_queue WHERE processed_at IS NULL;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('alert_a','AA','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id, c, c FROM core.product_family, unnest(ARRAY['offA','offB']) c;
SELECT offering_id AS oa FROM core.offering WHERE code = 'offA' \gset
INSERT INTO core.customer (display_name) VALUES ('R6 one') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'R6-ID-1','R6 1','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'R6-ID-2','R6 2','active') RETURNING source_identity_id AS i2 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'R6-ID-3','R6 3','active') RETURNING source_identity_id AS i3 \gset
SELECT core.utc_today() AS today \gset
SELECT pg_temp.clear();

\echo ######## the queue table: scopes and targets
\echo 'EXPECT a day scope for one identity must name it, and the scopes without a target must not'
SELECT pg_temp.err($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('ticket_day', current_date, 'x')$q$) = '23514: new row for relation "rebuild_queue" violates check constraint "rebuild_queue_check"' AS ok_ticket_day_needs_an_identity;
SELECT pg_temp.err($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('alert_day', current_date, 'x')$q$) = '23514: new row for relation "rebuild_queue" violates check constraint "rebuild_queue_check"' AS ok_alert_day_needs_an_identity;
SELECT pg_temp.err(format($q$INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason) VALUES ('ticket_noid_day', %s, current_date, 'x')$q$, :i1)) = '23514: new row for relation "rebuild_queue" violates check constraint "rebuild_queue_check1"' AS ok_noid_scope_names_no_identity;
SELECT pg_temp.err(format($q$INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason) VALUES ('alert_all_day', %s, current_date, 'x')$q$, :i1)) = '23514: new row for relation "rebuild_queue" violates check constraint "rebuild_queue_check1"' AS ok_all_scope_names_no_identity;
SELECT pg_temp.err($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('bogus_day', current_date, 'x')$q$) = '23514: new row for relation "rebuild_queue" violates check constraint "rebuild_queue_scope_check"' AS ok_unknown_scope_refused;
SELECT count(*) = 0 AS ok_the_refused_rows_left_nothing FROM pg_temp.pend;

\echo ######## N1 a change to a migrated ticket reaches back to the start of its chain (reviewer case: L1 opened long ago, S1 later, UPDATE S1 severity)
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, norm_severity)
  VALUES (:ta, 'N1-L1', :'today'::date - 200, :i1, 'low') RETURNING ticket_id AS l1 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, norm_severity, migrated_from_ticket_id)
  VALUES (:tb, 'N1-S1', :'today'::date - 100, :i1, 'low', :l1) RETURNING ticket_id AS s1 \gset
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_severity = 'high' WHERE ticket_id = :s1;
SELECT count(*) = 1 AS ok_severity_change_queues_one_row,
       min(d) = :'today'::date - 200 AS ok_from_the_chain_start_not_the_hop_day,
       min(scope) = 'ticket_day' AND min(i) = :i1 AS ok_for_the_identity
FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET time_worked_seconds = 600 WHERE ticket_id = :s1;
SELECT count(*) = 1 AND min(d) = :'today'::date - 200 AS ok_time_worked_on_a_hop_from_the_chain_start FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_class = 'problem', offering_id = :oa WHERE ticket_id = :s1;
SELECT count(*) = 1 AND min(d) = :'today'::date - 200 AS ok_class_and_offering_from_the_chain_start FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_severity = 'medium' WHERE ticket_id = :l1;
SELECT count(*) = 1 AND min(d) = :'today'::date - 200 AS ok_change_to_the_legacy_hop_from_the_chain_start FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT hops that name different identities queue every one of them, because the counted row moves between them'
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'N1-L2', :'today'::date - 50, :i1) RETURNING ticket_id AS l2 \gset
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) VALUES (:tb, 'N1-S2', :'today'::date - 20, :i2, :l2) RETURNING ticket_id AS s2 \gset
SELECT count(*) = 2 AS ok_two_identity_rows, bool_and(d = :'today'::date - 50) AS ok_both_from_the_legacy_day,
       count(*) FILTER (WHERE i = :i1) = 1 AND count(*) FILTER (WHERE i = :i2) = 1 AS ok_each_identity_once
FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT a status change on a migrated ticket is the cheap case: from today or its resolved day, no chain start'
UPDATE core.ticket SET norm_status = 'resolved', resolved_at = :'today'::date - 3 WHERE ticket_id = :s1;
SELECT count(*) = 1 AND min(d) = :'today'::date - 3 AS ok_status_only_on_a_chain_ticket_stays_cheap FROM pg_temp.pend;
SELECT pg_temp.clear();

\echo ######## N2 acknowledged_at, first_response_at and the service-time results
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, norm_status)
  VALUES (:ta, 'N2-T', :'today'::date - 30, :i1, 'in_progress') RETURNING ticket_id AS n2t \gset
SELECT pg_temp.clear();
UPDATE core.ticket SET acknowledged_at = :'today'::date - 29, first_response_at = :'today'::date - 28 WHERE ticket_id = :n2t;
SELECT count(*) = 1 AS ok_ack_and_first_response_queue, min(d) = :'today'::date - 30 AS ok_from_its_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:ta, 'N2 pol', 'time_to_resolve', 3600) RETURNING sla_policy_id AS pol \gset
INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, elapsed_seconds, met) VALUES (:n2t, :pol, 100, true);
SELECT count(*) = 1 AS ok_result_insert_queues, min(d) = :'today'::date - 30 AS ok_result_from_the_ticket_first_day,
       min(i) = :i1 AS ok_result_for_the_tickets_identity, min(scope) = 'ticket_day' AS ok_result_scope
FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET met = false, elapsed_seconds = 9000 WHERE ticket_id = :n2t;
SELECT count(*) = 1 AS ok_result_update_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET evaluated_at = evaluated_at + interval '1 hour' WHERE ticket_id = :n2t;
SELECT count(*) = 0 AS ok_result_reevaluation_alone_is_silent FROM pg_temp.pend;
DELETE FROM core.ticket_sla_result WHERE ticket_id = :n2t;
SELECT count(*) = 1 AS ok_result_delete_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, met) VALUES (:s1, :pol, true);
SELECT count(*) = 1 AND min(d) = :'today'::date - 200 AS ok_result_on_a_migrated_ticket_from_the_chain_start FROM pg_temp.pend WHERE i = :i1;
SELECT pg_temp.clear();
DELETE FROM core.ticket_sla_result WHERE ticket_id = :s1;
SELECT pg_temp.clear();

\echo ######## N5 no "before today" filter: every insert queues, whatever day it is dated
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'N5-TODAY', now(), :i1);
SELECT count(*) = 1 AS ok_insert_dated_today_queues, min(d) = :'today'::date AS ok_from_today FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at, resolved_at, closed_at, norm_status, source_identity_id)
  VALUES (:ta, 'N5-RES', now(), :'today'::date - 5, :'today'::date - 4, 'closed', :i1);
SELECT count(*) = 1 AS ok_opened_today_resolved_in_the_past_queues, min(d) = :'today'::date - 5 AS ok_from_the_resolved_day FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'N5-NOID', :'today'::date - 3);
SELECT count(*) = 1 AS ok_ticket_without_identity_queues_the_noid_scope, min(scope) = 'ticket_noid_day' AS ok_noid_scope, min(i) IS NULL AS ok_no_identity, min(d) = :'today'::date - 3 AS ok_noid_day
FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id) VALUES (now(), :al, 'N5-A-TODAY', 'low', :i1);
SELECT count(*) = 1 AS ok_alert_dated_today_queues, min(scope) = 'alert_day' AND min(i) = :i1 AS ok_alert_for_the_identity, min(d) = :'today'::date AS ok_alert_from_today FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES (now(), :al, 'N5-A-NOID', 'low');
SELECT count(*) = 1 AND min(scope) = 'alert_noid_day' AND min(i) IS NULL AS ok_alert_without_identity_queues_the_noid_scope FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT (two sessions) a loader that inserted rows dated today before the job claimed and committed after still has its rows queued'
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (%s,'N5-LOADER','%s',%s)$q$, :ta, :'today'::date, :i2));
INSERT INTO summary.day_state VALUES ('ticket_daily', :'today'::date, 'building', NULL) ON CONFLICT DO NOTHING;
SELECT count(*) = 0 AS ok_nothing_committed_yet_for_the_job FROM summary.claim_rebuild();      -- the job builds and completes the day here
UPDATE summary.day_state SET status = 'complete', completed_at = now() WHERE summary_table = 'ticket_daily' AND day = :'today'::date;
SELECT dblink_exec('c1', 'COMMIT');
SELECT count(*) = 1 AS ok_the_late_commit_is_pending, min(d) = :'today'::date AS ok_for_the_day_already_completed, min(i) = :i2 AS ok_for_its_identity FROM pg_temp.pend;
SELECT dblink_disconnect('c1');
DELETE FROM summary.day_state;
SELECT pg_temp.clear();

\echo ######## N6 deletes queue
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'N6-T', :'today'::date - 40, :i1) RETURNING ticket_id AS n6t \gset
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id = :n6t;
SELECT count(*) = 1 AS ok_ticket_delete_queues, min(d) = :'today'::date - 40 AS ok_from_its_open_day, min(i) = :i1 AS ok_for_its_identity FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT deleting the newest hop queues from the chain start (the counted row falls back to an earlier hop)'
SELECT pg_temp.err(format('DELETE FROM core.ticket WHERE ticket_id = %s', :l1)) LIKE '23503:%' AS ok_a_hop_with_a_successor_cannot_be_deleted;
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id = :s2;
SELECT count(*) >= 1 AS ok_chain_hop_delete_queues, min(d) = :'today'::date - 50 AS ok_from_the_chain_start,
       count(*) FILTER (WHERE i = :i1) = 1 AND count(*) FILTER (WHERE i = :i2) = 1 AS ok_every_hop_identity FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE source_key = 'N5-NOID';
SELECT count(*) = 1 AND min(scope) = 'ticket_noid_day' AS ok_delete_of_a_ticket_without_identity FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT an alert delete queues, through the parent and through a partition'
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id)
  VALUES (:'today'::date - 20 + time '10:00', :al, 'N6-A1', 'low', :i1), (:'today'::date - 400 + time '10:00', :al, 'N6-A2', 'low', :i2);
SELECT pg_temp.clear();
DELETE FROM core.alert WHERE source_key = 'N6-A1';
SELECT count(*) = 1 AS ok_alert_delete_via_parent_queues, min(d) = :'today'::date - 20 AS ok_from_its_day, min(i) = :i1 AS ok_for_its_identity FROM pg_temp.pend WHERE scope = 'alert_day';
SELECT pg_temp.clear();
SELECT format('core.alert_%s', extract(year FROM :'today'::date - 400)::int) AS part2 \gset
SELECT pg_temp.err(format($q$DELETE FROM %s WHERE source_key = 'N6-A2'$q$, :'part2')) IS NULL AS ok_direct_partition_delete_works;
SELECT count(*) = 1 AS ok_alert_delete_on_the_partition_queues, min(d) = :'today'::date - 400 AS ok_partition_delete_from_its_day, min(i) = :i2 AS ok_partition_delete_for_its_identity FROM pg_temp.pend WHERE scope = 'alert_day';
SELECT pg_temp.clear();

\echo ######## N7 a cut-over row for everyone queues every identity from the first completed day
INSERT INTO summary.day_state VALUES ('ticket_daily', :'today'::date - 90, 'building', NULL), ('ticket_daily', :'today'::date - 60, 'complete', now()),
  ('ticket_daily', :'today'::date - 30, 'complete', now()), ('alert_daily', :'today'::date - 45, 'complete', now());
SELECT pg_temp.clear();
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, :'today'::date - 20, 'r6') RETURNING source_cutover_id AS cut \gset
SELECT count(*) = 1 AS ok_everyone_row_queues_one_row, min(scope) = 'ticket_all_day' AS ok_all_day_scope, min(d) = :'today'::date - 60 AS ok_from_the_first_completed_day_not_the_building_one,
       min(i) IS NULL AS ok_no_identity
FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT when only the date of the everyone row moves, the queue still starts at the first completed day (a chain switches on its start day)'
UPDATE core.source_cutover SET cutover_at = :'today'::date - 10 WHERE source_cutover_id = :cut;
SELECT count(*) = 1 AS ok_date_move_queues, min(scope) = 'ticket_all_day' AS ok_date_move_scope, min(d) = :'today'::date - 60 AS ok_date_move_from_the_first_completed_day FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT a row for the everyone pair of alerts queues alert_all_day; a row for one customer queues nothing itself'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'alert', NULL, :'today'::date - 20, 'r6') RETURNING source_cutover_id AS cut2 \gset
SELECT count(*) = 1 AS ok_alert_everyone_row_queues, min(scope) = 'alert_all_day' AS ok_alert_all_day_scope, min(d) = :'today'::date - 45 AS ok_alert_from_its_first_completed_day FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT re-pointing an everyone row to one customer, and back, queues: it stops and starts covering everyone'
UPDATE core.source_cutover SET customer_id = :c1 WHERE source_cutover_id = :cut2;
SELECT count(*) = 1 AND min(scope) = 'alert_all_day' AS ok_repoint_away_from_everyone_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.source_cutover SET customer_id = NULL WHERE source_cutover_id = :cut2;
SELECT count(*) = 1 AND min(scope) = 'alert_all_day' AS ok_repoint_back_to_everyone_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
DELETE FROM core.source_cutover WHERE source_cutover_id = :cut2;
SELECT count(*) = 1 AND min(scope) = 'alert_all_day' AS ok_removing_the_everyone_row_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :c1, :'today'::date - 5, 'r6') RETURNING source_cutover_id AS cut3 \gset
SELECT count(*) FILTER (WHERE reason LIKE 'source cut-over%') = 0 AS ok_customer_row_queues_nothing_itself FROM pg_temp.pend;
SELECT pg_temp.clear();
DELETE FROM core.source_cutover;
DELETE FROM summary.day_state;
SELECT pg_temp.clear();
\echo 'EXPECT with nothing built yet there is nothing to rebuild'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, :'today'::date - 20, 'r6');
SELECT count(*) FILTER (WHERE reason LIKE 'source cut-over%') = 0 AS ok_no_completed_day_no_rows FROM pg_temp.pend;
DELETE FROM core.source_cutover;
SELECT pg_temp.clear();

\echo ######## S9 a writer cannot choose queued_xid or processed_at
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', $q$INSERT INTO summary.rebuild_queue (scope, from_day, reason, queued_xid, processed_at) VALUES ('all_sold', NULL, 'S9 plant', '999999999'::xid8, now())$q$);
SELECT dblink_exec('c1', $q$INSERT INTO summary.rebuild_queue (scope, from_day, reason, queued_xid) VALUES ('ticket_all_day', current_date, 'S9 plant 2', '999999998'::xid8)$q$);
SELECT count(*) = 2 AS ok_both_rows_exist_in_the_writer,
       count(*) FILTER (WHERE t.queued_xid IN ('999999999', '999999998')) = 0 AS ok_the_planted_ids_were_replaced,
       count(*) FILTER (WHERE t.processed_at IS NULL) = 2 AS ok_the_processed_flag_was_cleared,
       count(DISTINCT t.queued_xid) = 1 AS ok_one_writer_one_id,
       min(t.queued_xid) = (SELECT x.xid FROM dblink('c1', 'SELECT pg_current_xact_id()::text') AS x(xid text)) AS ok_the_id_is_the_writers_own
FROM dblink('c1', 'SELECT queued_xid::text, processed_at FROM summary.rebuild_queue WHERE reason LIKE ''S9 plant%''') AS t(queued_xid text, processed_at timestamptz);
SELECT dblink_exec('c1', 'COMMIT');
SELECT count(*) = 2 AS ok_planted_rows_are_pending_not_processed FROM summary.rebuild_queue WHERE processed_at IS NULL AND reason LIKE 'S9 plant%';
SELECT dblink_disconnect('c1');
SELECT pg_temp.clear();
\echo 'EXPECT ids planted for transactions yet to come do not make those transactions skip queueing'
INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason, queued_xid)
  SELECT 'ticket_day', :i3, :'today'::date - 1000, 'S9 future', (pg_current_xact_id()::text::bigint + k)::text::xid8 FROM generate_series(1, 300) k;
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'S9-T', :'today'::date - 2, :i3);
SELECT count(*) = 1 AS ok_the_insert_still_queued_its_own_row FROM summary.rebuild_queue WHERE processed_at IS NULL AND reason = 'ticket insert' AND source_identity_id = :i3;
SELECT count(*) = 300 AS ok_planted_rows_all_belong_to_the_planting_transaction, count(DISTINCT queued_xid) = 1 AS ok_one_id FROM summary.rebuild_queue WHERE reason = 'S9 future';
SELECT pg_temp.clear();

\echo ######## P10 purge of processed rows
INSERT INTO summary.rebuild_queue (scope, reason) VALUES ('all_sold', 'purge old'), ('all_sold', 'purge recent'), ('all_sold', 'purge waiting');
UPDATE summary.rebuild_queue SET processed_at = now() - interval '40 days' WHERE reason = 'purge old';
UPDATE summary.rebuild_queue SET processed_at = now() - interval '10 days' WHERE reason = 'purge recent';
SELECT summary.purge_rebuild_queue() AS purged \gset
SELECT :purged >= 1 AS ok_purge_returns_a_count,
       NOT EXISTS (SELECT 1 FROM summary.rebuild_queue WHERE reason = 'purge old') AS ok_old_processed_row_gone,
       EXISTS (SELECT 1 FROM summary.rebuild_queue WHERE reason = 'purge recent') AS ok_recent_processed_row_kept,
       EXISTS (SELECT 1 FROM summary.rebuild_queue WHERE reason = 'purge waiting' AND processed_at IS NULL) AS ok_unprocessed_row_kept;
SELECT summary.purge_rebuild_queue(interval '5 days') AS purged2 \gset
SELECT :purged2 >= 1 AS ok_custom_retention_removes_the_ten_day_row,
       NOT EXISTS (SELECT 1 FROM summary.rebuild_queue WHERE reason = 'purge recent') AS ok_ten_day_row_gone,
       EXISTS (SELECT 1 FROM summary.rebuild_queue WHERE reason = 'purge waiting') AS ok_waiting_row_still_there;
SELECT pg_temp.clear();
SELECT summary.purge_rebuild_queue(interval '1 day') AS purged3 \gset
SELECT :purged3 = 0 AS ok_rows_processed_just_now_are_kept;
SELECT pg_temp.clear();

\echo ######## the status-only exception (P3) and what defeats it
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, norm_status, norm_severity)
  VALUES (:ta, 'P3-T', :'today'::date - 30, :i1, 'in_progress', 'low') RETURNING ticket_id AS p3 \gset
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'pending' WHERE ticket_id = :p3;
\echo 'EXPECT an open to open status-only change with no times changes no backlog day: it queues today only (b0003)'
SELECT count(*) = 1 AS ok_status_queues, min(d) = :'today'::date AS ok_open_to_open_status_today_only FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET source_status = 'On Hold' WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date AS ok_source_status_only_today_only FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT a status-only change that flips whether the ticket counts in the backlog (open, or has a resolved or closed time) queues from the open day (b0003); each is checked against a rebuild from scratch in the integration tests'
UPDATE core.ticket SET norm_status = 'closed' WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 30 AS ok_close_with_no_time_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET closed_at = :'today'::date - 3 WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 30 AS ok_end_time_filled_in_of_a_non_open_ticket_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET closed_at = NULL WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 30 AS ok_only_end_time_cleared_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'in_progress' WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 30 AS ok_reopen_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET closed_at = :'today'::date - 3 WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 3 AS ok_time_on_an_open_ticket_stays_cheap FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'closed', closed_at = NULL WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 30 AS ok_open_with_time_closed_and_time_cleared_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'in_progress' WHERE ticket_id = :p3;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'resolved', resolved_at = :'today'::date - 6 WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 6 AS ok_resolved_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET resolved_at = :'today'::date - 8, closed_at = :'today'::date - 2 WHERE ticket_id = :p3;
SELECT min(d) = :'today'::date - 8 AS ok_resolved_moved_earlier_keeps_the_earlier_of_old_and_new FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT status plus housekeeping columns is still the cheap case'
UPDATE core.ticket SET norm_status = 'closed', source_url = 'https://example.test/x', source_metrics = '{"a": 1}', reassignment_count = 4 WHERE ticket_id = :p3;
SELECT count(*) = 1 AND min(d) = :'today'::date - 8 AS ok_status_plus_housekeeping_stays_cheap_the_earlier_of_today_and_the_resolved_days FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT status plus any other rollup column reaches back to the open day'
UPDATE core.ticket SET norm_status = 'resolved', norm_severity = 'high' WHERE ticket_id = :p3;
SELECT count(*) = 1 AND min(d) = :'today'::date - 30 AS ok_status_plus_severity_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_status = 'in_progress', reopen_count = 1 WHERE ticket_id = :p3;
SELECT count(*) = 1 AND min(d) = :'today'::date - 30 AS ok_status_plus_reopen_count_from_the_open_day FROM pg_temp.pend;
SELECT pg_temp.clear();

\echo ######## old and new identity are both queued
UPDATE core.ticket SET source_identity_id = :i2 WHERE ticket_id = :p3;
SELECT count(*) = 2 AS ok_two_rows, bool_and(d = :'today'::date - 30) AS ok_same_day, count(*) FILTER (WHERE i = :i1) = 1 AS ok_old_identity, count(*) FILTER (WHERE i = :i2) = 1 AS ok_new_identity FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET source_identity_id = NULL WHERE ticket_id = :p3;
SELECT count(*) FILTER (WHERE scope = 'ticket_day' AND i = :i2) = 1 AS ok_old_identity_queued, count(*) FILTER (WHERE scope = 'ticket_noid_day') = 1 AS ok_noid_queued FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET source_identity_id = :i1 WHERE ticket_id = :p3;
SELECT count(*) FILTER (WHERE scope = 'ticket_day' AND i = :i1) = 1 AS ok_new_identity_queued, count(*) FILTER (WHERE scope = 'ticket_noid_day') = 1 AS ok_noid_queued_as_the_old_side FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT alerts too'
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id) VALUES (:'today'::date - 12 + time '10:00', :al, 'ID-A', 'low', :i1);
SELECT pg_temp.clear();
UPDATE core.alert SET source_identity_id = :i2 WHERE source_key = 'ID-A';
SELECT count(*) = 2 AS ok_alert_two_rows, count(*) FILTER (WHERE i = :i1) = 1 AND count(*) FILTER (WHERE i = :i2) = 1 AS ok_alert_old_and_new FROM pg_temp.pend WHERE scope = 'alert_day';
SELECT pg_temp.clear();

\echo ######## one row per identity per statement, with the earliest day
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id)
  SELECT :ta, 'BK' || g, :'today'::date - (g % 40), CASE g % 3 WHEN 0 THEN :i1 WHEN 1 THEN :i2 ELSE :i3 END FROM generate_series(1, 300) g;
SELECT count(*) = 3 AS ok_three_identity_rows, count(DISTINCT i) = 3 AS ok_one_per_identity,
       (SELECT d FROM pg_temp.pend WHERE i = :i1) = (SELECT min(opened_at)::date FROM core.ticket WHERE source_key LIKE 'BK%' AND source_identity_id = :i1) AS ok_i1_earliest,
       (SELECT d FROM pg_temp.pend WHERE i = :i3) = (SELECT min(opened_at)::date FROM core.ticket WHERE source_key LIKE 'BK%' AND source_identity_id = :i3) AS ok_i3_earliest
FROM pg_temp.pend;
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id)
  SELECT :ta, 'BM' || g, :'today'::date - 5, CASE WHEN g % 2 = 0 THEN :i1 END FROM generate_series(1, 10) g;
SELECT count(*) = 2 AS ok_identity_and_noid_rows, count(*) FILTER (WHERE scope = 'ticket_noid_day') = 1 AS ok_one_noid_row FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT one transaction queues one row per identity; an earlier day queues again, a later one is covered'
BEGIN;
UPDATE core.ticket SET norm_class = 'task' WHERE ticket_id = :p3;       -- from its open day, 30 days ago
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'TX-1', :'today'::date - 3, :i1);
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'TX-2', :'today'::date - 90, :i1);
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'TX-3', :'today'::date - 60, :i1);
COMMIT;
SELECT count(*) = 2 AS ok_two_rows_for_the_identity, min(d) = :'today'::date - 90 AS ok_the_earliest_day_is_queued
FROM pg_temp.pend WHERE i = :i1;
SELECT pg_temp.clear();

\echo ######## a change to a column nobody thought of is covered by default
\echo 'EXPECT adding a column to core.ticket and changing it queues; so does a new alert column'
SELECT pg_temp.clear();
BEGIN;
ALTER TABLE core.ticket ADD COLUMN zz_new_col integer;
UPDATE core.ticket SET zz_new_col = 1 WHERE ticket_id = :p3;
SELECT count(*) FILTER (WHERE scope = 'ticket_day' AND i = :i1 AND d = :'today'::date - 30) AS new_ticket_col_rows FROM pg_temp.pend \gset
ROLLBACK;
BEGIN;
ALTER TABLE core.alert ADD COLUMN zz_new_col integer;
UPDATE core.alert SET zz_new_col = 1 WHERE source_key = 'ID-A';
SELECT count(*) FILTER (WHERE scope = 'alert_day' AND i = :i2 AND d = :'today'::date - 12) AS new_alert_col_rows FROM pg_temp.pend \gset
ROLLBACK;
SELECT :new_ticket_col_rows = 1 AS ok_new_ticket_column_queues, :new_alert_col_rows = 1 AS ok_new_alert_column_queues;
SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid IN ('core.ticket'::regclass, 'core.alert'::regclass) AND attname = 'zz_new_col' AND NOT attisdropped) AS ok_the_test_column_is_gone;
SELECT count(*) = 0 AS ok_the_rolled_back_changes_left_no_queue_rows FROM pg_temp.pend;

\echo ######## every column of core.ticket and core.alert is classified: on the ignore list, or proven to queue
\echo 'EXPECT adding a column breaks this until someone decides which side it is on'
CREATE TEMP TABLE chg (kind text, ord int, col text, assign text);
CREATE TEMP TABLE upd (kind text, col text, n bigint);
CREATE TEMP TABLE res (kind text, col text, n bigint);
INSERT INTO core.assignee (source_system_id, source_key, username) VALUES (:ta, 'HK-AS', 'hk');
INSERT INTO core.team (code, name) VALUES ('hk-team', 'HK');
INSERT INTO core.automation_rule (source_system_id, source_key, name, rule_kind, scope) VALUES (:al, 'HK-RULE', 'hk', 'threshold', 'global');
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, norm_status, norm_severity)
  VALUES (:ta, 'HK-T', :'today'::date - 30, :i1, 'in_progress', 'low') RETURNING ticket_id AS hkt \gset
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id)
  VALUES (:'today'::date - 10 + time '10:00', :al, 'HK-A', 'low', :i1) RETURNING alert_id AS hka \gset
-- housekeeping: must NOT queue
INSERT INTO chg VALUES
 ('t_hk', 1,  'updated_at',             $$updated_at = clock_timestamp() + interval '1 day'$$),
 ('t_hk', 2,  'created_at',             $$created_at = created_at - interval '1 day'$$),
 ('t_hk', 3,  'source_updated_at',      $$source_updated_at = clock_timestamp()$$),
 ('t_hk', 4,  'source_url',             $$source_url = 'https://example.test/' || clock_timestamp()::text$$),
 ('t_hk', 5,  'source_number',          $$source_number = 'N-' || clock_timestamp()::text$$),
 ('t_hk', 6,  'source_product',         $$source_product = 'P-' || clock_timestamp()::text$$),
 ('t_hk', 7,  'source_class',           $$source_class = 'C-' || clock_timestamp()::text$$),
 ('t_hk', 8,  'source_severity',        $$source_severity = 'S-' || clock_timestamp()::text$$),
 ('t_hk', 9,  'source_priority',        $$source_priority = 'P-' || clock_timestamp()::text$$),
 ('t_hk', 10, 'norm_priority',          $$norm_priority = CASE WHEN norm_priority = 'p1' THEN 'p2' ELSE 'p1' END$$),
 ('t_hk', 11, 'assignee_id',            $$assignee_id = (SELECT assignee_id FROM core.assignee WHERE source_key = 'HK-AS')$$),
 ('t_hk', 12, 'team_id',                $$team_id = (SELECT team_id FROM core.team WHERE code = 'hk-team')$$),
 ('t_hk', 13, 'on_hold_seconds',        $$on_hold_seconds = COALESCE(on_hold_seconds, 0) + 1$$),
 ('t_hk', 14, 'reassignment_count',     $$reassignment_count = reassignment_count + 1$$),
 ('t_hk', 15, 'source_metrics',         $$source_metrics = source_metrics || jsonb_build_object('k', clock_timestamp()::text)$$),
 ('t_hk', 16, 'opened_at_is_estimated', $$opened_at_is_estimated = NOT opened_at_is_estimated$$),
 ('a_hk', 1,  'updated_at',             $$updated_at = clock_timestamp() + interval '1 day'$$),
 ('a_hk', 2,  'source_updated_at',      $$source_updated_at = clock_timestamp()$$),
 ('a_hk', 3,  'source_url',             $$source_url = 'https://example.test/' || clock_timestamp()::text$$),
 ('a_hk', 4,  'source_metrics',         $$source_metrics = source_metrics || jsonb_build_object('k', clock_timestamp()::text)$$),
 ('a_hk', 5,  'source_product',         $$source_product = 'P-' || clock_timestamp()::text$$),
 ('a_hk', 6,  'alert_type',             $$alert_type = 'T-' || clock_timestamp()::text$$),
 ('a_hk', 7,  'source_severity',        $$source_severity = 'S-' || clock_timestamp()::text$$),
 ('a_hk', 8,  'source_status',          $$source_status = 'S-' || clock_timestamp()::text$$),
 ('a_hk', 9,  'norm_status',            $$norm_status = CASE WHEN norm_status = 'new' THEN 'in_progress' ELSE 'new' END$$);
-- everything else: MUST queue
INSERT INTO chg VALUES
 ('t_mq', 1,  'source_system_id',    format('source_system_id = %s', :tb)),
 ('t_mq', 2,  'source_key',          $$source_key = source_key || 'x'$$),
 ('t_mq', 3,  'source_identity_id',  format('source_identity_id = %s', :i2)),
 ('t_mq', 4,  'offering_id',         format('offering_id = %s', :oa)),
 ('t_mq', 5,  'origin',              $$origin = 'customer'$$),
 ('t_mq', 6,  'is_audit_mode',       $$is_audit_mode = true$$),
 ('t_mq', 7,  'norm_class',          $$norm_class = 'problem'$$),
 ('t_mq', 8,  'norm_status',         $$norm_status = 'pending'$$),
 ('t_mq', 9,  'source_status',       $$source_status = 'Waiting'$$),
 ('t_mq', 10, 'norm_severity',       $$norm_severity = 'critical'$$),
 ('t_mq', 11, 'parent_ticket_id',    format('parent_ticket_id = %s', :p3)),
 ('t_mq', 12, 'opened_at',           $$opened_at = opened_at - interval '2 days'$$),
 ('t_mq', 13, 'acknowledged_at',     $$acknowledged_at = clock_timestamp() - interval '20 days'$$),
 ('t_mq', 14, 'first_response_at',   $$first_response_at = clock_timestamp() - interval '19 days'$$),
 ('t_mq', 15, 'resolved_at',         $$resolved_at = clock_timestamp() - interval '10 days'$$),
 ('t_mq', 16, 'closed_at',           $$closed_at = clock_timestamp() - interval '9 days'$$),
 ('t_mq', 17, 'time_worked_seconds', $$time_worked_seconds = COALESCE(time_worked_seconds, 0) + 60$$),
 ('t_mq', 18, 'reopen_count',        $$reopen_count = reopen_count + 1$$),
 ('t_mq', 19, 'source_deleted_at',   $$source_deleted_at = clock_timestamp()$$),
 ('a_mq', 1,  'source_system_id',    format('source_system_id = %s', :sf)),
 ('a_mq', 2,  'source_key',          $$source_key = source_key || 'x'$$),
 ('a_mq', 3,  'source_identity_id',  format('source_identity_id = %s', :i3)),
 ('a_mq', 4,  'offering_id',         format('offering_id = %s', :oa)),
 ('a_mq', 5,  'norm_severity',       $$norm_severity = 'critical'$$),
 ('a_mq', 6,  'received_at',         $$received_at = received_at + interval '1 hour'$$),
 ('a_mq', 7,  'disposition',         $$disposition = 'handed_to_person', disposition_at = clock_timestamp()$$),
 ('a_mq', 8,  'disposition_at',      $$disposition_at = disposition_at + interval '1 minute'$$),
 ('a_mq', 9,  'disposition_rule_id', $$disposition_rule_id = (SELECT automation_rule_id FROM core.automation_rule WHERE source_key = 'HK-RULE')$$),
 ('a_mq', 10, 'ticket_id',           format('ticket_id = %s', :p3)),
 ('a_mq', 11, 'closed_at',           $$closed_at = clock_timestamp()$$);
SELECT NOT EXISTS (
  SELECT a.attname FROM pg_attribute a
  WHERE a.attrelid = 'core.ticket'::regclass AND a.attnum > 0 AND NOT a.attisdropped
    AND a.attname NOT IN ('ticket_id', 'chain_root_ticket_id', 'chain_depth', 'migrated_from_ticket_id')   -- trigger-set or tested in N1
    AND a.attname NOT IN (SELECT col FROM chg WHERE kind IN ('t_hk', 't_mq'))) AS ok_every_ticket_column_is_classified,
  NOT EXISTS (
  SELECT a.attname FROM pg_attribute a
  WHERE a.attrelid = 'core.alert'::regclass AND a.attnum > 0 AND NOT a.attisdropped
    AND a.attname NOT IN ('alert_id')
    AND a.attname NOT IN (SELECT col FROM chg WHERE kind IN ('a_hk', 'a_mq'))) AS ok_every_alert_column_is_classified;
SELECT pg_temp.clear();
-- one autocommit statement at a time (psql \gexec): the queue de-duplicates inside a transaction, so each change gets its own
SELECT stmt FROM (
  SELECT c.kind, c.ord, 0 AS s, 'SELECT pg_temp.clear()' AS stmt FROM chg c WHERE c.kind IN ('t_hk', 't_mq')
  UNION ALL
  SELECT c.kind, c.ord, 1, format('WITH u AS (UPDATE core.ticket SET %s WHERE ticket_id = %s RETURNING 1) INSERT INTO upd SELECT %L, %L, count(*) FROM u', c.assign, :hkt, c.kind, c.col)
    FROM chg c WHERE c.kind IN ('t_hk', 't_mq')
  UNION ALL
  SELECT c.kind, c.ord, 2, format('INSERT INTO res SELECT %L, %L, count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL', c.kind, c.col)
    FROM chg c WHERE c.kind IN ('t_hk', 't_mq')
) x ORDER BY x.kind, x.ord, x.s \gexec
SELECT stmt FROM (
  SELECT c.kind, c.ord, 0 AS s, 'SELECT pg_temp.clear()' AS stmt FROM chg c WHERE c.kind IN ('a_hk', 'a_mq')
  UNION ALL
  SELECT c.kind, c.ord, 1, format('WITH u AS (UPDATE core.alert SET %s WHERE alert_id = %s RETURNING 1) INSERT INTO upd SELECT %L, %L, count(*) FROM u', c.assign, :hka, c.kind, c.col)
    FROM chg c WHERE c.kind IN ('a_hk', 'a_mq')
  UNION ALL
  SELECT c.kind, c.ord, 2, format('INSERT INTO res SELECT %L, %L, count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL', c.kind, c.col)
    FROM chg c WHERE c.kind IN ('a_hk', 'a_mq')
) x ORDER BY x.kind, x.ord, x.s \gexec
SELECT count(*) = 16 AND bool_and(n = 1) AS ok_every_ticket_housekeeping_update_ran FROM upd WHERE kind = 't_hk';
SELECT count(*) = 16 AND bool_and(n = 0) AS ok_no_ticket_housekeeping_column_queues FROM res WHERE kind = 't_hk';
SELECT count(*) = 19 AND bool_and(n = 1) AS ok_every_ticket_rollup_update_ran FROM upd WHERE kind = 't_mq';
SELECT count(*) = 19 AND bool_and(n >= 1) AS ok_every_ticket_rollup_column_queues FROM res WHERE kind = 't_mq';
SELECT count(*) = 9 AND bool_and(n = 1) AS ok_every_alert_housekeeping_update_ran FROM upd WHERE kind = 'a_hk';
SELECT count(*) = 9 AND bool_and(n = 0) AS ok_no_alert_housekeeping_column_queues FROM res WHERE kind = 'a_hk';
SELECT count(*) = 11 AND bool_and(n = 1) AS ok_every_alert_rollup_update_ran FROM upd WHERE kind = 'a_mq';
SELECT count(*) = 11 AND bool_and(n >= 1) AS ok_every_alert_rollup_column_queues FROM res WHERE kind = 'a_mq';
SELECT col AS failing_column, kind FROM res WHERE (kind IN ('t_hk', 'a_hk') AND n <> 0) OR (kind IN ('t_mq', 'a_mq') AND n < 1);
SELECT pg_temp.clear();

\echo ######## alerts: direct partition writes and partition-moving updates
SELECT format('core.alert_%s', extract(year FROM :'today'::date)::int) AS pcur \gset
SELECT pg_temp.err(format($q$INSERT INTO %s (received_at, source_system_id, source_key, norm_severity, source_identity_id) VALUES (date_trunc('year', now()) + interval '2 hours', %s, 'PART-A', 'low', %s)$q$, :'pcur', :al, :i1)) IS NULL AS ok_direct_insert_works;
SELECT count(*) = 1 AS ok_direct_insert_queues, min(scope) = 'alert_day' AND min(i) = :i1 AS ok_direct_insert_scope FROM pg_temp.pend;
SELECT pg_temp.clear();
SELECT pg_temp.err(format($q$UPDATE %s SET norm_severity = 'critical' WHERE source_key = 'PART-A'$q$, :'pcur')) IS NULL AS ok_direct_update_works;
SELECT count(*) = 1 AS ok_direct_update_queues, min(d) = date_trunc('year', :'today'::date)::date AS ok_direct_update_from_its_day FROM pg_temp.pend;
SELECT pg_temp.clear();
SELECT pg_temp.err(format($q$UPDATE %s SET source_url = 'https://example.test/q' WHERE source_key = 'PART-A'$q$, :'pcur')) IS NULL AS ok_direct_housekeeping_update_works;
SELECT count(*) = 0 AS ok_direct_housekeeping_update_is_silent FROM pg_temp.pend;
SELECT pg_temp.err(format($q$DELETE FROM %s WHERE source_key = 'PART-A'$q$, :'pcur')) IS NULL AS ok_direct_delete_works;
SELECT count(*) = 1 AS ok_direct_delete_queues FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT an update through the parent that moves the row to another year queues once, from the earlier day, for the identity'
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id)
  VALUES (:'today'::date - 400 + time '10:00', :al, 'MOVE-A', 'low', :i2);
SELECT pg_temp.clear();
SELECT make_timestamptz(extract(year FROM :'today'::date)::int + 1, 6, 15, 10, 0, 0, 'UTC') AS later \gset
UPDATE core.alert SET received_at = :'later' WHERE source_key = 'MOVE-A';
SELECT count(*) = 1 AS ok_row_movement_queues_once, min(d) = :'today'::date - 400 AS ok_from_the_earlier_day, min(i) = :i2 AS ok_row_movement_identity FROM pg_temp.pend;
SELECT (SELECT count(*) FROM core.alert WHERE source_key = 'MOVE-A') = 1 AS ok_the_row_moved_and_exists_once;
DELETE FROM core.alert WHERE source_key = 'MOVE-A';
SELECT pg_temp.clear();
\echo 'EXPECT every alert partition, and a partition created later, carries all three triggers'
SELECT count(*) = 0 AS ok_no_partition_lacks_a_rebuild_trigger
FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'core.alert'::regclass
  AND (SELECT count(*) FROM pg_trigger t WHERE t.tgrelid = c.oid AND t.tgfoid = 'core.queue_alert_rebuild'::regproc AND NOT t.tgisinternal) <> 3;
BEGIN;
SELECT core.ensure_year_partitions('core.alert'::regclass, extract(year FROM :'today'::date)::int + 20, 1) AS made \gset
SELECT (SELECT count(*) FROM pg_trigger t WHERE t.tgrelid = format('core.alert_%s', extract(year FROM :'today'::date)::int + 20)::regclass
        AND t.tgfoid = 'core.queue_alert_rebuild'::regproc) = 3 AS ok_new_partition_has_three_triggers,
       (SELECT count(*) FROM pg_trigger t WHERE t.tgrelid = format('core.alert_%s', extract(year FROM :'today'::date)::int + 20)::regclass
        AND t.tgname = 'alert_rebuild_del' AND t.tgoldtable = 'old_rows' AND t.tgnewtable IS NULL) = 1 AS ok_the_delete_trigger_reads_old_rows;
ROLLBACK;
SELECT (SELECT count(*) FROM pg_trigger t WHERE t.tgrelid = 'core.ticket'::regclass AND t.tgfoid = 'core.queue_ticket_rebuild'::regproc) = 3 AS ok_ticket_has_three_statement_triggers,
       (SELECT bool_and((t.tgtype & 1) = 0) FROM pg_trigger t WHERE t.tgfoid = 'core.queue_ticket_rebuild'::regproc) AS ok_ticket_triggers_are_statement_level,
       (SELECT count(*) FROM pg_trigger t WHERE t.tgrelid = 'core.ticket_sla_result'::regclass AND t.tgfoid = 'core.queue_ticket_sla_rebuild'::regproc) = 3 AS ok_sla_result_has_three_triggers;

\echo ######## the claim and the monitor with the new scopes
SELECT pg_temp.clear();
INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason) VALUES
 ('ticket_day', :i1, :'today'::date - 5, 'a'), ('ticket_day', :i1, :'today'::date - 9, 'b'), ('ticket_day', :i2, :'today'::date - 2, 'c'),
 ('alert_day', :i1, :'today'::date - 3, 'd');
INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES
 ('ticket_noid_day', :'today'::date - 4, 'e'), ('ticket_all_day', :'today'::date - 70, 'f'), ('alert_noid_day', :'today'::date - 1, 'g'), ('alert_all_day', NULL, 'h');
SELECT count(*) = 7 AS ok_monitor_seven_targets,
       count(*) FILTER (WHERE target = 'identity') = 3 AS ok_monitor_identity_targets,
       count(*) FILTER (WHERE target = 'no_identity') = 2 AS ok_monitor_no_identity_targets,
       count(*) FILTER (WHERE target = 'all') = 2 AS ok_monitor_all_targets
FROM summary.v_rebuild_pending;
CREATE TEMP TABLE claimed AS SELECT * FROM summary.claim_rebuild();
SELECT count(*) = 7 AS ok_claim_seven_rows,
       (SELECT queued_rows = 2 AND from_day = :'today'::date - 9 AND customer_id IS NULL FROM claimed WHERE scope = 'ticket_day' AND source_identity_id = :i1) AS ok_one_row_per_identity_with_the_earliest_day,
       (SELECT queued_rows = 1 AND from_day = :'today'::date - 2 FROM claimed WHERE scope = 'ticket_day' AND source_identity_id = :i2) AS ok_second_identity_its_own_row,
       (SELECT queued_rows = 1 AND source_identity_id IS NULL FROM claimed WHERE scope = 'ticket_noid_day') AS ok_noid_scope_has_no_identity,
       (SELECT from_day = :'today'::date - 70 FROM claimed WHERE scope = 'ticket_all_day') AS ok_all_scope_day,
       (SELECT from_day IS NULL FROM claimed WHERE scope = 'alert_all_day') AS ok_all_scope_whole_history
FROM claimed;
SELECT count(*) = 0 AS ok_second_claim_empty FROM summary.claim_rebuild();

\echo ######## the new functions carry a pinned search_path
SELECT bool_and(p.proconfig @> ARRAY['search_path=pg_catalog, pg_temp']) AS ok_all_new_functions_pinned, count(*) = 10 AS ok_ten_functions_checked
FROM pg_proc p
WHERE p.oid IN ('core.queue_ticket_rebuild'::regproc, 'core.queue_ticket_sla_rebuild'::regproc, 'core.queue_alert_rebuild'::regproc,
                'core.queue_identity_days'::regproc, 'core.ticket_chain_identities'::regproc, 'summary.rebuild_queue_force_xid'::regproc,
                'summary.purge_rebuild_queue'::regproc, 'summary.claim_rebuild()'::regprocedure, 'summary.claim_rebuild(text[])'::regprocedure,
                'core.row_compare_sql'::regproc);
\echo END_OF_SCRIPT
