-- Round 5 (the summary rebuild queue): run against a fresh database loaded with the schema, session in UTC.
-- dblink is created here, in the TEST database only (never in the schema file).
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round5_queue.sql
-- Items E2 E3 B3 P3 R5 B10 P4. Every "ok_*" column must be true. The script runs in autocommit mode on purpose:
-- the point of most items is what one transaction does or does not see of another's queue rows. Dates are
-- relative to core.utc_today(), so nothing here depends on the calendar.
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

-- Runs a statement; returns its error text, or NULL when it succeeded.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END $$;
-- Marks every pending queue row done (a between-items reset that does not go through the function under test).
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('alert_a','AA','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id, c, c FROM core.product_family, unnest(ARRAY['offA','offB']) c;
SELECT offering_id AS oa FROM core.offering WHERE code = 'offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code = 'offB' \gset
INSERT INTO core.customer (display_name) VALUES ('Q one') RETURNING customer_id AS c1 \gset
INSERT INTO core.customer (display_name) VALUES ('Q two') RETURNING customer_id AS c2 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'Q-ID-1','Q','active') RETURNING source_identity_id AS i1 \gset
SELECT core.utc_today() AS today \gset
SELECT pg_temp.clear();

\echo ######## E2 a row committed after the job claimed is not swallowed
\echo 'EXPECT the job claims only rows that were committed when it ran; the writer that commits later is still pending'
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', format($q$INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (%s,'E2-LATE','%s')$q$, :ta, :'today'::date - 10));
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'E2-OTHER', :'today'::date - 20);   -- commits at once, with a HIGHER rebuild_id
SELECT count(*) = 1 AS ok_one_committed_row_pending FROM summary.v_rebuild_pending WHERE scope = 'ticket_noid_day';
SELECT scope AS c_scope, from_day AS c_day, queued_rows AS c_rows FROM summary.claim_rebuild() \gset
SELECT :'c_scope' = 'ticket_noid_day' AS ok_job_got_ticket_day, :'c_day'::date = :'today'::date - 20 AS ok_job_saw_only_committed_day, :c_rows = 1 AS ok_one_row_claimed;
SELECT dblink_exec('c1', 'COMMIT');
SELECT count(*) = 1 AS ok_late_commit_still_pending, min(from_day) = :'today'::date - 10 AS ok_its_day_is_intact
FROM summary.v_rebuild_pending WHERE scope = 'ticket_noid_day';
SELECT (SELECT min(rebuild_id) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day')
     < (SELECT max(rebuild_id) FROM summary.rebuild_queue WHERE processed_at IS NOT NULL AND scope = 'ticket_noid_day')
       AS ok_the_late_row_has_the_lower_id;   -- the case where claiming "up to the highest id read" lost the row
SELECT from_day = :'today'::date - 10 AS ok_next_claim_returns_it FROM summary.claim_rebuild() WHERE scope = 'ticket_noid_day';
SELECT count(*) = 0 AS ok_nothing_left FROM summary.v_rebuild_pending;
SELECT dblink_disconnect('c1');

\echo ######## E3 a change made while the job claims is still queued
\echo 'EXPECT a writer is never told to skip because of a row another transaction owns'
INSERT INTO core.ticket (source_system_id, source_key, opened_at, norm_status) VALUES (:ta, 'E3-OLD', :'today'::date - 30, 'in_progress');
INSERT INTO core.ticket (source_system_id, source_key, opened_at, norm_status) VALUES (:ta, 'E3-B', :'today'::date - 5, 'in_progress');
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'E3-COVER', :'today'::date - 40);   -- an unprocessed row that covers every later day
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
SELECT dblink_exec('c1', 'BEGIN');
SELECT dblink_exec('c1', $q$UPDATE core.ticket SET norm_status = 'resolved' WHERE source_key = 'E3-B'$q$);   -- would have been skipped: the covering row is already there
-- the job claims and rebuilds before the writer commits
SELECT count(*) AS n_claimed FROM summary.claim_rebuild() \gset
SELECT dblink_exec('c1', 'COMMIT');
SELECT :n_claimed = 1 AS ok_job_claimed_the_cover_row,
       (SELECT count(*) = 1 FROM summary.v_rebuild_pending WHERE scope = 'ticket_noid_day') AS ok_writers_change_stays_queued;
SELECT dblink_disconnect('c1');
SELECT pg_temp.clear();
\echo 'EXPECT two separate transactions queue two rows (no skip across transactions), one transaction queues one'
UPDATE core.ticket SET norm_status = 'in_progress' WHERE source_key = 'E3-B';
UPDATE core.ticket SET norm_status = 'resolved' WHERE source_key = 'E3-B';
SELECT count(*) = 2 AS ok_two_transactions_two_rows FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
BEGIN;
UPDATE core.ticket SET norm_status = 'in_progress' WHERE source_key = 'E3-B';
UPDATE core.ticket SET norm_status = 'resolved' WHERE source_key = 'E3-B';
UPDATE core.ticket SET norm_status = 'closed' WHERE source_key = 'E3-B';
COMMIT;
SELECT count(*) = 1 AS ok_one_transaction_one_row FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
BEGIN;
UPDATE core.ticket SET opened_at = :'today'::date - 3 WHERE source_key = 'E3-B';      -- later day first
UPDATE core.ticket SET opened_at = :'today'::date - 9 WHERE source_key = 'E3-B';      -- an earlier day is queued again
UPDATE core.ticket SET opened_at = :'today'::date - 7 WHERE source_key = 'E3-B';      -- a later one is covered
COMMIT;
SELECT count(*) = 2 AS ok_earlier_day_queued_again, min(from_day) = :'today'::date - 9 AS ok_earliest_day
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
\echo 'EXPECT the cut-over branch has no cross-transaction skip either'
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'E3-OLDEST', :'today'::date - 400);   -- a committed unprocessed row from long ago
INSERT INTO summary.day_state VALUES ('ticket_daily', :'today'::date - 100, 'complete', now());   -- round 6: an everyone row queues from the first completed day
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :'today'::date - 30, 'q');
SELECT count(*) FILTER (WHERE reason LIKE 'source cut-over%') = 1 AS ok_cutover_queued_despite_older_row
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_all_day';
DELETE FROM core.source_cutover;
DELETE FROM summary.day_state;

\echo ######## the claim: one statement, coalesced to one row per scope and target
SELECT pg_temp.clear();
INSERT INTO summary.rebuild_queue (scope, source_identity_id, customer_id, reason) VALUES
 ('identity', :i1, :c1, 'a'), ('identity', :i1, :c2, 'b'), ('identity', :i1, NULL, 'c'),
 ('customer', NULL, :c1, 'd'), ('customer', NULL, :c1, 'e'),
 ('all_sold', NULL, NULL, 'f'), ('all_sold', NULL, NULL, 'g');
INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES
 ('ticket_noid_day', :'today'::date - 5, 'h'), ('ticket_noid_day', :'today'::date - 9, 'i'), ('alert_noid_day', :'today'::date - 2, 'j');
SELECT count(*) = 5 AS ok_monitor_five_targets,
       count(*) FILTER (WHERE scope = 'identity') = 1 AS ok_monitor_identity_is_one_target,
       sum(queued_rows) FILTER (WHERE scope = 'identity') = 3 AS ok_monitor_identity_three_rows,
       bool_and(customer_id IS NULL) FILTER (WHERE scope = 'identity') AS ok_monitor_no_customer_on_identity
FROM summary.v_rebuild_pending;
CREATE TEMP TABLE claimed AS SELECT * FROM summary.claim_rebuild();
SELECT count(*) = 5 AS ok_five_rows,
       (SELECT queued_rows = 3 AND customer_id IS NULL FROM claimed WHERE scope = 'identity' AND source_identity_id = :i1) AS ok_identity_coalesced_regardless_of_customer,
       (SELECT queued_rows = 2 AND customer_id = :c1 FROM claimed WHERE scope = 'customer') AS ok_customer_coalesced,
       (SELECT queued_rows = 2 AND from_day IS NULL FROM claimed WHERE scope = 'all_sold') AS ok_all_sold_whole_history,
       (SELECT queued_rows = 2 AND from_day = :'today'::date - 9 FROM claimed WHERE scope = 'ticket_noid_day') AS ok_ticket_day_earliest,
       (SELECT queued_rows = 1 AND from_day = :'today'::date - 2 FROM claimed WHERE scope = 'alert_noid_day') AS ok_alert_day
FROM claimed;
SELECT count(*) = 0 AS ok_nothing_pending_after_claim FROM summary.v_rebuild_pending;
SELECT count(*) = 0 AS ok_second_claim_empty FROM summary.claim_rebuild();

\echo ######## R5 B10 the identity-link and customer branches queue once per transaction
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:i1, :c1, 'manual', 1, 'confirmed', 'q', :'today'::date - 100);
SELECT count(*) = 1 AS ok_new_link_queues FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'identity';
SELECT pg_temp.clear();
\echo 'EXPECT note-only updates queue nothing'
UPDATE core.identity_link SET note = 'one' WHERE source_identity_id = :i1;
UPDATE core.identity_link SET note = 'two' WHERE source_identity_id = :i1;
SELECT count(*) = 0 AS ok_note_only_silent FROM summary.rebuild_queue WHERE processed_at IS NULL;
\echo 'EXPECT ending a link and making another for a different customer in one transaction is ONE identity target'
BEGIN;
UPDATE core.identity_link SET valid_to = :'today'::date - 1 WHERE source_identity_id = :i1;
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:i1, :c2, 'manual', 1, 'confirmed', 'q', :'today'::date - 1);
COMMIT;
SELECT count(*) = 1 AS ok_one_identity_row FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'identity';
SELECT count(*) = 1 AS ok_one_identity_target FROM summary.v_rebuild_pending WHERE target = 'identity';
SELECT pg_temp.clear();
\echo 'EXPECT a change of valid_to alone does queue'
UPDATE core.identity_link SET valid_to = :'today'::date WHERE source_identity_id = :i1 AND customer_id = :c2;
SELECT count(*) = 1 AS ok_valid_to_change_queues FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'identity';
SELECT pg_temp.clear();
\echo 'EXPECT three parent moves of the same customer in one transaction queue one row per customer'
INSERT INTO core.customer (display_name) VALUES ('Q parent A') RETURNING customer_id AS pa \gset
INSERT INTO core.customer (display_name) VALUES ('Q parent B') RETURNING customer_id AS pb \gset
INSERT INTO core.customer (display_name) VALUES ('Q child') RETURNING customer_id AS ch \gset
SELECT pg_temp.clear();
BEGIN;
UPDATE core.customer SET source_parent_customer_id = :pa WHERE customer_id = :ch;
UPDATE core.customer SET source_parent_customer_id = :pb WHERE customer_id = :ch;
UPDATE core.customer SET source_parent_customer_id = :pa WHERE customer_id = :ch;
COMMIT;
SELECT count(*) = 3 AS ok_three_customers_once_each, count(DISTINCT customer_id) = 3 AS ok_all_distinct
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'customer';
SELECT pg_temp.clear();

\echo ######## B3 P3 ticket rebuild triggers: which changes queue, and from which day
INSERT INTO core.ticket (source_system_id, source_key, opened_at, norm_status, norm_severity, norm_class, source_identity_id)
  VALUES (:ta, 'B3-T', :'today'::date - 30, 'in_progress', 'high', 'incident', :i1) RETURNING ticket_id AS bt \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'B3-PARENT', :'today'::date - 60) RETURNING ticket_id AS bp \gset
SELECT pg_temp.clear();
\echo 'EXPECT a late or backfilled insert queues from its own open day; an insert dated today queues too (round 6: no "before today" filter)'
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'B3-LATE', :'today'::date - 12);
SELECT count(*) = 1 AS ok_late_insert_queued, min(from_day) = :'today'::date - 12 AS ok_from_its_open_day FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:ta, 'B3-TODAY', now());
SELECT count(*) = 1 AS ok_insert_today_queues, min(from_day) = :'today'::date AS ok_insert_today_from_today FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT a bulk of late inserts in one statement queues one row from the earliest day'
INSERT INTO core.ticket (source_system_id, source_key, opened_at) SELECT :ta, 'B3-BULK' || g, :'today'::date - (21 - g) FROM generate_series(1, 20) g;   -- earliest day first: the worst order for a skip rule is latest first, which queues one row per new low
SELECT count(*) = 1 AS ok_bulk_one_row, min(from_day) = :'today'::date - 20 AS ok_bulk_earliest FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT severity, class, offering and time worked reach back to the ticket own open day'
UPDATE core.ticket SET norm_severity = 'low' WHERE ticket_id = :bt;
SELECT count(*) = 1 AS ok_severity_queued, min(from_day) = :'today'::date - 30 AS ok_severity_from_open_day FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_class = 'problem' WHERE ticket_id = :bt;
SELECT count(*) = 1 AND min(from_day) = :'today'::date - 30 AS ok_class_queued FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET offering_id = :oa WHERE ticket_id = :bt;
SELECT count(*) = 1 AND min(from_day) = :'today'::date - 30 AS ok_offering_queued FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET time_worked_seconds = 600 WHERE ticket_id = :bt;
SELECT count(*) = 1 AND min(from_day) = :'today'::date - 30 AS ok_time_worked_queued FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT an open to open status-only change of a ticket with no resolved or closed time changes no backlog day: it queues today only (P3, b0003; the flips to and from a counted state are in round6_queue)'
UPDATE core.ticket SET norm_status = 'pending' WHERE ticket_id = :bt;
SELECT count(*) = 1 AS ok_status_queued, min(from_day) = :'today'::date AS ok_open_to_open_status_queues_today_only FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT a resolved or closed time reaches back to the earlier of the old and new day'
UPDATE core.ticket SET norm_status = 'resolved', resolved_at = :'today'::date - 6 WHERE ticket_id = :bt;
SELECT min(from_day) = :'today'::date - 6 AS ok_resolved_day FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET resolved_at = :'today'::date - 8 WHERE ticket_id = :bt;
SELECT min(from_day) = :'today'::date - 8 AS ok_resolved_moved_earlier FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET closed_at = :'today'::date - 2 WHERE ticket_id = :bt;
SELECT min(from_day) = :'today'::date - 8 AS ok_closed_day_keeps_the_old_resolved_day FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT parent, audit mode, deleted and identity keep the chain start'
UPDATE core.ticket SET parent_ticket_id = :bp WHERE ticket_id = :bt;
SELECT min(from_day) = :'today'::date - 30 AS ok_parent_from_chain_start FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
UPDATE core.ticket SET opened_at = :'today'::date - 45 WHERE ticket_id = :bt;
SELECT min(from_day) = :'today'::date - 45 AS ok_open_time_from_the_old_or_new_start FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT a change nothing rolls up from (housekeeping columns only) queues nothing'
UPDATE core.ticket SET source_metrics = '{"x": 1}', reassignment_count = 2 WHERE ticket_id = :bt;
SELECT count(*) = 0 AS ok_unrelated_silent FROM summary.rebuild_queue WHERE processed_at IS NULL;

\echo ######## B3 P4 alert rebuild triggers (statement level, transition tables)
SELECT pg_temp.clear();
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES
  (:'today'::date - 9 + time '10:00', :al, 'A1', 'low'), (:'today'::date - 3 + time '10:00', :al, 'A2', 'low'), (now(), :al, 'A3', 'low');
SELECT count(*) = 1 AS ok_one_alert_row, min(from_day) = :'today'::date - 9 AS ok_from_earliest_past_day
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES (now(), :al, 'A4', 'low');
SELECT count(*) = 1 AS ok_alert_today_queues, min(from_day) = :'today'::date AS ok_alert_today_from_today FROM summary.rebuild_queue WHERE processed_at IS NULL;
SELECT pg_temp.clear();
\echo 'EXPECT a bulk of 1000 late alerts in one statement queues once'
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity)
  SELECT :'today'::date - 1 - (g % 25) + time '09:00', :al, 'AB' || g, 'low' FROM generate_series(1, 1000) g;
SELECT count(*) = 1 AS ok_bulk_one_row, min(from_day) = :'today'::date - 25 AS ok_bulk_earliest FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT a change to a rolled-up column queues from that alert day; a metrics-only change does not'
UPDATE core.alert SET disposition = 'routed_to_customer', disposition_at = now() WHERE source_key = 'A1';
SELECT count(*) = 1 AS ok_disposition_queued, min(from_day) = :'today'::date - 9 AS ok_from_the_alert_day FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
UPDATE core.alert SET source_metrics = '{"k": 1}' WHERE source_key = 'A1';
SELECT count(*) = 0 AS ok_metrics_only_silent FROM summary.rebuild_queue WHERE processed_at IS NULL;
UPDATE core.alert SET norm_severity = 'high' WHERE source_key IN ('A2', 'AB1');
SELECT count(*) = 1 AS ok_severity_one_row, min(from_day) = :'today'::date - 3 AS ok_severity_earliest_changed_day
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT two statements in one transaction: the earlier day is queued again, a later one is covered'
BEGIN;
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES (:'today'::date - 4 + time '10:00', :al, 'T1', 'low');
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES (:'today'::date - 8 + time '10:00', :al, 'T2', 'low');
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) VALUES (:'today'::date - 2 + time '10:00', :al, 'T3', 'low');
COMMIT;
SELECT count(*) = 2 AS ok_two_rows, min(from_day) = :'today'::date - 8 AS ok_earliest FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT a write addressed directly to a partition queues too (the partition carries the same two triggers; see round5_paths.sql for the full check)'
SELECT format('core.alert_%s', extract(year FROM :'today'::date - 9)::int) AS part \gset
SELECT pg_temp.err(format($q$INSERT INTO %s (received_at, source_system_id, source_key, norm_severity) VALUES ('%s', %s, 'DIRECT', 'low')$q$, :'part', :'today'::date - 9 + time '11:00', :al)) IS NULL AS ok_direct_insert_works;
SELECT count(*) = 1 AS ok_direct_partition_write_queues_the_rebuild, min(from_day) = :'today'::date - 9 AS ok_direct_from_the_alert_day
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
SELECT pg_temp.clear();
\echo 'EXPECT a write through the partitioned parent fires it (checked above with INSERT and UPDATE)'
SELECT count(*) = 2 AS ok_both_alert_triggers_present FROM pg_trigger WHERE tgrelid = 'core.alert'::regclass AND tgname IN ('alert_rebuild_ins', 'alert_rebuild_upd');

\echo ######## the new function carries a pinned search_path
SELECT pg_get_functiondef('summary.claim_rebuild()'::regprocedure) LIKE '%SET search_path TO ''pg_catalog'', ''pg_temp''%' AS ok_claim_pinned,
       pg_get_functiondef('core.queue_alert_rebuild'::regproc) LIKE '%SET search_path TO ''pg_catalog'', ''pg_temp''%' AS ok_alert_fn_pinned;
\echo END_OF_SCRIPT
