-- Round 5, section A (cut-over windows): run against a fresh database loaded with the revision schema, session in UTC.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round5_cutover.sql
-- Every "ok_*" column must be t. One transaction on its own fixture, rolled back at the end.
-- Items marked (both) hold on revision 7 as well; the rest need the maintained table core.cutover_identity_window.
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
-- Test setup only: pretend the job claimed the queue and every row belongs to an earlier transaction. The queue
-- refuses this update for a writer (round7_queue.sql proves it), so the owner switches that trigger off for the statement.
CREATE FUNCTION pg_temp.r5_age_queue() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  ALTER TABLE summary.rebuild_queue DISABLE TRIGGER rebuild_queue_refuse_update;
  UPDATE summary.rebuild_queue SET processed_at = now(), queued_xid = '1'::xid8;
  ALTER TABLE summary.rebuild_queue ENABLE TRIGGER rebuild_queue_refuse_update;
END $$;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;   -- the windows are refreshed at commit; this script reads them inside its transaction, so the refresh runs after each statement
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('alert_b','AB','alerting');
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS alb FROM core.source_system WHERE code='alert_b' \gset
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
INSERT INTO core.customer (display_name) VALUES ('Fam1 top') RETURNING customer_id AS p1 \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('Fam1 child', :p1) RETURNING customer_id AS c1 \gset
INSERT INTO core.customer (display_name) VALUES ('Fam2 top') RETURNING customer_id AS p2 \gset
INSERT INTO core.customer (display_name) VALUES ('Loose') RETURNING customer_id AS p3 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:tb,'i1','i1','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:tb,'ic','ic','active') RETURNING source_identity_id AS ic \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:tb,'i2','i2','active') RETURNING source_identity_id AS i2 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:tb,'i3','i3','active') RETURNING source_identity_id AS i3 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES
 (:i1,:p1,'manual',1,'confirmed','t','2020-01-01'),(:ic,:c1,'manual',1,'confirmed','t','2020-01-01'),
 (:i2,:p2,'manual',1,'confirmed','t','2020-01-01'),(:i3,:p3,'manual',1,'confirmed','t','2020-01-01');

\echo '== A0 (both) the per-row helpers are gone; the windows come from a table'
SELECT to_regproc('core.cutover_window') IS NULL AS ok_cutover_window_function_gone,
       to_regproc('core.ticket_chain_head') IS NULL AS ok_chain_head_function_gone,
       to_regproc('core.ticket_effective_parent') IS NULL AS ok_effective_parent_function_gone,
       to_regclass('core.v_cutover_identity') IS NULL AS ok_cutover_identity_view_gone,
       to_regclass('core.cutover_identity_window') IS NOT NULL AS ok_window_table_exists,
       to_regclass('core.v_cutover_window_drift') IS NOT NULL AS ok_drift_view_exists;

-- tickets for one identity: legacy tix_a before / mid / after 06-01, successor tix_b before / mid / after, plus a migrated mid pair
CREATE FUNCTION pg_temp.tickets(p_prefix text, p_ident bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_lm bigint;
BEGIN
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (current_setting('t.ta')::smallint, p_prefix || '_LB', p_ident, '2026-03-01');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (current_setting('t.ta')::smallint, p_prefix || '_LM', p_ident, '2026-07-15') RETURNING ticket_id INTO v_lm;
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (current_setting('t.ta')::smallint, p_prefix || '_LA', p_ident, '2026-10-01');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (current_setting('t.tb')::smallint, p_prefix || '_SB', p_ident, '2026-03-15');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id) VALUES (current_setting('t.tb')::smallint, p_prefix || '_SM', p_ident, '2026-07-15', v_lm);
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (current_setting('t.tb')::smallint, p_prefix || '_SA', p_ident, '2026-10-15');
END $$;
SELECT set_config('t.ta', :'ta', false), set_config('t.tb', :'tb', false) \gset
SELECT pg_temp.tickets('K1', :i1) AS _ \gset
SELECT pg_temp.tickets('K1C', :ic) AS _ \gset
SELECT pg_temp.tickets('K2', :i2) AS _ \gset
SELECT pg_temp.tickets('K3', :i3) AS _ \gset
CREATE FUNCTION pg_temp.eff(p_ident bigint) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT COALESCE(string_agg(source_key, ',' ORDER BY source_key COLLATE "C"), '') FROM core.v_ticket_effective WHERE source_identity_id = p_ident
$$;

\echo '== A1 (both) family rows for tix_a -> tix_b: 800-style per-family rows behave as before'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta,:tb,'ticket',:p1,'2026-06-01','t'),(:ta,:tb,'ticket',:p2,'2026-09-01','t');
SELECT pg_temp.eff(:i1) = 'K1_LB,K1_SA,K1_SM' AS ok_family1_dates,
       pg_temp.eff(:ic) = 'K1C_LB,K1C_SA,K1C_SM' AS ok_child_follows_family_row,
       pg_temp.eff(:i2) = 'K2_LB,K2_LM,K2_SA' AS ok_family2_dates,
       pg_temp.eff(:i3) = 'K3_LA,K3_LB,K3_LM' AS ok_uncovered_has_not_cut_over;

\echo '== A2 the maintained table holds the covered identities, one row per pair, and agrees with a fresh computation'
SELECT count(*) = 3 AS ok_three_covered_identities, count(DISTINCT source_identity_id) = 3 AS ok_ids,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :ic) = '2026-06-01' AS ok_child_gets_family_date,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :i3) = 0 AS ok_uncovered_has_no_row
FROM core.cutover_identity_window WHERE entity = 'ticket';
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty,
       core.refresh_cutover_windows() = 0 AS ok_refresh_is_idempotent;
-- a tampered table is seen by the drift view and repaired by the refresh
UPDATE core.cutover_identity_window SET cutover_at = '2030-01-01' WHERE source_identity_id = :i1;
DELETE FROM core.cutover_identity_window WHERE source_identity_id = :i2;
INSERT INTO core.cutover_identity_window VALUES ('ticket', :i3, :ta, :tb, '2026-01-01');
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 3 AS ok_drift_sees_update_delete_insert,
       core.refresh_cutover_windows() = 3 AS ok_refresh_repairs_three_rows;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_again;

\echo '== A3 a row for everyone: uncovered identities follow it, covered ones keep their own date'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta,:tb,'ticket',NULL,'2026-05-01','t');
SELECT pg_temp.eff(:i3) = 'K3_LB,K3_SA,K3_SM' AS ok_uncovered_follows_everyone,
       pg_temp.eff(:i1) = 'K1_LB,K1_SA,K1_SM' AS ok_covered_keeps_own,
       pg_temp.eff(:i2) = 'K2_LB,K2_LM,K2_SA' AS ok_covered_keeps_own_2,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;

\echo '== A4 (both) a system on both sides (tix_b is successor of tix_a and legacy of tix_c): both rules apply, per customer'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:tb,:tc,'ticket',:p1,'2026-09-01','t');
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES
  (:tb,'M_B1',:i1,'2026-07-01'),(:tb,'M_B2',:i1,'2026-09-15'),(:tc,'M_C1',:i1,'2026-08-01'),(:tc,'M_C2',:i1,'2026-09-15');
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_ticket_effective WHERE source_key LIKE 'M\_%' AND source_identity_id = :i1) = 'M_B1,M_C2' AS ok_middle_system_both_roles,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;

\echo '== A5 (both) two legacy systems into one successor: the later cut-over date binds the successor'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:tc,:tb,'ticket',:p2,'2026-12-01','t');
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_ticket_effective WHERE source_identity_id = :i2 AND source_key IN ('K2_SB','K2_SA','K2_SM')) IS NULL AS ok_successor_shadow_until_latest_date,
       (SELECT count(*) FROM core.v_ticket_effective WHERE source_identity_id = :i2) = 2 AS ok_two_count,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
DELETE FROM core.source_cutover WHERE legacy_source_system_id = :tc AND successor_source_system_id = :tb;
DELETE FROM core.source_cutover WHERE legacy_source_system_id = :tb AND successor_source_system_id = :tc;

\echo '== A6 E4: changes in links, hierarchy and merges that alter coverage queue the rollup rebuild and keep the table current'
INSERT INTO summary.day_state VALUES ('ticket_daily','2026-02-01','complete',now()),('ticket_daily','2026-02-02','complete',now()),
                                     ('alert_daily','2026-03-01','complete',now());
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
-- hierarchy move: Loose (i3) becomes a child of Fam1
UPDATE core.customer SET source_parent_customer_id = :p1 WHERE customer_id = :p3;
SELECT (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND source_identity_id = :i3 AND processed_at IS NULL AND from_day = '2026-02-01') = 1 AS ok_hierarchy_move_queues_ticket_day_for_the_moved_identity,
       (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND processed_at IS NULL) = 1 AS ok_only_that_identity_queued,
       (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :i3 AND entity = 'ticket') = '2026-06-01' AS ok_moved_identity_takes_family_date,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
-- moving it back queues again
UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = :p3;
SELECT (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND source_identity_id = :i3 AND processed_at IS NULL) = 1 AS ok_move_back_queues,
       (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :i3) = 0 AS ok_row_gone;
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
-- a new confirmed link for a new identity of Fam1
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:tb,'i4','i4','active') RETURNING source_identity_id AS i4 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:i4,:p1,'manual',1,'proposed',NULL,now());
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :i4) = 0 AS ok_proposed_link_covers_nothing;
UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 't' WHERE source_identity_id = :i4;
SELECT (SELECT count(*) FROM core.cutover_identity_window WHERE source_identity_id = :i4) = 1 AS ok_confirmed_link_covers,
       (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND source_identity_id = :i4 AND processed_at IS NULL) = 1 AS ok_confirm_queues_ticket_day;
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
UPDATE core.identity_link SET valid_to = now() + interval '1 second' WHERE source_identity_id = :i4 AND valid_to IS NULL;
SELECT (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty_after_end;
-- merge: Loose merged into Fam2 top
SELECT core.merge_customer(:p3, :p2, 'tester') AS _ \gset
SELECT (SELECT cutover_at FROM core.cutover_identity_window WHERE source_identity_id = :i3 AND entity = 'ticket') = '2026-09-01' AS ok_merge_moves_identity_into_family2,
       (SELECT count(*) FROM core.v_cutover_window_drift) = 0 AS ok_drift_empty;
-- alert entity: no alert cut-over rows yet, so alert_day is queued only when alert rows exist
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:al,'ia','ia','active') RETURNING source_identity_id AS ia \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:ia,:p1,'manual',1,'confirmed','t','2020-01-01');
SELECT pg_temp.r5_age_queue();
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:al,:alb,'alert',:p1,'2026-06-01','t');
SELECT (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'alert_day' AND source_identity_id = :ia AND processed_at IS NULL AND from_day = '2026-03-01') = 1 AS ok_alert_day_queued_for_the_identity_from_earliest_complete_day,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope IN ('ticket_day','ticket_all_day')) = 0 AS ok_nothing_queued_for_tickets,
       -- the first alert row of the pair changes the set of pairs, so v_cutover_default changes for every other identity: the whole entity is queued (round 7, F3)
       (SELECT count(*) FROM summary.rebuild_queue WHERE scope = 'alert_all_day' AND processed_at IS NULL AND from_day = '2026-03-01') = 1 AS ok_the_new_alert_pair_queues_the_whole_entity;
-- without any cut-over row, link and customer changes do no refresh work
DELETE FROM core.source_cutover;
SELECT count(*) = 0 AS ok_no_rows_after_delete FROM core.cutover_identity_window;
SELECT pg_temp.r5_age_queue();   -- the job ran (claimed) and the rows belong to an earlier transaction: later writes queue again
UPDATE core.customer SET source_parent_customer_id = :p1 WHERE customer_id = :p3;
SELECT (SELECT count(*) FROM summary.rebuild_queue WHERE scope IN ('ticket_day','alert_day','ticket_all_day','alert_all_day') AND processed_at IS NULL) = 0 AS ok_no_queue_without_cutover_rows;

\echo '== A7 effective ticket of an alert and of a child follow the chain head through the joined view'
UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = :p3;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta,:tb,'ticket',:p1,'2026-06-01','t');
SELECT ticket_id AS lm FROM core.ticket WHERE source_key = 'K1_LM' \gset
SELECT ticket_id AS sm FROM core.ticket WHERE source_key = 'K1_SM' \gset
SELECT ticket_id AS lb FROM core.ticket WHERE source_key = 'K1_LB' \gset
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id, disposition, disposition_at, ticket_id) VALUES
  ('2026-08-01', :al, 'AL_TO_LEG', :i1, 'handed_to_person', now(), :lm),
  ('2026-08-01', :al, 'AL_TO_LB',  :i1, 'handed_to_person', now(), :lb),
  ('2026-08-01', :al, 'AL_NONE',   :i1, 'pending', NULL, NULL);
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, parent_ticket_id) VALUES (:tb, 'K1_CHILD', :i1, '2026-07-16', :lm);
SELECT (SELECT effective_ticket_id FROM core.v_alert_effective WHERE source_key = 'AL_TO_LEG' AND received_at >= '2026-01-01') = :sm AS ok_alert_follows_chain_to_successor,
       (SELECT effective_ticket_id FROM core.v_alert_effective WHERE source_key = 'AL_TO_LB' AND received_at >= '2026-01-01') = :lb AS ok_alert_on_unchained_live_ticket_is_that_ticket,
       (SELECT effective_ticket_id FROM core.v_alert_effective WHERE source_key = 'AL_NONE' AND received_at >= '2026-01-01') IS NULL AS ok_alert_without_ticket_has_none,
       (SELECT effective_parent_ticket_id FROM core.v_ticket_effective WHERE source_key = 'K1_CHILD') IS NOT NULL AS ok_child_has_effective_parent;
-- the child's parent is a legacy ticket after cut-over (not live): the head of its chain is the successor
SELECT (SELECT effective_parent_ticket_id FROM core.v_ticket_effective WHERE source_key = 'K1_CHILD') = :sm AS ok_child_follows_chain_head;
-- the chain head view has one row per chain root
SELECT count(*) = count(DISTINCT chain_root_ticket_id) AS ok_one_head_per_chain FROM core.v_ticket_chain_head;
ROLLBACK;
\echo END_OF_SCRIPT
