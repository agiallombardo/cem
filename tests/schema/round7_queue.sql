-- Round 7, slice Q (the rebuild queue): run against a fresh database loaded with the schema, session in UTC.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round7_queue.sql
-- Items: F4 (a result moved to another ticket or policy queues both tickets; ticket_id and alert_id are never changed),
-- F5 (a queue row cannot be changed except to mark it processed, also through ON CONFLICT DO UPDATE; the claim and the
-- purge still work), F7 (deleting a whole migration chain in one statement queues every hop from the chain start; a
-- column type with no equality operator compares as text), F8 (statements that touch no row return at once).
-- Every "ok_*" column must be true. Autocommit on purpose, as in round6_queue.sql. Dates are relative to core.utc_today().
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';

-- Runs a statement; returns the SQLSTATE and message of its error, or NULL when it succeeded.
CREATE FUNCTION pg_temp.err(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE p_sql; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ': ' || SQLERRM; END $$;
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;
CREATE VIEW pg_temp.pend AS
  SELECT scope, source_identity_id AS i, from_day AS d, reason FROM summary.rebuild_queue WHERE processed_at IS NULL;

INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('alert_a','AA','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code = 'tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code = 'tix_b' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'alert_a' \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'R7-ID-1','R7 1','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'R7-ID-2','R7 2','active') RETURNING source_identity_id AS i2 \gset
SELECT core.utc_today() AS today \gset
SELECT pg_temp.clear();

\echo ######## F4 a service-time result moved to another ticket or policy queues both tickets
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F4-A', :'today'::date - 30, :i1) RETURNING ticket_id AS tka \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F4-B', :'today'::date - 10, :i2) RETURNING ticket_id AS tkb \gset
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:ta, 'F4 p1', 'time_to_resolve', 3600) RETURNING sla_policy_id AS p1 \gset
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:ta, 'F4 p2', 'time_to_close', 7200) RETURNING sla_policy_id AS p2 \gset
INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, elapsed_seconds, met) VALUES (:tka, :p1, 100, true);
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET ticket_id = :tkb WHERE ticket_id = :tka AND sla_policy_id = :p1;
SELECT count(*) = 2 AS ok_moved_result_queues_both_identities,
       count(*) FILTER (WHERE i = :i1 AND d = :'today'::date - 30) = 1 AS ok_old_ticket_identity_from_its_first_day,
       count(*) FILTER (WHERE i = :i2 AND d = :'today'::date - 10) = 1 AS ok_new_ticket_identity_from_its_first_day
FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET sla_policy_id = :p2 WHERE ticket_id = :tkb AND sla_policy_id = :p1;
SELECT count(*) = 1 AND min(i) = :i2 AS ok_result_moved_to_another_policy_queues_its_ticket FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket_sla_result SET evaluated_at = evaluated_at + interval '1 hour';
SELECT count(*) = 0 AS ok_reevaluation_alone_is_still_silent FROM pg_temp.pend;
UPDATE core.ticket_sla_result SET met = false, evaluated_at = evaluated_at + interval '1 hour';
SELECT count(*) = 1 AS ok_a_real_change_still_queues_once FROM pg_temp.pend;
SELECT pg_temp.clear();
\echo 'EXPECT a statement that rewrites results without changing any of them queues nothing'
UPDATE core.ticket_sla_result SET met = met;
SELECT count(*) = 0 AS ok_identical_rewrite_queues_nothing FROM pg_temp.pend;
UPDATE core.ticket_sla_result SET met = false WHERE false;
SELECT count(*) = 0 AS ok_empty_update_queues_nothing FROM pg_temp.pend;
DELETE FROM core.ticket_sla_result;
SELECT pg_temp.clear();

\echo ######## F4 the key of a ticket and of an alert never changes
SELECT pg_temp.err(format($q$UPDATE core.ticket SET ticket_id = DEFAULT WHERE ticket_id = %s$q$, :tka)) LIKE '23000: core.ticket.ticket_id cannot be changed%' AS ok_ticket_id_default_refused;
SELECT pg_temp.err(format($q$UPDATE core.ticket SET source_number = 'x' WHERE ticket_id = %s$q$, :tka)) IS NULL AS ok_other_ticket_updates_still_work;
SELECT count(*) = 1 AS ok_ticket_key_unchanged FROM core.ticket WHERE ticket_id = :tka;
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity, source_identity_id) VALUES (now(), :al, 'F4-AL', 'low', :i1) RETURNING alert_id AS ala \gset
SELECT pg_temp.err(format($q$UPDATE core.alert SET alert_id = DEFAULT WHERE alert_id = %s$q$, :ala)) LIKE '23000: core.alert.alert_id cannot be changed%' AS ok_alert_id_default_refused_through_the_parent;
SELECT format('core.alert_%s', extract(year FROM core.utc_today())::int) AS part \gset
SELECT pg_temp.err(format($q$UPDATE %s SET alert_id = DEFAULT WHERE alert_id = %s$q$, :'part', :ala)) LIKE '23000: core.alert.alert_id cannot be changed%' AS ok_alert_id_default_refused_on_a_partition;
SELECT pg_temp.err(format($q$UPDATE core.alert SET alert_id = DEFAULT, received_at = received_at - interval '3 years' WHERE alert_id = %s$q$, :ala)) LIKE '23000: core.alert.alert_id cannot be changed%' AS ok_alert_id_refused_with_a_partition_move;
SELECT pg_temp.err(format($q$UPDATE core.alert SET norm_severity = 'high' WHERE alert_id = %s$q$, :ala)) IS NULL AS ok_other_alert_updates_still_work;
SELECT pg_temp.err(format($q$UPDATE core.alert SET received_at = received_at - interval '1 year' WHERE alert_id = %s$q$, :ala)) IS NULL AS ok_a_partition_move_alone_still_works;
\echo 'EXPECT every alert partition carries the key guard, and a partition made later gets it too (row triggers are cloned)'
SELECT core.ensure_year_partitions('core.alert'::regclass, 2040, 1) AS made \gset
SELECT (SELECT count(*) FROM pg_inherits WHERE inhparent = 'core.alert'::regclass)
     = (SELECT count(*) FROM pg_trigger t JOIN pg_inherits i ON i.inhrelid = t.tgrelid
        WHERE i.inhparent = 'core.alert'::regclass AND t.tgname = 'alert_id_immutable' AND t.tgenabled <> 'D') AS ok_every_alert_partition_has_the_key_guard,
       :made = 1 AS ok_the_new_partition_was_made,
       EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'core.alert_2040'::regclass AND tgname = 'alert_id_immutable') AS ok_the_new_partition_has_it;
SELECT pg_temp.clear();

\echo ######## F5 the rebuild queue: a row cannot be changed, only marked processed
INSERT INTO summary.rebuild_queue (scope, reason) VALUES ('all_sold', 'F5 attack') RETURNING rebuild_id AS q1 \gset
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET queued_xid = '99999999999'::xid8 WHERE rebuild_id = %s$q$, :q1)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_queued_xid_update_refused;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET scope = 'identity', source_identity_id = %s WHERE rebuild_id = %s$q$, :i1, :q1)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_scope_and_target_update_refused;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET from_day = current_date WHERE rebuild_id = %s$q$, :q1)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_from_day_update_refused;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET reason = 'other' WHERE rebuild_id = %s$q$, :q1)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_reason_update_refused;
SELECT pg_temp.err(format($q$INSERT INTO summary.rebuild_queue (rebuild_id, scope, reason) OVERRIDING SYSTEM VALUE VALUES (%s, 'all_sold', 'x')
  ON CONFLICT (rebuild_id) DO UPDATE SET queued_xid = '99999999999'::xid8$q$, :q1)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_on_conflict_do_update_refused;
SELECT queued_xid = pg_current_xact_id() OR queued_xid < pg_current_xact_id() AS ok_the_row_still_carries_a_real_transaction_id,
       queued_xid::text::bigint < 99999999999 AS ok_not_a_future_id
FROM summary.rebuild_queue WHERE rebuild_id = :q1;
\echo 'EXPECT the transaction that the attack named is not made to skip its queuing (reviewers case: victim queues one row)'
SELECT pg_current_xact_id()::text::bigint + 1 AS nextx \gset
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET queued_xid = '%s'::xid8 WHERE rebuild_id = %s$q$, :nextx, :q1));
BEGIN;
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F5-VICTIM', :'today'::date - 5, :i2);
SELECT count(*) = 1 AS ok_victim_queued_its_identity FROM pg_temp.pend WHERE i = :i2 AND reason = 'ticket insert';
COMMIT;
SELECT pg_temp.clear();
\echo 'EXPECT marking processed still works once, and a processed row cannot be un-processed or re-dated'
INSERT INTO summary.rebuild_queue (scope, reason) VALUES ('all_sold', 'F5 mark') RETURNING rebuild_id AS q2 \gset
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET processed_at = now() WHERE rebuild_id = %s$q$, :q2)) IS NULL AS ok_marking_processed_works;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET processed_at = NULL WHERE rebuild_id = %s$q$, :q2)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_unprocessing_refused;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET processed_at = now() + interval '1 day' WHERE rebuild_id = %s$q$, :q2)) LIKE '23000: summary.rebuild_queue rows cannot be changed%' AS ok_redating_refused;
SELECT pg_temp.err(format($q$UPDATE summary.rebuild_queue SET processed_at = processed_at WHERE rebuild_id = %s$q$, :q2)) IS NULL AS ok_rewriting_the_same_time_is_not_a_change;
INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('ticket_all_day', :'today'::date - 4, 'F5 claim');
INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('ticket_all_day', :'today'::date - 6, 'F5 claim 2');
CREATE TEMP TABLE claimed AS SELECT * FROM summary.claim_rebuild();
SELECT count(*) = 1 AS ok_claim_returns_one_coalesced_row, min(from_day) = :'today'::date - 6 AS ok_claim_earliest_day, min(queued_rows) = 2 AS ok_claim_counts_both FROM claimed;
SELECT count(*) = 0 AS ok_claim_marked_everything FROM pg_temp.pend;
SELECT summary.purge_rebuild_queue(interval '0 seconds') >= 2 AS ok_purge_still_deletes_processed_rows;
SELECT count(*) = 0 AS ok_purge_left_no_processed_row FROM summary.rebuild_queue WHERE processed_at IS NOT NULL AND processed_at < now();
INSERT INTO summary.rebuild_queue (scope, reason) VALUES ('all_sold', 'F5 unprocessed');
SELECT summary.purge_rebuild_queue(interval '0 seconds') AS p \gset
SELECT count(*) = 1 AS ok_purge_never_deletes_unprocessed_rows FROM pg_temp.pend WHERE reason = 'F5 unprocessed';
SELECT pg_temp.clear();

\echo ######## F7 deleting a whole migration chain in one statement queues every hop from the chain start
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-L', :'today'::date - 200, :i1) RETURNING ticket_id AS fl \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) VALUES (:tb, 'F7-S', :'today'::date - 20, :i2, :fl) RETURNING ticket_id AS fs \gset
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id IN (:fl, :fs);
SELECT count(*) = 2 AS ok_both_hops_identities_queued,
       count(*) FILTER (WHERE i = :i1 AND d = :'today'::date - 200) = 1 AS ok_legacy_identity_from_the_chain_start,
       count(*) FILTER (WHERE i = :i2 AND d = :'today'::date - 200) = 1 AS ok_successor_identity_from_the_chain_start_not_its_own_day
FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT a chain of three deleted at once, and a lone ticket, still queue what they did'
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-L2', :'today'::date - 90, :i1) RETURNING ticket_id AS g1 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) VALUES (:tb, 'F7-M2', :'today'::date - 60, :i2, :g1) RETURNING ticket_id AS g2 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) VALUES (:ta, 'F7-N2', :'today'::date - 30, :i2, :g2) RETURNING ticket_id AS g3 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-LONE', :'today'::date - 15, :i1) RETURNING ticket_id AS g4 \gset
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id IN (:g1, :g2, :g3, :g4);
SELECT count(*) FILTER (WHERE i = :i1 AND d = :'today'::date - 90) = 1 AS ok_three_hops_identity_one_from_the_chain_start,
       count(*) FILTER (WHERE i = :i2 AND d = :'today'::date - 90) = 1 AS ok_three_hops_identity_two_from_the_chain_start,
       count(*) = 2 AS ok_one_row_per_identity
FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-ONLY', :'today'::date - 15, :i1) RETURNING ticket_id AS g5 \gset
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id = :g5;
SELECT count(*) = 1 AND min(d) = :'today'::date - 15 AND min(i) = :i1 AS ok_a_lone_ticket_delete_queues_its_own_day FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();
\echo 'EXPECT deleting only the successor of a chain whose legacy ticket stays still reaches back to the chain start'
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-L3', :'today'::date - 120, :i1) RETURNING ticket_id AS h1 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) VALUES (:tb, 'F7-S3', :'today'::date - 40, :i2, :h1) RETURNING ticket_id AS h2 \gset
SELECT pg_temp.clear();
DELETE FROM core.ticket WHERE ticket_id = :h2;
SELECT count(*) FILTER (WHERE i = :i2 AND d = :'today'::date - 120) = 1 AS ok_successor_delete_from_the_remaining_chain_start,
       count(*) FILTER (WHERE i = :i1 AND d = :'today'::date - 120) = 1 AS ok_remaining_legacy_identity_queued
FROM pg_temp.pend WHERE scope = 'ticket_day';
SELECT pg_temp.clear();

\echo ######## F7 a column type with no equality operator is compared as text
CREATE TEMP TABLE sc_old (id bigint, j json, p point, ja json[], ia int[], t text, jb jsonb);
CREATE TEMP TABLE sc_new (LIKE sc_old);
INSERT INTO sc_old VALUES (1, '{"a":1}', '(1,2)', ARRAY['{"a":1}']::json[], ARRAY[1,2], 'x', '{"a":1}');
INSERT INTO sc_new VALUES (1, '{"a":1}', '(1,2)', ARRAY['{"a":1}']::json[], ARRAY[1,2], 'x', '{"a":1}');
SELECT core.row_compare_sql('pg_temp.sc_old'::regclass, ARRAY[]::text[], false) AS differs_sql,
       core.row_compare_sql('pg_temp.sc_old'::regclass, ARRAY[]::text[], true) AS same_sql \gset
CREATE FUNCTION pg_temp.cmp(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v boolean;
BEGIN EXECUTE format('SELECT %s FROM pg_temp.sc_new n JOIN pg_temp.sc_old o ON o.id = n.id', p_sql) INTO v; RETURN v::text;
EXCEPTION WHEN OTHERS THEN RETURN 'ERR ' || SQLSTATE || ' ' || SQLERRM; END $$;
SELECT pg_temp.cmp(:'differs_sql') = 'false' AS ok_equal_rows_do_not_differ_and_nothing_errors,
       pg_temp.cmp(:'same_sql') = 'true' AS ok_equal_rows_are_the_same;
UPDATE sc_new SET j = '{"a":2}';
SELECT pg_temp.cmp(:'differs_sql') = 'true' AS ok_a_changed_json_is_seen, pg_temp.cmp(:'same_sql') = 'false' AS ok_a_changed_json_is_not_the_same;
UPDATE sc_new SET j = '{"a":1}', p = '(3,4)';
SELECT pg_temp.cmp(:'differs_sql') = 'true' AS ok_a_changed_point_is_seen;
UPDATE sc_new SET p = '(1,2)', ja = ARRAY['{"a":2}']::json[];
SELECT pg_temp.cmp(:'differs_sql') = 'true' AS ok_a_changed_json_array_is_seen;
UPDATE sc_new SET ja = ARRAY['{"a":1}']::json[], ia = ARRAY[1,3];
SELECT pg_temp.cmp(:'differs_sql') = 'true' AS ok_a_changed_int_array_is_seen;
SELECT core.row_cols_sql('pg_temp.sc_old'::regclass, ARRAY['t']) AS cols \gset
SELECT pg_temp.err(format('SELECT %1$s FROM sc_old EXCEPT SELECT %1$s FROM sc_new', :'cols')) IS NULL AS ok_except_over_the_columns_runs,
       (SELECT count(*) FROM (SELECT p, j FROM sc_old) z) = 1 AS ok_scratch_readable;
SELECT core.type_has_equality('json'::regtype) = false AS ok_json_has_none, core.type_has_equality('json[]'::regtype) = false AS ok_json_array_has_none,
       core.type_has_equality('point'::regtype) = false AS ok_point_has_none, core.type_has_equality('xml'::regtype) = false AS ok_xml_has_none,
       core.type_has_equality('text'::regtype) AND core.type_has_equality('jsonb'::regtype) AND core.type_has_equality('int[]'::regtype)
         AND core.type_has_equality('timestamptz'::regtype) AND core.type_has_equality('bigint'::regtype) AS ok_ordinary_types_have_one;
CREATE DOMAIN pg_temp.jdom AS json;
SELECT core.type_has_equality('pg_temp.jdom'::regtype) = false AS ok_a_domain_over_json_has_none;
\echo 'EXPECT the real tables still compare as before: a ticket and an alert update still queue exactly once'
INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id) VALUES (:ta, 'F7-CMP', :'today'::date - 3, :i1) RETURNING ticket_id AS cmpt \gset
SELECT pg_temp.clear();
UPDATE core.ticket SET norm_severity = 'high' WHERE ticket_id = :cmpt;
SELECT count(*) = 1 AS ok_ticket_severity_change_queues_once FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.ticket SET source_number = 'HK' WHERE ticket_id = :cmpt;
SELECT count(*) = 0 AS ok_ticket_housekeeping_change_stays_silent FROM pg_temp.pend;
SELECT pg_temp.clear();
UPDATE core.alert SET norm_severity = 'critical' WHERE alert_id = :ala;
SELECT count(*) >= 1 AS ok_alert_severity_change_queues FROM pg_temp.pend WHERE scope = 'alert_day';
SELECT pg_temp.clear();

\echo ######## F8 statements that touch no row return at once (and still run cleanly)
SELECT pg_temp.err($q$UPDATE core.ticket SET norm_severity = 'low' WHERE false$q$) IS NULL AS ok_empty_ticket_update_runs,
       pg_temp.err($q$DELETE FROM core.ticket WHERE false$q$) IS NULL AS ok_empty_ticket_delete_runs,
       pg_temp.err($q$UPDATE core.alert SET norm_severity = 'low' WHERE false$q$) IS NULL AS ok_empty_alert_update_runs,
       pg_temp.err($q$DELETE FROM core.alert WHERE false$q$) IS NULL AS ok_empty_alert_delete_runs,
       pg_temp.err($q$INSERT INTO core.ticket_sla_result SELECT * FROM core.ticket_sla_result WHERE false$q$) IS NULL AS ok_empty_result_insert_runs;
SELECT count(*) = 0 AS ok_they_queued_nothing FROM pg_temp.pend;
SELECT bool_and(strpos(p.prosrc, 'NOT EXISTS (SELECT 1 FROM new_rows)') > 0) AS ok_each_update_aware_trigger_returns_early_on_empty_tables
FROM pg_proc p WHERE p.oid IN ('core.queue_ticket_rebuild'::regproc, 'core.queue_alert_rebuild'::regproc, 'core.queue_ticket_sla_rebuild'::regproc);

\echo ######## the new functions carry a pinned search_path
SELECT bool_and(p.proconfig @> ARRAY['search_path=pg_catalog, pg_temp']) AS ok_all_new_functions_pinned, count(*) = 6 AS ok_six_functions_checked
FROM pg_proc p
WHERE p.oid IN ('core.refuse_ticket_id_change'::regproc, 'core.refuse_alert_id_change'::regproc, 'summary.rebuild_queue_refuse_update'::regproc,
                'core.type_has_equality'::regproc, 'core.row_cols_sql'::regproc, 'core.row_compare_sql'::regproc);
\echo END_OF_SCRIPT
