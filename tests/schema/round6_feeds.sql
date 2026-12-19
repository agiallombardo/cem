-- Round 6 feeds: the two rules of the stopped load status folded into the draft. Run against a fresh database loaded
-- with the current schema. It builds its own data. Every ok_* column must be t.
\set ON_ERROR_STOP 0
SET timezone = 'UTC';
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
INSERT INTO core.source_system (code,name,domain) VALUES ('tix','Ticketing','ticketing');
INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after) VALUES
 (1,'f_backfill_only','b','landing','1 hour','2 hours'),
 (1,'f_stopped_last','s','landing','1 hour','2 hours');

\echo == EXPECT status stopped is accepted with a finish time, refused without one; an unknown status is refused
SELECT pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at) VALUES (1,'f_stopped_last','delta','stopped',now()-interval '20 minutes',now()-interval '10 minutes')$q$) = 'none' AS ok_stopped_accepted,
       pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status) VALUES (1,'f_stopped_last','delta','stopped')$q$) LIKE '23514 %load_batch_check%' AS ok_stopped_needs_finish_time,
       pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,finished_at) VALUES (1,'f_stopped_last','delta','paused',now())$q$) LIKE '23514 %load_batch_status_check%' AS ok_unknown_status_refused;
SELECT pg_get_constraintdef(oid) LIKE '%stopped%' AS ok_constraint_named_and_widened
FROM pg_constraint WHERE conrelid = 'landing.load_batch'::regclass AND conname = 'load_batch_status_check';
SELECT col_description('landing.load_batch'::regclass,
       (SELECT attnum FROM pg_attribute WHERE attrelid = 'landing.load_batch'::regclass AND attname = 'status')) LIKE '%stopped%' AS ok_status_commented;

\echo == EXPECT a backfill success does not make a feed current: never_loaded with only a backfill, then current after a delta
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received)
VALUES (1,'f_backfill_only','backfill','succeeded',now()-interval '30 minutes',now()-interval '20 minutes',500);
SELECT last_success_at IS NULL AND health = 'never_loaded' AS ok_backfill_alone_is_not_a_success
FROM landing.v_feed_health WHERE entity = 'f_backfill_only';
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received)
VALUES (1,'f_backfill_only','delta','succeeded',now()-interval '15 minutes',now()-interval '10 minutes',5);
SELECT last_success_rows_received = 5 AND health = 'healthy' AS ok_delta_success_counts
FROM landing.v_feed_health WHERE entity = 'f_backfill_only';

\echo == EXPECT a stopped run is the last run but neither a success nor a failure
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received)
VALUES (1,'f_stopped_last','delta','succeeded',now()-interval '50 minutes',now()-interval '40 minutes',7);
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at)
VALUES (1,'f_stopped_last','delta','stopped',now()-interval '5 minutes',now()-interval '4 minutes');
SELECT last_run_status = 'stopped' AS ok_last_run_is_stopped,
       last_success_rows_received = 7 AS ok_success_unchanged,
       consecutive_failures = 0 AS ok_not_a_failure
FROM landing.v_feed_health WHERE entity = 'f_stopped_last';

\echo == EXPECT the earlier fix survives: a success without a finish time cannot exist, and the lookup orders NULLS LAST
SELECT pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at) VALUES (1,'f_stopped_last','delta','succeeded',now())$q$)
         = '23514 new row for relation "load_batch" violates check constraint "load_batch_check"' AS ok_a_success_without_a_finish_time_is_refused,
       pg_get_viewdef('landing.v_feed_health'::regclass) LIKE '%NULLS LAST%' AS ok_nulls_last_kept;

\echo == EXPECT measure definitions are audited; a manual identity reference is audited, a loader-found one is not
INSERT INTO core.measure_definition (code,name,measure_kind,source_system_id) VALUES ('m_endpoints','Endpoints','usage',1);
UPDATE core.measure_definition SET name = 'Endpoints seen' WHERE code = 'm_endpoints';
SELECT count(*) = 2 AS ok_measure_definition_audited FROM core.audit_log WHERE table_name = 'core.measure_definition';
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (1,'T-1','Acme') ;
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, evidence)
VALUES ((SELECT source_identity_id FROM core.source_identity WHERE source_key='T-1'), 1, 'X-AUTO', 'field_reference'),
       ((SELECT source_identity_id FROM core.source_identity WHERE source_key='T-1'), 1, 'X-MANUAL', 'manual');
UPDATE core.identity_xref SET last_seen_at = now();
DELETE FROM core.identity_xref;
SELECT count(*) FILTER (WHERE action = 'INSERT') = 1 AND count(*) FILTER (WHERE action = 'UPDATE') = 1
       AND count(*) FILTER (WHERE action = 'DELETE') = 1 AS ok_only_manual_reference_audited
FROM core.audit_log WHERE table_name = 'core.identity_xref';
\echo END_OF_SCRIPT
