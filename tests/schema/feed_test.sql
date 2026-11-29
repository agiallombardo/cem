-- Feed test: run against a fresh database loaded with the current schema. It builds its own data.
-- Expected failures are asserted through pg_temp.err() as ok_* columns, which must all be t; the DO blocks
-- print NOTICE PASS/FAIL lines and no FAIL line may appear. No ERROR line is expected in the output.
\set ON_ERROR_STOP 0
\pset footer off
SET timezone = 'UTC';
-- pg_temp.err(sql): runs sql in a subtransaction that is always rolled back and returns 'SQLSTATE message'
-- of the error it raised, or 'none' when it did not fail. Expected failures are asserted as ok_* columns.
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
INSERT INTO core.source_system (code,name,domain) VALUES ('sf','Salesforce','crm'),('tix','Ticketing','ticketing');
INSERT INTO core.team (code,name) VALUES ('data','Data team');

\echo == CASE 1: load_batch / source_cursor for an unregistered feed are refused (EXPECT 2 FK refusals, asserted)
SELECT pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id, entity, load_kind) VALUES (1,'ghost','delta')$q$) LIKE '23503 %load_batch_source_system_id_entity_fkey%' AS ok_load_batch_ghost_refused,
       pg_temp.err($q$INSERT INTO landing.source_cursor (source_system_id, entity, watermark) VALUES (1,'ghost','x')$q$) LIKE '23503 %source_cursor_source_system_id_entity_fkey%' AS ok_cursor_ghost_refused;

\echo == CASE 2: feed CHECKs (EXPECT 3 refusals, asserted: late_after < interval, interval <= 0, ratio > 1)
SELECT pg_temp.err($q$INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after) VALUES (1,'bad1','x','landing','2 hours','1 hour')$q$) LIKE '23514 %"feed_check"%' AS ok_late_before_interval_refused,
       pg_temp.err($q$INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after) VALUES (1,'bad2','x','landing','0','1 hour')$q$) LIKE '23514 %feed_expected_interval_check%' AS ok_zero_interval_refused,
       pg_temp.err($q$INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after,max_reject_ratio) VALUES (1,'bad3','x','landing','1 hour','2 hours',1.5)$q$) LIKE '23514 %feed_max_reject_ratio_check%' AS ok_ratio_above_one_refused;

INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after,owner_team_id,zero_rows_is_suspect) VALUES
 (1,'f_healthy ','h','landing','1 hour','2 hours',1,false),
 (1,'f_degraded','d','landing','1 hour','2 hours',1,false),
 (1,'f_degraded_open','d2','landing','1 hour','2 hours',NULL,false),
 (1,'f_degraded_zero','d3','core','1 hour','2 hours',NULL,true),
 (1,'f_failing','f','landing','1 hour','2 hours',1,false),
 (1,'f_late','l','landing','1 hour','2 hours',1,false),
 (2,'f_never','n','landing','1 hour','2 hours',NULL,false),
 (2,'f_stuck','s','landing','1 hour','2 hours',NULL,false),
 (2,'f_paused','p','landing','1 hour','2 hours',NULL,false),
 (2,'f_retired','r','landing','1 hour','2 hours',NULL,false);
UPDATE landing.feed SET paused_until = now() + interval '1 day' WHERE entity='f_paused';
UPDATE landing.feed SET retired_at = now() - interval '10 days' WHERE entity='f_retired';
-- retired feed also has an old failure and no success: retired must win
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,error)
 SELECT 2,'f_retired','delta','failed',now()-interval '11 days',now()-interval '11 days','old';

-- healthy: success 10 min ago (1000 rows, 2 rejected)
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received,rows_changed,rows_rejected,watermark_to) VALUES
 (1,'f_healthy ','delta','succeeded',now()-interval '15 min',now()-interval '10 min',1000,10,2,'w9');
INSERT INTO landing.source_cursor VALUES (1,'f_healthy ','w9',now());
-- day-boundary rows for v_feed_run_daily on f_healthy: UTC day D-3 23:30 and D-2 00:30, plus a failed run D-2
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received,rows_changed,rows_rejected) VALUES
 (1,'f_healthy ','delta','succeeded',(core.utc_today()-3)::timestamp AT TIME ZONE 'UTC' + interval '23 hours 30 min',(core.utc_today()-3)::timestamp AT TIME ZONE 'UTC' + interval '23 hours 40 min',100,1,0),
 (1,'f_healthy ','delta','succeeded',(core.utc_today()-2)::timestamp AT TIME ZONE 'UTC' + interval '30 min',(core.utc_today()-2)::timestamp AT TIME ZONE 'UTC' + interval '50 min',200,2,5),
 (1,'f_healthy ','delta','failed',(core.utc_today()-2)::timestamp AT TIME ZONE 'UTC' + interval '2 hours',(core.utc_today()-2)::timestamp AT TIME ZONE 'UTC' + interval '2 hours 1 min',0,0,0),
 (1,'f_healthy ','delta','succeeded',(core.utc_today()-100)::timestamp AT TIME ZONE 'UTC' + interval '1 hour',(core.utc_today()-100)::timestamp AT TIME ZONE 'UTC' + interval '2 hour',999,0,0);
-- degraded by ratio: 50/1000 = 5%
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received,rows_rejected) VALUES
 (1,'f_degraded','delta','succeeded',now()-interval '15 min',now()-interval '10 min',1000,50);
-- degraded by open rejected row
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received,rows_rejected) VALUES
 (1,'f_degraded_open','delta','succeeded',now()-interval '15 min',now()-interval '10 min',1000,0);
INSERT INTO landing.rejected_row (source_system_id,entity,reason) VALUES (1,'f_degraded_open','no partition');
-- degraded by zero rows on a suspect feed
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received) VALUES
 (1,'f_degraded_zero','delta','succeeded',now()-interval '15 min',now()-interval '10 min',0);
-- failing: success 40 min ago, failures 20 and 5 min ago
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received,error) VALUES
 (1,'f_failing','delta','succeeded',now()-interval '45 min',now()-interval '40 min',10,NULL),
 (1,'f_failing','delta','failed',now()-interval '25 min',now()-interval '20 min',0,'timeout 1'),
 (1,'f_failing','delta','failed',now()-interval '10 min',now()-interval '5 min',0,'timeout 2');
-- late: success 5 hours ago
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received) VALUES
 (1,'f_late','delta','succeeded',now()-interval '5 hours 5 min',now()-interval '5 hours',10);
-- stuck: running for 3 hours; last success recent so only "stuck" explains it
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at) VALUES
 (2,'f_stuck','delta','running',now()-interval '3 hours');
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,rows_received) VALUES
 (2,'f_stuck','delta','succeeded',now()-interval '4 hours',now()-interval '3 hours 50 min',5);
-- paused: has a failing history, paused must win
INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at,error) VALUES
 (2,'f_paused','delta','failed',now()-interval '1 hour',now()-interval '55 min','x');

\echo == CASE 3: health state per feed
SELECT entity, health, health_reason FROM landing.v_feed_health ORDER BY entity;
SELECT entity, last_run_status, consecutive_failures, last_error, reject_ratio_24h, open_rejected_rows, cursor_watermark, owner_team FROM landing.v_feed_health ORDER BY entity;

\echo == CASE 3 assertions
DO $$
DECLARE r record; bad int := 0;
BEGIN
  FOR r IN SELECT * FROM (VALUES ('f_healthy ','healthy'),('f_degraded','degraded'),('f_degraded_open','degraded'),('f_degraded_zero','degraded'),
    ('f_failing','failing'),('f_late','late'),('f_never','never_loaded'),('f_stuck','stuck'),('f_paused','paused'),('f_retired','retired')) v(e,h) LOOP
    IF (SELECT health FROM landing.v_feed_health WHERE entity=r.e) IS DISTINCT FROM r.h THEN
      RAISE NOTICE 'FAIL % expected % got %', r.e, r.h, (SELECT health FROM landing.v_feed_health WHERE entity=r.e); bad := bad+1;
    ELSE RAISE NOTICE 'PASS % = %', r.e, r.h; END IF;
  END LOOP;
  IF (SELECT consecutive_failures FROM landing.v_feed_health WHERE entity='f_failing') IS DISTINCT FROM 2 THEN RAISE NOTICE 'FAIL consecutive_failures'; bad:=bad+1; ELSE RAISE NOTICE 'PASS consecutive_failures=2'; END IF;
  IF (SELECT count(DISTINCT health) FROM landing.v_feed_health) IS DISTINCT FROM 8 THEN RAISE NOTICE 'FAIL not 8 distinct states'; bad:=bad+1; ELSE RAISE NOTICE 'PASS 8 distinct states'; END IF;
END $$;

\echo == CASE 4: v_late_feed (EXPECT stuck, failing, never_loaded, late only)
SELECT entity, health, overdue_by FROM landing.v_late_feed;
DO $$
DECLARE a text;
BEGIN
  SELECT string_agg(health, ',') INTO a FROM landing.v_late_feed;
  IF a = 'stuck,failing,never_loaded,late' THEN RAISE NOTICE 'PASS late order %', a; ELSE RAISE NOTICE 'FAIL late order %', a; END IF;
END $$;

\echo == CASE 5: v_feed_run_daily for f_healthy (EXPECT D-3: 1 run 100 rows; D-2: 2 runs 1 ok 1 failed 200 rows 5 rej, avg 630 max 1200 s -> actually avg of 1200s and 60s=630; today: 1 run 1000 rows 5min=300s; D-100 excluded)
SELECT run_date - core.utc_today() AS day_offset, runs, succeeded, failed, rows_received, rows_changed, rows_rejected, avg_run_seconds, max_run_seconds
FROM landing.v_feed_run_daily WHERE entity='f_healthy ' ORDER BY run_date;
DO $$
DECLARE n int; sr bigint;
BEGIN
  SELECT count(*), sum(rows_received) INTO n, sr FROM landing.v_feed_run_daily WHERE entity='f_healthy ';
  IF n = 3 AND sr = 1300 THEN RAISE NOTICE 'PASS run_daily 3 days, 1300 rows (D-100 excluded, boundary rows on separate UTC days)';
  ELSE RAISE NOTICE 'FAIL run_daily n=% rows=%', n, sr; END IF;
  IF (SELECT runs||'/'||succeeded||'/'||failed||'/'||rows_received||'/'||rows_changed||'/'||rows_rejected||'/'||avg_run_seconds||'/'||max_run_seconds
      FROM landing.v_feed_run_daily WHERE entity='f_healthy ' AND run_date = core.utc_today()-2) = '2/1/1/200/2/5/630/1200'
  THEN RAISE NOTICE 'PASS D-2 row totals'; ELSE RAISE NOTICE 'FAIL D-2 totals'; END IF;
END $$;

\echo == CASE 6: write from America/New_York is refused (EXPECT 3 refusals, asserted: insert, update, load_batch)
SET timezone = 'America/New_York';
SELECT pg_temp.err($q$INSERT INTO landing.feed (source_system_id,entity,description,lands_in,expected_interval,late_after) VALUES (1,'ny','x','landing','1 hour','2 hours')$q$) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_ny_insert_refused,
       pg_temp.err($q$UPDATE landing.feed SET description='changed' WHERE entity='f_healthy '$q$) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_ny_update_refused,
       pg_temp.err($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind) VALUES (1,'f_healthy ','delta')$q$) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_ny_load_batch_refused;
SET timezone = 'UTC';
SELECT count(*) = 0 AS ok_no_ny_rows_present FROM landing.feed WHERE entity='ny' OR description='changed';

\echo == CASE 7: audit trigger wrote feed rows
SELECT action, count(*) FROM core.audit_log WHERE table_name='landing.feed' GROUP BY 1 ORDER BY 1;
\echo END_OF_SCRIPT
