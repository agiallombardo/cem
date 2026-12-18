-- Round 4 regression: run against a fresh database loaded with the current schema, session in UTC.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round4_regression.sql
-- Each item builds the same small fixture inline (source systems, offerings, SKUs, one customer and one
-- identity at the top of the item) in its own transaction and rolls it back.
-- Every "ok_*" column must be t. Expected failures are asserted through pg_temp.err(), so no ERROR line
-- is expected in the output.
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
\echo
\echo ######## item S1
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S1 EXPECT: yearly partitions <table>_YYYY for 2025..current UTC year+2 on all five tables, none monthly, none default'
SELECT bool_and(to_regclass(t || '_' || yr) IS NOT NULL) AS ok_yearly_names
FROM unnest(ARRAY['core.alert','core.alert_step','core.measure_daily','core.journey_event','landing.source_record']) t,
     generate_series(2025, extract(year FROM core.utc_today())::int + 2) yr;
SELECT count(*) = 0 AS ok_no_monthly_or_default_partition
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relispartition AND n.nspname IN ('core','landing') AND (c.relname ~ '_[0-9]{6}$' OR c.relname LIKE '%default%');
\echo 'EXPECT the helper creates nothing when every year exists, and the old monthly helper is gone'
SELECT core.ensure_year_partitions('core.alert'::regclass, 2025, extract(year FROM core.utc_today())::int + 2 - 2025 + 1) = 0 AS ok_idempotent,
       to_regprocedure('core.ensure_month_partitions(regclass,date,integer,integer)') IS NULL AS ok_monthly_helper_gone;
\echo 'EXPECT two new years, UTC bounds (timestamptz and date keys), guard trigger on each, no fillfactor'
SELECT core.ensure_year_partitions('core.alert'::regclass, 2040, 2) = 2 AS ok_two_new_years,
       core.ensure_year_partitions('core.measure_daily'::regclass, 2040, 1) = 1 AS ok_date_key_year;
SELECT pg_get_expr(c.relpartbound, c.oid) = 'FOR VALUES FROM (''2040-01-01 00:00:00+00'') TO (''2041-01-01 00:00:00+00'')' AS ok_timestamptz_bounds_utc
FROM pg_class c WHERE c.oid = 'core.alert_2040'::regclass;
SELECT pg_get_expr(c.relpartbound, c.oid) = 'FOR VALUES FROM (''2040-01-01'') TO (''2041-01-01'')' AS ok_date_bounds
FROM pg_class c WHERE c.oid = 'core.measure_daily_2040'::regclass;
SELECT count(*) = 3 AS ok_guard_on_new_partitions
FROM pg_trigger WHERE tgname = 'utc_guard' AND tgrelid IN ('core.alert_2040'::regclass, 'core.alert_2041'::regclass, 'core.measure_daily_2040'::regclass);
SELECT bool_and(c.reloptions IS NULL) AS ok_no_fillfactor
FROM pg_class c WHERE c.oid IN ('core.alert_2026'::regclass, 'core.alert_2040'::regclass);
\echo 'EXPECT lock_timeout is a function-level setting and does not leak into the caller'
SET LOCAL lock_timeout = '7s';
SELECT core.ensure_year_partitions('core.alert'::regclass, 2045, 1);
SELECT current_setting('lock_timeout') = '7s' AS ok_lock_timeout_not_leaked,
       (SELECT proconfig FROM pg_proc WHERE oid = 'core.ensure_year_partitions(regclass,int,int)'::regprocedure) = ARRAY['lock_timeout=5s', 'search_path=pg_catalog, pg_temp'] AS ok_function_level_setting;
\echo 'EXPECT a refusal (not a partitioned table, asserted), then failing years are named in a WARNING and the years that could be created are kept (it no longer raises)'
SELECT pg_temp.err($q$SELECT core.ensure_year_partitions('core.ticket'::regclass, 2030, 1)$q$) LIKE 'P0001 core.ticket is not a partitioned table%' AS ok_not_partitioned_refused;
CREATE TABLE core.alert_overlap PARTITION OF core.alert FOR VALUES FROM ('2050-01-01 00:00:00+00') TO ('2052-01-01 00:00:00+00');
CREATE FUNCTION pg_temp.try_helper() RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  RETURN 'made ' || core.ensure_year_partitions('core.alert'::regclass, 2050, 3);
EXCEPTION WHEN OTHERS THEN
  RETURN SQLERRM;
END $$;
SELECT pg_temp.try_helper() = 'made 1' AS ok_warns_and_keeps_the_year_it_made, to_regclass('core.alert_2052') IS NOT NULL AS ok_2052_kept;
\echo 'EXPECT the horizon view counts contiguous years from the current year, so a hole shows: 3 years normally, 1 after dropping the partition of next year of one table, below_minimum then true'
SELECT bool_and(contiguous_years_ahead = 3 AND NOT below_minimum) AS ok_three_years_each, count(*) = 5 AS ok_five_tables
FROM core.v_partition_horizon WHERE partitioned_table IN ('core.alert','core.alert_step','core.measure_daily','core.journey_event','landing.source_record');
DO $$ BEGIN EXECUTE format('DROP TABLE core.journey_event_%s', extract(year FROM core.utc_today())::int + 1); END $$;
SELECT contiguous_years_ahead = 1 AND below_minimum AS ok_hole_visible FROM core.v_partition_horizon WHERE partitioned_table = 'core.journey_event';
\echo 'EXPECT a refusal (time zone, asserted), and nothing written: a non-UTC session writing straight into a partition is refused'
SELECT pg_temp.err(format($q$SET LOCAL timezone = 'America/New_York'; INSERT INTO core.alert_2026 (received_at, source_system_id, source_key) VALUES ('2026-06-01 12:00', %s, 'direct')$q$, :al)) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_non_utc_partition_write_refused;
SELECT count(*) AS rows_in_alert_2026_after_refusal FROM core.alert_2026;
ROLLBACK;
\echo
\echo ######## item S2
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S2 EXPECT: BRIN time-range indexes on alert, alert_step, journey_event and source_record (parent and every yearly partition)'
SELECT bool_and(EXISTS (SELECT 1 FROM pg_index x JOIN pg_class ic ON ic.oid = x.indexrelid JOIN pg_am am ON am.oid = ic.relam
                        JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = x.indkey[0]
                        WHERE x.indrelid = t.rel::regclass AND am.amname = 'brin' AND a.attname = t.col)) AS ok_brin_on_parents
FROM (VALUES ('core.alert','received_at'), ('core.alert_step','alert_received_at'),
             ('core.journey_event','occurred_at'), ('landing.source_record','received_at')) t(rel, col);
SELECT count(*) = (extract(year FROM core.utc_today())::int + 2 - 2025 + 1) AS ok_brin_on_every_alert_partition
FROM pg_index x JOIN pg_class ic ON ic.oid = x.indexrelid JOIN pg_am am ON am.oid = ic.relam
WHERE am.amname = 'brin' AND x.indrelid IN (SELECT i.inhrelid FROM pg_inherits i WHERE i.inhparent = 'core.alert'::regclass)
  AND extract(year FROM core.utc_today()) > 0;
ROLLBACK;
\echo
\echo ######## item S3
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S3 EXPECT: a hub (30 tenants point at one account) is listed with 30 edges and joins no group; ordinary groups still form; groups are named by their smallest id; the walk stops after 20 passes'
INSERT INTO core.shared_key_rule (source_system_a, source_system_b, note) VALUES (:sf, :ta, 'test');
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:sf, 'HUBACCT', 'Hub account') RETURNING source_identity_id AS hub \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, source_name, norm_status)
  SELECT :ta, 'tenant', 'TEN' || g, 'Tenant ' || g, 'active' FROM generate_series(1, 30) g;
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id)
  SELECT si.source_identity_id, :sf, 'HUBACCT', :hub FROM core.source_identity si WHERE si.source_key LIKE 'TEN%';
-- one ordinary group of four: A (sf) = B (ta) by shared key, C (tb) points at A, D (tc) points at C
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:sf, 'GA', 'Group A') RETURNING source_identity_id AS ga \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:ta, 'ga', 'Group B') RETURNING source_identity_id AS gb \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:tb, 'GC', 'Group C') RETURNING source_identity_id AS gc \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:tc, 'GD', 'Group D') RETURNING source_identity_id AS gd \gset
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id) VALUES (:gc, :sf, 'GA', :ga), (:gd, :tb, 'GC', :gc);
-- a pair where one side is linked to Acme: the other should be proposed for the same customer
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:sf, 'PAIR1', 'Pair') RETURNING source_identity_id AS p1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:ta, 'pair1', 'Pair') RETURNING source_identity_id AS p2 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:p1, :c1, 'manual', 1, 'confirmed', 't', '2020-01-01');
SELECT count(*) = 1 AS ok_one_hub, max(edge_count) = 30 AS ok_edge_count, min(source_identity_id) = :hub AS ok_hub_is_the_account FROM core.v_identity_hub;
SELECT count(*) = 0 AS ok_hub_and_tenants_in_no_group
FROM core.v_identity_component WHERE source_identity_id = :hub OR source_identity_id IN (SELECT source_identity_id FROM core.source_identity WHERE source_key LIKE 'TEN%');
SELECT count(*) = 4 AS ok_four_members, count(DISTINCT component_id) = 1 AS ok_one_group, min(component_id) = :ga AS ok_named_by_smallest_id
FROM core.v_identity_component WHERE source_identity_id IN (:ga, :gb, :gc, :gd);
SELECT count(*) = 1 AS ok_pair_proposed, max(suggestion) = 'link' AS ok_link, max(suggested_customer_id) = :c1 AS ok_to_acme
FROM core.v_link_suggestion WHERE source_identity_id = :p2;
SELECT max(member_count) <= 4 AS ok_no_giant_group FROM core.v_link_suggestion;
\echo 'a chain of 25 identities in a line is cut after 20 passes (more than one group); a chain of 10 stays whole'
INSERT INTO core.source_identity (source_system_id, source_key, source_name) SELECT :tb, 'CH' || lpad(g::text, 2, '0'), 'Chain ' || g FROM generate_series(1, 25) g ORDER BY g;
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id)
  SELECT a.source_identity_id, :tb, b.source_key, b.source_identity_id
  FROM core.source_identity a JOIN core.source_identity b ON b.source_key = 'CH' || lpad((substr(a.source_key, 3)::int + 1)::text, 2, '0')
  WHERE a.source_key LIKE 'CH%';
SELECT count(DISTINCT component_id) > 1 AS ok_long_chain_is_cut,
       count(DISTINCT component_id) FILTER (WHERE source_identity_id IN (SELECT source_identity_id FROM core.source_identity WHERE source_key <= 'CH10' AND source_key LIKE 'CH%')) = 1 AS ok_short_chain_whole
FROM core.v_identity_component WHERE source_identity_id IN (SELECT source_identity_id FROM core.source_identity WHERE source_key LIKE 'CH%');
ROLLBACK;
\echo
\echo ######## item S4
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S4 EXPECT: chain_root_ticket_id / chain_depth set on insert (root = own id at depth 0), three hops give depth 0,1,2 with one root'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, 'ID_CH') RETURNING source_identity_id AS ic \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, time_worked_seconds, norm_status) VALUES (:ta,'T1',:ic,'2026-01-01',100,'closed') RETURNING ticket_id AS t1 \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, time_worked_seconds, migrated_from_ticket_id, norm_status) VALUES (:tb,'T2',:ic,'2026-02-01',200,:t1,'closed') RETURNING ticket_id AS t2 \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, time_worked_seconds, migrated_from_ticket_id, norm_status) VALUES (:tc,'T3',:ic,'2026-03-01',400,:t2,'in_progress') RETURNING ticket_id AS t3 \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_status) VALUES (:ta,'ALONE',:ic,'2026-04-01','in_progress') RETURNING ticket_id AS t9 \gset
SELECT (SELECT chain_root_ticket_id = :t1 AND chain_depth = 0 FROM core.ticket WHERE ticket_id = :t1) AS ok_root,
       (SELECT chain_root_ticket_id = :t1 AND chain_depth = 1 FROM core.ticket WHERE ticket_id = :t2) AS ok_hop1,
       (SELECT chain_root_ticket_id = :t1 AND chain_depth = 2 FROM core.ticket WHERE ticket_id = :t3) AS ok_hop2,
       (SELECT chain_root_ticket_id = :t9 AND chain_depth = 0 FROM core.ticket WHERE ticket_id = :t9) AS ok_alone;
\echo 'EXPECT only the newest hop counts, with the earliest open time and the total effort of the chain; the stored chain has no recursion left in the view'
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key) FROM core.v_ticket_effective WHERE source_identity_id = :ic) = 'ALONE,T3' AS ok_only_newest_hop,
       (SELECT effective_opened_at = '2026-01-01 00:00+00' AND chain_time_worked_seconds = 700 FROM core.v_ticket_effective WHERE ticket_id = :t3) AS ok_chain_totals,
       (SELECT chain_time_worked_seconds IS NULL FROM core.v_ticket_effective WHERE ticket_id = :t9) AS ok_alone_has_own_effort;
\echo 'EXPECT a child filed under the first hop follows the newest live hop; a middle hop that is deleted changes nothing'
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, parent_ticket_id) VALUES (:ta,'CHILD',:ic,'2026-05-01',:t1) RETURNING ticket_id AS tc1 \gset
UPDATE core.ticket SET source_deleted_at = now() WHERE ticket_id = :t2;
SELECT (SELECT effective_parent_ticket_id = :t3 FROM core.v_ticket_effective WHERE ticket_id = :tc1) AS ok_child_follows_chain,
       (SELECT count(*) = 1 FROM core.v_ticket_effective WHERE ticket_id IN (:t1, :t2, :t3)) AS ok_still_counted_once;
UPDATE core.ticket SET source_deleted_at = NULL WHERE ticket_id = :t2;
\echo 'EXPECT re-linking the first hop under a new root passes root and depth down to the later hops'
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (:ta,'T0',:ic,'2025-12-01') RETURNING ticket_id AS t0 \gset
UPDATE core.ticket SET migrated_from_ticket_id = :t0 WHERE ticket_id = :t1;
SELECT (SELECT count(*) FROM core.ticket WHERE chain_root_ticket_id = :t0) = 4 AS ok_four_in_chain,
       (SELECT array_agg(chain_depth ORDER BY chain_depth) FROM core.ticket WHERE chain_root_ticket_id = :t0) = ARRAY[0,1,2,3]::smallint[] AS ok_depths,
       (SELECT effective_opened_at = '2025-12-01 00:00+00' FROM core.v_ticket_effective WHERE ticket_id = :t3) AS ok_new_chain_start;
\echo 'EXPECT the rebuild queue starts from the chain start (2025-12-01), through the root'
SELECT min(from_day) = DATE '2025-12-01' AS ok_queue_from_chain_start FROM summary.rebuild_queue WHERE scope = 'ticket_day';
\echo 'EXPECT a refusal (a ticket cannot be its own legacy ticket: refused by the loop guard, which fires before the CHECK; asserted), then a chain of 22 tickets is refused (hop 21 is the last)'
SELECT pg_temp.err(format($q$UPDATE core.ticket SET migrated_from_ticket_id = ticket_id WHERE ticket_id = %s$q$, :t9)) LIKE 'P0001 core.ticket: migrated_from_ticket_id = % would create a loop%' AS ok_self_migration_refused;
CREATE FUNCTION pg_temp.deep() RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_prev bigint; v_id bigint; v_n int := 0; v_sys smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'tix_a');
BEGIN
  FOR i IN 1 .. 22 LOOP
    INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (v_sys, 'DEEP' || i, now(), v_prev) RETURNING ticket_id INTO v_id;
    v_prev := v_id; v_n := i;
  END LOOP;
  RETURN 'no error';
EXCEPTION WHEN check_violation THEN RETURN 'refused after ' || v_n;
END $$;
SELECT pg_temp.deep() = 'refused after 21' AS ok_depth_limit_21_hops;
\echo 'EXPECT the loop guard still works on update (asserted): a loop through four tickets (t0 under t3) and a loop through three hops (t1 under t3, t3 under t2 under t1) are refused'
SELECT pg_temp.err(format($q$UPDATE core.ticket SET migrated_from_ticket_id = %s WHERE ticket_id = %s$q$, :t3, :t0)) LIKE 'P0001 core.ticket: migrated_from_ticket_id = % would create a loop%' AS ok_four_ticket_loop_refused,
       pg_temp.err(format($q$UPDATE core.ticket SET migrated_from_ticket_id = %s WHERE ticket_id = %s$q$, :t3, :t1)) LIKE 'P0001 core.ticket: migrated_from_ticket_id = % would create a loop%' AS ok_three_hop_loop_refused;
\echo 'EXPECT one identity with LIMIT 50 reads through ticket_identity_opened_idx (plan check with seq scans off)'
CREATE FUNCTION pg_temp.plan_has(p_query text, p_needle text) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE r text; v_all text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN ' || p_query LOOP v_all := v_all || r || E'\n'; END LOOP;
  RETURN position(p_needle IN v_all) > 0;
END $$;
SET LOCAL enable_seqscan = off;
SELECT pg_temp.plan_has('SELECT * FROM core.v_ticket_effective WHERE source_identity_id = ' || :ic || ' LIMIT 50', 'ticket_identity_opened_idx') AS ok_uses_identity_index;
\echo 'EXPECT the open-ticket gap for an offboarded customer lists the newest hop only (ALONE, CHILD with no mapped status counts as open, T3; not T0, T1, T2)'
INSERT INTO core.customer (display_name, lifecycle_status, offboarded_on) VALUES ('Gone', 'offboarded', '2026-01-01') RETURNING customer_id AS cg \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:ic, :cg, 'manual', 1, 'confirmed', 't', '2020-01-01');
SELECT (SELECT string_agg(reference, ',' ORDER BY reference) FROM core.v_offboarding_gap WHERE customer_id = :cg AND gap_kind = 'ticket_open') = 'ALONE,CHILD,T3' AS ok_gap_newest_hop_only;
ROLLBACK;
\echo
\echo ######## item S5
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S5 EXPECT: no *_cycle_ins trigger anywhere, the update triggers remain, every self-referencing key has a CHECK against pointing at itself'
SELECT count(*) = 0 AS ok_no_insert_cycle_triggers FROM pg_trigger WHERE tgname LIKE '%cycle_ins' AND NOT tgisinternal;
SELECT count(*) = 8 AS ok_update_cycle_triggers_kept
FROM pg_trigger WHERE tgname IN ('source_system_cycle_upd','sku_cycle_upd','deal_cycle_upd','deal_parent_cycle_upd','ticket_parent_cycle_upd',
  'ticket_migrated_cycle_upd','automation_rule_cycle_upd','measure_definition_cycle_upd') AND NOT tgisinternal;
SELECT bool_and(EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = f.conrelid AND k.contype = 'c'
                        AND pg_get_constraintdef(k.oid) LIKE '%' || a.attname || ' <> %')) AS ok_every_self_reference_has_a_check,
       count(*) >= 14 AS ok_found_the_self_references
FROM pg_constraint f JOIN pg_attribute a ON a.attrelid = f.conrelid AND a.attnum = f.conkey[1]
WHERE f.contype = 'f' AND f.conrelid = f.confrelid AND array_length(f.conkey, 1) = 1
  -- the hub's schemas only: an installed extension (TimescaleDB) has self-references of its own
  AND f.connamespace IN (SELECT oid FROM pg_namespace WHERE nspname IN ('core', 'fin', 'landing', 'summary'));
\echo 'EXPECT 3 refusals (asserted): pointing at itself is refused (by the update trigger, which fires before the CHECK; the CHECK is the net for any path that skips it), a customer under itself, and a two-deal loop'
INSERT INTO core.deal (source_system_id, source_key, source_identity_id) VALUES (:sf, 'D_SELF', :i1) RETURNING deal_id AS dself \gset
SELECT pg_temp.err(format($q$UPDATE core.deal SET parent_deal_id = deal_id WHERE deal_id = %s$q$, :dself)) LIKE 'P0001 core.deal: parent_deal_id = % would create a loop%' AS ok_deal_self_parent_refused;
SELECT pg_temp.err(format($q$UPDATE core.customer SET source_parent_customer_id = customer_id WHERE customer_id = %s$q$, :c1)) LIKE 'P0001 customer % would become its own ancestor%' AS ok_customer_under_itself_refused;
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, parent_deal_id) VALUES (:sf, 'D_B', :i1, :dself) RETURNING deal_id AS dbb \gset
SELECT pg_temp.err(format($q$UPDATE core.deal SET parent_deal_id = %s WHERE deal_id = %s$q$, :dbb, :dself)) LIKE 'P0001 core.deal: parent_deal_id = % would create a loop%' AS ok_two_deal_loop_refused;
ROLLBACK;
\echo
\echo ######## item S6
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S6 EXPECT: the rebuild queue can mark rows done (processed_at, partial index on the unprocessed ones); a bulk of migrated tickets queues once per day, not once per ticket'
UPDATE summary.rebuild_queue SET processed_at = now();   -- the fixture's own queue rows are done
SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'summary' AND table_name = 'rebuild_queue' AND column_name = 'processed_at') AS ok_has_processed_at,
       (SELECT indexdef LIKE '%WHERE (processed_at IS NULL)%' FROM pg_indexes WHERE indexname = 'rebuild_queue_open_idx') AS ok_partial_index;
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, 'ID_Q') RETURNING source_identity_id AS iq \gset
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) SELECT :ta, 'LEG' || g, :iq, '2026-03-01' FROM generate_series(1, 10) g;
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id)
  SELECT :tb, 'NEW' || t.source_key, :iq, '2026-03-02', t.ticket_id FROM core.ticket t WHERE t.source_key LIKE 'LEG%';
SELECT count(*) = 1 AS ok_one_row_for_ten_migrations, min(from_day) = DATE '2026-03-01' AS ok_from_chain_start
FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND processed_at IS NULL;
\echo 'EXPECT an earlier day is queued again, a later one is not'
UPDATE core.ticket SET opened_at = '2026-02-01' WHERE source_key = 'NEWLEG1';
UPDATE core.ticket SET opened_at = '2026-03-09' WHERE source_key = 'NEWLEG2';
SELECT count(*) = 2 AS ok_two_rows, min(from_day) = DATE '2026-02-01' AS ok_earliest_day
FROM summary.rebuild_queue WHERE scope = 'ticket_day' AND processed_at IS NULL;
\echo 'EXPECT v_rebuild_pending: one row per scope and target with the earliest day and the number of rows behind it'
INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason) VALUES ('identity', :iq, 'a'), ('identity', :iq, 'b'), ('identity', :iq, 'c'), ('all_sold', NULL, 'x'), ('all_sold', NULL, 'y');
INSERT INTO summary.rebuild_queue (scope, customer_id, reason) VALUES ('customer', :c1, 'a'), ('customer', :c1, 'b');
SELECT (SELECT queued_rows = 3 AND target = 'identity' FROM summary.v_rebuild_pending WHERE scope = 'identity' AND source_identity_id = :iq) AS ok_identity_coalesced,
       (SELECT queued_rows = 2 AND target = 'customer' FROM summary.v_rebuild_pending WHERE scope = 'customer' AND customer_id = :c1) AS ok_customer_coalesced,
       (SELECT queued_rows = 2 AND target = 'all' FROM summary.v_rebuild_pending WHERE scope = 'all_sold') AS ok_all_coalesced,
       (SELECT queued_rows = 2 AND from_day = DATE '2026-02-01' FROM summary.v_rebuild_pending WHERE scope = 'ticket_day') AS ok_ticket_days_to_earliest,
       (SELECT count(*) FROM summary.v_rebuild_pending) = 4 AS ok_four_rows;
\echo 'EXPECT marked rows leave the pending view, and a new change after that queues again'
UPDATE summary.rebuild_queue SET processed_at = now();
SELECT count(*) = 0 AS ok_nothing_pending FROM summary.v_rebuild_pending;
UPDATE core.ticket SET opened_at = '2026-02-02' WHERE source_key = 'NEWLEG3';
SELECT count(*) = 1 AS ok_queued_again FROM summary.v_rebuild_pending WHERE scope = 'ticket_day';
ROLLBACK;
\echo
\echo ######## item S7
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== S7 EXPECT: core.analyze_partitioned_parents() analyzes the five partitioned parents, so the planner has statistics for them'
INSERT INTO core.alert (received_at, source_system_id, source_key, norm_severity) SELECT '2026-03-01'::timestamptz + g * interval '1 hour', :al, 'a' || g, 'low' FROM generate_series(1, 50) g;
SELECT count(*) = 0 AS ok_no_stats_before FROM pg_stats WHERE schemaname = 'core' AND tablename = 'alert';
-- The draft has five partitioned parents. A database built by the migrations also has landing.shadow_record (the ingest tables, a
-- deliberate difference, partitioned by LIST): exactly that one is added to the five, nothing else.
SELECT core.analyze_partitioned_parents() = 5 + (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                                                 WHERE n.nspname = 'landing' AND c.relname = 'shadow_record' AND c.relkind = 'p') AS ok_five_parents;
SELECT count(*) > 0 AS ok_stats_on_the_parent FROM pg_stats WHERE schemaname = 'core' AND tablename = 'alert';
ROLLBACK;
\echo
\echo ######## item Q2
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== Q2 EXPECT: one shared identity linked to the parent P, allocated 60/40 to children C1 and C2: the allocated daily rows split 6/4, totals equal the unallocated totals'
INSERT INTO core.customer (display_name) VALUES ('P') RETURNING customer_id AS cp \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('C1', :cp) RETURNING customer_id AS cc1 \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('C2', :cp) RETURNING customer_id AS cc2 \gset
INSERT INTO core.customer (display_name) VALUES ('Outsider') RETURNING customer_id AS co \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tb, 'tenant', 'SHARED') RETURNING source_identity_id AS ish \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tb, 'tenant', 'SHARED2') RETURNING source_identity_id AS ish2 \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tb, 'tenant', 'HALF') RETURNING source_identity_id AS ihalf \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tb, 'tenant', 'PLAIN') RETURNING source_identity_id AS iplain \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT i, :cp, 'manual', 1, 'confirmed', 't', '2020-01-01' FROM unnest(ARRAY[:ish, :ish2, :ihalf, :iplain]) i;
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by)
  VALUES (:ish, :cc1, 0.6, '2026-01-01', 't'), (:ish, :cc2, 0.4, '2026-01-01', 't');
INSERT INTO summary.ticket_daily (activity_date, source_system_id, source_identity_id, norm_class, norm_severity, opened_count, resolved_count, sum_time_worked_seconds)
  VALUES ('2026-02-01', :tb, :ish, 'incident', 'low', 10, 5, 1000), ('2026-02-01', :tb, :iplain, 'incident', 'low', 7, 7, 70),
         ('2026-02-01', :tb, NULL, 'incident', 'low', 3, 1, 30), ('2026-02-01', :tb, :ihalf, 'incident', 'low', 8, 8, 80);
SELECT (SELECT opened_count = 6 AND share = 0.6 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :ish AND customer_id = :cc1) AS ok_c1_six,
       (SELECT opened_count = 4 AND share = 0.4 AND sum_time_worked_seconds = 400 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :ish AND customer_id = :cc2) AS ok_c2_four,
       (SELECT count(*) = 2 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :ish) AS ok_nothing_left_with_parent;
\echo 'EXPECT no allocation = the resolved customer with share 1; a row with no customer keeps customer NULL, share 1'
SELECT (SELECT customer_id = :cp AND share = 1 AND opened_count = 7 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :iplain) AS ok_fallback_to_linked,
       (SELECT customer_id IS NULL AND share = 1 AND opened_count = 3 FROM summary.v_ticket_daily_allocated WHERE source_identity_id IS NULL) AS ok_no_customer_row;
SELECT sum(opened_count) = (SELECT sum(opened_count) FROM summary.ticket_daily) AS ok_opened_total_equal,
       sum(resolved_count) = (SELECT sum(resolved_count) FROM summary.ticket_daily) AS ok_resolved_total_equal,
       sum(sum_time_worked_seconds) = (SELECT sum(sum_time_worked_seconds) FROM summary.ticket_daily) AS ok_effort_total_equal
FROM summary.v_ticket_daily_allocated;
\echo 'EXPECT alerts split the same way, including a date after an allocation ended (back to the linked customer)'
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, valid_to, decided_by) VALUES (:ish2, :cc1, 1, '2026-01-01', '2026-03-01', 't');
INSERT INTO summary.alert_daily (activity_date, source_system_id, source_identity_id, norm_severity, received_count, handed_to_person_count, sum_to_disposition_ms)
  VALUES ('2026-02-15', :al, :ish2, 'low', 20, 2, 500), ('2026-03-01', :al, :ish2, 'low', 9, 1, 90), ('2026-02-15', :al, :ish, 'low', 10, 5, 100);
SELECT (SELECT received_count = 20 AND customer_id = :cc1 FROM summary.v_alert_daily_allocated WHERE source_identity_id = :ish2 AND activity_date = '2026-02-15') AS ok_inside_allocation,
       (SELECT received_count = 9 AND customer_id = :cp FROM summary.v_alert_daily_allocated WHERE source_identity_id = :ish2 AND activity_date = '2026-03-01') AS ok_after_end_date_linked_customer,
       (SELECT sum(received_count) FROM summary.v_alert_daily_allocated) = (SELECT sum(received_count) FROM summary.alert_daily) AS ok_alert_total_equal,
       (SELECT sum(sum_to_disposition_ms) FROM summary.v_alert_daily_allocated) = (SELECT sum(sum_to_disposition_ms) FROM summary.alert_daily) AS ok_alert_ms_total_equal;
\echo 'EXPECT shares may add to less than 1: the rest stays with the linked customer, and the identity is listed in v_allocation_issue (shares not one)'
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:ihalf, :cc1, 0.5, '2026-01-01', 't');
SELECT (SELECT opened_count = 4 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :ihalf AND customer_id = :cc1) AS ok_half_to_c1,
       (SELECT opened_count = 4 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :ihalf AND customer_id = :cp) AS ok_rest_with_linked,
       (SELECT share_total = 0.5 FROM core.v_allocation_issue WHERE source_identity_id = :ihalf AND issue = 'shares_not_one') AS ok_listed_not_one,
       NOT EXISTS (SELECT 1 FROM core.v_allocation_issue WHERE source_identity_id = :ish) AS ok_sixty_forty_is_clean;
\echo 'EXPECT an allocation to a customer outside the linked family is listed (customer_outside_linked_family) but still applied'
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:iplain, :co, 1, '2026-01-01', 't');
SELECT (SELECT customer_id = :co FROM core.v_allocation_issue WHERE source_identity_id = :iplain AND issue = 'customer_outside_linked_family') AS ok_outside_family_listed,
       (SELECT customer_id = :co FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :iplain) AS ok_still_applied;
\echo 'EXPECT 4 refusals (asserted): shares 1.5 above 1 (checked at commit; forced now), overlap for the same identity and customer, share over 1, share 0'
SET CONSTRAINTS core.identity_allocation_share_sum IMMEDIATE;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't')$q$, :ish, :co)) LIKE 'P0001 identity %: allocation shares add up to 1.5%, above 1%' AS ok_shares_above_one_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.1, '2026-02-01', 't')$q$, :ish, :cc1)) LIKE '23P01 %identity_allocation_source_identity_id_customer_id_dateran_excl%' AS ok_overlap_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 1.2, '2027-01-01', 't')$q$, :ish, :cc2)) LIKE '23514 %identity_allocation_share_check%' AS ok_share_over_one_refused;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0, '2027-01-01', 't')$q$, :ish, :cc2)) LIKE '23514 %identity_allocation_share_check%' AS ok_share_zero_refused;
\echo 'EXPECT a later row that pushes a day above 1 is refused even when the earlier row is the one changed (asserted)'
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:ihalf, :cc2, 0.4, '2026-06-01', 't');
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, valid_to, decided_by) VALUES (%s, %s, 0.2, '2026-01-01', '2026-12-01', 't')$q$, :ihalf, :co)) LIKE 'P0001 identity %: allocation shares add up to 1.1%, above 1%' AS ok_later_row_above_one_refused;
\echo 'EXPECT every allocation change queues a rebuild for that identity, and the audit log records it'
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tb, 'tenant', 'ONLYALLOC') RETURNING source_identity_id AS iq \gset
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:iq, :cc1, 1, '2026-01-01', 't');
SELECT count(*) = 1 AS ok_queued FROM summary.rebuild_queue WHERE scope = 'identity' AND source_identity_id = :iq AND reason = 'identity allocation insert';
SELECT count(*) >= 2 AS ok_audited FROM core.audit_log WHERE table_name = 'core.identity_allocation';
ROLLBACK;
\echo
\echo ######## item Q3
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== Q3 EXPECT: a 1 on one side against more than 1 on the other means "not stated": the other side counts, nothing is flagged; both sides above 1 and different is flagged; 1 vs 1 counts 1'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, 'ID_Q3') RETURNING source_identity_id AS iq \gset
CREATE FUNCTION pg_temp.mk(p_key text, p_bundle numeric, p_lines numeric) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v_deal bigint; v_sf smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'salesforce');
BEGIN
  INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date)
  VALUES (v_sf, p_key, (SELECT source_identity_id FROM core.source_identity WHERE source_key = 'ID_Q3'), 'won', '2026-01-01') RETURNING deal_id INTO v_deal;
  INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date)
  VALUES (v_deal, v_sf, p_key || 'B', (SELECT sku_id FROM core.sku WHERE sku_code = 'BUNDLE_Y'), p_bundle, '2026-01-01', '2026-12-31'),
         (v_deal, v_sf, p_key || 'L', (SELECT sku_id FROM core.sku WHERE sku_code = 'SKU_A'), p_lines, '2026-01-01', '2026-12-31');
  RETURN v_deal;
END $$;
SELECT pg_temp.mk('Q3_1_100', 1, 100) AS d1 \gset
SELECT pg_temp.mk('Q3_100_1', 100, 1) AS d2 \gset
SELECT pg_temp.mk('Q3_N1_N100', -1, -100) AS d3 \gset
SELECT pg_temp.mk('Q3_1_1', 1, 1) AS d4 \gset
SELECT pg_temp.mk('Q3_100_20', 100, 20) AS d5 \gset
SELECT pg_temp.mk('Q3_1_0', 1, 0) AS d6 \gset
SELECT pg_temp.mk('Q3_N1_100', -1, 100) AS d7 \gset
\echo 'counted quantity and review flag per deal, offering offA (the plain SKU and bundle Y both map offA)'
SELECT (SELECT counted_quantity = 100 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d1 AND offering_id = :oa) AS ok_1_vs_100,
       (SELECT counted_quantity = 100 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d2 AND offering_id = :oa) AS ok_100_vs_1,
       (SELECT counted_quantity = -100 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d3 AND offering_id = :oa) AS ok_minus1_vs_minus100,
       (SELECT counted_quantity = 1 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d4 AND offering_id = :oa) AS ok_1_vs_1,
       (SELECT counted_quantity = 100 AND needs_review FROM core.v_deal_offering WHERE deal_id = :d5 AND offering_id = :oa) AS ok_100_vs_20_flagged,
       (SELECT counted_quantity = 1 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d6 AND offering_id = :oa) AS ok_1_vs_0,
       (SELECT counted_quantity = 100 AND NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d7 AND offering_id = :oa) AS ok_minus1_vs_100;
\echo 'EXPECT only the 100 vs 20 deal is on the review list'
SELECT (SELECT array_agg(deal_id) FROM core.v_deal_review WHERE reason = 'bundle_and_lines_differ' AND source_identity_id = :iq) = ARRAY[:d5]::bigint[] AS ok_only_100_vs_20_listed;
\echo 'EXPECT the sold quantity in force (per-date evaluation) agrees: 100 + 100 - 100 + 1 + 100 + 1 + 100 = 302'
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-06-01') WHERE source_identity_id = :iq AND offering_id = :oa) = 302 AS ok_sold_quantity;
\echo 'EXPECT the function itself, default mode'
SELECT core.deal_quantity(NULL, 1, 100) = 100 AND core.deal_quantity('match', 100, 1) = 100 AND core.deal_quantity(NULL, -1, -100) = -100
       AND core.deal_quantity(NULL, 1, 1) = 1 AND core.deal_quantity(NULL, 100, 20) = 100 AND core.deal_quantity(NULL, 0, 1) = 1
       AND core.deal_quantity('sum', 1, 100) = 101 AND core.deal_quantity('bundle_only', 1, 100) = 1 AS ok_function;
\echo 'EXPECT the per-date review sees a quantity of 1 that starts later as not stated too: bundle 100 all year, lines 1 from June'
SELECT pg_temp.mk('Q3_LATE', 100, 1) AS d8 \gset
UPDATE core.sold_line SET start_date = '2026-06-01' WHERE source_key = 'Q3_LATEL';
SELECT (SELECT NOT needs_review FROM core.v_deal_offering WHERE deal_id = :d8 AND offering_id = :oa) AS ok_late_one_not_flagged;
ROLLBACK;
\echo
\echo ######## item Q4
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== Q4 EXPECT: v_contract gives one row per base deal; add-ons attach through parent_deal_id and extend the term; the auto-generated renewal decides the status'
CREATE FUNCTION pg_temp.fam(p_name text) RETURNS TABLE (cust bigint, ident bigint) LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO core.customer (display_name) VALUES (p_name) RETURNING customer_id INTO cust;
  INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES ((SELECT source_system_id FROM core.source_system WHERE code = 'salesforce'), 'ID_' || p_name, p_name) RETURNING source_identity_id INTO ident;
  INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (ident, cust, 'manual', 1, 'confirmed', 't', '2018-01-01');
  RETURN NEXT;
END $$;
-- a deal with one product line (SKU_A) from p_start to p_end
CREATE FUNCTION pg_temp.deal(p_key text, p_ident bigint, p_type text, p_stage text, p_close date, p_start date, p_end date,
                             p_parent bigint DEFAULT NULL, p_renews bigint DEFAULT NULL, p_source_stage text DEFAULT NULL) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v_deal bigint; v_sf smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'salesforce');
BEGIN
  INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, source_stage, close_date, parent_deal_id, renews_deal_id)
  VALUES (v_sf, p_key, p_ident, p_type, COALESCE(p_stage, 'unknown'), p_source_stage, p_close, p_parent, p_renews) RETURNING deal_id INTO v_deal;
  IF p_start IS NOT NULL THEN
    INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date)
    VALUES (v_deal, v_sf, p_key || 'L', (SELECT sku_id FROM core.sku WHERE sku_code = 'SKU_A'), 10, p_start, p_end);
  END IF;
  RETURN v_deal;
END $$;
\echo '-- family A: base deal ended 2024; a won add-on attached to it runs to 2099 and extends the term (in_term). The add-on is not a contract of its own.'
SELECT cust AS fa, ident AS ia FROM pg_temp.fam('FamA') \gset
SELECT pg_temp.deal('A_BASE', :ia, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS a_base \gset
SELECT pg_temp.deal('A_ADDON', :ia, 'expansion', 'won', '2024-06-01', '2024-06-01', '2099-12-31', :a_base) AS a_addon \gset
SELECT (SELECT term_end = DATE '2099-12-31' AND term_start = DATE '2023-01-01' AND contract_status = 'in_term' FROM core.v_contract WHERE deal_id = :a_base) AS ok_addon_extends_term,
       (SELECT count(*) = 0 FROM core.v_contract WHERE deal_id = :a_addon) AS ok_addon_is_not_a_contract,
       (SELECT contract_status = 'in_term' FROM core.v_family_contract_status WHERE root_customer_id = :fa) AS ok_family_in_term,
       (SELECT count(*) = 0 FROM core.v_deal_unattached WHERE deal_id = :a_addon) AS ok_attached_not_listed;
\echo '-- renewal open / lost / won / unknown stage, each linked with renews_deal_id (the source generates the renewal)'
SELECT cust AS fo, ident AS io FROM pg_temp.fam('FamOpen') \gset
SELECT pg_temp.deal('O_BASE', :io, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS o_base \gset
SELECT pg_temp.deal('O_REN', :io, 'renewal', 'open', '2024-11-01', NULL, NULL, NULL, :o_base) AS o_ren \gset
SELECT cust AS fl, ident AS il FROM pg_temp.fam('FamLost') \gset
SELECT pg_temp.deal('L_BASE', :il, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS l_base \gset
SELECT pg_temp.deal('L_REN', :il, 'renewal', 'lost', '2024-11-01', NULL, NULL, NULL, :l_base) AS l_ren \gset
SELECT cust AS fw, ident AS iw FROM pg_temp.fam('FamWon') \gset
SELECT pg_temp.deal('W_BASE', :iw, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS w_base \gset
SELECT pg_temp.deal('W_REN', :iw, 'renewal', 'won', '2024-11-01', '2025-01-01', '2099-12-31', NULL, :w_base) AS w_ren \gset
SELECT cust AS fu, ident AS iu FROM pg_temp.fam('FamUnknown') \gset
SELECT pg_temp.deal('U_BASE', :iu, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS u_base \gset
SELECT pg_temp.deal('U_REN', :iu, 'renewal', NULL, '2024-11-01', NULL, NULL, NULL, :u_base, 'Some Odd Stage') AS u_ren \gset
SELECT (SELECT contract_status = 'out_of_compliance' AND renewal_deal_id = :o_ren AND NOT renewal_is_fallback FROM core.v_contract WHERE deal_id = :o_base) AS ok_renewal_open,
       (SELECT contract_status = 'offboard_due' AND renewal_deal_id = :l_ren FROM core.v_contract WHERE deal_id = :l_base) AS ok_renewal_lost,
       (SELECT contract_status = 'renewed' AND renewal_deal_id = :w_ren FROM core.v_contract WHERE deal_id = :w_base) AS ok_renewal_won,
       (SELECT contract_status = 'needs_stage_mapping' FROM core.v_contract WHERE deal_id = :u_base) AS ok_renewal_unknown_stage;
SELECT (SELECT contract_status = 'out_of_compliance' FROM core.v_family_contract_status WHERE root_customer_id = :fo) AS ok_family_out_of_compliance,
       (SELECT contract_status = 'offboard_due' FROM core.v_family_contract_status WHERE root_customer_id = :fl) AS ok_family_offboard_due,
       (SELECT contract_status = 'needs_stage_mapping' FROM core.v_family_contract_status WHERE root_customer_id = :fu) AS ok_family_needs_mapping,
       (SELECT contract_status = 'in_term' AND last_end_date = DATE '2099-12-31' AND contract_count = 2 FROM core.v_family_contract_status WHERE root_customer_id = :fw) AS ok_won_renewal_is_its_own_contract,
       (SELECT count(*) = 1 FROM core.v_offboarding_due WHERE root_customer_id = :fl) AS ok_offboarding_due_view_works;
\echo '-- the same families as the family view reports them: the won-renewal family has two contracts, the first renewed, the second in term'
SELECT (SELECT array_agg(contract_status ORDER BY contract_status) FROM core.v_contract WHERE root_customer_id = :fw) = ARRAY['in_term','renewed'] AS ok_two_contracts_two_states;
\echo '-- an add-on with no parent counts as its own contract and is listed in v_deal_unattached; an unattached amendment too'
SELECT cust AS fx, ident AS ix FROM pg_temp.fam('FamUnattached') \gset
SELECT pg_temp.deal('X_BASE', :ix, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS x_base \gset
SELECT pg_temp.deal('X_ADDON', :ix, 'expansion', 'won', '2024-06-01', '2024-06-01', '2099-12-31') AS x_addon \gset
SELECT pg_temp.deal('X_AMEND', :ix, 'amendment', 'won', '2024-06-01', '2024-06-01', '2024-09-30') AS x_amend \gset
SELECT pg_temp.deal('X_LOSTADDON', :ix, 'expansion', 'lost', '2024-06-01', '2024-06-01', '2099-12-31') AS x_lost \gset
SELECT (SELECT is_unattached_addon AND contract_status = 'in_term' FROM core.v_contract WHERE deal_id = :x_addon) AS ok_unattached_addon_own_contract,
       (SELECT array_agg(deal_id ORDER BY deal_id) FROM core.v_deal_unattached WHERE source_identity_id = :ix) = ARRAY[:x_addon, :x_amend]::bigint[] AS ok_listed_unattached,
       (SELECT contract_status = 'in_term' FROM core.v_family_contract_status WHERE root_customer_id = :fx) AS ok_family_in_term_through_addon,
       (SELECT count(*) = 0 FROM core.v_contract WHERE deal_id = :x_lost) AS ok_lost_addon_no_contract;
\echo '-- a family with two contracts in different states: one renewal lost, one open: out_of_compliance wins over offboard_due; add a mapping gap and needs_stage_mapping wins'
SELECT cust AS ft, ident AS it FROM pg_temp.fam('FamTwo') \gset
SELECT pg_temp.deal('T_BASE1', :it, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS t_b1 \gset
SELECT pg_temp.deal('T_REN1', :it, 'renewal', 'lost', '2024-11-01', NULL, NULL, NULL, :t_b1) AS t_r1 \gset
SELECT pg_temp.deal('T_BASE2', :it, 'new', 'won', '2023-02-01', '2023-02-01', '2024-11-30') AS t_b2 \gset
SELECT pg_temp.deal('T_REN2', :it, 'renewal', 'open', '2024-10-01', NULL, NULL, NULL, :t_b2) AS t_r2 \gset
SELECT (SELECT contract_status FROM core.v_contract WHERE deal_id = :t_b1) = 'offboard_due' AS ok_first_contract_lost,
       (SELECT contract_status FROM core.v_contract WHERE deal_id = :t_b2) = 'out_of_compliance' AS ok_second_contract_open,
       (SELECT contract_status = 'out_of_compliance' AND contract_count = 2 FROM core.v_family_contract_status WHERE root_customer_id = :ft) AS ok_family_priority_out_of_compliance,
       NOT EXISTS (SELECT 1 FROM core.v_offboarding_due WHERE root_customer_id = :ft) AS ok_not_offboarding_while_one_is_open;
SELECT pg_temp.deal('T_BASE3', :it, 'new', 'won', '2023-03-01', '2023-03-01', '2024-10-31') AS t_b3 \gset
SELECT pg_temp.deal('T_REN3', :it, 'renewal', NULL, '2024-09-01', NULL, NULL, NULL, :t_b3) AS t_r3 \gset
SELECT (SELECT contract_status = 'needs_stage_mapping' FROM core.v_family_contract_status WHERE root_customer_id = :ft) AS ok_family_priority_needs_mapping;
\echo '-- a contract with no linked renewal falls back to the family latest renewal closed or created after its end; with none at all it has lapsed'
SELECT cust AS fb, ident AS ib FROM pg_temp.fam('FamFallback') \gset
SELECT pg_temp.deal('B_BASE', :ib, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS b_base \gset
SELECT pg_temp.deal('B_REN', :ib, 'renewal', 'lost', '2025-02-01', NULL, NULL) AS b_ren \gset
SELECT cust AS fz, ident AS iz FROM pg_temp.fam('FamLapsed') \gset
SELECT pg_temp.deal('Z_BASE', :iz, 'new', 'won', '2023-01-01', '2023-01-01', '2024-12-31') AS z_base \gset
SELECT (SELECT renewal_is_fallback AND renewal_deal_id = :b_ren AND contract_status = 'offboard_due' FROM core.v_contract WHERE deal_id = :b_base) AS ok_fallback_renewal,
       (SELECT contract_status = 'lapsed_no_renewal' AND renewal_deal_id IS NULL FROM core.v_contract WHERE deal_id = :z_base) AS ok_lapsed_no_renewal,
       (SELECT contract_status = 'lapsed_no_renewal' FROM core.v_family_contract_status WHERE root_customer_id = :fz) AS ok_family_lapsed;
\echo '-- the latest of several linked renewals wins; a family with no deals is no_contract; the cycle guard and the self-reference check cover parent_deal_id'
SELECT pg_temp.deal('Z_REN_OLD', :iz, 'renewal', 'lost', '2024-10-01', NULL, NULL, NULL, :z_base) AS z_old \gset
SELECT pg_temp.deal('Z_REN_NEW', :iz, 'renewal', 'open', '2024-12-01', NULL, NULL, NULL, :z_base) AS z_new \gset
SELECT (SELECT renewal_deal_id = :z_new AND contract_status = 'out_of_compliance' FROM core.v_contract WHERE deal_id = :z_base) AS ok_latest_linked_renewal_wins;
SELECT cust AS fn FROM pg_temp.fam('FamNone') \gset
SELECT (SELECT contract_status = 'no_contract' AND contract_count = 0 FROM core.v_family_contract_status WHERE root_customer_id = :fn) AS ok_no_contract;
\echo 'EXPECT 2 refusals (asserted): parent_deal_id pointing at itself (update trigger; it fires before the CHECK), and a loop through two deals (update trigger)'
SELECT pg_temp.err(format($q$UPDATE core.deal SET parent_deal_id = deal_id WHERE deal_id = %s$q$, :a_addon)) LIKE 'P0001 core.deal: parent_deal_id = % would create a loop%' AS ok_deal_self_parent_refused,
       pg_temp.err(format($q$UPDATE core.deal SET parent_deal_id = %s WHERE deal_id = %s$q$, :a_addon, :a_base)) LIKE 'P0001 core.deal: parent_deal_id = % would create a loop%' AS ok_deal_two_loop_refused;
SELECT (SELECT parent_deal_id FROM core.deal WHERE deal_id = :a_addon) AS parent_deal_id_after_refusals,
       EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = 'deal_parent_idx') AS ok_parent_indexed;
ROLLBACK;
\echo
\echo ######## item Q5
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;   -- the windows are refreshed at commit; this script reads them inside its transaction, so the refresh runs after each statement
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== Q5 EXPECT: phased cut-over. Pair tix_a (legacy) -> tix_b (successor): P1 cuts over 2026-06-01, P2 on 2026-09-01 (its row names a CHILD customer and covers the whole family), P3 has no row yet'
INSERT INTO core.source_system (code,name,domain) VALUES ('alert_b','AB','alerting'),('health_b','HB','health');
SELECT source_system_id AS alb FROM core.source_system WHERE code='alert_b' \gset
SELECT source_system_id AS hlb FROM core.source_system WHERE code='health_b' \gset
CREATE FUNCTION pg_temp.fam(p_name text, p_parent bigint DEFAULT NULL) RETURNS TABLE (cust bigint, ident bigint) LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES (p_name, p_parent) RETURNING customer_id INTO cust;
  INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES ((SELECT source_system_id FROM core.source_system WHERE code = 'tix_a'), 'ID_' || p_name, p_name) RETURNING source_identity_id INTO ident;
  INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (ident, cust, 'manual', 1, 'confirmed', 't', '2018-01-01');
  RETURN NEXT;
END $$;
SELECT cust AS p1, ident AS i1x FROM pg_temp.fam('P1') \gset
SELECT cust AS p1c, ident AS i1c FROM pg_temp.fam('P1c', :p1) \gset
SELECT cust AS p2, ident AS i2x FROM pg_temp.fam('P2') \gset
SELECT cust AS p2c, ident AS i2c FROM pg_temp.fam('P2c', :p2) \gset
SELECT cust AS p3, ident AS i3x FROM pg_temp.fam('P3') \gset
-- six tickets per identity: legacy before/mid/after (L*), successor before/mid/after (S*); the successor's mid ticket is the legacy mid ticket, migrated
CREATE FUNCTION pg_temp.tickets(p_prefix text, p_ident bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_ta smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'tix_a');
  v_tb smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'tix_b');
  v_lm bigint;
BEGIN
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (v_ta, p_prefix || '_LB', p_ident, '2026-03-01');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (v_ta, p_prefix || '_LM', p_ident, '2026-07-15') RETURNING ticket_id INTO v_lm;
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (v_ta, p_prefix || '_LA', p_ident, '2026-10-01');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (v_tb, p_prefix || '_SB', p_ident, '2026-03-15');
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id) VALUES (v_tb, p_prefix || '_SM', p_ident, '2026-07-15', v_lm);
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (v_tb, p_prefix || '_SA', p_ident, '2026-10-15');
END $$;
SELECT pg_temp.tickets('P1', :i1x) AS _ \gset
SELECT pg_temp.tickets('P1C', :i1c) AS _ \gset
SELECT pg_temp.tickets('P2', :i2x) AS _ \gset
SELECT pg_temp.tickets('P2C', :i2c) AS _ \gset
SELECT pg_temp.tickets('P3', :i3x) AS _ \gset
-- the pair tix_a -> tix_c has no cut-over rows at all: tix_c tickets are unaffected (only is_audit_mode applies)
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (:tc, 'NR_1', :i3x, '2026-03-01'), (:tc, 'NR_2', :i3x, '2026-10-01');
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, is_audit_mode) VALUES (:tc, 'NR_AUD', :i3x, '2026-10-02', true);
-- records that name no customer
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) VALUES (:ta, 'NC_LA', NULL, '2026-10-01'), (:tb, 'NC_SA', NULL, '2026-10-15');
\echo '-- before any cut-over row: only the audit-mode ticket is excluded; everything else counts, including the successor records (case 1: nothing changes)'
SELECT count(*) = 29 AS ok_before_all_but_audit_count, count(*) FILTER (WHERE source_key = 'NR_AUD') = 0 AS ok_audit_excluded FROM core.v_ticket_effective;
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', :p1, '2026-06-01', 't'), (:ta, :tb, 'ticket', :p2c, '2026-09-01', 't');
\echo '-- P1 and its child (cut over 06-01): legacy before, successor mid and after count; P2 and its child (09-01): legacy before and mid, successor after; P3 (no row): only legacy'
CREATE FUNCTION pg_temp.eff(p_ident bigint) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT COALESCE(string_agg(source_key, ',' ORDER BY source_key COLLATE "C"), '') FROM core.v_ticket_effective WHERE source_identity_id = p_ident
$$;
SELECT pg_temp.eff(:i1x) = 'P1_LB,P1_SA,P1_SM' AS ok_p1,
       pg_temp.eff(:i1c) = 'P1C_LB,P1C_SA,P1C_SM' AS ok_p1_child_follows_family,
       pg_temp.eff(:i2x) = 'P2_LB,P2_LM,P2_SA' AS ok_p2_parent_follows_row_on_child,
       pg_temp.eff(:i2c) = 'P2C_LB,P2C_LM,P2C_SA' AS ok_p2_child_follows_own_row,
       pg_temp.eff(:i3x) = 'NR_1,NR_2,P3_LA,P3_LB,P3_LM' AS ok_p3_not_cut_over_legacy_only;
\echo '-- the migrated mid ticket is counted once: its successor for P1 (legacy is after cut-over), its legacy for P2 (successor is a shadow)'
SELECT (SELECT array_agg(source_key) FROM core.v_ticket_effective WHERE source_key IN ('P1_LM','P1_SM')) = ARRAY['P1_SM'] AS ok_p1_mid_counted_once_as_successor,
       (SELECT array_agg(source_key) FROM core.v_ticket_effective WHERE source_key IN ('P2_LM','P2_SM')) = ARRAY['P2_LM'] AS ok_p2_mid_counted_once_as_legacy,
       (SELECT effective_opened_at = opened_at FROM core.v_ticket_effective WHERE source_key = 'P1_SM') AS ok_chain_start_kept;
\echo '-- records with no customer: no row for everyone, so case 2: the legacy one counts, the successor one is a shadow'
SELECT (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'NC_LA') = 1 AS ok_nc_legacy_counts,
       (SELECT count(*) FROM core.v_ticket_effective WHERE source_key = 'NC_SA') = 0 AS ok_nc_successor_shadow;
\echo '-- legacy records after cut-over are listed, not counted; the shadows are listed as audit mode'
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_after_cutover_record WHERE entity = 'ticket') = 'P1C_LA,P1C_LM,P1_LA,P1_LM,P2C_LA,P2_LA' AS ok_after_cutover_listed;
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_ticket_audit_mode) =
       'NC_SA,NR_AUD,P1C_SB,P1_SB,P2C_SB,P2C_SM,P2_SB,P2_SM,P3_SA,P3_SB,P3_SM' AS ok_shadows_listed;
\echo '-- add a row for everyone (05-01): P3 and the no-customer records follow it; P1 and P2 keep their own rows, which win over the row for everyone'
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:ta, :tb, 'ticket', NULL, '2026-05-01', 't');
SELECT pg_temp.eff(:i3x) = 'NR_1,NR_2,P3_LB,P3_SA,P3_SM' AS ok_p3_follows_everyone_row,
       pg_temp.eff(:i1x) = 'P1_LB,P1_SA,P1_SM' AS ok_p1_keeps_own_row,
       pg_temp.eff(:i2x) = 'P2_LB,P2_LM,P2_SA' AS ok_p2_keeps_own_row,
       (SELECT count(*) = 0 FROM core.v_ticket_effective WHERE source_key = 'NC_LA') AS ok_nc_legacy_after_everyone_row,
       (SELECT count(*) = 1 FROM core.v_ticket_effective WHERE source_key = 'NC_SA') AS ok_nc_successor_counts_now;
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_after_cutover_record WHERE entity = 'ticket' AND source_key LIKE 'P3%' OR source_key = 'NC_LA') = 'NC_LA,P3_LA,P3_LM' AS ok_after_cutover_for_p3_and_nc;
\echo '-- the pair with no rows (tix_c) never changed: NR_1, NR_2 count throughout and only NR_AUD is out'
SELECT (SELECT count(*) FROM core.v_ticket_effective WHERE source_key IN ('NR_1','NR_2')) = 2 AS ok_unchanged_pair_counts,
       (SELECT count(*) FROM core.v_after_cutover_record WHERE source_key LIKE 'NR%') = 0 AS ok_unchanged_pair_not_listed;
\echo '-- alerts: pair alert_a -> alert_b, row for P1 only (06-01); P3 has no row; a system with no row is untouched'
CREATE FUNCTION pg_temp.alerts(p_prefix text, p_ident bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_a smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'alert_a');
  v_b smallint := (SELECT source_system_id FROM core.source_system WHERE code = 'alert_b');
BEGIN
  INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id) VALUES
    ('2026-03-01', v_a, p_prefix || '_LB', p_ident), ('2026-10-01', v_a, p_prefix || '_LA', p_ident),
    ('2026-03-15', v_b, p_prefix || '_SB', p_ident), ('2026-10-15', v_b, p_prefix || '_SA', p_ident);
END $$;
-- the alerts' identities live on the alert system
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:al, 'ID_A1', 'A1') RETURNING source_identity_id AS ia1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name) VALUES (:al, 'ID_A3', 'A3') RETURNING source_identity_id AS ia3 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES
  (:ia1, :p1, 'manual', 1, 'confirmed', 't', '2018-01-01'), (:ia3, :p3, 'manual', 1, 'confirmed', 't', '2018-01-01');
SELECT pg_temp.alerts('A1', :ia1) AS _ \gset
SELECT pg_temp.alerts('A3', :ia3) AS _ \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:al, :alb, 'alert', :p1, '2026-06-01', 't');
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_alert_effective WHERE source_identity_id = :ia1 AND received_at >= '2026-01-01') = 'A1_LB,A1_SA' AS ok_alert_p1,
       (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_alert_effective WHERE source_identity_id = :ia3 AND received_at >= '2026-01-01') = 'A3_LA,A3_LB' AS ok_alert_p3_not_cut_over,
       (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_after_cutover_record WHERE entity = 'alert') = 'A1_LA' AS ok_alert_after_cutover_listed;
\echo '-- health findings: one pair with a row for everyone (06-01): legacy after and successor before are out'
INSERT INTO core.health_finding (source_system_id, source_key, source_identity_id, finding_type, detected_at) VALUES
  (:hl, 'H_LB', :i3x, 't', '2026-03-01'), (:hl, 'H_LA', :i3x, 't', '2026-10-01'), (:hlb, 'H_SB', :i3x, 't', '2026-03-15'), (:hlb, 'H_SA', :i3x, 't', '2026-10-15');
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:hl, :hlb, 'health_finding', NULL, '2026-06-01', 't');
SELECT (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_health_finding_effective WHERE source_key LIKE 'H\_%') = 'H_LB,H_SA' AS ok_health_effective,
       (SELECT string_agg(source_key, ',' ORDER BY source_key COLLATE "C") FROM core.v_after_cutover_record WHERE entity = 'health_finding') = 'H_LA' AS ok_health_after_cutover_listed;
\echo '-- rows and constraints: one row per pair, entity and customer (also for everyone); a system cannot cut over to itself; entity is restricted'
SELECT count(*) = 5 AS ok_five_rows_in_audit FROM core.audit_log WHERE table_name = 'core.source_cutover' AND action = 'INSERT';
\echo 'EXPECT 3 refusals (asserted): duplicate row for everyone, same system on both sides, unknown entity'
SELECT pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (%s, %s, 'ticket', NULL, '2026-06-02', 't')$q$, :ta, :tb)) LIKE '23505 %source_cutover_legacy_source_system_id_successor_source_sys_key%' AS ok_duplicate_everyone_refused,
       pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, cutover_at, decided_by) VALUES (%s, %s, 'ticket', '2026-06-02', 't')$q$, :ta, :ta)) LIKE '23514 %source_cutover_check%' AS ok_same_system_refused,
       pg_temp.err(format($q$INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, cutover_at, decided_by) VALUES (%s, %s, 'deal', '2026-06-02', 't')$q$, :ta, :tc)) LIKE '23514 %source_cutover_entity_check%' AS ok_unknown_entity_refused;
\echo '-- a customer change is picked up at once: moving P3 under P1 (a cut-over family) makes its tickets follow the P1 row'
UPDATE core.customer SET source_parent_customer_id = :p1 WHERE customer_id = :p3;
SELECT pg_temp.eff(:i3x) = 'NR_1,NR_2,P3_LB,P3_SA,P3_SM' AS ok_p3_now_in_p1_family_same_dates_as_before;
\echo '-- the window view: one small row per system and identity covered by a customer row, plus the default row (identity NULL)'
SELECT count(*) FILTER (WHERE source_identity_id IS NULL) >= 1 AS ok_has_default_rows, count(*) < 40 AS ok_small FROM core.v_cutover_window;
ROLLBACK;
\echo
\echo ######## item Q5q
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== Q5q EXPECT: a change to core.source_cutover queues a summary rebuild from the earliest affected day'
INSERT INTO core.source_system (code,name,domain) VALUES ('alert_b','AB','alerting');
SELECT source_system_id AS alb FROM core.source_system WHERE code='alert_b' \gset
INSERT INTO summary.day_state (summary_table, day, status) VALUES ('ticket_daily', '2026-01-05', 'complete'), ('ticket_daily', '2026-01-06', 'complete');
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by) VALUES (:ta, :tb, 'ticket', NULL, '2026-06-01', 't') RETURNING source_cutover_id AS cid \gset
-- round 6: a row for everyone queues ticket_all_day from the first completed day, whatever its own date (the scope's cases: round6_queue.sql)
SELECT (SELECT count(*) = 1 AND min(from_day) = DATE '2026-01-05' FROM summary.rebuild_queue WHERE scope = 'ticket_all_day') AS ok_insert_queued_from_first_built_day;
\echo 'moving the date, in the same transaction, is covered by the row already queued from the first built day (one row per transaction and scope)'
UPDATE core.source_cutover SET cutover_at = '2026-05-01' WHERE source_cutover_id = :cid;
SELECT (SELECT count(*) = 1 FROM summary.rebuild_queue WHERE scope = 'ticket_all_day') AS ok_date_move_covered_by_the_first_row;
UPDATE core.source_cutover SET cutover_at = '2026-07-01' WHERE source_cutover_id = :cid;
SELECT (SELECT count(*) = 1 FROM summary.rebuild_queue WHERE scope = 'ticket_all_day') AS ok_later_not_queued_again;
UPDATE core.source_cutover SET note = 'only a note' WHERE source_cutover_id = :cid;
SELECT (SELECT count(*) = 1 FROM summary.rebuild_queue WHERE scope = 'ticket_all_day') AS ok_note_change_queues_nothing;
\echo 'removing the row can change records back to the start of history: from the first built summary day'
DELETE FROM core.source_cutover WHERE source_cutover_id = :cid;
SELECT (SELECT count(*) = 1 AND min(from_day) = DATE '2026-01-05' FROM summary.rebuild_queue WHERE scope = 'ticket_all_day') AS ok_delete_queued_from_first_built_day;
\echo 'alerts and measures have their own scopes; health findings have no rollup, so nothing is queued'
INSERT INTO summary.day_state (summary_table, day, status) VALUES ('alert_daily', '2026-01-05', 'complete');
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, cutover_at, decided_by) VALUES (:al, :alb, 'alert', '2026-06-01', 't'), (:hl, :tc, 'health_finding', '2026-06-01', 't'), (:ta, :tb, 'measure', '2026-06-01', 't');
SELECT (SELECT count(*) = 1 FROM summary.rebuild_queue WHERE scope = 'alert_all_day') AS ok_alert_scope,
       (SELECT count(*) = 1 FROM summary.rebuild_queue WHERE scope = 'all_sold' AND reason LIKE 'source cut-over%(measure)') AS ok_measure_scope,
       (SELECT count(*) = 0 FROM summary.rebuild_queue WHERE reason LIKE '%health_finding%') AS ok_health_nothing;
\echo 'changing the customer or the pair of a row is treated as a wider change, from the first built summary day'
INSERT INTO core.customer (display_name) VALUES ('Z') RETURNING customer_id AS cz \gset
UPDATE core.source_cutover SET customer_id = :cz WHERE entity = 'alert';
SELECT (SELECT count(*) = 1 AND min(from_day) = DATE '2026-01-05' FROM summary.rebuild_queue WHERE scope = 'alert_all_day') AS ok_repoint_queued;   -- covered by this transaction's row; the separate-transaction case is in round6_queue.sql
ROLLBACK;
\echo
\echo ######## item X1
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== X1 EXPECT: a proposed link may be re-dated, and re-dated in the very update that confirms it; a confirmed link is frozen; an ended link is frozen; delete is refused'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, 'ID_X1') RETURNING source_identity_id AS ix \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, valid_from) VALUES (:ix, :c1, 'name_suggested', 0.8, 'proposed', '2026-03-01') RETURNING identity_link_id AS lx \gset
UPDATE core.identity_link SET valid_from = '2026-02-01' WHERE identity_link_id = :lx;
SELECT valid_from = '2026-02-01 00:00+00' AS ok_proposal_redated FROM core.identity_link WHERE identity_link_id = :lx;
UPDATE core.identity_link SET valid_from = '2026-01-15', link_status = 'confirmed', decided_by = 's', decided_at = now() WHERE identity_link_id = :lx;
SELECT valid_from = '2026-01-15 00:00+00' AND link_status = 'confirmed' AS ok_redated_while_confirming FROM core.identity_link WHERE identity_link_id = :lx;
\echo 'EXPECT 3 refusals (asserted): confirmed link re-dated, ended link re-dated, delete'
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from = '2026-01-01' WHERE identity_link_id = %s$q$, :lx)) LIKE 'P0001 a link''s start moves only while it is a proposal%' AS ok_confirmed_redate_refused;
UPDATE core.identity_link SET valid_to = '2026-06-01' WHERE identity_link_id = :lx;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from = '2026-01-01' WHERE identity_link_id = %s$q$, :lx)) LIKE 'P0001 a link''s start moves only while it is a proposal%' AS ok_ended_redate_refused,
       pg_temp.err(format($q$DELETE FROM core.identity_link WHERE identity_link_id = %s$q$, :lx)) LIKE 'P0001 a link is never deleted%' AS ok_delete_refused;
SELECT valid_from, valid_to FROM core.identity_link WHERE identity_link_id = :lx;
\echo 'EXPECT a rejected proposal can no longer be re-dated (asserted) but a proposal that is rejected in the same update as a new date is fine'
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, valid_from) VALUES (:ix, :c1, 'name_suggested', 0.5, 'proposed', '2030-01-01') RETURNING identity_link_id AS ly \gset
UPDATE core.identity_link SET valid_from = '2030-02-01', link_status = 'rejected', decided_by = 's' WHERE identity_link_id = :ly;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from = '2030-03-01' WHERE identity_link_id = %s$q$, :ly)) LIKE 'P0001 a link''s start moves only while it is a proposal%' AS ok_rejected_redate_refused;
SELECT valid_from = '2030-02-01 00:00+00' AS ok_rejected_frozen FROM core.identity_link WHERE identity_link_id = :ly;
\echo 'EXPECT the no-overlap rule still holds when a proposal is re-dated into a confirmed period (refused, asserted, when it is confirmed over the other)'
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, valid_from) VALUES (:ix, :c1, 'name_suggested', 0.5, 'proposed', '2040-01-01') RETURNING identity_link_id AS lz \gset
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from = '2026-03-01', link_status = 'confirmed', decided_by = 's' WHERE identity_link_id = %s$q$, :lz)) LIKE '23P01 %identity_link_source_identity_id_tstzrange_excl%' AS ok_overlap_refused;
SELECT link_status AS link_status_after_refusal FROM core.identity_link WHERE identity_link_id = :lz;
ROLLBACK;
\echo
\echo ######## item X2
\set ON_ERROR_ROLLBACK on
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES
 ('salesforce','SF','crm'),('tix_a','A','ticketing'),('tix_b','B','ticketing'),('tix_c','C','ticketing'),('alert_a','AA','alerting'),('health','H','health');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
SELECT source_system_id AS ta FROM core.source_system WHERE code='tix_a' \gset
SELECT source_system_id AS tb FROM core.source_system WHERE code='tix_b' \gset
SELECT source_system_id AS tc FROM core.source_system WHERE code='tix_c' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code='alert_a' \gset
SELECT source_system_id AS hl FROM core.source_system WHERE code='health' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,c,c FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
SELECT offering_id AS ob FROM core.offering WHERE code='offB' \gset
SELECT offering_id AS oc FROM core.offering WHERE code='offC' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE_X',true),(:sf,'BUNDLE_Y',true),(:sf,'SKU_A',false),(:sf,'SKU_B',false),(:sf,'SKU_C',false);
SELECT sku_id AS bx FROM core.sku WHERE sku_code='BUNDLE_X' \gset
SELECT sku_id AS by FROM core.sku WHERE sku_code='BUNDLE_Y' \gset
SELECT sku_id AS sa FROM core.sku WHERE sku_code='SKU_A' \gset
SELECT sku_id AS sb FROM core.sku WHERE sku_code='SKU_B' \gset
SELECT sku_id AS sc FROM core.sku WHERE sku_code='SKU_C' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES
 (:bx,:oa,'inherit','t'),(:bx,:ob,'inherit','t'),(:bx,:oc,'inherit','t'),(:by,:oa,'inherit','t'),(:by,:ob,'inherit','t'),
 (:sa,:oa,'inherit','t'),(:sb,:ob,'inherit','t'),(:sc,:oc,'inherit','t');
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
 VALUES (:i1,:c1,'manual',1,'confirmed','t','2020-01-01');
\echo '== X2 EXPECT: v_alert_effective.effective_ticket_id is the live head of the linked ticket chain, so an alert on a legacy ticket follows it to its successor'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, 'ID_X2') RETURNING source_identity_id AS ix \gset
CREATE FUNCTION pg_temp.tk(p_key text, p_sys int, p_ident bigint, p_from bigint DEFAULT NULL, p_deleted boolean DEFAULT false, p_audit boolean DEFAULT false) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v_id bigint;
BEGIN
  INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id, source_deleted_at, is_audit_mode)
  VALUES (p_sys, p_key, p_ident, '2026-03-01', p_from, CASE WHEN p_deleted THEN now() END, p_audit) RETURNING ticket_id INTO v_id;
  RETURN v_id;
END $$;
-- chain 1: legacy L1 -> successor S1 (both live)
SELECT pg_temp.tk('L1', :ta, :ix) AS l1 \gset
SELECT pg_temp.tk('S1', :tb, :ix, :l1) AS s1 \gset
-- chain 2: legacy L2 -> successor S2 deleted in the source
SELECT pg_temp.tk('L2', :ta, :ix) AS l2 \gset
SELECT pg_temp.tk('S2', :tb, :ix, :l2, true) AS s2 \gset
-- chain 3: legacy L3 -> successor S3 in audit mode -> a third hop T3 live
SELECT pg_temp.tk('L3', :ta, :ix) AS l3 \gset
SELECT pg_temp.tk('S3', :tb, :ix, :l3, false, true) AS s3 \gset
SELECT pg_temp.tk('T3', :tc, :ix, :s3) AS t3 \gset
-- chain 4: everything deleted
SELECT pg_temp.tk('L4', :ta, :ix, NULL, true) AS l4 \gset
-- chain 5: one ticket
SELECT pg_temp.tk('L5', :ta, :ix) AS l5 \gset
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id, disposition, disposition_at, ticket_id) VALUES
  ('2026-04-01', :al, 'AL1', :ix, 'handed_to_person', now(), :l1),
  ('2026-04-01', :al, 'AL1b', :ix, 'handed_to_person', now(), :s1),
  ('2026-04-01', :al, 'AL2', :ix, 'handed_to_person', now(), :l2),
  ('2026-04-01', :al, 'AL3', :ix, 'handed_to_person', now(), :l3),
  ('2026-04-01', :al, 'AL4', :ix, 'handed_to_person', now(), :l4),
  ('2026-04-01', :al, 'AL5', :ix, 'handed_to_person', now(), :l5);
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id) VALUES ('2026-04-01', :al, 'AL_NOTICKET', :ix);
CREATE FUNCTION pg_temp.eff(p_key text) RETURNS bigint LANGUAGE sql STABLE AS $$
  SELECT effective_ticket_id FROM core.v_alert_effective WHERE source_key = p_key AND received_at >= '2026-01-01'
$$;
SELECT pg_temp.eff('AL1') = :s1 AS ok_legacy_follows_successor,
       pg_temp.eff('AL1b') = :s1 AS ok_successor_itself,
       pg_temp.eff('AL2') = :l2 AS ok_deleted_successor_falls_back_to_legacy,
       pg_temp.eff('AL3') = :t3 AS ok_through_audit_mode_hop_to_third_hop,
       pg_temp.eff('AL4') IS NULL AS ok_no_live_member_null,
       pg_temp.eff('AL5') = :l5 AS ok_single_ticket_itself,
       pg_temp.eff('AL_NOTICKET') IS NULL AS ok_no_ticket_null;
\echo 'EXPECT the view returns every alert once and the alert columns are unchanged'
SELECT count(*) = 7 AS ok_seven_alerts FROM core.v_alert_effective WHERE source_identity_id = :ix AND received_at >= '2026-01-01';
ROLLBACK;
\echo END_OF_SCRIPT
