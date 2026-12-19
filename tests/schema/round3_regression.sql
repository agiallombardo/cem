-- needs: example-seeds
-- Round 3 regression: run against a fresh database loaded with the current schema, session in UTC.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round3_regression.sql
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
\echo ######## item C1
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
\echo '== C1 EXPECT: deleted middle hop -> only C1 counts; audit-mode middle hop -> only C2 counts; 3-hop chain keeps earliest open time'
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, source_identity_id) VALUES (:ta,'A1','in_progress','2026-01-05',:i1) RETURNING ticket_id AS a1 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id, source_identity_id) VALUES (:tb,'B1','in_progress','2026-03-01',:a1,:i1) RETURNING ticket_id AS b1 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id, source_identity_id, time_worked_seconds) VALUES (:tc,'C1','in_progress','2026-06-01',:b1,:i1,10) RETURNING ticket_id AS c1t \gset
UPDATE core.ticket SET source_deleted_at = '2026-07-01' WHERE ticket_id = :b1;
SELECT array_agg(source_key ORDER BY source_key) = ARRAY['C1'] AS ok_deleted_middle, min(effective_opened_at) = '2026-01-05 00:00+00' AS ok_first_open FROM core.v_ticket_effective WHERE ticket_id IN (:a1,:b1,:c1t);
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:ta,'A2','in_progress','2026-01-05') RETURNING ticket_id AS a2 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id, is_audit_mode) VALUES (:tb,'B2','in_progress','2026-03-01',:a2,true) RETURNING ticket_id AS b2 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tc,'C2','in_progress','2026-06-01',:b2) RETURNING ticket_id AS c2 \gset
SELECT array_agg(source_key ORDER BY source_key) = ARRAY['C2'] AS ok_audit_middle FROM core.v_ticket_effective WHERE ticket_id IN (:a2,:b2,:c2);
ROLLBACK;
\echo
\echo ######## item C2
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
\echo '== C2 EXPECT: open-ended line => last_end_date infinity and in_term (Evergreen, AllEvergreen)'
INSERT INTO core.customer (display_name) VALUES ('Evergreen') RETURNING customer_id AS f1 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_F1') RETURNING source_identity_id AS if1 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:if1,:f1,'manual',1,'confirmed','t','2020-01-01');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F1_NEW',:if1,'new','won','2024-01-01') RETURNING deal_id AS d1 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:d1,:sf,'F1L1',:sa,100,'2024-01-01',NULL),(:d1,:sf,'F1L2',:sb,5,'2024-01-01','2025-01-01');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F1_REN',:if1,'renewal','lost','2025-01-01');
SELECT last_end_date = 'infinity' AS ok_infinity, contract_status = 'in_term' AS ok_in_term FROM core.v_family_contract_status WHERE root_customer_id = :f1;
ROLLBACK;
\echo
\echo ######## item C3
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
\echo '== C3 EXPECT: two bundles on one offering: sum 200 counted, reason several_bundles_cover_offering; fixed override 120 clears review and is counted'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_NEST') RETURNING source_identity_id AS ix \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_NEST',:ix,'won','2026-01-01') RETURNING deal_id AS dn \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dn,:sf,'N1',:bx,100,'2026-01-01','2026-12-31'),(:dn,:sf,'N2',:by,100,'2026-01-01','2026-12-31');
SELECT count(*) = 1 AS ok_reason, max(counted_quantity) = 200 AS ok_sum FROM core.v_deal_review WHERE deal_id=:dn AND offering_id=:oa AND reason='several_bundles_cover_offering';
\echo 'fixed requires fixed_quantity (EXPECT 2 refusals, asserted: fixed without number; number without fixed)'
SELECT pg_temp.err(format($q$INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (%s,%s,'fixed','s')$q$, :dn, :oa)) LIKE '23514 %deal_offering_override_check%' AS ok_fixed_needs_number,
       pg_temp.err(format($q$INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by,fixed_quantity) VALUES (%s,%s,'sum','s',5)$q$, :dn, :oa)) LIKE '23514 %deal_offering_override_check%' AS ok_number_needs_fixed;
INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by,fixed_quantity) VALUES (:dn,:oa,'fixed','s',120);
SELECT (SELECT count(*) FROM core.v_deal_review WHERE deal_id=:dn AND offering_id=:oa) = 0 AS ok_cleared,
       (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-06-01') WHERE source_identity_id=:ix AND offering_id=:oa) = 120 AS ok_fixed_counted;
ROLLBACK;
\echo
\echo ######## item C4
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
\echo '== C4 EXPECT: every listed change queues a row (12 checks, all true)'
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'DQ',:i1,'won','2025-01-01') RETURNING deal_id AS dq \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dq,:sf,'LQ',:sa,100,'2025-01-01','2026-12-31') RETURNING sold_line_id AS lq \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, source_identity_id) VALUES (:ta,'TQ','new','2026-02-01',:i1) RETURNING ticket_id AS tq \gset
INSERT INTO core.measure_definition (code,name,measure_kind,source_system_id,unit_code,is_overage_basis) VALUES ('ep','ep','quantity',:hl,'endpoint',true);
INSERT INTO core.customer (display_name) VALUES ('Other') RETURNING customer_id AS c2 \gset
-- queue rows are deduped per transaction, so each step clears the queue first
DELETE FROM summary.rebuild_queue; UPDATE core.sold_line SET quantity = 50 WHERE sold_line_id=:lq;
SELECT count(*) FILTER (WHERE scope='identity' AND source_identity_id=:i1) = 1 AS ok_sold_line_update FROM summary.rebuild_queue;
DELETE FROM summary.rebuild_queue; INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dq,:sf,'LQ2',:sb,10,'2025-01-01','2026-12-31');
SELECT count(*) = 1 AS ok_sold_line_insert FROM summary.rebuild_queue WHERE scope='identity';
DELETE FROM summary.rebuild_queue; DELETE FROM core.sold_line WHERE source_key='LQ2';
SELECT count(*) = 1 AS ok_sold_line_delete FROM summary.rebuild_queue WHERE scope='identity';
DELETE FROM summary.rebuild_queue; UPDATE core.deal SET norm_stage='lost' WHERE deal_id=:dq;
SELECT count(*) = 1 AS ok_deal_stage FROM summary.rebuild_queue WHERE scope='identity';
DELETE FROM summary.rebuild_queue; UPDATE core.sku SET is_ignored=true WHERE sku_id=:sc;
SELECT count(*) = 1 AS ok_sku FROM summary.rebuild_queue WHERE scope='all_sold';
DELETE FROM summary.rebuild_queue; UPDATE core.unit_conversion SET factor=2 WHERE from_unit_code='server';
SELECT count(*) = 1 AS ok_unit_conversion FROM summary.rebuild_queue WHERE scope='all_sold';
DELETE FROM summary.rebuild_queue; UPDATE core.measure_definition SET valid_from='2026-06-01' WHERE code='ep';
SELECT count(*) = 1 AS ok_measure_definition FROM summary.rebuild_queue WHERE scope='all_sold';
DELETE FROM summary.rebuild_queue; UPDATE core.ticket SET norm_status='closed' WHERE ticket_id=:tq;
-- P3 (b0003): a status-only change of a ticket with no resolved or closed time queues from the day it was opened
SELECT count(*) = 1 AS ok_ticket_status, min(from_day) = '2026-02-01'::date AS ok_from_day FROM summary.rebuild_queue WHERE scope='ticket_day';
DELETE FROM summary.rebuild_queue; UPDATE core.ticket SET source_deleted_at=now() WHERE ticket_id=:tq;
SELECT count(*) = 1 AS ok_ticket_deleted FROM summary.rebuild_queue WHERE scope='ticket_day';
DELETE FROM summary.rebuild_queue; UPDATE core.ticket SET source_identity_id=NULL WHERE ticket_id=:tq;
SELECT count(*) = 1 AS ok_ticket_identity FROM summary.rebuild_queue WHERE scope='ticket_day';
DELETE FROM summary.rebuild_queue; UPDATE core.customer SET lifecycle_status='active' WHERE customer_id=:c2;
SELECT count(*) = 0 AS ok_unrelated_update_silent FROM summary.rebuild_queue;
DELETE FROM summary.rebuild_queue; SELECT core.merge_customer(:c2, :c1, 'steward') \gset
SELECT count(*) FILTER (WHERE scope='customer' AND customer_id=:c1) = 1 AS ok_merge_queues_survivor FROM summary.rebuild_queue;
ROLLBACK;
\echo
\echo ######## item C5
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
\echo '== C5 EXPECT: line with no start and no close date still counts (100 offA) and is listed with reason no_start_date'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_NODATE') RETURNING source_identity_id AS ix \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_ND',:ix,'won',NULL) RETURNING deal_id AS dn \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity) VALUES (:dn,:sf,'ND1',:sa,100);
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of(core.utc_today()) WHERE source_identity_id=:ix AND offering_id=:oa) = 100 AS ok_counted,
       (SELECT count(*) FROM core.v_deal_review WHERE deal_id=:dn AND reason='no_start_date') = 1 AS ok_reason;
ROLLBACK;
\echo
\echo ######## item I1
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
\echo '== I1 EXPECT: unmapped bundle 100 + unmapped plain 50 = 150 on the NULL offering'
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'UNMAPPED_BUNDLE',true),(:sf,'UNMAPPED_PLAIN',false);
SELECT sku_id AS ub FROM core.sku WHERE sku_code='UNMAPPED_BUNDLE' \gset
SELECT sku_id AS up FROM core.sku WHERE sku_code='UNMAPPED_PLAIN' \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_UNM') RETURNING source_identity_id AS ix \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_UNM',:ix,'won','2026-01-01') RETURNING deal_id AS dn \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dn,:sf,'U1',:ub,100,'2026-01-01','2026-12-31'),(:dn,:sf,'U2',:up,50,'2026-01-01','2026-12-31');
SELECT sold_quantity = 150 AS ok_unmapped_150 FROM core.sold_quantity_as_of('2026-06-01') WHERE source_identity_id=:ix AND offering_id IS NULL;
ROLLBACK;
\echo
\echo ######## item I2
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
-- the unit items below are about the endpoint units of the example seed pack: the offerings say so (the default unit is 'each')
INSERT INTO core.offering (product_family_id,code,name,default_unit_code) SELECT product_family_id,c,c,'endpoint' FROM core.product_family, unnest(ARRAY['offA','offB','offC']) c;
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
\echo '== I2 EXPECT: workstation bundle 100 + endpoint plain 100 convert and are not double counted per unit group (one unit, no unit_disagreement); an unconvertible unit (each vs endpoint) stays separate and is flagged unit_disagreement'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_U1'),(:sf,'ID_U2');
SELECT source_identity_id AS u1 FROM core.source_identity WHERE source_key='ID_U1' \gset
SELECT source_identity_id AS u2 FROM core.source_identity WHERE source_key='ID_U2' \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'DU1',:u1,'won','2026-01-01'),(:sf,'DU2',:u2,'won','2026-01-01');
SELECT deal_id AS du1 FROM core.deal WHERE source_key='DU1' \gset
SELECT deal_id AS du2 FROM core.deal WHERE source_key='DU2' \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, unit_code, start_date, end_date) VALUES
 (:du1,:sf,'X1',:sa,100,'workstation','2026-01-01','2026-12-31'),(:du1,:sf,'X2',:sa,100,NULL,'2026-01-01','2026-12-31'),
 (:du2,:sf,'Y1',:sa,100,'each','2026-01-01','2026-12-31'),(:du2,:sf,'Y2',:sa,100,NULL,'2026-01-01','2026-12-31');
SELECT count(*) = 1 AS ok_one_unit_group, max(unit_code) = 'endpoint' AS ok_endpoint FROM core.v_deal_offering WHERE deal_id=:du1 AND offering_id=:oa;
SELECT count(*) = 2 AS ok_two_unit_rows, bool_and(review_unit_disagreement) AS ok_flagged FROM core.v_deal_offering WHERE deal_id=:du2 AND offering_id=:oa;
SELECT count(*) = 2 AS ok_reason_rows FROM core.v_deal_review WHERE deal_id=:du2 AND reason='unit_disagreement';
ROLLBACK;
\echo
\echo ######## item I3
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
\echo '== I3 EXPECT: bundle 100 all year vs offering lines 40 H1 + 60 H2: flagged bundle_and_lines_differ'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_RAMP') RETURNING source_identity_id AS ir \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_RAMP',:ir,'won','2026-01-01') RETURNING deal_id AS dr \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES
 (:dr,:sf,'R1',:by,100,'2026-01-01','2026-12-31'),(:dr,:sf,'R2',:sa,40,'2026-01-01','2026-06-30'),(:dr,:sf,'R3',:sa,60,'2026-07-01','2026-12-31'),
 (:dr,:sf,'R4',:sb,40,'2026-01-01','2026-06-30'),(:dr,:sf,'R5',:sb,60,'2026-07-01','2026-12-31');
SELECT count(*) = 2 AS ok_two_offerings_flagged FROM core.v_deal_review WHERE deal_id=:dr AND reason='bundle_and_lines_differ';
ROLLBACK;
\echo
\echo ######## item I4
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
\echo '== I4 EXPECT: OLD1->OLD2->SKU_A maps offA (10); RETIRED (mapping ended 2025) falls to SKU_B offB (20); unmapped list shows a SKU sold today whose mapping lapsed'
INSERT INTO core.sku (source_system_id, sku_code, replaced_by_sku_id) VALUES (:sf,'OLD2',:sa) RETURNING sku_id AS o2 \gset
INSERT INTO core.sku (source_system_id, sku_code, replaced_by_sku_id) VALUES (:sf,'OLD1',:o2) RETURNING sku_id AS o1 \gset
INSERT INTO core.sku (source_system_id, sku_code, replaced_by_sku_id) VALUES (:sf,'RETIRED',:sb) RETURNING sku_id AS rt \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by, valid_from, valid_to) VALUES (:rt,:ob,'inherit','t','2018-01-01','2025-01-01');
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_SKU') RETURNING source_identity_id AS ix \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_SKU',:ix,'won','2026-01-01') RETURNING deal_id AS dx \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dx,:sf,'L1',:o1,10,'2026-01-01','2026-12-31'),(:dx,:sf,'L2',:rt,20,'2026-01-01','2026-12-31');
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-06-01') WHERE source_identity_id=:ix AND offering_id=:oa)=10 AS ok_two_hops,
       (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-06-01') WHERE source_identity_id=:ix AND offering_id=:ob)=20 AS ok_date_aware;
INSERT INTO core.sku (source_system_id, sku_code) VALUES (:sf,'LAPSED') RETURNING sku_id AS lp \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by, valid_from, valid_to) VALUES (:lp,:oa,'inherit','t','2018-01-01','2020-01-01');
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dx,:sf,'L3',:lp,5,'2026-01-01',NULL);
SELECT array_agg(sku_code ORDER BY sku_code) = ARRAY['LAPSED'] AS ok_unmapped_list FROM core.v_unmapped_sku;
ROLLBACK;
\echo
\echo ######## item I5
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
\echo '== I5 EXPECT: ignored fee line ending 2030 does not extend the term: last_end_date 2025-12-31, offboard_due'
INSERT INTO core.sku (source_system_id, sku_code, is_ignored) VALUES (:sf,'SETUP_FEE',true) RETURNING sku_id AS fee \gset
INSERT INTO core.customer (display_name) VALUES ('FeeLine') RETURNING customer_id AS f3 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_F3') RETURNING source_identity_id AS if3 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:if3,:f3,'manual',1,'confirmed','t','2020-01-01');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F3_NEW',:if3,'new','won','2024-01-01') RETURNING deal_id AS d3 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:d3,:sf,'F3L1',:sa,100,'2024-01-01','2025-12-31'),(:d3,:sf,'F3L2',:fee,1,'2024-01-01','2030-12-31');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F3_REN',:if3,'renewal','lost','2025-12-01');
SELECT last_end_date = '2025-12-31' AS ok_term, contract_status = 'offboard_due' AS ok_status FROM core.v_family_contract_status WHERE root_customer_id=:f3;
ROLLBACK;
\echo
\echo ######## item I6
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
\echo '== I6 EXPECT: stale open 2019 renewal ignored, latest lost wins -> offboard_due; latest unknown stage -> needs_stage_mapping'
INSERT INTO core.customer (display_name) VALUES ('StaleOpen') RETURNING customer_id AS f4 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_F4') RETURNING source_identity_id AS if4 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:if4,:f4,'manual',1,'confirmed','t','2018-01-01');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F4_NEW',:if4,'new','won','2024-01-01') RETURNING deal_id AS d4 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:d4,:sf,'F4L1',:sa,100,'2024-01-01','2025-12-31');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F4_REN_2019',:if4,'renewal','open','2019-06-01'),(:sf,'F4_REN',:if4,'renewal','lost','2025-12-01');
INSERT INTO core.customer (display_name) VALUES ('UnknownStage') RETURNING customer_id AS f5 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_F5') RETURNING source_identity_id AS if5 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) VALUES (:if5,:f5,'manual',1,'confirmed','t','2018-01-01');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date) VALUES (:sf,'F5_NEW',:if5,'new','won','2024-01-01') RETURNING deal_id AS d5 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:d5,:sf,'F5L1',:sa,100,'2024-01-01','2025-12-31');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, source_stage, close_date) VALUES (:sf,'F5_REN',:if5,'renewal','Closed Lost - No Budget','2025-12-01');
SELECT (SELECT contract_status FROM core.v_family_contract_status WHERE root_customer_id=:f4) = 'offboard_due' AS ok_stale_open_ignored,
       (SELECT contract_status FROM core.v_family_contract_status WHERE root_customer_id=:f5) = 'needs_stage_mapping' AS ok_unknown_stage;
ROLLBACK;
\echo
\echo ######## item I7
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
\echo '== I7 EXPECT: child under legacy parent PA resolves to live head PC (two hops away)'
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:ta,'PA','in_progress','2026-01-05') RETURNING ticket_id AS pa \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tb,'PB','in_progress','2026-03-01',:pa) RETURNING ticket_id AS pb \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tc,'PC','in_progress','2026-06-01',:pb) RETURNING ticket_id AS pc \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, parent_ticket_id, norm_class) VALUES (:ta,'CHILD','in_progress','2026-01-06',:pa,'task') RETURNING ticket_id AS ch \gset
SELECT effective_parent_ticket_id = :pc AS ok_child_follows_chain_head FROM core.v_ticket_effective WHERE ticket_id=:ch;
ROLLBACK;
\echo
\echo ######## item I8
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
\echo '== I8 EXPECT: clearing audit mode on the 3rd hop queues from_day 2026-01-05 (chain start), not 2026-03-01'
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:ta,'A3','in_progress','2026-01-05') RETURNING ticket_id AS a3 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tb,'B3','in_progress','2026-03-01',:a3) RETURNING ticket_id AS b3 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id, is_audit_mode) VALUES (:tc,'C3','in_progress','2026-06-01',:b3,true) RETURNING ticket_id AS c3 \gset
DELETE FROM summary.rebuild_queue;
UPDATE core.ticket SET is_audit_mode=false WHERE ticket_id=:c3;
SELECT min(from_day) = '2026-01-05' AS ok_queue_from_chain_start FROM summary.rebuild_queue WHERE scope='ticket_noid_day';  -- these tickets name no identity
ROLLBACK;
\echo
\echo ######## item I9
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
\echo '== I9 EXPECT: merging grandparent G into grandchild K succeeds and K ends up top level with P under it'
INSERT INTO core.customer (display_name) VALUES ('G') RETURNING customer_id AS g \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('P', :g) RETURNING customer_id AS p \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('K', :p) RETURNING customer_id AS k \gset
SELECT core.merge_customer(:g, :k, 'steward') \gset
SELECT (SELECT parent_customer_id IS NULL FROM core.customer WHERE customer_id=:k) AS ok_k_top,
       (SELECT parent_customer_id = :k FROM core.customer WHERE customer_id=:p) AS ok_p_under_k;
ROLLBACK;
\echo
\echo ######## item I10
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
\echo '== I10 EXPECT: merge override has origin merge and gives way when Salesforce moves the parent; a steward override survives'
INSERT INTO core.customer (display_name) VALUES ('Top') RETURNING customer_id AS top \gset
INSERT INTO core.customer (display_name) VALUES ('Top2') RETURNING customer_id AS top2 \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('Dup', :top) RETURNING customer_id AS dup \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('Surv', :dup) RETURNING customer_id AS surv \gset
SELECT core.merge_customer(:dup, :surv, 'steward') \gset
SELECT parent_override_origin = 'merge' AS ok_origin, parent_customer_id = :top AS ok_under_top FROM core.customer WHERE customer_id=:surv;
UPDATE core.customer SET source_parent_customer_id = :top2 WHERE customer_id = :surv;
SELECT parent_customer_id = :top2 AS ok_follows_salesforce, NOT parent_is_overridden AS ok_cleared, parent_override_origin IS NULL AS ok_origin_null FROM core.customer WHERE customer_id=:surv;
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('Stew', :top) RETURNING customer_id AS stew \gset
UPDATE core.customer SET parent_is_overridden = true, override_parent_customer_id = :top2 WHERE customer_id = :stew;
UPDATE core.customer SET source_parent_customer_id = :surv WHERE customer_id = :stew;
SELECT parent_override_origin = 'steward' AS ok_steward_origin, parent_customer_id = :top2 AS ok_steward_kept FROM core.customer WHERE customer_id=:stew;
ROLLBACK;
\echo
\echo ######## item I11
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
\echo '== I11 EXPECT: DELETE refused, valid_from move refused, set valid_to allowed once, moving it again refused'
SELECT pg_temp.err(format($q$DELETE FROM core.identity_link WHERE source_identity_id=%s$q$, :i1)) LIKE 'P0001 a link is never deleted%' AS ok_delete_refused;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from='2019-01-01' WHERE source_identity_id=%s$q$, :i1)) LIKE 'P0001 a link''s start moves only while it is a proposal%' AS ok_valid_from_move_refused;
UPDATE core.identity_link SET valid_to='2026-02-01' WHERE source_identity_id=:i1;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_to='2026-03-01' WHERE source_identity_id=%s$q$, :i1)) LIKE 'P0001 an ended link''s end never moves%' AS ok_valid_to_second_move_refused;
SELECT max(valid_to) = '2026-02-01 00:00+00' AS ok_valid_to_set_once FROM core.identity_link WHERE source_identity_id=:i1;
ROLLBACK;
\echo
\echo ######## item I12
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
\echo '== I12 EXPECT: NY refused for insert/update/delete, direct partition insert, GMT/+00/UTC0 accepted, Europe/London refused, DateStyle SQL refused, new partition guarded, no guard missing'
SELECT pg_temp.err(format($q$SET LOCAL timezone = 'America/New_York'; INSERT INTO core.alert_2026 (received_at, source_system_id, source_key) VALUES ('2026-12-31 23:00',%s,'direct_partition')$q$, :al)) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_ny_insert_refused,
       pg_temp.err($q$SET LOCAL timezone = 'America/New_York'; INSERT INTO core.team (code,name) VALUES ('ny','x')$q$) LIKE 'P0001 CEM accepts writes only from a UTC session%' AS ok_ny_insert_team_refused,
       pg_temp.err($q$SET LOCAL timezone = 'America/New_York'; UPDATE core.team SET name = name WHERE false$q$) LIKE 'P0001 CEM accepts writes only from a UTC session%' AS ok_ny_update_refused,
       pg_temp.err($q$SET LOCAL timezone = 'America/New_York'; DELETE FROM core.team WHERE false$q$) LIKE 'P0001 CEM accepts writes only from a UTC session%' AS ok_ny_delete_refused,
       pg_temp.err($q$SET LOCAL timezone = 'Europe/London'; INSERT INTO core.team (code,name) VALUES ('london','x')$q$) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in Europe/London%' AS ok_london_refused,
       pg_temp.err($q$SET LOCAL datestyle = 'SQL, DMY'; INSERT INTO core.team (code,name) VALUES ('sqlstyle','x')$q$) LIKE 'P0001 CEM accepts writes only from a session with DateStyle ISO, MDY%' AS ok_sql_datestyle_refused;
SET LOCAL timezone='GMT';    INSERT INTO core.team (code,name) VALUES ('t_gmt','x');
SET LOCAL timezone='Etc/GMT';INSERT INTO core.team (code,name) VALUES ('t_etcgmt','x');
SET LOCAL timezone='GMT0';   INSERT INTO core.team (code,name) VALUES ('t_gmt0','x');
SET LOCAL timezone='+00';    INSERT INTO core.team (code,name) VALUES ('t_plus00','x');
SET LOCAL timezone='UTC0';   INSERT INTO core.team (code,name) VALUES ('t_utc0','x');
SET LOCAL timezone='UTC';
SELECT count(*) = 5 AS ok_alias_zones_accepted FROM core.team WHERE code LIKE 't\_%';
SELECT core.ensure_year_partitions('core.alert'::regclass, 2031, 1);
SELECT count(*) = 1 AS ok_new_partition_guard FROM pg_trigger WHERE tgrelid='core.alert_2031'::regclass AND tgname='utc_guard';
SELECT count(*) = 0 AS ok_no_missing_guard FROM core.v_missing_utc_guard;
SAVEPOINT guards_off;
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT inhrelid::regclass AS p FROM pg_inherits WHERE inhparent = 'core.alert'::regclass LOOP
    EXECUTE format('DROP TRIGGER utc_guard ON %s', r.p);
  END LOOP;
END $$;
SELECT count(*) > 3 AS ok_view_sees_partitions,
       count(*) = (SELECT count(*) FROM pg_inherits WHERE inhparent = 'core.alert'::regclass) AS ok_view_lists_every_partition,
       bool_and(table_name LIKE 'core.alert\_%') AS ok_view_lists_only_those
FROM core.v_missing_utc_guard;
ROLLBACK TO SAVEPOINT guards_off;
DROP TRIGGER utc_guard ON core.alert_2026;
SELECT table_name = 'core.alert_2026' AS ok_view_reports_partition FROM core.v_missing_utc_guard;
ROLLBACK;
\echo
\echo ######## item I13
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
\echo '== I13 EXPECT: hiding a cost refused; superseding by insert works; TRUNCATE of cost_entry, fin.audit_log, core.audit_log refused'
INSERT INTO fin.cost_entry (submission_id, cost_category, period_start, period_end, amount, currency, entered_by) VALUES (gen_random_uuid(),'analyst_labor','2026-10-01','2026-11-01',50000,'USD','alice') RETURNING cost_entry_id AS ce \gset
SELECT pg_temp.err(format($q$UPDATE fin.cost_entry SET is_superseded = true WHERE cost_entry_id = %s$q$, :ce)) LIKE 'P0001 a cost entry is superseded only by inserting its superseding row%' AS ok_hiding_refused;
SELECT count(*) AS live_cost_entries_after_refused_hide FROM fin.cost_entry WHERE NOT is_superseded;
INSERT INTO fin.cost_entry (submission_id, cost_category, period_start, period_end, amount, currency, entered_by, supersedes_entry_id) VALUES (gen_random_uuid(),'analyst_labor','2026-10-01','2026-11-01',40000,'USD','bob',:ce);
SELECT (SELECT is_superseded FROM fin.cost_entry WHERE cost_entry_id=:ce) AS ok_old_superseded, (SELECT count(*) FROM fin.cost_entry WHERE NOT is_superseded) = 1 AS ok_one_live;
SELECT pg_temp.err('TRUNCATE fin.cost_entry CASCADE') LIKE 'P0001 fin.cost_entry is never truncated%' AS ok_truncate_cost_refused,
       pg_temp.err('TRUNCATE fin.audit_log') LIKE 'P0001 fin.audit_log is never truncated%' AS ok_truncate_fin_audit_refused,
       pg_temp.err('TRUNCATE core.audit_log') LIKE 'P0001 core.audit_log is never truncated%' AS ok_truncate_core_audit_refused;
SELECT count(*) AS cost_entries_after_refused_truncates FROM fin.cost_entry;
ROLLBACK;
\echo
\echo ######## item I14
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
\echo '== I14 EXPECT: identities of an offboarded customer (links ended) get no suggestion rows'
INSERT INTO core.customer (display_name) VALUES ('Gone') RETURNING customer_id AS cg \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'001GONE0000000AAA') RETURNING source_identity_id AS g1 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:al,'tenant-gone') RETURNING source_identity_id AS g2 \gset
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id) VALUES (:g2,:sf,'001GONE0000000AAA',:g1);
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from, valid_to) VALUES (:g1,:cg,'manual',1,'confirmed','t','2020-01-01','2026-10-01'),(:g2,:cg,'manual',1,'confirmed','t','2020-01-01','2026-10-01');
UPDATE core.customer SET lifecycle_status='offboarded', offboarded_on='2026-10-01' WHERE customer_id=:cg;
SELECT count(*) = 0 AS ok_no_suggestion FROM core.v_link_suggestion WHERE source_identity_id IN (:g1,:g2);
ROLLBACK;
\echo
\echo ######## item I15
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
\echo '== I15 EXPECT: flagged rule joins SF 18-char to tix_a 15-char (1 edge pair); two 15-char ids differing by case stay apart; lookup of lowercase 15-char finds nothing in Salesforce, 18-char twin found by right-case 15-char'
INSERT INTO core.shared_key_rule (source_system_a, source_system_b, key_is_salesforce_id, note) VALUES (LEAST(:sf,:ta), GREATEST(:sf,:ta), true, 'tix_a carries SF id');
INSERT INTO core.shared_key_rule (source_system_a, source_system_b, key_is_salesforce_id, note) VALUES (LEAST(:tb,:tc), GREATEST(:tb,:tc), true, 'tix_b and tix_c carry SF ids');
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf, core.sf_id18('0015000000VALDt')) RETURNING source_identity_id AS sfa \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:ta, '0015000000VALDt') RETURNING source_identity_id AS tka \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:tb, '0015000000VALDt') RETURNING source_identity_id AS tkb \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:tc, '0015000000valdt') RETURNING source_identity_id AS tkc \gset
SELECT count(*) FILTER (WHERE a=:sfa AND b=:tka) = 1 AS ok_15_meets_18 FROM core.v_identity_edge;
SELECT count(*) = 0 AS ok_case_variants_apart FROM core.v_identity_edge WHERE a IN (:tkb,:tkc) AND b IN (:tkb,:tkc);
SELECT count(*) = 0 AS ok_lowercase_sf_not_found FROM core.lookup_by_any_id('0015000000valdt') WHERE source_system='salesforce';
SELECT count(*) = 1 AS ok_rightcase_15_finds_18 FROM core.lookup_by_any_id('0015000000VALDt') WHERE source_system='salesforce' AND matched_input;
ROLLBACK;
\echo
\echo ######## item M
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
\echo '== M1 EXPECT: a lost deal with a mismatch is not on the review list'
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'ID_M1') RETURNING source_identity_id AS ix \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'D_M1',:ix,'lost','2026-01-01') RETURNING deal_id AS dm \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:dm,:sf,'M1',:bx,100,'2026-01-01','2026-12-31'),(:dm,:sf,'M2',:sa,1,'2026-01-01','2026-12-31'),(:dm,:sf,'M3',:sc,7,NULL,NULL);
SELECT count(*) = 0 AS ok_lost_not_reviewed FROM core.v_deal_review WHERE deal_id=:dm;
\echo '== M2 EXPECT: SLA result of a legacy hop with a live successor is excluded; the live row is kept'
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:ta,'p','time_to_resolve',3600) RETURNING sla_policy_id AS sp \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at) VALUES (:ta,'S1','closed','2026-01-05') RETURNING ticket_id AS s1 \gset
INSERT INTO core.ticket (source_system_id, source_key, norm_status, opened_at, migrated_from_ticket_id) VALUES (:tb,'S2','closed','2026-03-01',:s1) RETURNING ticket_id AS s2 \gset
INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, met) VALUES (:s1,:sp,true),(:s2,:sp,false);
SELECT count(*) = 1 AS ok_one_row, min(ticket_id) = :s2 AS ok_live_row FROM core.v_ticket_sla_effective WHERE sla_policy_id=:sp;
\echo '== M3 EXPECT: parent and child on one shared tenant -> conflict_same_family suggesting the parent; two unrelated customers -> conflict'
INSERT INTO core.customer (display_name) VALUES ('Par') RETURNING customer_id AS cp \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('Chi', :cp) RETURNING customer_id AS cc \gset
INSERT INTO core.customer (display_name) VALUES ('Unrelated') RETURNING customer_id AS cu \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'001PAR0000000AAAA') RETURNING source_identity_id AS sp1 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:sf,'001CHI0000000AAAA') RETURNING source_identity_id AS sc2 \gset
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:al,'shared-tenant') RETURNING source_identity_id AS st \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by) VALUES (:sp1,:cp,'manual',1,'confirmed','t'),(:sc2,:cc,'manual',1,'confirmed','t'),(:st,:cp,'manual',1,'confirmed','t');
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id) VALUES (:st,:sf,'001PAR0000000AAAA',:sp1),(:st,:sf,'001CHI0000000AAAA',:sc2);
SELECT count(DISTINCT suggestion) = 1 AS ok_one_label, max(suggestion) = 'conflict_same_family' AS ok_label, max(suggested_customer_id) = :cp AS ok_suggests_top FROM core.v_link_suggestion WHERE source_identity_id IN (:sp1,:sc2,:st);
INSERT INTO core.source_identity (source_system_id, source_key) VALUES (:tb,'unrel-tenant') RETURNING source_identity_id AS ut \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by) VALUES (:ut,:cu,'manual',1,'confirmed','t');
INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, ref_identity_id) VALUES (:ut,:sf,'001PAR0000000AAAA',:sp1);
SELECT count(*) > 0 AS ok_has_rows, bool_and(suggestion = 'conflict') AS ok_cross_family_is_conflict FROM core.v_link_suggestion WHERE source_identity_id = :ut;
ROLLBACK;
\echo END_OF_SCRIPT
