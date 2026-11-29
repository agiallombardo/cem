-- Smoke 4: run against a fresh database loaded with the current schema, session in UTC. It stands on its own:
-- it builds the few rows it needs (it does not rely on smoke3.sql having run). Every ok_* column must be t;
-- no ERROR line is expected in the output.
\set ON_ERROR_STOP 0
\pset footer off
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
INSERT INTO core.source_system (code,name,domain) VALUES ('salesforce','Salesforce','crm') RETURNING source_system_id AS sf \gset
INSERT INTO core.customer (display_name) VALUES ('Acme') RETURNING customer_id AS c1 \gset
INSERT INTO core.source_identity (source_system_id,source_key,source_name,norm_status) VALUES (:sf,'001A000000abcDEIAY','Acme Inc','active') RETURNING source_identity_id AS i1 \gset
INSERT INTO core.product_family (code,name) VALUES ('MDR','MDR') RETURNING product_family_id AS pf \gset
INSERT INTO core.offering (product_family_id,code,name) VALUES (:pf,'edr','EDR') RETURNING offering_id AS oe \gset
INSERT INTO core.offering (product_family_id,code,name) VALUES (:pf,'idp','ID Protect') RETURNING offering_id AS oi \gset
INSERT INTO core.sku (source_system_id,sku_code,is_bundle) VALUES (:sf,'BNDL',true) RETURNING sku_id AS bndl \gset
INSERT INTO core.sku (source_system_id,sku_code,is_bundle) VALUES (:sf,'EDR-STD',false) RETURNING sku_id AS edr \gset
INSERT INTO core.sku_offering_map (sku_id,offering_id,quantity_rule,decided_by) VALUES (:bndl,:oe,'inherit','t'),(:bndl,:oi,'inherit','t'),(:edr,:oe,'inherit','t');
INSERT INTO core.deal (source_system_id,source_key,source_identity_id,deal_type,norm_stage,close_date) VALUES (:sf,'OPP-C',:i1,'new','won','2026-01-01') RETURNING deal_id AS d3 \gset
INSERT INTO core.deal (source_system_id,source_key,source_identity_id,deal_type,norm_stage,close_date) VALUES (:sf,'OPP-D',:i1,'new','won','2026-01-01') RETURNING deal_id AS d4 \gset
INSERT INTO core.sold_line (deal_id,source_system_id,source_key,sku_id,quantity,start_date,end_date) VALUES
 (:d3,:sf,'C1',:bndl,1,'2026-01-01','2026-12-31'),(:d3,:sf,'C2',:edr,100,'2026-01-01','2026-12-31'),
 (:d4,:sf,'D1',:bndl,100,'2026-01-01','2026-12-31'),(:d4,:sf,'D2',:edr,20,'2026-01-01','2026-12-31');
\echo T1 missing guards (expect 0 rows)
SELECT * FROM core.v_missing_utc_guard;
SELECT count(*) = 0 AS ok_no_missing_guard FROM core.v_missing_utc_guard;
\echo T2 before any steward decision: deal D (100 vs 20, both above 1 and different) is flagged; deal C (1 vs 100) is not, a 1 means not stated so the 100 counts
SELECT d.source_key, v.offering_id, v.bundle_quantity, v.line_quantity, v.counted_quantity, v.mode, v.needs_review FROM core.v_deal_offering v JOIN core.deal d USING (deal_id) WHERE v.bundle_quantity<>0 AND v.line_quantity<>0 ORDER BY 1,2;
SELECT (SELECT needs_review FROM core.v_deal_offering WHERE deal_id=:d4 AND offering_id=:oe) AS ok_deal_d_flagged,
       (SELECT NOT needs_review AND counted_quantity = 100 FROM core.v_deal_offering WHERE deal_id=:d3 AND offering_id=:oe) AS ok_deal_c_not_flagged_counts_100;
INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (:d4,:oe,'sum','t');
\echo T2 review list after the override on deal D: deal D is no longer flagged and counts 120, deal C is still not flagged
SELECT d.source_key, v.offering_id, v.bundle_quantity, v.line_quantity, v.counted_quantity, v.mode, v.needs_review FROM core.v_deal_offering v JOIN core.deal d USING (deal_id) WHERE v.bundle_quantity<>0 AND v.line_quantity<>0 ORDER BY 1,2;
SELECT (SELECT NOT needs_review AND counted_quantity = 120 FROM core.v_deal_offering WHERE deal_id=:d4 AND offering_id=:oe) AS ok_deal_d_override_clears_review,
       (SELECT NOT needs_review AND counted_quantity = 100 FROM core.v_deal_offering WHERE deal_id=:d3 AND offering_id=:oe) AS ok_deal_c_still_not_flagged,
       (SELECT count(*) = 0 FROM core.v_deal_review WHERE deal_id IN (:d3,:d4)) AS ok_review_list_empty;
\echo T3 old mode refused
SELECT pg_temp.err(format($q$INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (%s,%s,'larger','t')$q$, :d3, :oi)) LIKE '23514 %deal_offering_override_mode_check%' AS ok_old_mode_refused;
\echo T4 non-UTC session write refused, read ok
SET timezone='America/New_York';
SELECT core.utc_today() = (now() AT TIME ZONE 'UTC')::date AS ok_utc_today_in_non_utc_session;
SELECT pg_temp.err(format('UPDATE core.customer SET display_name=display_name WHERE customer_id=%s', :c1)) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_non_utc_update_refused,
       pg_temp.err(format($q$INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES (now(),%s,'x')$q$, :sf)) LIKE 'P0001 CEM accepts writes only from a UTC session; this session is in America/New_York%' AS ok_non_utc_insert_refused;
SET timezone='Etc/UTC';
SELECT pg_temp.err(format('UPDATE core.customer SET display_name=display_name WHERE customer_id=%s', :c1)) = 'none' AS ok_utc_update_accepted;
SELECT count(*) AS partitions_horizon_rows, min(contiguous_years_ahead) FROM core.v_partition_horizon;
SELECT count(*) = 5 AS ok_five_partitioned_tables, min(contiguous_years_ahead) >= 3 AS ok_horizon_three_years FROM core.v_partition_horizon;
\echo END_OF_SCRIPT
