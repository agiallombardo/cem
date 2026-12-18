-- needs: example-seeds
-- Smoke 3: run against a fresh database loaded with the current schema, session in UTC. It builds its own
-- data (nothing from other scripts). Expected failures are asserted through pg_temp.err() as ok_* columns,
-- which must all be t; no ERROR line is expected in the output.
\set ON_ERROR_STOP 0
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
INSERT INTO core.source_system (code,name,domain) VALUES ('salesforce','Salesforce','crm'),('servicenow','ServiceNow','ticketing'),('alert_new','Alert platform','alerting'),('health','Health DB','health'),('tix_new','New ticketing','ticketing'),('tix_old','Old ticketing','ticketing');
\echo == T1 vocab: deal stage + identity status map; source_system and measure loops refused
INSERT INTO core.code_map (source_system_id,entity,code_kind,source_value,norm_deal_stage) VALUES (1,'deal','status','Closed Lost','lost');
INSERT INTO core.code_map (source_system_id,entity,code_kind,source_value,norm_identity_status) VALUES (3,'identity','status','Enabled','active');
UPDATE core.source_system SET successor_source_system_id=5 WHERE source_system_id=2;
\echo EXPECT loop refused, asserted
SELECT pg_temp.err('UPDATE core.source_system SET successor_source_system_id=2 WHERE source_system_id=5') LIKE 'P0001 core.source_system: successor_source_system_id = 2 would create a loop%' AS ok_source_system_loop_refused;
\echo == T2 hierarchy follows Salesforce unless overridden
INSERT INTO core.customer (display_name) VALUES ('Acme Parent'),('Acme Child'),('Acme Grandchild'),('Other Parent');
UPDATE core.customer SET source_parent_customer_id=1 WHERE customer_id=2;
UPDATE core.customer SET source_parent_customer_id=2 WHERE customer_id=3;
UPDATE core.customer SET parent_is_overridden=true, override_parent_customer_id=4 WHERE customer_id=3;
SELECT customer_id, source_parent_customer_id AS sf_parent, parent_customer_id AS in_effect FROM core.customer ORDER BY 1;
UPDATE core.customer SET parent_is_overridden=false, override_parent_customer_id=NULL WHERE customer_id=3;
\echo EXPECT cycle refused, asserted
SELECT pg_temp.err('UPDATE core.customer SET source_parent_customer_id=3 WHERE customer_id=1') LIKE 'P0001 customer 1 would become its own ancestor%' AS ok_customer_cycle_refused;
\echo == T3 transitive discovery: SF(A) shares key with SN(B); health(D) references A; A references alert(C)
INSERT INTO core.source_identity (source_system_id,source_key,source_name,norm_status) VALUES (1,'001A000000abcDEIAY','Acme Inc','active'),(2,'001A000000abcDEIAY','ACME','active'),(3,'t-9','acme-tenant','active'),(4,'h-1','Acme Incorporated','active'),(3,'t-lonely','Zeta','active'),(4,'h-zeta','Zeta Health','active');
INSERT INTO core.shared_key_rule VALUES (1,2,'ServiceNow company id = Salesforce account id');
INSERT INTO core.identity_xref (source_identity_id,ref_source_system_id,ref_source_key,ref_identity_id) VALUES (4,1,'001A000000abcDEIAY',1),(1,3,'t-9',3),(6,3,'t-lonely',5);
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (1,2,'manual',1,'confirmed','t');
SELECT component_id, source_identity_id, suggestion, suggested_customer_id FROM core.v_link_suggestion ORDER BY 1,2;
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (2,2,'shared_key',1,'confirmed','t'),(3,2,'reference',1,'confirmed','t'),(4,2,'reference',1,'confirmed','t');
\echo EXPECT repoint refused, overlapping second link refused, both asserted
SELECT pg_temp.err('UPDATE core.identity_link SET customer_id=4 WHERE source_identity_id=2') LIKE 'P0001 a link is never repointed%' AS ok_repoint_refused;
SELECT pg_temp.err($q$INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (2,4,'manual',1,'confirmed','t')$q$) LIKE '23P01 %identity_link_source_identity_id_tstzrange_excl%' AS ok_overlapping_link_refused;
\echo == T4 lookup by 15-char id; then by an id whose link was ended
SELECT customer_id, source_system, source_key, link_is_current, matched_input FROM core.lookup_by_any_id('001A000000abcDE') ORDER BY 2,3;
UPDATE core.identity_link SET valid_to=clock_timestamp() WHERE source_identity_id=3 AND valid_to IS NULL;
SELECT customer_id, source_system, source_key, link_is_current, matched_input FROM core.lookup_by_any_id('t-9') ORDER BY 2,3;
\echo == T5 merge: survivor (2) sits under the duplicate (1); direct merge refused
\echo EXPECT refused, asserted
SELECT pg_temp.err('UPDATE core.customer SET merged_into_customer_id=2 WHERE customer_id=1') LIKE 'P0001 use core.merge_customer() to merge customers%' AS ok_direct_merge_refused;
INSERT INTO core.source_identity (source_system_id,source_key,source_name,norm_status) VALUES (2,'snow-dup','Acme Parent Co','active');
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (7,1,'manual',1,'confirmed','t');
UPDATE core.identity_link SET valid_to=clock_timestamp() WHERE source_identity_id=7 AND valid_to IS NULL;
SELECT core.merge_customer(1,2,'tester');
SELECT customer_id, parent_customer_id, merged_into_customer_id FROM core.customer WHERE customer_id IN (1,2,3) ORDER BY 1;
\echo ended link of the merged customer still resolves to the survivor:
SELECT source_identity_id, customer_id, is_current FROM core.v_identity_last_customer WHERE source_identity_id=7;
\echo EXPECT refused, asserted: parent = merged customer
SELECT pg_temp.err('UPDATE core.customer SET source_parent_customer_id=1 WHERE customer_id=4') LIKE 'P0001 parent 1 was merged away; use its survivor%' AS ok_merged_parent_refused;
\echo == T6 deals
INSERT INTO core.product_family (code,name) VALUES ('MDR','MDR'),('ID','Identity');
INSERT INTO core.offering (product_family_id,code,name) VALUES (1,'edr','EDR'),(2,'idp','ID Protect');
INSERT INTO core.sku (source_system_id,sku_code,is_bundle) VALUES (1,'BNDL',true),(1,'EDR-STD',false),(1,'IDP-STD',false),(1,'MYSTERY',false),(1,'EDR-OLD',false);
UPDATE core.sku SET replaced_by_sku_id=2 WHERE sku_id=5;
INSERT INTO core.sku_offering_map (sku_id,offering_id,quantity_rule,decided_by) VALUES (1,1,'inherit','t'),(1,2,'inherit','t'),(2,1,'inherit','t'),(3,2,'inherit','t');
INSERT INTO core.deal (source_system_id,source_key,source_identity_id,deal_type,norm_stage,close_date) VALUES
 (1,'OPP-A',1,'new','won','2026-01-01'),(1,'OPP-B',1,'new','won','2026-01-01'),(1,'OPP-C',1,'new','won','2026-01-01'),
 (1,'OPP-D',1,'new','won','2026-01-01'),(1,'OPP-AMEND',1,'amendment','won','2026-07-01'),(1,'OPP-ADD',1,'expansion','won','2026-07-01'),
 (1,'OPP-OLD',1,'new','won','2025-01-01'),(1,'OPP-LOSTDEAL',1,'new','lost','2026-01-01');
INSERT INTO core.sold_line (deal_id,source_system_id,source_key,sku_id,quantity,start_date,end_date) VALUES
 (1,1,'A1',1,100,'2026-01-01','2026-12-31'),
 (2,1,'B1',1,100,'2026-01-01','2026-12-31'),(2,1,'B2',2,100,'2026-01-01','2026-12-31'),(2,1,'B3',3,100,'2026-01-01','2026-12-31'),
 (3,1,'C1',1,1,'2026-01-01','2026-12-31'),(3,1,'C2',2,100,'2026-01-01','2026-12-31'),
 (4,1,'D1',1,100,'2026-01-01','2026-12-31'),(4,1,'D2',2,20,'2026-01-01','2026-12-31'),
 (5,1,'AM1',2,-20,'2026-07-01','2026-12-31'),
 (6,1,'AD1',5,30,'2026-07-01','2026-12-31'),
 (7,1,'OLD1',2,999,'2025-01-01','2025-12-31'),
 (8,1,'LOST1',2,5000,'2026-01-01','2026-12-31'),
 (1,1,'U1',4,7,'2026-01-01','2026-12-31');
SELECT d.source_key AS deal, v.offering_id, v.bundle_quantity AS bundle, v.line_quantity AS lines, v.counted_quantity AS counted, v.needs_review FROM core.v_deal_offering v JOIN core.deal d USING (deal_id) ORDER BY 1,2;
\echo EDR as of March should be 400 (A100 B100 C100 D100: with no steward decision the bundle quantity counts and the deal is flagged); IDP 301 (A100 B100 C1 D100)
SELECT offering_id, unit_code, sold_quantity FROM core.sold_quantity_as_of('2026-03-01') ORDER BY 1;
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-03-01') WHERE offering_id=1) = 400 AS ok_edr_march_400,
       (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-03-01') WHERE offering_id=2) = 301 AS ok_idp_march_301,
       (SELECT v.needs_review FROM core.v_deal_offering v JOIN core.deal d USING (deal_id) WHERE d.source_key='OPP-D' AND v.offering_id=1) AS ok_deal_d_flagged_before_decision;
\echo steward says deal D lines are extra (sum): EDR March = 420; August adds -20 amendment and +30 add-on (via replaced SKU) = 430
INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (4,1,'sum','t');
SELECT 'mar' AS at, sold_quantity FROM core.sold_quantity_as_of('2026-03-01') WHERE offering_id=1 UNION ALL SELECT 'aug', sold_quantity FROM core.sold_quantity_as_of('2026-08-01') WHERE offering_id=1;
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-03-01') WHERE offering_id=1) = 420 AS ok_edr_march_420,
       (SELECT sold_quantity FROM core.sold_quantity_as_of('2026-08-01') WHERE offering_id=1) = 430 AS ok_edr_august_430;
SELECT deal_id, offering_id, reason FROM core.v_deal_review ORDER BY 1,2;
SELECT NOT EXISTS (SELECT 1 FROM core.v_deal_review WHERE deal_id=4 AND offering_id=1) AS ok_deal_d_not_flagged_after_sum;
SELECT scope, count(*) FROM summary.rebuild_queue GROUP BY 1 ORDER BY 1;
\echo == T7 contract status for the family (every date relative to core.utc_today(): terms end in 60 days, then 30 days ago)
UPDATE core.sold_line SET end_date = core.utc_today() + 60 WHERE end_date='2026-12-31';
SELECT root_customer_id, last_end_date, latest_renewal_stage, contract_status FROM core.v_family_contract_status ORDER BY 1;
SELECT (SELECT contract_status FROM core.v_family_contract_status WHERE root_customer_id=2) = 'in_term' AS ok_family_in_term,
       (SELECT last_end_date FROM core.v_family_contract_status WHERE root_customer_id=2) = core.utc_today() + 60 AS ok_last_end_in_60_days,
       (SELECT contract_status FROM core.v_family_contract_status WHERE root_customer_id=4) = 'no_contract' AS ok_family_without_deals_no_contract;
UPDATE core.sold_line SET end_date = core.utc_today() - 30 WHERE end_date = core.utc_today() + 60;
INSERT INTO core.deal (source_system_id,source_key,source_identity_id,deal_type,norm_stage) VALUES (1,'OPP-REN',1,'renewal','open');
SELECT root_customer_id, last_end_date, latest_renewal_stage, contract_status FROM core.v_family_contract_status WHERE root_customer_id=2;
SELECT contract_status = 'out_of_compliance' AS ok_open_renewal_out_of_compliance, latest_renewal_stage = 'open' AS ok_latest_renewal_open,
       last_end_date = core.utc_today() - 30 AS ok_last_end_30_days_ago
FROM core.v_family_contract_status WHERE root_customer_id=2;
UPDATE core.deal SET norm_stage='lost', close_date = core.utc_today() - 10 WHERE source_key='OPP-REN';
SELECT root_customer_id, contract_status FROM core.v_offboarding_due;
SELECT array_agg(root_customer_id ORDER BY root_customer_id) = ARRAY[2]::bigint[] AS ok_offboard_due_is_family_2 FROM core.v_offboarding_due;
\echo == T8 tickets: two-hop chain, audit mode, deleted, new open status, child of legacy parent
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,time_worked_seconds) VALUES (6,'L1',2,'2026-01-01','in_progress',3600);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,time_worked_seconds,migrated_from_ticket_id) VALUES (2,'S1',2,'2026-03-01','in_progress',1800,1);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,time_worked_seconds,migrated_from_ticket_id) VALUES (5,'N1',2,'2026-06-01','in_progress',600,2);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,parent_ticket_id) VALUES (2,'CHILD',2,'2026-03-02','new',2);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status) VALUES (2,'LEG2',2,'2026-05-01','new');
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,migrated_from_ticket_id,is_audit_mode) VALUES (5,'AUD2',2,'2026-05-01','new',5,true);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status,source_deleted_at) VALUES (2,'GONE',2,'2026-05-01','new',now());
INSERT INTO core.norm_status VALUES ('on_hold', true, 35);
INSERT INTO core.ticket (source_system_id,source_key,source_identity_id,opened_at,norm_status) VALUES (2,'HOLD',2,'2026-05-01','on_hold');
SELECT source_key, effective_opened_at::date AS eff_open, chain_time_worked_seconds AS chain_worked, is_open, effective_parent_ticket_id AS eff_parent FROM core.v_ticket_effective ORDER BY ticket_id;
SELECT source_key, legacy_ticket_id FROM core.v_ticket_audit_mode;
\echo audit mode ends -> the new ticket takes over
UPDATE core.ticket SET is_audit_mode=false WHERE source_key='AUD2';
SELECT source_key FROM core.v_ticket_effective WHERE source_key IN ('LEG2','AUD2');
SELECT scope, count(*) FROM summary.rebuild_queue GROUP BY 1 ORDER BY 1;
\echo EXPECT loop refusals x2, asserted
SELECT pg_temp.err('UPDATE core.ticket SET parent_ticket_id=4 WHERE ticket_id=2') LIKE 'P0001 core.ticket: parent_ticket_id = 4 would create a loop%' AS ok_parent_loop_refused,
       pg_temp.err('UPDATE core.ticket SET migrated_from_ticket_id=3 WHERE ticket_id=1') LIKE 'P0001 core.ticket: migrated_from_ticket_id = 3 would create a loop%' AS ok_migrated_loop_refused;
\echo == T9 offboarding gaps for customer 2 (identity 3 link ended earlier; identity 7 came via merged customer)
UPDATE core.customer SET lifecycle_status='offboarded', offboarded_on=core.utc_today() WHERE customer_id=2;
SELECT gap_kind, source_system, reference FROM core.v_offboarding_gap WHERE gap_kind <> 'sold_line_in_term' ORDER BY 1,2,3;
SELECT (SELECT string_agg(gap_kind || ':' || source_system || ':' || reference, ',' ORDER BY gap_kind COLLATE "C", source_system COLLATE "C", reference COLLATE "C")
        FROM core.v_offboarding_gap WHERE gap_kind NOT IN ('sold_line_in_term','child_customer_active'))
       = 'identity_live:alert_new:t-9,identity_live:health:h-1,identity_live:salesforce:001A000000abcDEIAY,identity_live:servicenow:001A000000abcDEIAY,identity_live:servicenow:snow-dup,ticket_open:servicenow:CHILD,ticket_open:servicenow:HOLD,ticket_open:tix_new:AUD2,ticket_open:tix_new:N1' AS ok_offboarding_gaps,
       (SELECT count(*) FROM core.v_offboarding_gap WHERE gap_kind = 'child_customer_active') = 1 AS ok_child_customer_gap;
\echo == T10 alerts, steps, partitions
INSERT INTO core.alert (received_at,source_system_id,source_key,source_identity_id,disposition,disposition_at,ticket_id) VALUES (now(),3,'a1',3,'handed_to_person',now(),3),(now(),3,'a2',3,'closed_by_automation',now(),3),('2025-06-15',3,'old',3,'excluded_by_rule','2025-06-15',NULL);
\echo EXPECT check refusals x2, asserted (evaluation step cannot succeed; enrichment cannot match)
SELECT pg_temp.err($q$INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'evaluation','succeeded',now() FROM core.alert WHERE source_key='a1'$q$) LIKE '23514 %alert_step_check1%' AS ok_evaluation_succeeded_refused,
       pg_temp.err($q$INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'enrichment','matched',now() FROM core.alert WHERE source_key='a1'$q$) LIKE '23514 %"alert_step_check"%' AS ok_enrichment_matched_refused;
INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'enrichment','succeeded',now() FROM core.alert;
SELECT count(*) AS alerts, count(DISTINCT tableoid) AS partitions_used FROM core.alert;
\echo EXPECT no-partition refusal, asserted, for a year 50 years past the UTC year (no bootstrap or helper creates it)
SELECT pg_temp.err(format($q$INSERT INTO core.alert (received_at,source_system_id,source_key) VALUES ('%s-01-01',3,'future')$q$, extract(year FROM core.utc_today())::int + 50)) LIKE '23514 no partition of relation "alert" found for row%' AS ok_no_partition_refused;
SELECT partitioned_table, partition_count, last_year, contiguous_years_ahead, below_minimum FROM core.v_partition_horizon ORDER BY 1;
\echo EXPECT helper raises (bad parent), asserted
SELECT pg_temp.err($q$SELECT core.ensure_year_partitions('core.ticket',2030,1)$q$) LIKE 'P0001 core.ticket is not a partitioned table%' AS ok_helper_bad_parent_refused;
\echo == T11 money
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('11111111-1111-1111-1111-111111111111','analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin');
\echo EXPECT double submit refused, missing id refused, both asserted
SELECT pg_temp.err($q$INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('11111111-1111-1111-1111-111111111111','analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin')$q$) LIKE '23505 %cost_entry_submission_id_key%' AS ok_double_submit_refused,
       pg_temp.err($q$INSERT INTO fin.cost_entry (cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin')$q$) LIKE '23502 %submission_id%' AS ok_missing_submission_id_refused;
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by,supersedes_entry_id) VALUES (gen_random_uuid(),'analyst_labor','2026-11-01','2026-12-01',55000,'USD','fin',1);
SELECT cost_entry_id, amount, is_superseded FROM fin.cost_entry ORDER BY 1;
\echo EXPECT immutable, asserted on the live row (the superseding entry) and on the superseded one
SELECT max(cost_entry_id) AS live_cost FROM fin.cost_entry WHERE NOT is_superseded \gset
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET amount=1 WHERE cost_entry_id=%s', :live_cost)) LIKE 'P0001 cost entries are immutable%' AS ok_live_cost_immutable,
       pg_temp.err('UPDATE fin.cost_entry SET amount=1 WHERE is_superseded') LIKE 'P0001 cost entries are immutable%' AS ok_superseded_cost_immutable,
       (SELECT count(*) FROM fin.cost_entry WHERE amount IN (50000, 55000)) AS cost_entries_with_the_original_amounts;
\echo == T12 overage judged on family; identity re-seen does not move updated_at
INSERT INTO summary.customer_offering_daily (snapshot_date,customer_id,rollup_level,offering_id,unit_code,sold_quantity,observed_quantity) VALUES (core.utc_today(),2,'family',1,'endpoint',430,470),(core.utc_today(),2,'family',1,'identity',NULL,80),(core.utc_today(),3,'self',1,'endpoint',NULL,470);
INSERT INTO summary.day_state VALUES ('customer_offering_daily',core.utc_today(),'complete',now());
SELECT customer_id, rollup_level, unit_code, overage_quantity FROM summary.v_current_overage;
SELECT count(*) = 1 AS ok_one_overage_row, max(overage_quantity) = 40 AS ok_overage_is_40, max(customer_id) = 2 AS ok_overage_on_the_family_root,
       max(rollup_level) = 'family' AS ok_overage_judged_on_family
FROM summary.v_current_overage;
SELECT updated_at AS u FROM core.source_identity WHERE source_identity_id=1 \gset
UPDATE core.source_identity SET last_seen_at=clock_timestamp() WHERE source_identity_id=1;
SELECT (updated_at = :'u') AS ok_seen_again_does_not_move_updated_at FROM core.source_identity WHERE source_identity_id=1;
\echo END_OF_SCRIPT
