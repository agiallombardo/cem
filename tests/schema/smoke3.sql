\set ON_ERROR_STOP 0
\pset footer off
INSERT INTO core.source_system (code,name,domain) VALUES ('salesforce','Salesforce','crm'),('servicenow','ServiceNow','ticketing'),('alert_new','Alert platform','alerting'),('health','Health DB','health'),('tix_new','New ticketing','ticketing'),('tix_old','Old ticketing','ticketing');
\echo == T1 vocab: deal stage + identity status map; source_system and measure loops refused
INSERT INTO core.code_map (source_system_id,entity,code_kind,source_value,norm_deal_stage) VALUES (1,'deal','status','Closed Lost','lost');
INSERT INTO core.code_map (source_system_id,entity,code_kind,source_value,norm_identity_status) VALUES (3,'identity','status','Enabled','active');
UPDATE core.source_system SET successor_source_system_id=5 WHERE source_system_id=2;
\echo EXPECT loop error
UPDATE core.source_system SET successor_source_system_id=2 WHERE source_system_id=5;
\echo == T2 hierarchy follows Salesforce unless overridden
INSERT INTO core.customer (display_name) VALUES ('Acme Parent'),('Acme Child'),('Acme Grandchild'),('Other Parent');
UPDATE core.customer SET source_parent_customer_id=1 WHERE customer_id=2;
UPDATE core.customer SET source_parent_customer_id=2 WHERE customer_id=3;
UPDATE core.customer SET parent_is_overridden=true, override_parent_customer_id=4 WHERE customer_id=3;
SELECT customer_id, source_parent_customer_id AS sf_parent, parent_customer_id AS in_effect FROM core.customer ORDER BY 1;
UPDATE core.customer SET parent_is_overridden=false, override_parent_customer_id=NULL WHERE customer_id=3;
\echo EXPECT cycle error
UPDATE core.customer SET source_parent_customer_id=3 WHERE customer_id=1;
\echo == T3 transitive discovery: SF(A) shares key with SN(B); health(D) references A; A references alert(C)
INSERT INTO core.source_identity (source_system_id,source_key,source_name,norm_status) VALUES (1,'001A000000abcDEIAY','Acme Inc','active'),(2,'001A000000abcDEIAY','ACME','active'),(3,'t-9','acme-tenant','active'),(4,'h-1','Acme Incorporated','active'),(3,'t-lonely','Zeta','active'),(4,'h-zeta','Zeta Health','active');
INSERT INTO core.shared_key_rule VALUES (1,2,'ServiceNow company id = Salesforce account id');
INSERT INTO core.identity_xref (source_identity_id,ref_source_system_id,ref_source_key,ref_identity_id) VALUES (4,1,'001A000000abcDEIAY',1),(1,3,'t-9',3),(6,3,'t-lonely',5);
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (1,2,'manual',1,'confirmed','t');
SELECT component_id, source_identity_id, suggestion, suggested_customer_id FROM core.v_link_suggestion ORDER BY 1,2;
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (2,2,'shared_key',1,'confirmed','t'),(3,2,'reference',1,'confirmed','t'),(4,2,'reference',1,'confirmed','t');
\echo EXPECT repoint refused, overlapping second link refused
UPDATE core.identity_link SET customer_id=4 WHERE source_identity_id=2;
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (2,4,'manual',1,'confirmed','t');
\echo == T4 lookup by 15-char id; then by an id whose link was ended
SELECT customer_id, source_system, source_key, link_is_current, matched_input FROM core.lookup_by_any_id('001A000000abcDE') ORDER BY 2,3;
UPDATE core.identity_link SET valid_to=clock_timestamp() WHERE source_identity_id=3 AND valid_to IS NULL;
SELECT customer_id, source_system, source_key, link_is_current, matched_input FROM core.lookup_by_any_id('t-9') ORDER BY 2,3;
\echo == T5 merge: survivor (2) sits under the duplicate (1); direct merge refused
\echo EXPECT refused
UPDATE core.customer SET merged_into_customer_id=2 WHERE customer_id=1;
INSERT INTO core.source_identity (source_system_id,source_key,source_name,norm_status) VALUES (2,'snow-dup','Acme Parent Co','active');
INSERT INTO core.identity_link (source_identity_id,customer_id,match_method,confidence,link_status,decided_by) VALUES (7,1,'manual',1,'confirmed','t');
UPDATE core.identity_link SET valid_to=clock_timestamp() WHERE source_identity_id=7 AND valid_to IS NULL;
SELECT core.merge_customer(1,2,'tester');
SELECT customer_id, parent_customer_id, merged_into_customer_id FROM core.customer WHERE customer_id IN (1,2,3) ORDER BY 1;
\echo ended link of the merged customer still resolves to the survivor:
SELECT source_identity_id, customer_id, is_current FROM core.v_identity_last_customer WHERE source_identity_id=7;
\echo EXPECT refused: parent = merged customer
UPDATE core.customer SET source_parent_customer_id=1 WHERE customer_id=4;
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
\echo EDR as of March should be 400 (A100 B100 C100 D100[larger]); IDP 400 (A100 B100 C1 D100)... C idp=1, so 301
SELECT offering_id, unit_code, sold_quantity FROM core.sold_quantity_as_of('2026-03-01') ORDER BY 1;
\echo steward says deal D lines are extra (sum): EDR March = 420; August adds -20 amendment and +30 add-on (via replaced SKU) = 430
INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (4,1,'sum','t');
SELECT 'mar' AS at, sold_quantity FROM core.sold_quantity_as_of('2026-03-01') WHERE offering_id=1 UNION ALL SELECT 'aug', sold_quantity FROM core.sold_quantity_as_of('2026-08-01') WHERE offering_id=1;
SELECT deal_id, offering_id, reason FROM core.v_deal_review ORDER BY 1,2;
SELECT scope, count(*) FROM summary.rebuild_queue GROUP BY 1 ORDER BY 1;
\echo == T7 contract status for the family
SELECT root_customer_id, last_end_date, latest_renewal_stage, contract_status FROM core.v_family_contract_status ORDER BY 1;
UPDATE core.sold_line SET end_date='2026-10-31' WHERE end_date='2026-12-31';
INSERT INTO core.deal (source_system_id,source_key,source_identity_id,deal_type,norm_stage) VALUES (1,'OPP-REN',1,'renewal','open');
SELECT root_customer_id, last_end_date, latest_renewal_stage, contract_status FROM core.v_family_contract_status WHERE root_customer_id=2;
UPDATE core.deal SET norm_stage='lost', close_date='2026-11-20' WHERE source_key='OPP-REN';
SELECT root_customer_id, contract_status FROM core.v_offboarding_due;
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
\echo EXPECT loop errors x2
UPDATE core.ticket SET parent_ticket_id=4 WHERE ticket_id=2;
UPDATE core.ticket SET migrated_from_ticket_id=3 WHERE ticket_id=1;
\echo == T9 offboarding gaps for customer 2 (identity 3 link ended earlier; identity 7 came via merged customer)
UPDATE core.customer SET lifecycle_status='offboarded', offboarded_on=core.utc_today() WHERE customer_id=2;
SELECT gap_kind, source_system, reference FROM core.v_offboarding_gap WHERE gap_kind <> 'sold_line_in_term' ORDER BY 1,2,3;
\echo == T10 alerts, steps, partitions
INSERT INTO core.alert (received_at,source_system_id,source_key,source_identity_id,disposition,disposition_at,ticket_id) VALUES (now(),3,'a1',3,'handed_to_person',now(),3),(now(),3,'a2',3,'closed_by_automation',now(),3),('2025-06-15',3,'old',3,'excluded_by_rule','2025-06-15',NULL);
\echo EXPECT check errors x2 (evaluation step cannot "succeed"; enrichment cannot "match")
INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'evaluation','succeeded',now() FROM core.alert WHERE source_key='a1';
INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'enrichment','matched',now() FROM core.alert WHERE source_key='a1';
INSERT INTO core.alert_step (alert_id,alert_received_at,step_seq,step_kind,outcome,started_at) SELECT alert_id,received_at,1,'enrichment','succeeded',now() FROM core.alert;
SELECT count(*) AS alerts, count(DISTINCT tableoid) AS partitions_used FROM core.alert;
\echo EXPECT no partition error
INSERT INTO core.alert (received_at,source_system_id,source_key) VALUES ('2031-01-01',3,'future');
SELECT partitioned_table, partition_count, last_year, contiguous_years_ahead, below_minimum FROM core.v_partition_horizon ORDER BY 1;
\echo EXPECT helper raises (bad parent)
SELECT core.ensure_year_partitions('core.ticket',2030,1);
\echo == T11 money
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('11111111-1111-1111-1111-111111111111','analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin');
\echo EXPECT double submit refused, missing id refused
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('11111111-1111-1111-1111-111111111111','analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin');
INSERT INTO fin.cost_entry (cost_category,period_start,period_end,amount,currency,entered_by) VALUES ('analyst_labor','2026-11-01','2026-12-01',50000,'USD','fin');
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by,supersedes_entry_id) VALUES (gen_random_uuid(),'analyst_labor','2026-11-01','2026-12-01',55000,'USD','fin',1);
SELECT cost_entry_id, amount, is_superseded FROM fin.cost_entry ORDER BY 1;
\echo EXPECT immutable
UPDATE fin.cost_entry SET amount=1 WHERE cost_entry_id=2;
\echo == T12 overage judged on family; identity re-seen does not move updated_at
INSERT INTO summary.customer_offering_daily (snapshot_date,customer_id,rollup_level,offering_id,unit_code,sold_quantity,observed_quantity) VALUES (core.utc_today(),2,'family',1,'endpoint',430,470),(core.utc_today(),2,'family',1,'identity',NULL,80),(core.utc_today(),3,'self',1,'endpoint',NULL,470);
INSERT INTO summary.day_state VALUES ('customer_offering_daily',core.utc_today(),'complete',now());
SELECT customer_id, rollup_level, unit_code, overage_quantity FROM summary.v_current_overage;
SELECT updated_at AS u FROM core.source_identity WHERE source_identity_id=1 \gset
UPDATE core.source_identity SET last_seen_at=clock_timestamp() WHERE source_identity_id=1;
SELECT (updated_at = :'u') AS updated_at_unchanged FROM core.source_identity WHERE source_identity_id=1;
