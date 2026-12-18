-- needs: example-seeds
-- Round 5 guards, merges and identity matching (cold-review items S2-S6, E1, E7, E13 and the chain follow-up):
-- run against a fresh database loaded with the schema, session in UTC. It builds its own data.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round5_guards.sql
-- Every "ok_*" column must be true. An expected failure is asserted through pg_temp.err(), never eyeballed.
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';

-- pg_temp.err(sql): runs sql in a subtransaction that is always rolled back and returns 'SQLSTATE message' of the
-- error it raised, or 'none' when it did not fail.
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

-- The plan of a statement as one text (used to see which index serves a comparison).
CREATE FUNCTION pg_temp.plan(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; t text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || p_sql LOOP t := t || r || E'\n'; END LOOP;
  RETURN t;
END $$;

INSERT INTO core.source_system (code,name,domain,key_format) VALUES
  ('salesforce','Salesforce','crm','sf_id'),('tix','Ticketing','ticketing','plain'),('tix2','Ticketing 2','ticketing','plain');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS tix FROM core.source_system WHERE code = 'tix' \gset
SELECT source_system_id AS tix2 FROM core.source_system WHERE code = 'tix2' \gset

\echo ######## S2 cost entries: no session setting can mark a cost superseded
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by)
  VALUES (gen_random_uuid(),'license','2026-01-01','2026-02-01',100,'USD','t') RETURNING cost_entry_id AS ce1 \gset
SELECT set_config('cem.in_supersede', '1', false);       -- the reviewers' bypass: authorize the guard from the session
\echo 'EXPECT: refused both with and without the setting; the cost stays visible'
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET is_superseded = true WHERE cost_entry_id = %s', :ce1))
         LIKE 'P0001 a cost entry is superseded only by inserting its superseding row%' AS ok_hide_without_replacement_refused;
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET amount = 1 WHERE cost_entry_id = %s', :ce1))
         LIKE 'P0001 cost entries are immutable%' AS ok_edit_refused_with_setting_on;
SELECT set_config('cem.in_supersede', '', false);
SELECT is_superseded AS superseded_after_refusals FROM fin.cost_entry WHERE cost_entry_id = :ce1;
\echo 'EXPECT: a real correction marks the old row (AFTER INSERT trigger), the new row stays current, undoing is refused'
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by,supersedes_entry_id)
  VALUES (gen_random_uuid(),'license','2026-01-01','2026-02-01',120,'USD','t',:ce1) RETURNING cost_entry_id AS ce2 \gset
SELECT (SELECT is_superseded FROM fin.cost_entry WHERE cost_entry_id = :ce1) AS ok_old_marked,
       (SELECT NOT is_superseded FROM fin.cost_entry WHERE cost_entry_id = :ce2) AS ok_new_current;
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET is_superseded = false WHERE cost_entry_id = %s', :ce1))
         LIKE 'P0001 cost entries are immutable%' AS ok_unhide_refused;
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET is_superseded = true WHERE cost_entry_id = %s', :ce2))
         LIKE 'P0001 a cost entry is superseded only by inserting its superseding row%' AS ok_second_hide_refused;
SELECT pg_get_functiondef('fin.cost_entry_guard'::regproc) NOT LIKE '%in_supersede%' AS ok_setting_gone_from_guard,
       count(*) = 0 AS ok_no_setting_in_any_function
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname IN ('core','fin','landing','summary') AND p.prokind = 'f'
  AND (pg_get_functiondef(p.oid) LIKE '%cem.in_supersede%' OR pg_get_functiondef(p.oid) LIKE '%cem.in_merge%'
       OR pg_get_functiondef(p.oid) LIKE '%cem.chain_walk%');

\echo ######## S2 merges: no session setting can mark a customer merged, nor stamp an override as a merge
INSERT INTO core.customer (display_name) VALUES ('S2 survivor'),('S2 dup'),('S2 other') ;
SELECT customer_id AS ms FROM core.customer WHERE display_name = 'S2 survivor' \gset
SELECT customer_id AS md FROM core.customer WHERE display_name = 'S2 dup' \gset
SELECT customer_id AS mo FROM core.customer WHERE display_name = 'S2 other' \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('S2 child', :md) RETURNING customer_id AS mc \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S2-ID','active') RETURNING source_identity_id AS s2i \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:s2i,:md,'manual',1,'confirmed','t','2020-01-01');
SELECT set_config('cem.in_merge', '1', false);           -- the reviewers' bypass
\echo 'EXPECT: refused while a current link or a child customer still points at the customer, setting or not'
SELECT pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :mo, :md))
         LIKE 'P0001 use core.merge_customer() to merge customers%' AS ok_mark_with_link_refused;
SELECT pg_temp.err(format('UPDATE core.identity_link SET valid_to = now() WHERE source_identity_id = %s; UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :s2i, :mo, :md))
         LIKE 'P0001 use core.merge_customer() to merge customers%' AS ok_statement_pair_refused_while_child_remains;
SELECT count(*) AS current_links_of_the_duplicate FROM core.identity_link WHERE customer_id = :md AND valid_to IS NULL;
\echo 'EXPECT: a steward override written while the setting is on is a steward override'
UPDATE core.customer SET parent_is_overridden = true, override_parent_customer_id = :mo WHERE customer_id = :mc;
SELECT parent_override_origin = 'steward' AS ok_origin_not_forged FROM core.customer WHERE customer_id = :mc;
UPDATE core.customer SET parent_is_overridden = false, override_parent_customer_id = NULL WHERE customer_id = :mc;
SELECT set_config('cem.in_merge', '', false);
\echo 'EXPECT: the real merge still works, leaves nothing current behind, and the mark is accepted last'
SELECT core.merge_customer(:md, :ms, 'steward') \gset
SELECT (SELECT merged_into_customer_id = :ms FROM core.customer WHERE customer_id = :md) AS ok_merged,
       (SELECT count(*) = 0 FROM core.identity_link WHERE customer_id = :md AND valid_to IS NULL) AS ok_no_current_link_left,
       (SELECT parent_customer_id = :ms FROM core.customer WHERE customer_id = :mc) AS ok_child_moved;
SELECT pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = NULL WHERE customer_id = %s', :md))
         LIKE 'P0001 a merge is never undone or redirected%' AS ok_unmerge_refused,
       pg_temp.err(format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :mo, :md))
         LIKE 'P0001 a merge is never undone or redirected%' AS ok_redirect_refused;

\echo ######## S2 follow-up: a merge-origin override of a child survives the move to the survivor and still gives way to Salesforce
INSERT INTO core.customer (display_name) VALUES ('OV top'),('OV top2'),('OV dup'),('OV surv');
SELECT customer_id AS ovt FROM core.customer WHERE display_name = 'OV top' \gset
SELECT customer_id AS ovt2 FROM core.customer WHERE display_name = 'OV top2' \gset
SELECT customer_id AS ovd FROM core.customer WHERE display_name = 'OV dup' \gset
SELECT customer_id AS ovs FROM core.customer WHERE display_name = 'OV surv' \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('OV kid', :ovd) RETURNING customer_id AS ovk \gset
UPDATE core.customer SET parent_is_overridden = true, override_parent_customer_id = :ovt, parent_override_origin = 'merge' WHERE customer_id = :ovk;
SELECT core.merge_customer(:ovd, :ovs, 'steward') \gset
SELECT source_parent_customer_id = :ovs AS ok_source_parent_moved, parent_override_origin = 'merge' AS ok_origin_kept,
       parent_is_overridden AS ok_override_kept, parent_customer_id = :ovt AS ok_parent_unchanged
FROM core.customer WHERE customer_id = :ovk;
UPDATE core.customer SET source_parent_customer_id = :ovt2 WHERE customer_id = :ovk;
SELECT NOT parent_is_overridden AS ok_gave_way, parent_customer_id = :ovt2 AS ok_follows_salesforce
FROM core.customer WHERE customer_id = :ovk;

\echo ######## S3 link status moves one way: proposed -> confirmed or rejected
INSERT INTO core.customer (display_name) VALUES ('S3 A');
SELECT customer_id AS s3c FROM core.customer WHERE display_name = 'S3 A' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S3-ID','active') RETURNING source_identity_id AS s3i \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:s3i,:s3c,'manual',1,'confirmed','t','2023-01-01') RETURNING identity_link_id AS s3l \gset
\echo 'EXPECT: the reviewers sequence confirmed -> proposed -> re-dated -> confirmed is refused at its first step'
SELECT pg_temp.err(format($q$DO $d$ BEGIN
    UPDATE core.identity_link SET link_status = 'proposed' WHERE identity_link_id = %1$s;
    UPDATE core.identity_link SET valid_from = '2020-01-01' WHERE identity_link_id = %1$s;
    UPDATE core.identity_link SET link_status = 'confirmed' WHERE identity_link_id = %1$s;
  END $d$$q$, :s3l)) LIKE 'P0001 a confirmed link stays confirmed%' AS ok_back_to_proposed_refused;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET link_status = 'rejected' WHERE identity_link_id = %s$q$, :s3l))
         LIKE 'P0001 a confirmed link stays confirmed%' AS ok_confirmed_to_rejected_refused;
SELECT pg_temp.err(format($q$DO $d$ BEGIN
    UPDATE core.identity_link SET valid_to = '2024-01-01' WHERE identity_link_id = %1$s;
    UPDATE core.identity_link SET link_status = 'rejected' WHERE identity_link_id = %1$s;
  END $d$$q$, :s3l)) LIKE 'P0001 a confirmed link stays confirmed%' AS ok_ended_then_rejected_refused;
SELECT link_status, valid_from, valid_to
FROM core.identity_link WHERE identity_link_id = :s3l;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET valid_from = '2020-01-01' WHERE identity_link_id = %s$q$, :s3l))
         LIKE 'P0001 a link''s start moves only while it is a proposal%' AS ok_confirmed_start_frozen;
\echo 'EXPECT: a proposal may be re-dated, confirmed (re-dated in the same update) or rejected; rejected is final'
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S3-ID2','active') RETURNING source_identity_id AS s3j \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, valid_from)
  VALUES (:s3j,:s3c,'name_suggested',0.5,'2023-06-01') RETURNING identity_link_id AS s3p \gset
UPDATE core.identity_link SET valid_from = '2023-05-01' WHERE identity_link_id = :s3p;
UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 't', valid_from = '2023-04-01' WHERE identity_link_id = :s3p;
SELECT link_status = 'confirmed' AND valid_from = '2023-04-01' AS ok_proposal_redated_and_confirmed
FROM core.identity_link WHERE identity_link_id = :s3p;
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S3-ID3','active') RETURNING source_identity_id AS s3k \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence)
  VALUES (:s3k,:s3c,'name_suggested',0.5) RETURNING identity_link_id AS s3r \gset
UPDATE core.identity_link SET link_status = 'rejected', decided_by = 't' WHERE identity_link_id = :s3r;
SELECT link_status = 'rejected' AS ok_proposal_rejected FROM core.identity_link WHERE identity_link_id = :s3r;
SELECT pg_temp.err(format($q$UPDATE core.identity_link SET link_status = 'proposed' WHERE identity_link_id = %s$q$, :s3r))
         LIKE 'P0001 a rejected link stays rejected%' AS ok_rejected_to_proposed_refused,
       pg_temp.err(format($q$UPDATE core.identity_link SET link_status = 'confirmed', valid_from = '2020-01-01' WHERE identity_link_id = %s$q$, :s3r))
         LIKE 'P0001 a rejected link stays rejected%' AS ok_rejected_to_confirmed_refused;

\echo ######## S4 TRUNCATE refused on the identity links and on the landing change history, partitions included
SELECT pg_temp.err('TRUNCATE core.identity_link') LIKE 'P0001 core.identity_link is never truncated' AS ok_identity_link_refused;
SELECT pg_temp.err('TRUNCATE landing.source_record') LIKE 'P0001 landing.source_record is never truncated' AS ok_source_record_refused;
SELECT format('landing.source_record_%s', extract(year FROM core.utc_today())::int) AS cur_part \gset
SELECT pg_temp.err('TRUNCATE ' || :'cur_part') LIKE 'P0001 landing.source_record_____ is never truncated' AS ok_existing_partition_refused;
SET client_min_messages = warning;       -- the cascade names a dozen tables in NOTICEs
SELECT pg_temp.err('TRUNCATE core.source_identity CASCADE') LIKE 'P0001 % is never truncated' AS ok_cascade_reaches_the_guard;
RESET client_min_messages;
SELECT core.ensure_year_partitions('landing.source_record', 2090, 1) = 1 AS ok_new_partition_made;
SELECT pg_temp.err('TRUNCATE landing.source_record_2090') LIKE 'P0001 landing.source_record_2090 is never truncated' AS ok_new_partition_refused;
DROP TABLE landing.source_record_2090;
SELECT count(*) = 0 AS ok_every_partition_has_the_trigger
FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'landing.source_record'::regclass
  AND NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = c.oid AND t.tgname = 'no_truncate' AND t.tgenabled <> 'D');

\echo ######## S5 every URL column holds NULL or an http(s) URL
SELECT count(*) = 9 AS ok_nine_url_columns,
       count(*) FILTER (WHERE EXISTS (
         SELECT 1 FROM pg_constraint k
         WHERE k.conrelid = c.oid AND k.contype = 'c'
           AND pg_get_constraintdef(k.oid) LIKE '%' || a.attname || '%~*%^https?://%')) = count(*) AS ok_each_checked
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE a.attname IN ('source_url','record_url_template') AND NOT a.attisdropped AND c.relkind IN ('r','p')
  AND NOT c.relispartition AND n.nspname IN ('core','fin','landing','summary');
SELECT pg_temp.err($q$INSERT INTO core.source_system (code,name,domain,record_url_template) VALUES ('u1','U','crm','javascript:alert(1)//{key}')$q$)
         LIKE '23514 %' AS ok_template_javascript_refused,
       pg_temp.err($q$INSERT INTO core.source_system (code,name,domain,record_url_template) VALUES ('u2','U','crm','data:text/html,x')$q$)
         LIKE '23514 %' AS ok_template_data_refused,
       pg_temp.err($q$INSERT INTO core.source_system (code,name,domain,record_url_template) VALUES ('u3','U','crm','HTTPS://x.example/{key}')$q$) = 'none' AS ok_template_https_upper_allowed,
       pg_temp.err($q$INSERT INTO core.source_system (code,name,domain,record_url_template) VALUES ('u4','U','crm',NULL)$q$) = 'none' AS ok_template_null_allowed;
SELECT pg_temp.err(format($q$INSERT INTO core.source_identity (source_system_id,source_key,source_url) VALUES (%s,'U-1','javascript:alert(1)')$q$, :tix))
         LIKE '23514 %' AS ok_identity_javascript_refused,
       pg_temp.err(format($q$INSERT INTO core.source_identity (source_system_id,source_key,source_url) VALUES (%s,'U-2',' https://x')$q$, :tix))
         LIKE '23514 %' AS ok_leading_space_refused,
       pg_temp.err(format($q$INSERT INTO core.source_identity (source_system_id,source_key,source_url) VALUES (%s,'U-3','http://x.example/a?b=1')$q$, :tix)) = 'none' AS ok_http_allowed;

\echo ######## S6 audit on the curated and money tables
CREATE FUNCTION pg_temp.audits(p_table text) RETURNS bigint LANGUAGE sql AS $$
  SELECT (SELECT count(*) FROM core.audit_log WHERE table_name = p_table)
       + (SELECT count(*) FROM fin.audit_log WHERE table_name = p_table) $$;
INSERT INTO core.source_system (code,name,domain) VALUES ('s6a','S6A','crm');
SELECT source_system_id AS s6a FROM core.source_system WHERE code = 's6a' \gset
INSERT INTO core.shared_key_rule (source_system_a, source_system_b) VALUES (:tix, :tix2);
UPDATE core.shared_key_rule SET note = 'changed' WHERE source_system_a = :tix;
SELECT pg_temp.audits('core.shared_key_rule') = 2 AS ok_shared_key_rule_audited,
       (SELECT row_pk FROM core.audit_log WHERE table_name = 'core.shared_key_rule' ORDER BY audit_id LIMIT 1) = :tix || '|' || :tix2 AS ok_composite_key_in_row_pk;
SELECT pg_temp.audits('core.unit_conversion') AS uc_before \gset
INSERT INTO core.unit_conversion (from_unit_code, to_unit_code, factor) VALUES ('endpoint','server',1);
UPDATE core.unit_conversion SET factor = 2 WHERE from_unit_code = 'endpoint' AND to_unit_code = 'server';
SELECT pg_temp.audits('core.unit_conversion') - :uc_before = 2 AS ok_unit_conversion_audited;
INSERT INTO core.sku (source_system_id, sku_code) VALUES (:tix,'S6-SKU') RETURNING sku_id AS s6s \gset
UPDATE core.sku SET name = 'loader rename' WHERE sku_id = :s6s;
SELECT pg_temp.audits('core.sku') = 0 AS ok_sku_loader_refresh_not_audited;
UPDATE core.sku SET is_ignored = true WHERE sku_id = :s6s;
SELECT pg_temp.audits('core.sku') = 1 AS ok_sku_steward_change_audited;
INSERT INTO core.team (code, name) VALUES ('s6t','S6 team') RETURNING team_id AS s6t \gset
INSERT INTO core.assignee (source_system_id, source_key) VALUES (:tix,'S6-A') RETURNING assignee_id AS s6as \gset
UPDATE core.assignee SET display_name = 'loader rename' WHERE assignee_id = :s6as;
SELECT pg_temp.audits('core.assignee') = 0 AS ok_assignee_loader_refresh_not_audited;
UPDATE core.assignee SET team_id = :s6t WHERE assignee_id = :s6as;
SELECT pg_temp.audits('core.assignee') = 1 AS ok_assignee_team_change_audited;
INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) VALUES (:tix,'S6 sla','time_to_resolve',3600) RETURNING sla_policy_id AS s6p \gset
UPDATE core.sla_policy SET target_seconds = 7200 WHERE sla_policy_id = :s6p;
SELECT pg_temp.audits('core.sla_policy') = 2 AS ok_sla_policy_audited;
INSERT INTO fin.fx_rate VALUES ('EUR','2026-01-01',1.1);
UPDATE fin.fx_rate SET rate_to_usd = 1.2 WHERE currency = 'EUR';
SELECT pg_temp.audits('fin.fx_rate') = 2 AS ok_fx_rate_audited,
       (SELECT row_pk FROM fin.audit_log WHERE table_name = 'fin.fx_rate' ORDER BY audit_id LIMIT 1) = 'EUR|2026-01-01' AS ok_fx_composite_key;
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S6-ID','active') RETURNING source_identity_id AS s6i \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id) VALUES (:tix,'S6-D',:s6i) RETURNING deal_id AS s6d \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity) VALUES (:s6d,:tix,'S6-L',:s6s,1) RETURNING sold_line_id AS s6l \gset
INSERT INTO fin.sold_line_price (sold_line_id, currency, total_amount, amount_basis) VALUES (:s6l,'USD',100,'annual');
UPDATE fin.sold_line_price SET total_amount = 150 WHERE sold_line_id = :s6l;
SELECT pg_temp.audits('fin.sold_line_price') = 2 AS ok_sold_line_price_audited,
       (SELECT after_row ->> 'total_amount' FROM fin.audit_log WHERE table_name = 'fin.sold_line_price' ORDER BY audit_id DESC LIMIT 1) = '150.00' AS ok_after_image_kept;

\echo ######## E1 merging a duplicate that sits inside the subtree of the survivor
INSERT INTO core.customer (display_name) VALUES ('E1 top');
SELECT customer_id AS e1t FROM core.customer WHERE display_name = 'E1 top' \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('E1 child', :e1t) RETURNING customer_id AS e1c \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('E1 grandchild', :e1c) RETURNING customer_id AS e1g \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('E1 great', :e1g) RETURNING customer_id AS e1x \gset
\echo 'EXPECT: the child duplicate merges into its top-level ancestor; its own child moves up; the survivor stays top level'
SELECT core.merge_customer(:e1c, :e1t, 'steward') \gset
SELECT (SELECT merged_into_customer_id = :e1t FROM core.customer WHERE customer_id = :e1c) AS ok_child_merged,
       (SELECT parent_customer_id IS NULL AND NOT parent_is_overridden FROM core.customer WHERE customer_id = :e1t) AS ok_survivor_stays_top,
       (SELECT parent_customer_id = :e1t FROM core.customer WHERE customer_id = :e1g) AS ok_grandchild_moved_up;
\echo 'EXPECT: a grandchild duplicate merges into the top-level ancestor too'
SELECT core.merge_customer(:e1g, :e1t, 'steward') \gset
SELECT (SELECT merged_into_customer_id = :e1t FROM core.customer WHERE customer_id = :e1g) AS ok_grandchild_merged,
       (SELECT parent_customer_id IS NULL FROM core.customer WHERE customer_id = :e1t) AS ok_still_top,
       (SELECT parent_customer_id = :e1t FROM core.customer WHERE customer_id = :e1x) AS ok_great_moved_up;
\echo 'EXPECT: the old lift still happens when the survivor is under the duplicate'
INSERT INTO core.customer (display_name) VALUES ('E1 root');
SELECT customer_id AS e1r FROM core.customer WHERE display_name = 'E1 root' \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('E1 dup', :e1r) RETURNING customer_id AS e1d \gset
INSERT INTO core.customer (display_name, source_parent_customer_id) VALUES ('E1 surv', :e1d) RETURNING customer_id AS e1s \gset
SELECT core.merge_customer(:e1d, :e1s, 'steward') \gset
SELECT parent_customer_id = :e1r AS ok_survivor_lifted, parent_override_origin = 'merge' AS ok_lift_is_merge_origin
FROM core.customer WHERE customer_id = :e1s;

\echo ######## E13 merging a customer whose link starts in the future
INSERT INTO core.customer (display_name) VALUES ('E13 dup'),('E13 surv');
SELECT customer_id AS e13d FROM core.customer WHERE display_name = 'E13 dup' \gset
SELECT customer_id AS e13s FROM core.customer WHERE display_name = 'E13 surv' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'E13-ID','active') RETURNING source_identity_id AS e13i \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'E13-ID2','active') RETURNING source_identity_id AS e13j \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:e13i,:e13d,'manual',1,'confirmed','t', now() + interval '10 days'),
         (:e13j,:e13d,'manual',1,'confirmed','t', now() - interval '10 days');
SELECT core.merge_customer(:e13d, :e13s, 'steward') \gset
SELECT (SELECT merged_into_customer_id = :e13s FROM core.customer WHERE customer_id = :e13d) AS ok_merged_despite_future_link;
SELECT o.valid_to > o.valid_from AS ok_old_link_ends_after_its_start,
       n.valid_from = o.valid_to AS ok_new_link_continues_it,
       n.valid_to IS NULL AS ok_new_link_open
FROM core.identity_link o JOIN core.identity_link n ON n.source_identity_id = o.source_identity_id AND n.customer_id = :e13s
WHERE o.source_identity_id = :e13i AND o.customer_id = :e13d;
SELECT o.valid_to <= clock_timestamp() AS ok_started_link_ends_now
FROM core.identity_link o WHERE o.source_identity_id = :e13j AND o.customer_id = :e13d;

\echo ######## E7 Salesforce ids compare as lower(sf_id18(id)) on both sides
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES
  (:sf,'001000000000001AAA','active'),   -- 18 characters, upper case
  (:sf,'001Ab000000abcD','active'),      -- stored as 15 characters (a loader slip)
  (:sf,'001ab000000abcd','active'),      -- another 15-character id: differs from the one above only by case
  (:tix2,'001ab000000abcd','active');    -- the same text in a non-Salesforce system
SELECT source_identity_id AS e7a FROM core.source_identity WHERE source_system_id = :sf AND source_key = '001000000000001AAA' \gset
SELECT source_identity_id AS e7b FROM core.source_identity WHERE source_system_id = :sf AND source_key = '001Ab000000abcD' \gset
SELECT source_identity_id AS e7c FROM core.source_identity WHERE source_system_id = :sf AND source_key = '001ab000000abcd' \gset
SELECT core.sf_id18('001Ab000000abcD') <> core.sf_id18('001ab000000abcd') AS ok_checksums_keep_15_char_ids_apart;
\echo 'EXPECT: lookup finds a stored 15-character key typed exactly, and by its 18-character form in any case; case-only twins stay apart'
SELECT (SELECT count(*) FROM core.lookup_by_any_id('001Ab000000abcD') WHERE matched_input AND source_key = '001Ab000000abcD') = 1 AS ok_15_exact,
       (SELECT count(*) FROM core.lookup_by_any_id('001Ab000000abcD') WHERE matched_input AND source_system = 'salesforce') = 1 AS ok_15_exact_no_twin,
       (SELECT count(*) FROM core.lookup_by_any_id(lower(core.sf_id18('001Ab000000abcD'))) WHERE matched_input AND source_key = '001Ab000000abcD') = 1 AS ok_15_by_lower_18,
       (SELECT count(*) FROM core.lookup_by_any_id(upper(core.sf_id18('001Ab000000abcD'))) WHERE matched_input AND source_key = '001Ab000000abcD') = 1 AS ok_15_by_upper_18,
       (SELECT count(*) FROM core.lookup_by_any_id('001ab000000abcd') WHERE matched_input) >= 1 AS ok_other_15,
       (SELECT count(*) FROM core.lookup_by_any_id('001ab000000abcd') WHERE matched_input AND source_system = 'salesforce') = 1 AS ok_other_15_one_salesforce_hit;
SELECT (SELECT count(*) FROM core.lookup_by_any_id('001000000000001aaa') WHERE matched_input AND source_key = '001000000000001AAA') = 1 AS ok_18_in_other_case,
       (SELECT count(*) FROM core.lookup_by_any_id('001000000000001AAA') WHERE matched_input AND source_key = '001000000000001AAA') = 1 AS ok_18_exact;
\echo 'EXPECT: the shared-key edge meets a lower-cased 18-character key and a stored 15-character key; case-only twins get no edge'
INSERT INTO core.shared_key_rule (source_system_a, source_system_b, key_is_salesforce_id) VALUES (:sf, :tix, true);
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES
  (:tix,'001000000000001aaa','active'),                       -- the 18-character id of e7a, lower-cased
  (:tix, lower(core.sf_id18('001Ab000000abcD')),'active');    -- the 18-character id of e7b, lower-cased
SELECT source_identity_id AS e7t1 FROM core.source_identity WHERE source_system_id = :tix AND source_key = '001000000000001aaa' \gset
SELECT source_identity_id AS e7t2 FROM core.source_identity WHERE source_system_id = :tix AND source_key = lower(core.sf_id18('001Ab000000abcD')) \gset
SELECT EXISTS (SELECT 1 FROM core.v_identity_edge WHERE a = :e7a AND b = :e7t1) AS ok_lowercase_18_edge,
       EXISTS (SELECT 1 FROM core.v_identity_edge WHERE a = :e7b AND b = :e7t2) AS ok_stored_15_edge,
       NOT EXISTS (SELECT 1 FROM core.v_identity_edge WHERE a = :e7c AND b = :e7t2) AS ok_case_only_twin_no_edge,
       NOT EXISTS (SELECT 1 FROM core.v_identity_edge WHERE a = :e7b AND b = :e7t1) AS ok_unrelated_no_edge;
\echo 'EXPECT: an index serves the Salesforce comparison in the lookup'
SET enable_seqscan = off;
SELECT pg_temp.plan($q$SELECT si.source_identity_id FROM core.source_identity si
  WHERE lower(core.sf_id18(si.source_key)) = lower(core.sf_id18('001Ab000000abcD'))$q$) LIKE '%source_identity_sfkey_idx%' AS ok_index_serves_salesforce_comparison;
RESET enable_seqscan;

\echo ######## Chain propagation does not depend on a session setting and does not re-walk its own updates
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:tix,'L1','2026-01-01'),(:tix,'L2','2026-01-02');
SELECT ticket_id AS l1 FROM core.ticket WHERE source_key = 'L1' \gset
SELECT ticket_id AS l2 FROM core.ticket WHERE source_key = 'L2' \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (:tix2,'N0','2026-02-01',:l1) RETURNING ticket_id AS n0 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (:tix,'N1','2026-02-02',:n0) RETURNING ticket_id AS n1 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (:tix2,'N2','2026-02-03',:n1) RETURNING ticket_id AS n2 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (:tix,'N3','2026-02-04',:n2) RETURNING ticket_id AS n3 \gset
INSERT INTO core.ticket (source_system_id, source_key, opened_at, migrated_from_ticket_id) VALUES (:tix2,'N4','2026-02-05',:n3) RETURNING ticket_id AS n4 \gset
SELECT chain_root_ticket_id = :l1 AND chain_depth = 5 AS ok_chain_built FROM core.ticket WHERE ticket_id = :n4;
BEGIN;
SELECT set_config('cem.chain_walk', 'on', false);       -- the old guard would have skipped the walk when this was on
SELECT coalesce(n_tup_upd, 0) AS upd_before FROM pg_stat_xact_user_tables WHERE relid = 'core.ticket'::regclass \gset
UPDATE core.ticket SET migrated_from_ticket_id = :l2 WHERE ticket_id = :n0;
SELECT coalesce(n_tup_upd, 0) - :upd_before AS ticket_updates FROM pg_stat_xact_user_tables WHERE relid = 'core.ticket'::regclass \gset
SELECT :ticket_updates = 5 AS ok_five_updates_for_five_tickets;
SELECT bool_and(chain_root_ticket_id = :l2) AS ok_roots_follow,
       (SELECT chain_depth FROM core.ticket WHERE ticket_id = :n0) = 1 AND (SELECT chain_depth FROM core.ticket WHERE ticket_id = :n4) = 5 AS ok_depths_correct
FROM core.ticket WHERE ticket_id IN (:n0, :n1, :n2, :n3, :n4);
SELECT set_config('cem.chain_walk', '', false);
ROLLBACK;
\echo END_OF_SCRIPT
