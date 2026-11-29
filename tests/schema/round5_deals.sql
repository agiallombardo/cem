-- Round 5 (deals, contracts and the bundle rule): E14, B5, B6, B7.
-- Run against a fresh database loaded with the current schema, session in UTC:
--   podman exec -i -e PGOPTIONS='-c timezone=UTC' dbarch-pgtest psql -U postgres -d <db> -X -q < round5_deals.sql
-- Everything runs in one transaction that is rolled back. Every "ok_*" column must be t.
\set ON_ERROR_STOP 1
\set VERBOSITY terse
BEGIN;
INSERT INTO core.source_system (code,name,domain) VALUES ('salesforce','SF','crm');
SELECT source_system_id AS sf FROM core.source_system WHERE code='salesforce' \gset
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,'offA','offA' FROM core.product_family;
SELECT offering_id AS oa FROM core.offering WHERE code='offA' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'BUNDLE',true),(:sf,'BUNDLE_R2',true),(:sf,'PLAIN',false),(:sf,'PLAIN_R2',false);
SELECT sku_id AS bu  FROM core.sku WHERE sku_code='BUNDLE' \gset
SELECT sku_id AS bu2 FROM core.sku WHERE sku_code='BUNDLE_R2' \gset
SELECT sku_id AS pl  FROM core.sku WHERE sku_code='PLAIN' \gset
SELECT sku_id AS pl2 FROM core.sku WHERE sku_code='PLAIN_R2' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, quantity_ratio, decided_by) VALUES
 (:bu,:oa,'inherit',NULL,'t'),(:pl,:oa,'inherit',NULL,'t'),(:bu2,:oa,'ratio',2,'t'),(:pl2,:oa,'ratio',2,'t');
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','Acme','active')
  RETURNING source_identity_id AS i1 \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000002AAA','Beta','active')
  RETURNING source_identity_id AS i2 \gset

\echo
\echo ######## E14 a line whose end is before its (fallback) start
\echo 'EXPECT ok_* t: both deals with such a line are listed as ends_before_start; the lone bad line makes no contract; the add-on bad line does not stretch its parent contract; a good deal is not flagged'
-- E14_ALONE: its only line has no start (so it starts on the close date 2026-06-01) and ends 2026-03-01
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'E14_ALONE',:i1,'won','2026-06-01')
  RETURNING deal_id AS e1 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:e1,:sf,'E14_ALONE_L',:pl,10,NULL,'2026-03-01');
-- parent contract ends 2026-02-28; its add-on's only line starts 2026-09-01 (close date) and ends 2026-06-01
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'E14_PARENT',:i1,'won','2026-01-01')
  RETURNING deal_id AS ep \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:ep,:sf,'E14_PARENT_L',:pl,10,'2026-01-01','2026-02-28');
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date, parent_deal_id) VALUES (:sf,'E14_ADDON',:i1,'expansion','won','2026-09-01',:ep)
  RETURNING deal_id AS ea \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES (:ea,:sf,'E14_ADDON_L',:pl,5,NULL,'2026-06-01');
SELECT (SELECT count(*) FROM core.v_deal_review WHERE deal_id = :e1 AND reason = 'ends_before_start') = 1 AS ok_alone_listed,
       (SELECT count(*) FROM core.v_deal_review WHERE deal_id = :ea AND reason = 'ends_before_start') = 1 AS ok_addon_listed,
       (SELECT count(*) FROM core.v_contract WHERE deal_id = :e1) = 0 AS ok_no_contract_from_bad_line,
       (SELECT term_end FROM core.v_contract WHERE deal_id = :ep) = DATE '2026-02-28' AS ok_term_end_ignores_bad_line,
       (SELECT term_start FROM core.v_contract WHERE deal_id = :ep) = DATE '2026-01-01' AS ok_term_start_ignores_bad_line,
       (SELECT count(*) FROM core.v_deal_review WHERE deal_id = :ep AND reason = 'ends_before_start') = 0 AS ok_good_deal_not_flagged;

\echo
\echo ######## B5 a deal whose parent is deleted or not won is unattached
\echo 'EXPECT ok_* t: the add-on of a deleted parent and of an open parent are contracts of their own and listed; the add-on of a live won parent is neither; a won leaf under an open middle deal is not counted into the grandparent'
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES
  (:sf,'B5_LIVE',:i1,'won','2026-01-01'),(:sf,'B5_DEL',:i1,'won','2026-01-01'),(:sf,'B5_OPEN',:i1,'open','2026-01-01'),(:sf,'B5_GRAND',:i1,'won','2026-01-01');
SELECT deal_id AS plive FROM core.deal WHERE source_key='B5_LIVE' \gset
SELECT deal_id AS pdel  FROM core.deal WHERE source_key='B5_DEL' \gset
SELECT deal_id AS popen FROM core.deal WHERE source_key='B5_OPEN' \gset
SELECT deal_id AS pg    FROM core.deal WHERE source_key='B5_GRAND' \gset
UPDATE core.deal SET source_deleted_at = now() WHERE deal_id = :pdel;
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date, parent_deal_id) VALUES
  (:sf,'B5_A_LIVE',:i1,'expansion','won','2026-02-01',:plive),
  (:sf,'B5_A_DEL',:i1,'expansion','won','2026-02-01',:pdel),
  (:sf,'B5_A_OPEN',:i1,'amendment','won','2026-02-01',:popen);
SELECT deal_id AS alive FROM core.deal WHERE source_key='B5_A_LIVE' \gset
SELECT deal_id AS adel  FROM core.deal WHERE source_key='B5_A_DEL' \gset
SELECT deal_id AS aopen FROM core.deal WHERE source_key='B5_A_OPEN' \gset
-- grandparent -> open middle -> won leaf
UPDATE core.deal SET parent_deal_id = :pg WHERE deal_id = :popen;
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, close_date, parent_deal_id) VALUES (:sf,'B5_LEAF',:i1,'expansion','won','2026-03-01',:popen);
SELECT deal_id AS leaf FROM core.deal WHERE source_key='B5_LEAF' \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date)
SELECT d.deal_id, :sf, 'L_' || d.source_key, :pl, 10, d.close_date,
       CASE d.source_key WHEN 'B5_GRAND' THEN DATE '2026-06-30' WHEN 'B5_LEAF' THEN DATE '2027-12-31' ELSE DATE '2026-12-31' END
FROM core.deal d WHERE d.source_key LIKE 'B5\_%';
SELECT (SELECT count(*) FROM core.v_contract WHERE deal_id = :adel) = 1 AS ok_deleted_parent_addon_is_contract,
       (SELECT count(*) FROM core.v_deal_unattached WHERE deal_id = :adel) = 1 AS ok_deleted_parent_addon_listed,
       (SELECT count(*) FROM core.v_contract WHERE deal_id = :aopen) = 1 AS ok_open_parent_addon_is_contract,
       (SELECT count(*) FROM core.v_deal_unattached WHERE deal_id = :aopen) = 1 AS ok_open_parent_addon_listed,
       (SELECT count(*) FROM core.v_contract WHERE deal_id = :alive) = 0 AS ok_live_parent_addon_not_contract,
       (SELECT count(*) FROM core.v_deal_unattached WHERE deal_id = :alive) = 0 AS ok_live_parent_addon_not_listed,
       (SELECT count(*) FROM core.v_contract WHERE deal_id = :leaf) = 1 AS ok_leaf_under_open_is_contract,
       (SELECT term_end FROM core.v_contract WHERE deal_id = :pg) = DATE '2026-06-30' AS ok_leaf_not_in_grandparent_term,
       (SELECT term_end FROM core.v_contract WHERE deal_id = :plive) = DATE '2026-12-31' AS ok_live_parent_term_unchanged;

\echo
\echo ######## B6 a mismatch that begins when a line ends is listed
\echo 'EXPECT ok_* t: bundle 100 all year against lines 40 Jan-Jun plus 60 Jan-Dec is 100 against 60 from Jul 1 and is flagged; the control deal that adds a 40 line from Jul 1 is not'
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'B6',:i2,'won','2026-01-01'),(:sf,'B6_OK',:i2,'won','2026-01-01');
SELECT deal_id AS b6  FROM core.deal WHERE source_key='B6' \gset
SELECT deal_id AS b6k FROM core.deal WHERE source_key='B6_OK' \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES
  (:b6,:sf,'B6_B',:bu,100,'2026-01-01','2026-12-31'),
  (:b6,:sf,'B6_L1',:pl,40,'2026-01-01','2026-06-30'),
  (:b6,:sf,'B6_L2',:pl,60,'2026-01-01','2026-12-31'),
  (:b6k,:sf,'B6K_B',:bu,100,'2026-01-01','2026-12-31'),
  (:b6k,:sf,'B6K_L1',:pl,40,'2026-01-01','2026-06-30'),
  (:b6k,:sf,'B6K_L2',:pl,60,'2026-01-01','2026-12-31'),
  (:b6k,:sf,'B6K_L3',:pl,40,'2026-07-01','2026-12-31');
SELECT (SELECT needs_review FROM core.v_deal_offering WHERE deal_id = :b6 AND offering_id = :oa) AS ok_review_after_line_ends,
       NOT (SELECT needs_review FROM core.v_deal_offering WHERE deal_id = :b6k AND offering_id = :oa) AS ok_control_not_flagged,
       (SELECT count(*) FROM core.v_deal_review WHERE deal_id = :b6 AND reason = 'bundle_and_lines_differ') = 1 AS ok_listed;

\echo
\echo ######## B7 the "1 means not stated" test uses the typed quantity
\echo 'EXPECT ok_* t: a bundle typed 1 on a ratio-2 mapping against lines of 500 is not flagged and counts 500; typed 3 on that mapping against 500 is still flagged; a line typed 1 on a ratio-2 mapping against a bundle of 400 is not flagged and counts 400'
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000003AAA','Gamma','active')
  RETURNING source_identity_id AS i3 \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES
  (:sf,'B7_BUNDLE1',:i3,'won','2026-01-01'),(:sf,'B7_BUNDLE3',:i3,'won','2026-01-01'),(:sf,'B7_LINE1',:i3,'won','2026-01-01');
SELECT deal_id AS b71 FROM core.deal WHERE source_key='B7_BUNDLE1' \gset
SELECT deal_id AS b73 FROM core.deal WHERE source_key='B7_BUNDLE3' \gset
SELECT deal_id AS b7l FROM core.deal WHERE source_key='B7_LINE1' \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date) VALUES
  (:b71,:sf,'B71_B',:bu2,1,'2026-01-01','2026-12-31'),(:b71,:sf,'B71_L',:pl,500,'2026-01-01','2026-12-31'),
  (:b73,:sf,'B73_B',:bu2,3,'2026-01-01','2026-12-31'),(:b73,:sf,'B73_L',:pl,500,'2026-01-01','2026-12-31'),
  (:b7l,:sf,'B7L_B',:bu,400,'2026-01-01','2026-12-31'),(:b7l,:sf,'B7L_L',:pl2,1,'2026-01-01','2026-12-31');
SELECT NOT (SELECT needs_review FROM core.v_deal_offering WHERE deal_id = :b71) AS ok_bundle_typed_1_not_flagged,
       (SELECT counted_quantity FROM core.v_deal_offering WHERE deal_id = :b71) = 500 AS ok_bundle_typed_1_counts_lines,
       (SELECT needs_review FROM core.v_deal_offering WHERE deal_id = :b73) AS ok_bundle_typed_3_flagged,
       NOT (SELECT needs_review FROM core.v_deal_offering WHERE deal_id = :b7l) AS ok_line_typed_1_not_flagged,
       (SELECT counted_quantity FROM core.v_deal_offering WHERE deal_id = :b7l) = 400 AS ok_line_typed_1_counts_bundle;
\echo 'EXPECT ok_as_of_counts t: the dated function counts the same quantities (500 + 500 provisional + 400) on a day inside the term'
SELECT (SELECT sold_quantity FROM core.sold_quantity_as_of(DATE '2026-03-01') WHERE source_identity_id = :i3 AND offering_id = :oa) = 1400 AS ok_as_of_counts;
ROLLBACK;
\echo END_OF_SCRIPT
