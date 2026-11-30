-- Data for a database at revision 0006 (the upgrade tests of migration 0007). Run in ONE transaction.
-- Customers with a parent / child family and a merged one, systems with a cut-over for everyone and one for a
-- customer, identities with confirmed links and open proposals, a ticket migration chain, an alert in a partition,
-- a deal with a sold line, a superseded cost entry, revision-7 queue rows, day_state rows and load batches
-- (a failed backfill among them).
SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY';
SELECT set_config('cem.actor', 'seed', true);
INSERT INTO core.source_system (code, name, domain) VALUES
  ('s_old', 'Old ticketing', 'ticketing'), ('s_new', 'New ticketing', 'ticketing'), ('s_crm', 'CRM', 'crm');
UPDATE core.source_system SET successor_source_system_id = (SELECT source_system_id FROM core.source_system WHERE code = 's_new'),
  lifecycle = 'migrating_out', record_url_template = 'https://old.example/{key}'
 WHERE code = 's_old';
INSERT INTO core.customer (display_name) VALUES ('Parent Co'), ('Child Co'), ('Other Co'), ('Merged Co');
UPDATE core.customer SET source_parent_customer_id = (SELECT customer_id FROM core.customer WHERE display_name = 'Parent Co')
 WHERE display_name = 'Child Co';
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, source_name, source_url)
SELECT s.source_system_id, 'account', k.key, k.name, 'https://crm.example/' || k.key
FROM core.source_system s, (VALUES ('A1', 'Acct one'), ('A2', 'Acct two'), ('A3', 'Acct three')) k(key, name)
WHERE s.code IN ('s_old', 's_new', 's_crm');
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
SELECT i.source_identity_id, c.customer_id, 'manual', 1, 'confirmed', 'seed', '2025-01-01'
FROM core.source_identity i JOIN core.source_system s USING (source_system_id), core.customer c
WHERE (s.code, i.source_key, c.display_name) IN (('s_old', 'A1', 'Child Co'), ('s_new', 'A1', 'Child Co'), ('s_crm', 'A1', 'Child Co'),
                                                ('s_old', 'A2', 'Other Co'), ('s_new', 'A2', 'Other Co'));
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status)
SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.5, 'proposed'
FROM core.source_identity i JOIN core.source_system s USING (source_system_id), core.customer c
WHERE (s.code, i.source_key, c.display_name) IN (('s_crm', 'A2', 'Parent Co'), ('s_crm', 'A3', 'Other Co'));
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
SELECT o.source_system_id, n.source_system_id, 'ticket', NULL, '2026-03-01', 'seed'
FROM core.source_system o, core.source_system n WHERE o.code = 's_old' AND n.code = 's_new';
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
SELECT o.source_system_id, n.source_system_id, 'alert', c.customer_id, '2026-04-01', 'seed'
FROM core.source_system o, core.source_system n, core.customer c WHERE o.code = 's_old' AND n.code = 's_new' AND c.display_name = 'Child Co';

INSERT INTO core.ticket (source_system_id, source_key, source_url, source_identity_id, opened_at, norm_status)
SELECT s.source_system_id, 'T-100', 'https://old.example/T-100', i.source_identity_id, '2026-01-10', 'resolved'
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 's_old' AND i.source_key = 'A1';
INSERT INTO core.ticket (source_system_id, source_key, source_url, source_identity_id, opened_at, migrated_from_ticket_id, chain_depth)
SELECT s.source_system_id, 'T-200', 'https://new.example/T-200', i.source_identity_id, '2026-03-05',
       (SELECT ticket_id FROM core.ticket WHERE source_key = 'T-100'), 1
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 's_new' AND i.source_key = 'A1';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at)
SELECT s.source_system_id, 'T-300', NULL, '2026-05-05' FROM core.source_system s WHERE s.code = 's_new';
INSERT INTO core.alert (received_at, source_system_id, source_key, source_url, source_identity_id)
SELECT '2026-06-01 10:00', s.source_system_id, 'AL-1', 'https://old.example/AL-1', i.source_identity_id
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 's_new' AND i.source_key = 'A1';
INSERT INTO core.product_family (code, name) VALUES ('pf', 'Family');
INSERT INTO core.offering (product_family_id, code, name) SELECT product_family_id, 'off', 'Offering' FROM core.product_family;
INSERT INTO core.sku (source_system_id, sku_code, name) SELECT source_system_id, 'SKU-1', 'Sku one' FROM core.source_system WHERE code = 's_crm';
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, deal_type, norm_stage, source_url)
SELECT s.source_system_id, 'D-1', i.source_identity_id, 'new', 'won', 'https://crm.example/D-1'
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 's_crm' AND i.source_key = 'A1';
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, unit_code, source_url)
SELECT d.deal_id, d.source_system_id, 'L-1', k.sku_id, 10, 'endpoint', 'https://crm.example/L-1'
FROM core.deal d, core.sku k WHERE d.source_key = 'D-1' AND k.sku_code = 'SKU-1';
INSERT INTO fin.cost_entry (submission_id, cost_category, period_start, period_end, amount, currency, entered_by)
VALUES ('00000000-0000-0000-0000-000000000001', 'analyst_labor', '2026-01-01', '2026-01-31', 1000, 'USD', 'seed');
INSERT INTO fin.cost_entry (submission_id, cost_category, period_start, period_end, amount, currency, entered_by, supersedes_entry_id)
SELECT '00000000-0000-0000-0000-000000000002', 'analyst_labor', '2026-01-01', '2026-01-31', 1200, 'USD', 'seed', cost_entry_id
FROM fin.cost_entry WHERE submission_id = '00000000-0000-0000-0000-000000000001';
SELECT core.merge_customer((SELECT customer_id FROM core.customer WHERE display_name = 'Merged Co'),
                           (SELECT customer_id FROM core.customer WHERE display_name = 'Other Co'), 'seed');
-- old-style queue rows (revision 7): a day scope without an identity meant everyone
DELETE FROM summary.rebuild_queue;
INSERT INTO summary.rebuild_queue (scope, source_identity_id, customer_id, from_day, reason, processed_at) VALUES
  ('ticket_day', NULL, NULL, '2026-01-01', 'seed ticket open', NULL),
  ('ticket_day', NULL, NULL, '2026-01-02', 'seed ticket done', '2026-02-01'),
  ('alert_day',  NULL, NULL, '2026-02-01', 'seed alert open', NULL),
  ('all_sold',   NULL, NULL, NULL, 'seed all_sold', NULL),
  ('customer',   NULL, (SELECT min(customer_id) FROM core.customer), NULL, 'seed customer', NULL);
INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason)
SELECT 'ticket_day', min(source_identity_id), '2026-01-03', 'seed ticket identity' FROM core.source_identity;
INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
SELECT 'identity', min(source_identity_id), 'seed identity' FROM core.source_identity;
INSERT INTO summary.day_state (summary_table, day, status, completed_at) VALUES
  ('ticket_daily', '2026-01-03', 'complete', now()), ('ticket_daily', '2026-01-05', 'complete', now()),
  ('ticket_daily', '2026-01-02', 'building', NULL),
  ('alert_daily', '2026-02-01', 'complete', now()),
  ('customer_offering_daily', '2026-02-10', 'complete', now());
INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after)
SELECT source_system_id, 'account', 'feed', 'landing', interval '1 day', interval '2 days' FROM core.source_system WHERE code = 's_crm';
INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at, rows_received)
SELECT source_system_id, 'account', k, st, a::timestamptz, b::timestamptz, 5
FROM core.source_system, (VALUES
  ('delta', 'succeeded', now() - interval '2 hours', now() - interval '1 hour'),
  ('backfill', 'failed', now() - interval '50 minutes', now() - interval '40 minutes')) v(k, st, a, b)
WHERE code = 's_crm';
