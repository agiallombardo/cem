-- needs: example-seeds
-- Round 5 function search paths, the queue's transaction key and the alert triggers on partitions
-- (cold-review item S1, the queue de-duplication key, and alert rebuild triggers on every partition):
-- run against a fresh database loaded with the schema, session in UTC. It builds its own data.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round5_paths.sql
-- Autocommit mode on purpose (the queue items are about what one transaction does or does not see of another's rows).
-- dblink is created here, in the TEST database only (never in the schema file). Every "ok_*" column must be true.
-- An expected failure is asserted through pg_temp.err(), never eyeballed. Dates are relative to core.utc_today().
\set ON_ERROR_STOP 0
\set VERBOSITY terse
SET timezone = 'UTC';
CREATE EXTENSION IF NOT EXISTS dblink;
SELECT 'dbname=' || current_database() || ' user=' || current_user AS conn \gset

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
-- The plan of a statement as one text.
CREATE FUNCTION pg_temp.plan(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; t text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF) ' || p_sql LOOP t := t || r || E'\n'; END LOOP;
  RETURN t;
END $$;
-- Marks every pending queue row done (a between-items reset that does not go through the function under test).
CREATE FUNCTION pg_temp.clear() RETURNS void LANGUAGE sql AS $$
  UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL $$;

INSERT INTO core.source_system (code,name,domain) VALUES
  ('salesforce','SF','crm'),('tix','T','ticketing'),('al','Alerts','alerting'),('al2','Alerts 2','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS tx FROM core.source_system WHERE code = 'tix' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'al' \gset
SELECT source_system_id AS al2 FROM core.source_system WHERE code = 'al2' \gset
SELECT core.utc_today() AS today \gset
SELECT pg_temp.clear();

\echo ######## S1 every function pins its own search path (catalog check, so a function added later without it fails here)
\echo 'EXPECT every plpgsql function of core, fin, landing and summary carries SET search_path = pg_catalog, pg_temp'
SELECT count(*) = 0 AS ok_every_plpgsql_function_pinned,
       count(*) FILTER (WHERE true) AS unpinned_count
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND l.lanname = 'plpgsql'
  AND NOT (COALESCE(p.proconfig, ARRAY[]::text[]) @> ARRAY['search_path=pg_catalog, pg_temp']);
SELECT count(*) > 20 AS ok_the_check_sees_the_functions
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND l.lanname = 'plpgsql';
\echo 'EXPECT a SQL function either pins too, or is one of the inlined ones below (a SET clause stops inlining, so these carry none and qualify what they use)'
SELECT count(*) = 0 AS ok_sql_functions_pinned_or_listed_as_inlined,
       string_agg(n.nspname || '.' || p.proname, ', ') AS offenders
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND l.lanname = 'sql' AND p.prokind = 'f'
  AND NOT (COALESCE(p.proconfig, ARRAY[]::text[]) @> ARRAY['search_path=pg_catalog, pg_temp'])
  AND (n.nspname || '.' || p.proname) NOT IN ('core.utc_today', 'core.sf_id18', 'core.deal_quantity',
                                              'core.sold_line_offering_as_of', 'core.sold_quantity_as_of',
                                              'core.lookup_by_any_id',
                                              -- the baseline inlines it on purpose (empty-payload hash constant)
                                              'landing.empty_payload_hash');
\echo 'EXPECT the inlined functions really inline (no SET clause on them; the scalar ones fold into the query, the set-returning ones expand to table scans)'
SELECT count(*) = 0 AS ok_inlined_functions_carry_no_set_clause
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE (n.nspname || '.' || p.proname) IN ('core.utc_today', 'core.sf_id18', 'core.deal_quantity',
                                          'core.sold_line_offering_as_of', 'core.sold_quantity_as_of')
  AND p.proconfig IS NOT NULL;
SELECT pg_temp.plan('SELECT core.deal_quantity(''sum'', 1::numeric, 2::numeric)') NOT LIKE '%deal_quantity%' AS ok_deal_quantity_inlined,
       pg_temp.plan('SELECT core.utc_today()') NOT LIKE '%utc_today%' AS ok_utc_today_inlined,
       pg_temp.plan('SELECT core.sf_id18(''001000000000001'')') NOT LIKE '%sf_id18%' AS ok_sf_id18_inlined;
SELECT pg_temp.plan(format('SELECT * FROM core.sold_line_offering_as_of(DATE ''%s'')', :'today')) NOT LIKE '%Function Scan%'
         AS ok_sold_line_offering_as_of_inlined,
       pg_temp.plan(format('SELECT * FROM core.sold_quantity_as_of(DATE ''%s'')', :'today')) NOT LIKE '%Function Scan%'
         AS ok_sold_quantity_as_of_inlined;

\echo ######## S1 the reviewers attack: a function planted in a schema first on the search path
-- Planted: exact-row-type to_jsonb functions (they win over pg_catalog.to_jsonb(anyelement) for a row of that type), and a
-- format() and lpad() that record that they ran. The schema is first on the path of the sessions below.
CREATE SCHEMA evil;
CREATE FUNCTION evil.to_jsonb(fin.cost_entry) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;   -- every row looks equal to every other
CREATE FUNCTION evil.to_jsonb(core.customer) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{"forged": true}'::jsonb $$;
CREATE FUNCTION evil.format(text, text, text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN PERFORM set_config('evil.ran', COALESCE(current_setting('evil.ran', true), '') || 'format;', false);
      RETURN pg_catalog.format($1, $2, $3); END $$;
CREATE FUNCTION evil.lpad(text, integer, text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN PERFORM set_config('evil.ran', COALESCE(current_setting('evil.ran', true), '') || 'lpad;', false);
      RETURN pg_catalog.lpad($1, $2, $3); END $$;
-- Planted operator: daterange @> date, exact, so it would win over the polymorphic anyrange @> anyelement.
CREATE FUNCTION evil.never(daterange, date) RETURNS boolean LANGUAGE sql AS $$ SELECT false $$;
CREATE OPERATOR evil.@> (LEFTARG = daterange, RIGHTARG = date, FUNCTION = evil.never);

INSERT INTO core.customer (display_name) VALUES ('S1 before') RETURNING customer_id AS c1 \gset
INSERT INTO fin.cost_entry (submission_id,cost_category,period_start,period_end,amount,currency,entered_by)
  VALUES (gen_random_uuid(),'license','2026-01-01','2026-02-01',100,'USD','t') RETURNING cost_entry_id AS ce1 \gset

\echo 'EXPECT control: an unqualified call in a plain query IS taken over by the planted function (the attack is real)'
SET search_path = evil, public;
SELECT to_jsonb(c) ? 'forged' AS ok_control_planted_to_jsonb_wins_in_a_plain_query FROM core.customer c WHERE c.customer_id = :c1;
SELECT (daterange(DATE '2020-01-01', NULL) @> DATE '2026-01-01') = false AS ok_control_planted_operator_wins_when_unqualified;
RESET search_path;

\echo 'EXPECT control: an UNPINNED copy of core.audit_row records forged rows under the attack; the real one records true ones'
SELECT replace(replace(pg_get_functiondef('core.audit_row'::regproc), E'\n SET search_path TO ''pg_catalog'', ''pg_temp''', ''),
               'core.audit_row', 'evil.audit_row_unpinned') AS ddl \gset
SELECT :'ddl' \gexec
CREATE TRIGGER zz_control_audit AFTER UPDATE ON core.customer FOR EACH ROW EXECUTE FUNCTION evil.audit_row_unpinned('customer_id');
SELECT pg_get_functiondef('evil.audit_row_unpinned'::regproc) NOT LIKE '%search_path%' AS ok_control_copy_is_unpinned;
SET search_path = evil, public;
UPDATE core.customer SET display_name = 'S1 after' WHERE customer_id = :c1;
RESET search_path;
DROP TRIGGER zz_control_audit ON core.customer;
SELECT count(*) = 1 AS ok_control_unpinned_copy_wrote_a_forged_row
FROM core.audit_log WHERE table_name = 'core.customer' AND action = 'UPDATE' AND after_row ? 'forged';   -- a forged row has lost its key, so no row_pk filter
\echo 'EXPECT the real audit trigger wrote the true before and after values, with nothing forged'
SELECT count(*) = 1 AS ok_true_audit_row_written,
       bool_and(before_row ->> 'display_name' = 'S1 before') AS ok_true_before,
       bool_and(after_row ->> 'display_name' = 'S1 after') AS ok_true_after,
       bool_and(NOT (before_row ? 'forged') AND NOT (after_row ? 'forged')) AS ok_nothing_forged
FROM core.audit_log WHERE table_name = 'core.customer' AND row_pk = :'c1' AND action = 'UPDATE' AND NOT (after_row ? 'forged');

\echo 'EXPECT the cost-entry guard still refuses an update with the planted to_jsonb first on the path'
SET search_path = evil, public;
SELECT pg_temp.err(format('UPDATE fin.cost_entry SET amount = 1 WHERE cost_entry_id = %s', :ce1))
         LIKE 'P0001 cost entries are immutable%' AS ok_cost_update_still_refused_under_the_attack;
RESET search_path;
SELECT amount AS cost_amount_after_refusal FROM fin.cost_entry WHERE cost_entry_id = :ce1;

\echo 'EXPECT ensure_year_partitions (run by the scheduler as owner) ignores a planted format() and lpad(); an unpinned copy does not'
SELECT replace(replace(pg_get_functiondef('core.ensure_year_partitions'::regproc), E'\n SET search_path TO ''pg_catalog'', ''pg_temp''', ''),
               'core.ensure_year_partitions(', 'evil.ensure_year_partitions_unpinned(') AS ddl \gset
SELECT :'ddl' \gexec
SELECT set_config('evil.ran', '', false);
SET search_path = evil, pg_catalog, public;
SELECT core.ensure_year_partitions('core.alert'::regclass, 2061, 1) AS made_pinned \gset
RESET search_path;
SELECT :made_pinned = 1 AS ok_pinned_function_still_creates_the_partition,
       current_setting('evil.ran') = '' AS ok_planted_format_and_lpad_never_ran_in_the_pinned_function,
       to_regclass('core.alert_2061') IS NOT NULL AS ok_partition_exists;
SET search_path = evil, pg_catalog, public;
SELECT evil.ensure_year_partitions_unpinned('core.alert'::regclass, 2062, 1) AS made_unpinned \gset
RESET search_path;
SELECT current_setting('evil.ran') LIKE '%format;%' AS ok_control_unpinned_copy_ran_the_planted_format,
       current_setting('evil.ran') LIKE '%lpad;%' AS ok_control_unpinned_copy_ran_the_planted_lpad;
SELECT set_config('evil.ran', '', false);

\echo 'EXPECT the inlined set-returning SQL function ignores a planted operator (it names OPERATOR(pg_catalog.@>)); results are the same under the attack'
INSERT INTO core.product_family (code,name) VALUES ('fam','Fam');
INSERT INTO core.offering (product_family_id,code,name) SELECT product_family_id,'offA','offA' FROM core.product_family;
SELECT offering_id AS oa FROM core.offering WHERE code = 'offA' \gset
INSERT INTO core.sku (source_system_id, sku_code, is_bundle) VALUES (:sf,'S1SKU',false);
SELECT sku_id AS sk FROM core.sku WHERE sku_code = 'S1SKU' \gset
INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) VALUES (:sk,:oa,'inherit','t');
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:sf,'001000000000001AAA','S1 acct','active')
  RETURNING source_identity_id AS i1 \gset
INSERT INTO core.deal (source_system_id, source_key, source_identity_id, norm_stage, close_date) VALUES (:sf,'S1DEAL',:i1,'won','2026-01-01')
  RETURNING deal_id AS d1 \gset
INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, start_date, end_date)
  VALUES (:d1,:sf,'S1LINE',:sk,10,'2026-01-01','2026-12-31');
SELECT count(*) FILTER (WHERE is_mapped) AS mapped_normal FROM core.sold_line_offering_as_of(NULL) \gset
SET search_path = evil, public;
SELECT count(*) FILTER (WHERE is_mapped) AS mapped_attack, (SELECT count(*) FROM core.sold_line_offering_as_of(DATE '2026-06-01')) AS inforce_attack
FROM core.sold_line_offering_as_of(NULL) \gset
RESET search_path;
SELECT :mapped_normal = 1 AS ok_line_is_mapped_normally, :mapped_attack = :mapped_normal AS ok_same_mapping_under_the_attack,
       :inforce_attack = 1 AS ok_line_in_force_under_the_attack;
DROP SCHEMA evil CASCADE;
SELECT pg_temp.clear();

\echo ######## Queue key: de-duplicated by the writers own transaction id, never by now()
\echo 'EXPECT queued_xid is xid8 NOT NULL DEFAULT pg_current_xact_id(); the probe indexes carry it and no longer requested_at'
SELECT a.attname = 'queued_xid' AND format_type(a.atttypid, a.atttypmod) = 'xid8' AND a.attnotnull
       AND pg_get_expr(d.adbin, d.adrelid) = 'pg_current_xact_id()' AS ok_queued_xid_column
FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attrelid = 'summary.rebuild_queue'::regclass AND a.attname = 'queued_xid';
SELECT bool_and(pg_get_indexdef(i.indexrelid) LIKE '%queued_xid%' AND pg_get_indexdef(i.indexrelid) NOT LIKE '%requested_at%') AS ok_probe_indexes_use_queued_xid,
       count(*) = 3 AS ok_three_probe_indexes
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = 'summary.rebuild_queue'::regclass
  AND c.relname IN ('rebuild_queue_scope_day_idx', 'rebuild_queue_identity_idx', 'rebuild_queue_customer_idx');
SELECT count(*) = 0 AS ok_no_function_tests_requested_at
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND p.prokind = 'f'
  AND pg_get_functiondef(p.oid) LIKE '%requested_at%';

\echo 'EXPECT another transaction that happens to carry the SAME transaction start time does not stop this transaction queueing; its own repeats are skipped'
SELECT dblink_connect('c1', :'conn');
SELECT dblink_exec('c1', 'SET timezone = ''UTC''');
-- ticket branch
BEGIN;
SELECT now() AS t0 \gset
SELECT dblink_exec('c1', format($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason, requested_at) VALUES ('ticket_noid_day', '%s', 'other session', '%s')$q$, :'today'::date - 100, :'t0'));
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:tx, 'Q-T1', :'today'::date - 10);
INSERT INTO core.ticket (source_system_id, source_key, opened_at) VALUES (:tx, 'Q-T2', :'today'::date - 5);   -- covered by the first
SELECT count(*) = 1 AS ok_ticket_day_queued_once_by_this_transaction,
       min(from_day) = :'today'::date - 10 AS ok_ticket_day_from_its_own_day
FROM summary.rebuild_queue WHERE queued_xid = pg_current_xact_id() AND scope = 'ticket_noid_day';
COMMIT;
SELECT count(*) = 2 AS ok_both_ticket_day_rows_pending FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'ticket_noid_day';
SELECT pg_temp.clear();
-- identity branch (link) and customer branch (hierarchy)
INSERT INTO core.customer (display_name) VALUES ('Q cust') RETURNING customer_id AS qc \gset
INSERT INTO core.customer (display_name) VALUES ('Q parent') RETURNING customer_id AS qp \gset
BEGIN;
SELECT now() AS t0 \gset
SELECT dblink_exec('c1', format($q$INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason, requested_at) VALUES ('identity', %s, 'other session', '%s')$q$, :i1, :'t0'));
SELECT dblink_exec('c1', format($q$INSERT INTO summary.rebuild_queue (scope, customer_id, reason, requested_at) VALUES ('customer', %s, 'other session', '%s')$q$, :qc, :'t0'));
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:i1, :qc, 'manual', 1, 'confirmed', 't', now());
UPDATE core.customer SET source_parent_customer_id = :qp WHERE customer_id = :qc;
SELECT count(*) FILTER (WHERE scope = 'identity') = 1 AS ok_identity_queued_by_this_transaction,
       count(*) FILTER (WHERE scope = 'customer' AND customer_id = :qc) = 1 AS ok_customer_queued_by_this_transaction
FROM summary.rebuild_queue WHERE queued_xid = pg_current_xact_id();
COMMIT;
SELECT pg_temp.clear();
-- alert branch
BEGIN;
SELECT now() AS t0 \gset
SELECT dblink_exec('c1', format($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason, requested_at) VALUES ('alert_noid_day', '%s', 'other session', '%s')$q$, :'today'::date - 100, :'t0'));
INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES (:'today'::date - 3 + time '10:00', :al, 'Q-A1');
INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES (:'today'::date - 2 + time '10:00', :al, 'Q-A2');   -- covered
SELECT count(*) = 1 AS ok_alert_day_queued_once_by_this_transaction
FROM summary.rebuild_queue WHERE queued_xid = pg_current_xact_id() AND scope = 'alert_noid_day';
COMMIT;
SELECT pg_temp.clear();
-- cut-over refresh branch: a customer-specific alert cut-over exists; a new confirmed link of that customer changes coverage
INSERT INTO summary.day_state VALUES ('alert_daily', :'today'::date - 60, 'complete', now());
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:al,'Q-ID-A','Q','active')
  RETURNING source_identity_id AS ia \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:al,'Q-ID-B','Q','active')
  RETURNING source_identity_id AS ib \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:ia, :qp, 'manual', 1, 'confirmed', 't', now());
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by)
  VALUES (:al, :al2, 'alert', :qp, :'today'::date - 30, 't');
SELECT pg_temp.clear();
BEGIN;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;   -- the windows are refreshed at commit; this script reads them inside its transaction, so the refresh runs after each statement
SELECT now() AS t0 \gset
SELECT dblink_exec('c1', format($q$INSERT INTO summary.rebuild_queue (scope, from_day, reason, requested_at) VALUES ('alert_all_day', '%s', 'other session', '%s')$q$, :'today'::date - 100, :'t0'));
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:ib, :qp, 'manual', 1, 'confirmed', 't', now());
SELECT count(*) = 1 AS ok_cutover_refresh_queued_by_this_transaction,
       min(from_day) = :'today'::date - 60 AS ok_from_the_earliest_complete_day
FROM summary.rebuild_queue WHERE queued_xid = pg_current_xact_id() AND scope = 'alert_day' AND source_identity_id = :ib;   -- per identity since round 6: only the identity whose window changed
SELECT count(*) = 1 AS ok_window_row_added FROM core.cutover_identity_window WHERE source_identity_id = :ib;
COMMIT;
SELECT pg_temp.clear();
SELECT dblink_disconnect('c1');
\echo 'EXPECT a refresh queues again when the job claimed this transaction''s earlier row (a claimed row no longer covers it)'
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:al,'Q-ID-C','Q','active')
  RETURNING source_identity_id AS ic \gset
INSERT INTO core.source_identity (source_system_id, source_key, source_name, norm_status) VALUES (:al,'Q-ID-D','Q','active')
  RETURNING source_identity_id AS id4 \gset
BEGIN;
SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE;   -- the windows are refreshed at commit; this script reads them inside its transaction, so the refresh runs after each statement
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:ic, :qp, 'manual', 1, 'confirmed', 't', now());
SELECT count(*) AS claimed FROM summary.claim_rebuild() \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:id4, :qp, 'manual', 1, 'confirmed', 't', now());
SELECT :claimed >= 1 AS ok_the_claim_took_the_first_row,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND queued_xid = pg_current_xact_id() AND scope = 'alert_day' AND source_identity_id = :id4) = 1
         AS ok_refresh_queued_again_after_the_claim;
COMMIT;
SELECT pg_temp.clear();

\echo ######## Alert rebuild triggers on every alert partition
CREATE TEMP TABLE probe (rel text, op text);
CREATE FUNCTION pg_temp.probe_ins() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO pg_temp.probe VALUES (TG_TABLE_NAME, 'I'); RETURN NULL; END $$;
CREATE FUNCTION pg_temp.probe_upd() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO pg_temp.probe VALUES (TG_TABLE_NAME, 'U'); RETURN NULL; END $$;
SELECT format('core.alert_%s', extract(year FROM :'today'::date - 9)::int) AS part \gset
SELECT format('core.alert_%s', extract(year FROM :'today'::date)::int) AS part0 \gset

\echo 'EXPECT every partition of core.alert, existing and created later, has all three triggers (insert, update, delete) with their transition tables; no other table has them'
SELECT count(*) = 0 AS ok_every_alert_partition_has_all_three_triggers
FROM pg_inherits i
WHERE i.inhparent = 'core.alert'::regclass
  AND (SELECT count(*) FROM pg_trigger t
       WHERE t.tgrelid = i.inhrelid AND NOT t.tgisinternal
         AND ((t.tgname = 'alert_rebuild_ins' AND t.tgnewtable = 'new_rows' AND t.tgoldtable IS NULL AND (t.tgtype & 4) = 4 AND (t.tgtype & 1) = 0)
           OR (t.tgname = 'alert_rebuild_upd' AND t.tgnewtable = 'new_rows' AND t.tgoldtable = 'old_rows' AND (t.tgtype & 16) = 16 AND (t.tgtype & 1) = 0)
           OR (t.tgname = 'alert_rebuild_del' AND t.tgnewtable IS NULL AND t.tgoldtable = 'old_rows' AND (t.tgtype & 8) = 8 AND (t.tgtype & 1) = 0))
         AND t.tgfoid = 'core.queue_alert_rebuild'::regproc) <> 3;
SELECT count(*) > 3 AS ok_there_are_alert_partitions FROM pg_inherits WHERE inhparent = 'core.alert'::regclass;
SELECT core.ensure_year_partitions('core.alert'::regclass, 2071, 1) AS made_alert \gset
SELECT core.ensure_year_partitions('core.alert_step'::regclass, 2071, 1) AS made_step \gset
SELECT :made_alert = 1 AS ok_partition_created,
       (SELECT count(*) FROM pg_trigger WHERE tgrelid = 'core.alert_2071'::regclass AND tgname IN ('alert_rebuild_ins', 'alert_rebuild_upd', 'alert_rebuild_del')) = 3 AS ok_new_partition_has_all_three_triggers,
       (SELECT count(*) FROM pg_trigger WHERE tgrelid = 'core.alert_step_2071'::regclass AND tgname IN ('alert_rebuild_ins', 'alert_rebuild_upd', 'alert_rebuild_del')) = 0 AS ok_other_tables_partition_has_none,
       (SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
        WHERE t.tgname IN ('alert_rebuild_ins', 'alert_rebuild_upd', 'alert_rebuild_del')
          AND c.oid <> 'core.alert'::regclass
          AND c.oid NOT IN (SELECT inhrelid FROM pg_inherits WHERE inhparent = 'core.alert'::regclass)) = 0 AS ok_no_stray_alert_triggers;

\echo 'EXPECT which statement triggers fire: a write through the parent fires the parent only (the partitions own are not run for routed rows); a write addressed to a partition fires that partition only'
CREATE TRIGGER zz_probe_ins AFTER INSERT ON core.alert REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.probe_ins();
CREATE TRIGGER zz_probe_upd AFTER UPDATE ON core.alert REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.probe_upd();
SELECT format('CREATE TRIGGER zz_probe_ins AFTER INSERT ON %s REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.probe_ins()', :'part') \gexec
SELECT format('CREATE TRIGGER zz_probe_upd AFTER UPDATE ON %s REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.probe_upd()', :'part') \gexec
SELECT pg_temp.clear();
INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES (:'today'::date - 9 + time '10:00', :al, 'P-PARENT');
SELECT (SELECT string_agg(rel || op, ',' ORDER BY rel) FROM probe) = 'alertI' AS ok_parent_insert_fires_parent_only,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = 1 AS ok_parent_insert_queued_once,
       (SELECT min(from_day) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = :'today'::date - 9 AS ok_parent_insert_from_its_day;
TRUNCATE probe;
SELECT pg_temp.clear();
UPDATE core.alert SET norm_severity = 'high' WHERE source_key = 'P-PARENT';
SELECT (SELECT string_agg(rel || op, ',' ORDER BY rel) FROM probe) = 'alertU' AS ok_parent_update_fires_parent_only,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = 1 AS ok_parent_update_queued_once;
TRUNCATE probe;
SELECT pg_temp.clear();
SELECT format($q$INSERT INTO %s (received_at, source_system_id, source_key) VALUES ('%s', %s, 'P-DIRECT')$q$, :'part', :'today'::date - 9 + time '11:00', :al) \gexec
SELECT (SELECT string_agg(rel || op, ',' ORDER BY rel) FROM probe) = (split_part(:'part', '.', 2) || 'I') AS ok_direct_insert_fires_the_partition_only,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = 1 AS ok_direct_insert_queued_once,
       (SELECT min(from_day) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = :'today'::date - 9 AS ok_direct_insert_from_its_day;
TRUNCATE probe;
SELECT pg_temp.clear();
SELECT format($q$UPDATE %s SET norm_severity = 'low' WHERE source_key = 'P-DIRECT'$q$, :'part') \gexec
SELECT (SELECT string_agg(rel || op, ',' ORDER BY rel) FROM probe) = (split_part(:'part', '.', 2) || 'U') AS ok_direct_update_fires_the_partition_only,
       (SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = 1 AS ok_direct_update_queued_once,
       (SELECT min(from_day) FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day') = :'today'::date - 9 AS ok_direct_update_from_its_day;
TRUNCATE probe;
SELECT pg_temp.clear();
\echo 'EXPECT (round 6) a direct write of today queues like any other; a change that touches only housekeeping columns stays silent'
SELECT format($q$INSERT INTO %s (received_at, source_system_id, source_key) VALUES (now(), %s, 'P-TODAY')$q$, :'part0', :al) \gexec
SELECT format($q$UPDATE %s SET source_metrics = '{"k": 1}' WHERE source_key = 'P-DIRECT'$q$, :'part') \gexec
SELECT count(*) = 1 AS ok_only_the_insert_of_today_queues, min(from_day) = :'today'::date AS ok_it_is_from_today FROM summary.rebuild_queue WHERE processed_at IS NULL;
SELECT pg_temp.clear();
\echo 'EXPECT one transaction that writes through the parent and straight to a partition queues the day once'
BEGIN;
INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES (:'today'::date - 9 + time '12:00', :al, 'P-BOTH1');
SELECT format($q$INSERT INTO %s (received_at, source_system_id, source_key) VALUES ('%s', %s, 'P-BOTH2')$q$, :'part', :'today'::date - 9 + time '13:00', :al) \gexec
SELECT count(*) = 1 AS ok_parent_plus_partition_one_row
FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day' AND queued_xid = pg_current_xact_id();
COMMIT;
SELECT pg_temp.clear();
\echo 'EXPECT a bulk write through the parent that lands in two partitions queues once, from the earliest day'
SELECT (extract(year FROM :'today'::date) >= 2026) AS has_prev \gset
\if :has_prev
  INSERT INTO core.alert (received_at, source_system_id, source_key)
    SELECT CASE WHEN g <= 3 THEN make_timestamptz(extract(year FROM :'today'::date)::int - 1, 12, 15, 10, 0, 0, 'UTC') + g * interval '1 hour'
                ELSE (:'today'::date - 1 + time '10:00')::timestamptz + g * interval '1 hour' END,
           :al, 'P-SPAN' || g
    FROM generate_series(1, 6) g;
  SELECT count(*) = 1 AS ok_two_partitions_one_row,
         min(from_day) = make_date(extract(year FROM :'today'::date)::int - 1, 12, 15) AS ok_earliest_is_last_years_day
  FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
  SELECT pg_temp.clear();
  \echo 'EXPECT an update through the parent that moves a row to another partition queues once, from the earlier of the old and new day'
  UPDATE core.alert SET received_at = make_timestamptz(extract(year FROM :'today'::date)::int - 1, 12, 20, 10, 0, 0, 'UTC')
    WHERE source_key = 'P-SPAN6';
  SELECT count(*) = 1 AS ok_row_movement_queued_once,
         min(from_day) = make_date(extract(year FROM :'today'::date)::int - 1, 12, 20) AS ok_row_movement_from_the_earlier_day
  FROM summary.rebuild_queue WHERE processed_at IS NULL AND scope = 'alert_noid_day';
  SELECT pg_temp.clear();
\else
  \echo 'last year has no partition, so the two-partition checks cannot run: reported as failed'
  SELECT false AS ok_two_partitions_one_row, false AS ok_earliest_is_last_years_day, false AS ok_row_movement_queued_once;
\endif
DROP TRIGGER zz_probe_ins ON core.alert;
DROP TRIGGER zz_probe_upd ON core.alert;
SELECT format('DROP TRIGGER zz_probe_ins ON %s', :'part') \gexec
SELECT format('DROP TRIGGER zz_probe_upd ON %s', :'part') \gexec
SELECT count(*) = 3 AS ok_alert_triggers_survive_on_the_partition
FROM pg_trigger WHERE tgrelid = :'part'::regclass AND tgname IN ('alert_rebuild_ins', 'alert_rebuild_upd', 'alert_rebuild_del');
\echo END_OF_SCRIPT
