-- Round 6 guards (second cold review, items S1b, S6b, S7, S10, N4, E16): run against a fresh database loaded with the
-- schema, session in UTC. It builds its own data. dblink is created here, in the TEST database only (never in the
-- schema file); the two-session items need it. Autocommit mode on purpose: the two-session items are about what one
-- transaction does or does not see of another's rows, so the fixtures they use are committed.
--   podman exec -i dbarch-pgtest psql -U postgres -d <db> -X -q < round6_guards.sql
-- Every "ok_*" column must be true. An expected failure is asserted through pg_temp.err() by SQLSTATE and message.
\set ON_ERROR_STOP 0
\set VERBOSITY terse
\pset footer off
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

INSERT INTO core.source_system (code,name,domain) VALUES
  ('salesforce','Salesforce','crm'),('tix','Ticketing','ticketing'),('al','Alerts','alerting');
SELECT source_system_id AS sf FROM core.source_system WHERE code = 'salesforce' \gset
SELECT source_system_id AS tix FROM core.source_system WHERE code = 'tix' \gset
SELECT source_system_id AS al FROM core.source_system WHERE code = 'al' \gset

\echo ######## S1b no operator in the unpinned inlined SQL functions needs an implicit cast
-- Planted: numeric = integer and numeric > integer, which pg_catalog does not have, so an untyped integer literal
-- compared with a numeric would resolve to them (exact match) ahead of numeric = numeric (needs a cast).
CREATE SCHEMA evil;
CREATE FUNCTION evil.num_eq_int(numeric, integer) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION evil.num_gt_int(numeric, integer) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE OPERATOR evil.= (LEFTARG = numeric, RIGHTARG = integer, FUNCTION = evil.num_eq_int);
CREATE OPERATOR evil.> (LEFTARG = numeric, RIGHTARG = integer, FUNCTION = evil.num_gt_int);
-- The function as it was before the fix, with untyped literals (the control: the attack must work on it).
CREATE FUNCTION evil.deal_quantity_untyped(p_mode text, p_bundle numeric, p_lines numeric, p_fixed numeric DEFAULT NULL,
                                           p_bundle_typed numeric DEFAULT NULL, p_lines_typed numeric DEFAULT NULL)
RETURNS numeric LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE COALESCE(p_mode, 'match')
           WHEN 'sum'         THEN p_bundle + p_lines
           WHEN 'bundle_only' THEN p_bundle
           WHEN 'lines_only'  THEN p_lines
           WHEN 'fixed'       THEN p_fixed
           WHEN 'ignore'      THEN 0
           ELSE CASE WHEN p_bundle = 0 THEN p_lines
                     WHEN p_lines  = 0 THEN p_bundle
                     WHEN abs(COALESCE(p_bundle_typed, p_bundle)) = 1 AND abs(COALESCE(p_lines_typed, p_lines)) > 1
                       THEN p_lines
                     WHEN abs(COALESCE(p_lines_typed, p_lines)) = 1 AND abs(COALESCE(p_bundle_typed, p_bundle)) > 1
                       THEN p_bundle
                     ELSE GREATEST(p_bundle, p_lines) END
         END
$$;

-- A grid of inputs; the result of every row under the attack must equal the result without it.
CREATE TEMP TABLE s1b_grid AS
SELECT m AS mode, b, l, bt, lt
FROM unnest(ARRAY[NULL, 'match', 'sum', 'bundle_only', 'lines_only', 'fixed', 'ignore']) m,
     unnest(ARRAY[0, 1, 3, 10, -1, -5]::numeric[]) b, unnest(ARRAY[0, 1, 2, 7, -1, -4]::numeric[]) l,
     unnest(ARRAY[NULL, 1, 5]::numeric[]) bt, unnest(ARRAY[NULL, 1, 6]::numeric[]) lt;
SELECT count(*) AS grid_rows FROM s1b_grid;
SELECT string_agg(coalesce(core.deal_quantity(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS clean_result FROM s1b_grid \gset
SELECT string_agg(coalesce(evil.deal_quantity_untyped(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS clean_untyped FROM s1b_grid \gset
SET search_path = evil, public;
SELECT string_agg(coalesce(core.deal_quantity(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS attacked_result FROM s1b_grid \gset
SELECT string_agg(coalesce(evil.deal_quantity_untyped(mode, b, l, 42, bt, lt)::text, 'n'), ',' ORDER BY mode, b, l, bt, lt) AS attacked_untyped FROM s1b_grid \gset
SELECT core.deal_quantity(NULL, 10, 3) AS attacked_dq \gset
RESET search_path;
\echo 'EXPECT control: the untyped copy is taken over by the planted operators (3 instead of 10, and the whole grid changes)'
SELECT :'attacked_untyped' <> :'clean_untyped' AS ok_control_untyped_copy_hijacked;
\echo 'EXPECT core.deal_quantity gives the same answer on every input with the planted operators first on the path'
SELECT :'attacked_result' = :'clean_result' AS ok_deal_quantity_not_hijacked,
       :attacked_dq = 10 AS ok_deal_quantity_match_is_the_greater;

\echo 'EXPECT catalog-driven: with a planted operator for every cross-type pair of numbers, dates and strings that pg_catalog lacks,'
\echo '       no operator of any unpinned inlined function resolves to a planted one (read from the stored parse tree)'
CREATE SCHEMA evil2;
DO $do$
DECLARE r record; n int := 0;
BEGIN
  FOR r IN
    WITH g(grp, typ) AS (VALUES (1,'int2'),(1,'int4'),(1,'int8'),(1,'numeric'),(1,'float8'),
                                (2,'date'),(2,'timestamp'),(2,'timestamptz'),
                                (3,'text'),(3,'varchar'),(3,'bpchar')),
         o(op, arith) AS (VALUES ('=',false),('<>',false),('<',false),('<=',false),('>',false),('>=',false),
                                 ('+',true),('-',true),('*',true),('/',true))
    SELECT a.typ AS lt, b.typ AS rt, o.op, o.arith
    FROM g a JOIN g b ON a.grp = b.grp AND a.typ <> b.typ JOIN o ON NOT o.arith OR a.grp = 1
    WHERE NOT EXISTS (SELECT 1 FROM pg_operator p
                      WHERE p.oprnamespace = 'pg_catalog'::regnamespace AND p.oprname = o.op
                        AND p.oprleft = a.typ::regtype AND p.oprright = b.typ::regtype)
  LOOP
    n := n + 1;
    EXECUTE format('CREATE FUNCTION evil2.f%s(%s, %s) RETURNS %s LANGUAGE sql AS ''SELECT NULL::%s'' ',
                   n, r.lt, r.rt, CASE WHEN r.arith THEN r.lt ELSE 'boolean' END, CASE WHEN r.arith THEN r.lt ELSE 'boolean' END);
    EXECUTE format('CREATE OPERATOR evil2.%s (LEFTARG = %s, RIGHTARG = %s, FUNCTION = evil2.f%s)', r.op, r.lt, r.rt, n);
  END LOOP;
  RAISE NOTICE 'planted % operators', n;
END $do$;
CREATE SCHEMA aud6;
-- Re-create each function as a BEGIN ATOMIC copy (the parse tree is stored, with the operators it resolved to) under the
-- attack path, and the pre-fix deal_quantity the same way.
SET search_path = evil2, public;
DO $do$
DECLARE r record;
BEGIN
  FOR r IN SELECT p.proname, pg_get_function_arguments(p.oid) AS args, pg_get_function_result(p.oid) AS res,
                  CASE p.provolatile WHEN 'i' THEN 'IMMUTABLE' WHEN 's' THEN 'STABLE' ELSE 'VOLATILE' END AS vol,
                  regexp_replace(p.prosrc, '[;[:space:]]+$', '') AS body
           FROM pg_proc p
           WHERE p.pronamespace = 'core'::regnamespace
             AND p.proname IN ('utc_today','sf_id18','deal_quantity','lookup_by_any_id','sold_line_offering_as_of','sold_quantity_as_of')
  LOOP
    EXECUTE format('CREATE FUNCTION aud6.%I(%s) RETURNS %s LANGUAGE sql %s BEGIN ATOMIC %s; END',
                   r.proname, r.args, r.res, r.vol, r.body);
  END LOOP;
  EXECUTE format('CREATE FUNCTION aud6.deal_quantity_untyped(%s) RETURNS %s LANGUAGE sql IMMUTABLE BEGIN ATOMIC %s; END',
                 pg_get_function_arguments('evil.deal_quantity_untyped'::regproc),
                 pg_get_function_result('evil.deal_quantity_untyped'::regproc),
                 regexp_replace((SELECT prosrc FROM pg_proc WHERE oid = 'evil.deal_quantity_untyped'::regproc), '[;[:space:]]+$', ''));
END $do$;
RESET search_path;
SELECT count(*) = 6 AS ok_all_six_inlined_functions_checked
FROM pg_proc WHERE pronamespace = 'aud6'::regnamespace AND proname <> 'deal_quantity_untyped';
CREATE VIEW pg_temp.s1b_ops AS
SELECT p.proname, o.oid AS opno, o.oprnamespace::regnamespace AS opnsp
FROM pg_proc p
CROSS JOIN LATERAL regexp_matches(p.prosqlbody::text, ':opno (\d+)', 'g') m
JOIN pg_operator o ON o.oid = m[1]::oid
WHERE p.pronamespace = 'aud6'::regnamespace;
SELECT count(*) FILTER (WHERE opnsp = 'evil2'::regnamespace AND proname <> 'deal_quantity_untyped') = 0 AS ok_no_planted_operator_in_any_inlined_function,
       count(*) FILTER (WHERE opnsp = 'evil2'::regnamespace AND proname = 'deal_quantity_untyped') >= 2 AS ok_control_untyped_copy_resolves_to_planted_operators,
       count(DISTINCT proname) FILTER (WHERE proname <> 'deal_quantity_untyped') >= 4 AS ok_the_check_read_operators_of_most_functions,
       (SELECT count(*) FROM pg_operator WHERE oprnamespace = 'evil2'::regnamespace) > 50 AS ok_many_operators_planted
FROM pg_temp.s1b_ops;

\echo 'EXPECT the inlined functions still inline (the planner folds them into the calling query)'
CREATE FUNCTION pg_temp.plan(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; t text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF) ' || p_sql LOOP t := t || r || E'\n'; END LOOP;
  RETURN t;
END $$;
SELECT pg_temp.plan('SELECT core.deal_quantity(''sum'', 1::numeric, 2::numeric)') NOT LIKE '%deal_quantity%' AS ok_deal_quantity_inlined,
       pg_temp.plan('SELECT core.utc_today()') NOT LIKE '%utc_today%' AS ok_utc_today_inlined;
SELECT pg_get_functiondef('core.sf_id18'::regproc) NOT LIKE '%search_path%' AS ok_sf_id18_unpinned_as_documented;
SELECT core.sf_id18('001000000000001') = '001000000000001AAA' AS ok_sf_id18_no_capitals,
       core.sf_id18('A00000000000000') = 'A00000000000000BAA' AS ok_sf_id18_first_capital,
       core.sf_id18('00000000000000Z') = '00000000000000ZAAQ' AS ok_sf_id18_last_capital_of_the_third_group,
       core.sf_id18('001000000000001AAA') = '001000000000001AAA' AS ok_sf_id18_18_characters_unchanged;
DROP SCHEMA aud6 CASCADE;

\echo ######## S6b a steward decision is audited on insert too (sku with is_ignored or replaced_by_sku_id, assignee with team_id)
INSERT INTO core.team (code, name) VALUES ('t6','Team 6') RETURNING team_id AS tm \gset
INSERT INTO core.sku (source_system_id, sku_code) VALUES (:sf, 'PLAIN') RETURNING sku_id AS sk0 \gset
INSERT INTO core.sku (source_system_id, sku_code, is_ignored) VALUES (:sf, 'IGN', true) RETURNING sku_id AS sk1 \gset
INSERT INTO core.sku (source_system_id, sku_code, replaced_by_sku_id) VALUES (:sf, 'REPL', :sk0) RETURNING sku_id AS sk2 \gset
INSERT INTO core.assignee (source_system_id, source_key) VALUES (:tix, 'nobody') RETURNING assignee_id AS as0 \gset
INSERT INTO core.assignee (source_system_id, source_key, team_id) VALUES (:tix, 'steward-set', :tm) RETURNING assignee_id AS as1 \gset
SELECT (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.sku' AND action = 'INSERT' AND row_pk = :'sk1') = 1 AS ok_ignored_sku_audited,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.sku' AND action = 'INSERT' AND row_pk = :'sk2') = 1 AS ok_replaced_sku_audited,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.sku' AND row_pk = :'sk0') = 0 AS ok_plain_sku_not_audited,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.assignee' AND action = 'INSERT' AND row_pk = :'as1'
          AND (after_row ->> 'team_id')::int = :tm) = 1 AS ok_assignee_with_team_audited,
       (SELECT count(*) FROM core.audit_log WHERE table_name = 'core.assignee' AND row_pk = :'as0') = 0 AS ok_assignee_without_team_not_audited;

\echo ######## S7 a merge mark and a link insert serialize: two sessions
INSERT INTO core.customer (display_name) VALUES ('S7 survivor'),('S7 dup'),('S7 late') ;
SELECT customer_id AS s7s FROM core.customer WHERE display_name = 'S7 survivor' \gset
SELECT customer_id AS s7d FROM core.customer WHERE display_name = 'S7 dup' \gset
SELECT customer_id AS s7l FROM core.customer WHERE display_name = 'S7 late' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S7-A','active') RETURNING source_identity_id AS s7ia \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S7-B','active') RETURNING source_identity_id AS s7ib \gset
SELECT dblink_connect('s1', :'conn'), dblink_connect('s2', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC'''), dblink_exec('s2', 'SET timezone = ''UTC''');

\echo 'order 1: session 1 marks a customer merged and holds; session 2 inserts a confirmed link to that customer'
SELECT dblink_exec('s1', 'BEGIN');
SELECT dblink_exec('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :s7s, :s7d));
SELECT dblink_send_query('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
                                         VALUES (%s, %s, 'manual', 1, 'confirmed', 'S7', '2020-01-01')$q$, :s7ia, :s7d));
SELECT pg_sleep(1);
SELECT dblink_is_busy('s2') = 1 AS ok_link_insert_waits_for_the_pending_mark;
SELECT dblink_exec('s1', 'COMMIT');
SELECT pg_sleep(0.5);
SELECT count(*) AS n_res FROM dblink_get_result('s2', false) AS t(r text) \gset
SELECT dblink_error_message('s2') AS s7msg1 \gset
SELECT count(*) AS n_drain FROM dblink_get_result('s2', false) AS t(r text) \gset
SELECT :'s7msg1' LIKE '%customer % was merged away; link to its survivor%' AS ok_link_to_merged_customer_refused_after_the_mark;
SELECT count(*) = 0 AS ok_merged_customer_holds_no_link
FROM core.identity_link WHERE customer_id = :s7d AND valid_to IS NULL AND link_status <> 'rejected';

\echo 'order 2: session 2 inserts a link and holds; session 1 then marks the customer merged'
SELECT dblink_exec('s2', 'BEGIN');
SELECT dblink_exec('s2', format($q$INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
                                  VALUES (%s, %s, 'manual', 1, 'confirmed', 'S7', '2020-01-01')$q$, :s7ib, :s7l));
SELECT dblink_send_query('s1', format('UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s', :s7s, :s7l));
SELECT pg_sleep(1);
SELECT dblink_is_busy('s1') = 1 AS ok_mark_waits_for_the_pending_link;
SELECT dblink_exec('s2', 'COMMIT');
SELECT pg_sleep(0.5);
SELECT count(*) AS n_res FROM dblink_get_result('s1', false) AS t(r text) \gset
SELECT dblink_error_message('s1') AS s7msg2 \gset
SELECT count(*) AS n_drain FROM dblink_get_result('s1', false) AS t(r text) \gset
SELECT :'s7msg2' LIKE '%use core.merge_customer() to merge customers%' AS ok_mark_refused_once_the_link_is_visible;
SELECT merged_into_customer_id IS NULL AS ok_customer_not_marked FROM core.customer WHERE customer_id = :s7l;
SELECT dblink_disconnect('s1'), dblink_disconnect('s2');

\echo ######## S10 share check: two-key advisory lock, 5 s lock timeout, read committed only
SELECT proconfig @> ARRAY['lock_timeout=5s'] AS ok_share_check_has_lock_timeout,
       proconfig @> ARRAY['search_path=pg_catalog, pg_temp'] AS ok_share_check_still_pinned
FROM pg_proc WHERE oid = 'core.identity_allocation_share_check'::regproc;
INSERT INTO core.customer (display_name) VALUES ('S10 A'),('S10 B');
SELECT min(customer_id) AS s10a, max(customer_id) AS s10b FROM core.customer WHERE display_name LIKE 'S10 %' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'S10-ID','active') RETURNING source_identity_id AS s10i \gset
BEGIN;
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (:s10i, :s10a, 0.5, '2026-01-01', 't');
SET CONSTRAINTS ALL IMMEDIATE;
SELECT count(*) = 1 AS ok_two_key_lock_taken_with_the_cem_class
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND classid = 1128615217 AND objsubid = 2;
SELECT count(*) = 0 AS ok_no_single_key_advisory_lock
FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND objsubid = 1;
ROLLBACK;

-- Another session holds the identity's old single-key lock: no longer blocks; and holds the two-key lock: times out.
SELECT dblink_connect('s1', :'conn');
SELECT dblink_exec('s1', 'SET timezone = ''UTC''');
SELECT dblink_exec('s1', 'BEGIN');
SELECT count(*) AS held FROM dblink('s1', format('SELECT pg_advisory_xact_lock(%s)', :s10i)) AS t(x text) \gset
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :s10i, :s10a)) = 'none' AS ok_old_single_key_lock_does_not_stall_the_check;
SELECT dblink_exec('s1', 'COMMIT');
SELECT dblink_exec('s1', 'BEGIN');
SELECT count(*) AS held FROM dblink('s1', format('SELECT pg_advisory_xact_lock(1128615217, hashint8(%s::bigint))', :s10i)) AS t(x text) \gset
SELECT clock_timestamp() AS t0 \gset
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :s10i, :s10a)) AS s10_err \gset
SELECT (clock_timestamp() - :'t0'::timestamptz) AS s10_waited \gset
\echo 'EXPECT the check gives up after about 5 s with lock_not_available (55P03), not after 0 s and not never'
SELECT :'s10_err' LIKE '55P03 %' AS ok_check_fails_with_lock_not_available,
       :'s10_waited'::interval BETWEEN interval '4 seconds' AND interval '15 seconds' AS ok_waited_about_five_seconds;
SELECT dblink_exec('s1', 'COMMIT');
SELECT dblink_disconnect('s1');

\echo 'EXPECT the check refuses to run under REPEATABLE READ or SERIALIZABLE, and says why'
SET default_transaction_isolation = 'repeatable read';
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :s10i, :s10a))
         LIKE 'P0001 identity allocations must be written in a READ COMMITTED transaction (this one is repeatable read)%' AS ok_repeatable_read_refused;
SET default_transaction_isolation = 'serializable';
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :s10i, :s10a))
         LIKE 'P0001 identity allocations must be written in a READ COMMITTED transaction (this one is serializable)%' AS ok_serializable_refused;
RESET default_transaction_isolation;
SELECT pg_temp.err(format($q$INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES (%s, %s, 0.5, '2026-01-01', 't'); SET CONSTRAINTS ALL IMMEDIATE$q$, :s10i, :s10a)) = 'none'
         AS ok_read_committed_accepted;

\echo ######## N4 merging a duplicate whose open proposal the survivor already holds
INSERT INTO core.customer (display_name) VALUES ('N4 survivor'),('N4 dup');
SELECT customer_id AS n4s FROM core.customer WHERE display_name = 'N4 survivor' \gset
SELECT customer_id AS n4d FROM core.customer WHERE display_name = 'N4 dup' \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'N4-BOTH','active') RETURNING source_identity_id AS n4both \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'N4-ONLY','active') RETURNING source_identity_id AS n4only \gset
INSERT INTO core.source_identity (source_system_id, source_key, norm_status) VALUES (:tix,'N4-CONF','active') RETURNING source_identity_id AS n4conf \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) VALUES
  (:n4both, :n4s, 'name_suggested', 0.80, 'proposed'), (:n4both, :n4d, 'name_suggested', 0.70, 'proposed'),
  (:n4only, :n4d, 'name_suggested', 0.60, 'proposed');
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:n4conf, :n4d, 'manual', 1, 'confirmed', 't', '2020-01-01');
SELECT pg_temp.err(format('SELECT core.merge_customer(%s, %s, ''steward'')', :n4d, :n4s)) = 'none' AS ok_merge_succeeds_when_survivor_holds_the_proposal;
SELECT core.merge_customer(:n4d, :n4s, 'steward');
SELECT (SELECT merged_into_customer_id = :n4s FROM core.customer WHERE customer_id = :n4d) AS ok_duplicate_marked_merged,
       (SELECT count(*) = 1 FROM core.identity_link WHERE source_identity_id = :n4both AND customer_id = :n4s
          AND link_status = 'proposed' AND valid_to IS NULL) AS ok_survivor_keeps_exactly_one_open_proposal,
       (SELECT confidence = 0.80 FROM core.identity_link WHERE source_identity_id = :n4both AND customer_id = :n4s
          AND link_status = 'proposed' AND valid_to IS NULL) AS ok_survivors_own_proposal_untouched,
       (SELECT count(*) = 0 FROM core.identity_link WHERE customer_id = :n4d AND valid_to IS NULL) AS ok_duplicate_has_nothing_open,
       (SELECT count(*) = 1 FROM core.identity_link WHERE source_identity_id = :n4only AND customer_id = :n4s
          AND link_status = 'proposed' AND valid_to IS NULL) AS ok_other_proposal_still_moved,
       (SELECT count(*) = 1 FROM core.identity_link WHERE source_identity_id = :n4conf AND customer_id = :n4s
          AND link_status = 'confirmed' AND valid_to IS NULL) AS ok_confirmed_link_still_moved;

\echo ######## E16 TRUNCATE, load_batch dates, merged allocation, tolerance
INSERT INTO core.source_system (code,name,domain) VALUES ('tix_new','New ticketing','ticketing');
SELECT source_system_id AS tixn FROM core.source_system WHERE code = 'tix_new' \gset
INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, cutover_at, decided_by)
  VALUES (:tix, :tixn, 'ticket', '2026-01-01', 't');
SELECT pg_temp.err('TRUNCATE core.source_cutover') = 'P0001 core.source_cutover is never truncated' AS ok_truncate_cutover_refused;
SELECT pg_temp.err('TRUNCATE core.source_cutover CASCADE') = 'P0001 core.source_cutover is never truncated' AS ok_truncate_cascade_cutover_refused;
SELECT count(*) = 1 AS ok_cutover_row_still_there FROM core.source_cutover;
DELETE FROM core.source_cutover;

INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after)
  VALUES (:tix, 'e16', 'x', 'landing', '1 hour', '2 hours');
SELECT pg_temp.err(format($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at) VALUES (%s,'e16','delta','succeeded','2026-02-01 10:00','2026-02-01 09:00')$q$, :tix))
         LIKE '23514 new row for relation "load_batch" violates check constraint%' AS ok_finish_before_start_refused;
SELECT pg_temp.err(format($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at) VALUES (%s,'e16','delta','succeeded','2026-02-01 10:00','2026-02-01 10:00')$q$, :tix)) = 'none' AS ok_finish_equal_to_start_accepted;
SELECT pg_temp.err(format($q$INSERT INTO landing.load_batch (source_system_id,entity,load_kind,status,started_at,finished_at) VALUES (%s,'e16','delta','succeeded','2026-02-01 10:00','2026-02-01 10:05')$q$, :tix)) = 'none' AS ok_finish_after_start_accepted;

INSERT INTO core.customer (display_name) VALUES ('E16 linked'),('E16 gone'),('E16 other') ;
SELECT customer_id AS e16l FROM core.customer WHERE display_name = 'E16 linked' \gset
SELECT customer_id AS e16g FROM core.customer WHERE display_name = 'E16 gone' \gset
SELECT customer_id AS e16o FROM core.customer WHERE display_name = 'E16 other' \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:tix,'tenant','E16-SHARED') RETURNING source_identity_id AS e16i \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  VALUES (:e16i, :e16l, 'manual', 1, 'confirmed', 't', '2020-01-01');
SELECT core.merge_customer(:e16g, :e16l, 'steward');
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (:e16i, :e16g, 0.5, '2026-01-01', 't'), (:e16i, :e16o, 0.5, '2026-01-01', 't');
\echo 'EXPECT an allocation to a customer merged into the linked customer is inside the family; the unrelated customer is not'
SELECT (SELECT count(*) = 0 FROM core.v_allocation_issue WHERE source_identity_id = :e16i AND customer_id = :e16g) AS ok_merged_away_allocation_not_flagged,
       (SELECT count(*) = 1 FROM core.v_allocation_issue WHERE source_identity_id = :e16i AND customer_id = :e16o
          AND issue = 'customer_outside_linked_family') AS ok_unrelated_allocation_still_flagged;

\echo 'EXPECT a total within 0.00001 of 1, the bound included, counts as 1; 0.00002 away is listed'
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:al,'tenant','E16-T1') RETURNING source_identity_id AS e16t1 \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:al,'tenant','E16-T2') RETURNING source_identity_id AS e16t2 \gset
INSERT INTO core.source_identity (source_system_id, entity_kind, source_key) VALUES (:al,'tenant','E16-T3') RETURNING source_identity_id AS e16t3 \gset
INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from)
  SELECT i, :e16l, 'manual', 1, 'confirmed', 't', '2020-01-01' FROM unnest(ARRAY[:e16t1, :e16t2, :e16t3]) i;
INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) VALUES
  (:e16t1, :e16l, 0.999990, '2026-01-01', 't'),        -- exactly 0.00001 short
  (:e16t2, :e16l, 0.999980, '2026-01-01', 't'),        -- 0.00002 short
  (:e16t3, :e16l, 0.333333, '2026-01-01', 't'), (:e16t3, :e16o, 0.333333, '2026-01-01', 't'), (:e16t3, :e16g, 0.333334, '2026-01-01', 't');
SELECT (SELECT count(*) = 0 FROM core.v_allocation_issue WHERE source_identity_id = :e16t1 AND issue = 'shares_not_one') AS ok_exactly_at_the_bound_counts_as_one,
       (SELECT count(*) = 1 FROM core.v_allocation_issue WHERE source_identity_id = :e16t2 AND issue = 'shares_not_one') AS ok_beyond_the_bound_listed,
       (SELECT count(*) = 0 FROM core.v_allocation_issue WHERE source_identity_id = :e16t3 AND issue = 'shares_not_one') AS ok_thirds_count_as_one;
INSERT INTO summary.alert_daily (activity_date, source_system_id, source_identity_id, norm_severity, received_count)
  VALUES ('2026-02-15', :al, :e16t1, 'low', 100), ('2026-02-15', :al, :e16t2, 'low', 100);
SELECT (SELECT count(*) = 1 FROM summary.v_alert_daily_allocated WHERE source_identity_id = :e16t1) AS ok_allocated_view_no_remainder_row_at_the_bound,
       (SELECT count(*) = 2 FROM summary.v_alert_daily_allocated WHERE source_identity_id = :e16t2) AS ok_allocated_view_remainder_row_beyond_the_bound;
INSERT INTO summary.ticket_daily (activity_date, source_system_id, source_identity_id, norm_class, norm_severity, opened_count)
  VALUES ('2026-02-15', :al, :e16t1, 'incident', 'low', 100), ('2026-02-15', :al, :e16t2, 'incident', 'low', 100);
SELECT (SELECT count(*) = 1 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :e16t1) AS ok_ticket_view_no_remainder_row_at_the_bound,
       (SELECT count(*) = 2 FROM summary.v_ticket_daily_allocated WHERE source_identity_id = :e16t2) AS ok_ticket_view_remainder_row_beyond_the_bound;

DROP SCHEMA evil CASCADE;
DROP SCHEMA evil2 CASCADE;
\echo END_OF_SCRIPT
