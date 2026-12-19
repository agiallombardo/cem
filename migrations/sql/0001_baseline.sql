-- CEM hub schema: the baseline (revision 0001).
--
-- The complete hub schema as one reviewable file: schemas landing, core, summary and fin, in dependency
-- order, grouped by object kind and schema, with the seed rows of the lookup tables. It replaces the
-- first nine migrations (no hub had been deployed), which is why this file is generated rather than
-- hand-written: it was produced from a database that had run them, as plain DDL (pg_dump, without owners
-- or the database-specific settings), with the explanatory comments of the old files kept where an
-- object had one. The reference for what each object is for is the design document
-- (docs/superpowers/specs/2026-11-27-cem-schema-design.md) and the target-state draft
-- (docs/superpowers/specs/2026-11-27-cem-schema-draft.sql); the schema atlas is
-- docs/superpowers/specs/cem-schema-view.html.
--
-- Philosophy: metadata + correlation + link back to the source. No ticket/alert/finding content, and no
-- personal data of customers' staff. Access control (roles, grants, network) is set up by infrastructure
-- outside this file; money tables sit in their own schema (fin) so they can be restricted in one step.
-- Nothing here is SECURITY DEFINER except landing.parity_close_with_job. Everything is UTC: every instant is timestamptz, every "day" is a UTC
-- day, and a guard trigger on every table and every partition refuses a write from a session whose time
-- zone is not UTC or whose DateStyle is not ISO. Everything is retained: this schema drops no partition.
-- Reporting currency is USD (fin.fx_rate); money is numeric(18,2), unit prices numeric(18,4).
--
-- Extensions: only PostgreSQL's own contrib modules (pg_trgm, btree_gist). TimescaleDB, pgvector and
-- Apache AGE are optional and are not created here: `cem db extensions enable` turns them on.
--
-- The migration wrapper (migrations/versions/0001_baseline.py) runs this file in the migration's own
-- transaction: it holds no BEGIN or COMMIT and no session-level SET.

-- ===========================================================================
-- Extensions
-- ===========================================================================

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;     -- name-similarity suggestions for the identity work queue
CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public;  -- no-overlap constraints on dated links, mappings and rates

SET LOCAL lock_timeout = '5s';   -- like every other migration (harmless: the database is empty)
SET LOCAL check_function_bodies = false;


-- ===========================================================================
-- Schemas
-- ===========================================================================

CREATE SCHEMA core;

CREATE SCHEMA fin;

CREATE SCHEMA landing;

CREATE SCHEMA summary;


-- ===========================================================================
-- Functions: core
-- ===========================================================================

-- Autovacuum never analyzes a partitioned parent (only its partitions), so the planner has no statistics for
-- queries that go through the parent. Schedule this nightly. Returns the number of parents analyzed.
CREATE FUNCTION core.analyze_partitioned_parents() RETURNS integer
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE r record; v_n int := 0;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind = 'p' AND n.nspname IN ('landing', 'core')
    ORDER BY n.nspname, c.relname
  LOOP
    EXECUTE format('ANALYZE %I.%I', r.nspname, r.relname);
    v_n := v_n + 1;
  END LOOP;
  RETURN v_n;
END $$;

-- Trigger args = the primary key column(s). Rows of fin tables are written to fin.audit_log.
CREATE FUNCTION core.audit_row() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_before jsonb; v_after jsonb; v_row jsonb; v_pk text := ''; v_col text;
  v_omit text[] := '{}'; v_omitting boolean := false;
  v_actor text := COALESCE(NULLIF(current_setting('cem.actor', true), ''), session_user);
BEGIN
  IF TG_OP <> 'INSERT' THEN v_before := to_jsonb(OLD); END IF;
  IF TG_OP <> 'DELETE' THEN v_after  := to_jsonb(NEW); END IF;
  v_row := COALESCE(v_after, v_before);
  FOREACH v_col IN ARRAY TG_ARGV LOOP
    IF v_col = '--omit' THEN
      v_omitting := true;
    ELSIF v_omitting THEN
      v_omit := v_omit || v_col;
    ELSE
      v_pk := v_pk || CASE WHEN v_pk = '' THEN '' ELSE '|' END || COALESCE(v_row ->> v_col, '');
    END IF;
  END LOOP;
  IF cardinality(v_omit) > 0 THEN
    v_before := v_before - v_omit;
    v_after  := v_after  - v_omit;
  END IF;
  IF TG_TABLE_SCHEMA = 'fin' THEN
    INSERT INTO fin.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  ELSE
    INSERT INTO core.audit_log (table_name, row_pk, action, actor, db_user, before_row, after_row)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, v_pk, TG_OP, v_actor, session_user, v_before, v_after);
  END IF;
  RETURN NULL;
END $$;

-- Keeps the override bookkeeping (who made the override; a merge override gives way when Salesforce
-- moves the parent), sets the parent in effect, then rejects loops, a merged-away parent, and more than
-- 10 levels (counting both the ancestors of the new parent and the subtree being moved).
CREATE FUNCTION core.customer_hierarchy_guard() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_up int; v_down int := 0; v_cycle boolean; v_parent_merged bigint;
  v_override_touched boolean := true;   -- the override columns were written by this statement
  v_origin_written boolean := NEW.parent_override_origin IS NOT NULL;   -- so was the origin (insert: given)
BEGIN
  IF TG_OP = 'UPDATE' THEN
    v_override_touched := NEW.parent_is_overridden IS DISTINCT FROM OLD.parent_is_overridden
                       OR NEW.override_parent_customer_id IS DISTINCT FROM OLD.override_parent_customer_id;
    v_origin_written := NEW.parent_override_origin IS DISTINCT FROM OLD.parent_override_origin;
    IF NOT v_override_touched AND NOT v_origin_written AND OLD.parent_override_origin = 'merge'
       AND NEW.source_parent_customer_id IS DISTINCT FROM OLD.source_parent_customer_id THEN
      NEW.parent_is_overridden := false;
      NEW.override_parent_customer_id := NULL;
    END IF;
  END IF;
  -- The origin is a plain column: 'merge' only when the statement writes it ('steward' otherwise). Nothing
  -- is authorized by it: a merge-origin override merely gives way to Salesforce, which is the safe direction.
  IF NOT NEW.parent_is_overridden THEN
    NEW.parent_override_origin := NULL;
  ELSIF v_origin_written AND NEW.parent_override_origin = 'merge' THEN
    NULL;
  ELSIF v_override_touched OR v_origin_written THEN
    NEW.parent_override_origin := 'steward';
  ELSE
    NEW.parent_override_origin := COALESCE(OLD.parent_override_origin, 'steward');
  END IF;
  NEW.parent_customer_id := CASE WHEN NEW.parent_is_overridden THEN NEW.override_parent_customer_id
                                 ELSE NEW.source_parent_customer_id END;
  IF NEW.parent_customer_id IS NULL
     OR (TG_OP = 'UPDATE' AND NEW.parent_customer_id IS NOT DISTINCT FROM OLD.parent_customer_id) THEN
    RETURN NEW;
  END IF;
  -- The parent row is read FOR KEY SHARE, whatever its state: a merge mark of that parent in another transaction takes
  -- the row FOR UPDATE before it looks for children (see core.merge_guard), which conflicts with this lock, so a mark
  -- and this re-parent serialize and whichever comes second sees the other's committed state. A tuple lock occupies no
  -- slot in the shared lock table (an advisory lock per parent exhausted it on a bulk load of a few thousand
  -- children) and does not conflict with an ordinary rename of the parent (a non-key update).
  SELECT p.merged_into_customer_id INTO v_parent_merged
  FROM core.customer p WHERE p.customer_id = NEW.parent_customer_id FOR KEY SHARE;
  IF v_parent_merged IS NOT NULL THEN
    RAISE EXCEPTION 'parent % was merged away; use its survivor', NEW.parent_customer_id;
  END IF;
  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl
    FROM core.customer c WHERE c.customer_id = NEW.parent_customer_id
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id
    WHERE up.lvl < 20
  )
  SELECT max(lvl), COALESCE(bool_or(customer_id = NEW.customer_id), false) INTO v_up, v_cycle FROM up;
  IF v_cycle THEN
    RAISE EXCEPTION 'customer % would become its own ancestor', NEW.customer_id;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    WITH RECURSIVE down AS (
      SELECT c.customer_id, 0 AS lvl FROM core.customer c WHERE c.customer_id = NEW.customer_id
      UNION ALL
      SELECT c.customer_id, down.lvl + 1
      FROM core.customer c JOIN down ON c.parent_customer_id = down.customer_id
      WHERE down.lvl < 20
    )
    SELECT max(lvl) INTO v_down FROM down;
  END IF;
  IF v_up + v_down > 9 THEN
    RAISE EXCEPTION 'customer hierarchy would be deeper than 10 levels';
  END IF;
  RETURN NEW;
END $$;

-- Whether a system pair has any cut-over row left is decided by the triggers below and by core.queue_rebuild with a test
-- over the rows of the pair ("first row of the pair", "last row of the pair gone"), and what to queue for a changed row
-- reads summary.day_state. Two transactions that each change a different row of one pair cannot see each other's
-- uncommitted change, so each can conclude that the other's row keeps the pair alive and neither records the change
-- (proof: two sessions delete the last two rows of a pair; no full marker and no rebuild is queued although the pair is
-- gone). So EVERY statement that changes core.source_cutover takes ONE transaction-scoped exclusive advisory lock
-- (class 1128615220, 'CEM4' = 0x43454D34, key 0) in a BEFORE STATEMENT trigger, before the first row is touched and so
-- before any row trigger reads anything: everything that decides something (the row trigger core.queue_rebuild with its
-- day_state read, the AFTER statement triggers below) runs after it, each query with a fresh snapshot (READ COMMITTED), so
-- it sees whatever the previous editor committed. The lock is held to the end of the transaction, so edits of cut-over
-- rows take turns, a date-only move included (owner decision of revision 10: one lock instead of one per pair; an
-- administrator's cut-over edit is not a bulk load, and per-pair keys needed an ordering that no row trigger could keep).
-- There is nothing to order, so two transactions that each do nothing but edit cut-over rows, at READ COMMITTED, cannot
-- deadlock with each other on this lock (either can still be rolled back by a deadlock that a third transaction causes).
-- Outside READ COMMITTED the snapshot
-- cannot move, so the tests (and the full recompute at commit, which runs on the same old snapshot) could not see what
-- the previous editor committed: the lock is not taken there and every statement that inserts, updates or deletes at
-- least one row is REFUSED by its AFTER statement trigger (P0001); a statement that changes no row passes at every level
-- and records nothing. A "full marker" fallback was tried and is wrong: the recompute at commit on a stale snapshot misses
-- a concurrent writer's committed change and leaves drift. The row that waited behind a committed change of the same row
-- is re-read by the executor (EvalPlanQual) and its trigger sees the new version as OLD. Limits (documented, not fixed;
-- the full statement is design item 55, "Limits that remain"): every transaction that edits cut-over rows must be ready to
-- retry 40P01 (deadlock) and 55P03 (lock timeout), which can roll it back at a statement or at COMMIT; if a transaction
-- holds any lock before its cut-over edit and another transaction that already holds this advisory lock comes to wait for
-- that lock, in its cut-over edit, in a later statement or at commit, the two deadlock and PostgreSQL detects it (which one
-- is rolled back depends on timing; it can be a merge). Make cut-over edits in a transaction of their own. The schema sets
-- no lock_timeout on this lock or on the commit path; a value a session sets applies inside COMMIT too and rolls the whole
-- transaction back with 55P03 (design item 55, limit 7). An edit that waits holds this lock while it waits, so other edits
-- queue behind it. A refused statement (outside READ COMMITTED) takes no advisory lock but can
-- still wait for a row or a unique key and fail 40001, 23505 or 40P01 instead of P0001. Cost: edits take turns; a
-- multi-row DELETE of cut-over rows tests "last row of the pair gone" once per row (a scan each: about 190 ms for 2,000
-- rows, 1.8 to 3.3 s for 10,000, a reviewer's measurement), so a bulk edit should be one statement and is not fast. Other
-- limits: a transaction
-- left open after a cut-over edit holds the lock and blocks every other edit; any role that can connect can take the
-- lock with pg_advisory_xact_lock(1128615220, 0) and hold it (the lock class is a convention, not a permission); a day that
-- completes after a statement queued its rebuild and before its transaction commits is not covered (the queue row is
-- already written; the window existed before this lock).
CREATE FUNCTION core.cutover_edit_lock() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  -- Not taken outside READ COMMITTED: the AFTER statement triggers refuse a statement that changes a row there, and a
  -- statement that changes none needs no lock. The function sets no wait limit of its own: the caller's own lock wait
  -- setting applies.
  IF current_setting('transaction_isolation') = 'read committed' THEN
    PERFORM pg_catalog.pg_advisory_xact_lock(1128615220, 0);
  END IF;
  RETURN NULL;
END $$;

-- Every customer of the families with these roots: the root, everything below it, and customers merged into any of
-- them (the same walk as `down` in core.v_cutover_window_expected).
CREATE FUNCTION core.cutover_family_customers(p_roots bigint[]) RETURNS TABLE(root bigint, customer_id bigint)
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  WITH RECURSIVE down(root, customer_id, lvl) AS (
    SELECT DISTINCT r, r, 0 FROM unnest(p_roots) AS r WHERE r IS NOT NULL
    UNION ALL
    SELECT d.root, c.customer_id, d.lvl + 1
    FROM down d
    JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                         OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
    WHERE d.lvl < 40
  )
  SELECT d.root, d.customer_id FROM down d
$$;

-- Account families. The advisory locks of the cut-over refresh are class 1128615218 ('CEM2'; the four letters are the
-- class; the allocation share check is 'CEM1' = 1128615217 and the one edit lock of core.source_cutover (the pair-set
-- decisions and the day_state read of the cut-over triggers run under it)
-- 'CEM4' = 1128615220, key 0, see core.cutover_edit_lock; 'CEM3' = 1128615219 was the customer merge/link lock of an earlier
-- draft and is no longer used: the customer row itself is locked with FOR KEY SHARE / FOR UPDATE, which takes no slot in
-- the shared lock table):
-- key 0 is the global lock (a scoped refresh holds it shared, a full recompute exclusive), any other key is the hash
-- of an account family's root customer or of a touched customer (held exclusive by a scoped refresh).
-- core.cutover_family_roots: the top of the family of each customer, found the way core.v_cutover_window_expected
-- finds it (up through the merge target, else the parent in effect), sorted and without duplicates.
CREATE FUNCTION core.cutover_family_roots(p_customers bigint[]) RETURNS bigint[]
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  WITH RECURSIVE up(origin, customer_id, lvl) AS (
    SELECT DISTINCT x, x, 0 FROM unnest(p_customers) AS x WHERE x IS NOT NULL
    UNION ALL
    SELECT u.origin, COALESCE(c.merged_into_customer_id, c.parent_customer_id), u.lvl + 1
    FROM up u JOIN core.customer c ON c.customer_id = u.customer_id
    WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL AND u.lvl < 40
  ), top AS (
    SELECT DISTINCT ON (origin) customer_id FROM up ORDER BY origin, lvl DESC
  )
  SELECT COALESCE(array_agg(DISTINCT customer_id ORDER BY customer_id), ARRAY[]::bigint[]) FROM top
$$;

CREATE FUNCTION core.cutover_refresh_after_customer_update() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(c) FROM (
       SELECT unnest(ARRAY[n.customer_id, o.parent_customer_id, n.parent_customer_id,
                           o.merged_into_customer_id, n.merged_into_customer_id]) AS c
       FROM new_rows n JOIN old_rows o ON o.customer_id = n.customer_id
       WHERE (n.parent_customer_id, n.merged_into_customer_id)
             IS DISTINCT FROM (o.parent_customer_id, o.merged_into_customer_id)) x), false);
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_after_cutover_del() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM old_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(o.customer_id) FROM old_rows o),
    EXISTS (SELECT 1 FROM old_rows o
            WHERE o.customer_id IS NULL
               OR NOT EXISTS (SELECT 1 FROM core.source_cutover s     -- no row of the pair is left
                              WHERE s.entity = o.entity AND s.legacy_source_system_id = o.legacy_source_system_id
                                AND s.successor_source_system_id = o.successor_source_system_id)));
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_after_cutover_ins() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  -- Outside READ COMMITTED no lock was taken (core.cutover_edit_lock) and the tests below would run on a snapshot that
  -- cannot see a concurrent editor's committed change: refuse any statement that inserted a row. A statement that
  -- inserted none passes.
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM new_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(n.customer_id) FROM new_rows n),
    EXISTS (SELECT 1 FROM new_rows n
            WHERE n.customer_id IS NULL
               OR NOT EXISTS (SELECT 1 FROM core.source_cutover s     -- the pair had no row before this statement
                              WHERE s.entity = n.entity AND s.legacy_source_system_id = n.legacy_source_system_id
                                AND s.successor_source_system_id = n.successor_source_system_id
                                AND s.source_cutover_id NOT IN (SELECT m.source_cutover_id FROM new_rows m))));
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_after_cutover_upd() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE v_customers bigint[]; v_full boolean;
BEGIN
  -- Every UPDATE that matches a row is refused outside READ COMMITTED, whatever column it changes (the owner's rule: a
  -- refusal that compared some columns would let a note or decided_by change through at a snapshot that cannot see a
  -- concurrent writer). A statement that matches no row passes at any level.
  IF current_setting('transaction_isolation') <> 'read committed' AND EXISTS (SELECT 1 FROM new_rows) THEN
    RAISE EXCEPTION 'core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  -- One pass over the two transition tables (they have no index and no statistics, so a nested-loop join of them is a
  -- scan of one against the other: FULL JOIN is never planned as a nested loop, only as a hash or merge join, whatever
  -- the planner believes about the size of the tables): per row whether anything changed and whether it moved to another
  -- pair or entity, then the customers of a changed row (old and new) and the full marker.
  -- The id cannot move (core.source_cutover_id_immutable), so the join on it pairs every old row with its new row.
  SELECT array_agg(v.c) FILTER (WHERE m.changed),
         COALESCE(bool_or(m.changed AND (n.customer_id IS NULL OR o.customer_id IS NULL OR m.moved)), false)
    INTO v_customers, v_full
  FROM new_rows n FULL JOIN old_rows o USING (source_cutover_id)
  CROSS JOIN LATERAL (SELECT (n.legacy_source_system_id, n.successor_source_system_id, n.entity, n.customer_id, n.cutover_at)
                             IS DISTINCT FROM
                             (o.legacy_source_system_id, o.successor_source_system_id, o.entity, o.customer_id, o.cutover_at) AS changed,
                             (n.entity, n.legacy_source_system_id, n.successor_source_system_id)
                             IS DISTINCT FROM
                             (o.entity, o.legacy_source_system_id, o.successor_source_system_id) AS moved) m
  CROSS JOIN LATERAL (VALUES (n.customer_id), (o.customer_id)) v(c);
  PERFORM core.cutover_refresh_request_add(v_customers, v_full);
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_after_link_insert() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(n.customer_id) FROM new_rows n WHERE n.link_status = 'confirmed'), false);
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_after_link_update() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(c) FROM (
       SELECT n.customer_id AS c FROM new_rows n JOIN old_rows o ON o.identity_link_id = n.identity_link_id
       WHERE (n.link_status = 'confirmed' OR o.link_status = 'confirmed')
         AND (n.link_status, n.valid_from, n.valid_to, n.customer_id)
             IS DISTINCT FROM (o.link_status, o.valid_from, o.valid_to, o.customer_id)
       UNION ALL
       SELECT o.customer_id FROM new_rows n JOIN old_rows o ON o.identity_link_id = n.identity_link_id
       WHERE (n.link_status = 'confirmed' OR o.link_status = 'confirmed')
         AND (n.link_status, n.valid_from, n.valid_to, n.customer_id)
             IS DISTINCT FROM (o.link_status, o.valid_from, o.valid_to, o.customer_id)) x), false);
  RETURN NULL;
END $$;

-- Recomputes the windows and applies the difference (insert new, update changed, delete gone). Returns the number of
-- rows changed. p_roots NULL: every window (the expected view against the whole table); otherwise only the identities
-- of the account families with those roots, which gives the same rows a full recompute would, because nothing outside
-- those families changed. The scoped path is the same computation as core.v_cutover_window_expected restricted to the
-- families (an identity is in exactly one family, the one of its last confirmed link, so the cut-over rows of other
-- families cannot cover it; the pairs and the rows for everyone are the global ones), written as ONE statement that
-- resolves each family's customers and identities once and uses only hashable joins: the family sizes are not known
-- to the planner, and a nested loop planned for a handful of rows took 872 ms for 100 families, against 165 ms for a full
-- recompute of the same data (measured in the revision 10 fix round, the same set as design 5.2 items 37 and 54; see
-- core.cutover_refresh_run for the threshold). The caller holds the advisory locks (core.cutover_refresh_run,
-- core.refresh_cutover_windows). For every identity whose
-- ticket or alert window changed, queues a day rebuild of that identity (ticket_day or alert_day, from the earliest
-- completed day of the rollup: which records count has changed, and no day before the first completed one has been
-- built; nothing when no day is complete yet). A ticket window change also queues the identities of every migration
-- chain that has a ticket naming a changed identity (core.ticket_chain_identities): the chain's counted row can move to
-- a hop whose own identity's window did not change.
CREATE FUNCTION core.cutover_refresh_apply(p_roots bigint[]) RETURNS integer
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_changed integer; v_tix bigint[]; v_alr bigint[]; v_day date;
BEGIN
  WITH fam AS MATERIALIZED (         -- the customers of the families (the scoped path only; empty for NULL)
    SELECT f.root, f.customer_id FROM core.cutover_family_customers(p_roots) f WHERE p_roots IS NOT NULL
  ),
  ids AS MATERIALIZED (              -- the identities of the families: their last confirmed link is to one of the customers
    SELECT DISTINCT f.root, x.source_identity_id
    FROM fam f
    JOIN core.identity_link x ON x.customer_id = f.customer_id AND x.link_status = 'confirmed'
    JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y        -- the identity's last confirmed link
                  WHERE y.source_identity_id = x.source_identity_id AND y.link_status = 'confirmed'
                  ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
    WHERE last_link.customer_id = f.customer_id
  ),
  win AS MATERIALIZED (              -- the winning cut-over row per family, entity and pair (lowest id wins)
    SELECT DISTINCT ON (f.root, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id)
           f.root, sc.entity, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su, sc.cutover_at
    FROM fam f
    JOIN core.source_cutover sc ON sc.customer_id = f.customer_id
    ORDER BY f.root, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
  ),
  want AS MATERIALIZED (
    SELECT w.entity, w.source_identity_id, w.legacy_source_system_id, w.successor_source_system_id, w.cutover_at
    FROM core.v_cutover_window_expected w WHERE p_roots IS NULL
    UNION ALL
    SELECT e.entity, i.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
           COALESCE(w.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz)
    FROM (SELECT DISTINCT x.root, x.entity FROM win x) e
    JOIN ids i ON i.root = e.root
    JOIN core.v_cutover_pair p ON p.entity = e.entity
    LEFT JOIN win w ON w.root = e.root AND w.entity = p.entity
                   AND w.lg = p.legacy_source_system_id AND w.su = p.successor_source_system_id
    WHERE p_roots IS NOT NULL
  ),
  cur AS MATERIALIZED (
    SELECT c.entity, c.source_identity_id, c.legacy_source_system_id, c.successor_source_system_id, c.cutover_at
    FROM core.cutover_identity_window c WHERE p_roots IS NULL
    UNION ALL
    SELECT c.entity, c.source_identity_id, c.legacy_source_system_id, c.successor_source_system_id, c.cutover_at
    FROM core.cutover_identity_window c
    WHERE p_roots IS NOT NULL AND c.source_identity_id IN (SELECT i.source_identity_id FROM ids i)
  ),
  diff AS MATERIALIZED (          -- a full join, so the plan does not depend on the table's statistics
    SELECT COALESCE(w.entity, c.entity) AS entity,
           COALESCE(w.source_identity_id, c.source_identity_id) AS source_identity_id,
           COALESCE(w.legacy_source_system_id, c.legacy_source_system_id) AS legacy_source_system_id,
           COALESCE(w.successor_source_system_id, c.successor_source_system_id) AS successor_source_system_id,
           w.cutover_at AS new_at, (c.entity IS NULL) AS is_new, (w.entity IS NULL) AS is_gone
    FROM want w
    FULL JOIN cur c
           ON c.entity = w.entity AND c.source_identity_id = w.source_identity_id
          AND c.legacy_source_system_id = w.legacy_source_system_id
          AND c.successor_source_system_id = w.successor_source_system_id
    WHERE w.cutover_at IS DISTINCT FROM c.cutover_at
  ),
  ins AS (
    INSERT INTO core.cutover_identity_window
      (entity, source_identity_id, legacy_source_system_id, successor_source_system_id, cutover_at)
    SELECT d.entity, d.source_identity_id, d.legacy_source_system_id, d.successor_source_system_id, d.new_at
    FROM diff d WHERE d.is_new
    RETURNING entity, source_identity_id
  ),
  upd AS (
    UPDATE core.cutover_identity_window c SET cutover_at = d.new_at
    FROM diff d
    WHERE NOT d.is_new AND NOT d.is_gone
      AND c.entity = d.entity AND c.source_identity_id = d.source_identity_id
      AND c.legacy_source_system_id = d.legacy_source_system_id
      AND c.successor_source_system_id = d.successor_source_system_id
    RETURNING c.entity, c.source_identity_id
  ),
  del AS (
    DELETE FROM core.cutover_identity_window c
    USING diff d
    WHERE d.is_gone
      AND c.entity = d.entity AND c.source_identity_id = d.source_identity_id
      AND c.legacy_source_system_id = d.legacy_source_system_id
      AND c.successor_source_system_id = d.successor_source_system_id
    RETURNING c.entity, c.source_identity_id
  )
  SELECT count(*)::integer,
         array_agg(DISTINCT x.source_identity_id) FILTER (WHERE x.entity = 'ticket'),
         array_agg(DISTINCT x.source_identity_id) FILTER (WHERE x.entity = 'alert')
    INTO v_changed, v_tix, v_alr
  FROM (SELECT entity, source_identity_id FROM ins UNION ALL SELECT entity, source_identity_id FROM upd
        UNION ALL SELECT entity, source_identity_id FROM del) x;

  IF v_tix IS NOT NULL THEN
    SELECT min(ds.day) INTO v_day FROM summary.day_state ds
    WHERE ds.summary_table = 'ticket_daily' AND ds.status = 'complete';
    IF v_day IS NOT NULL THEN         -- nothing has been built yet otherwise, so nothing to rebuild
      -- the identities of every chain with a ticket on a changed identity (NULL = a member naming none)
      SELECT array_agg(DISTINCT z.i) INTO v_tix
      FROM (SELECT unnest(v_tix) AS i
            UNION ALL
            SELECT ci.i
            FROM (SELECT DISTINCT t.chain_root_ticket_id AS root
                  FROM core.ticket t
                  WHERE t.source_identity_id = ANY (v_tix)
                    AND (t.chain_depth > 0
                         OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = t.ticket_id))) r
            CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i)) z;
      PERFORM core.queue_identity_days('ticket', v_tix, array_fill(v_day, ARRAY[cardinality(v_tix)]),
                                       'cut-over windows changed (ticket)');
    END IF;
  END IF;
  IF v_alr IS NOT NULL THEN
    SELECT min(ds.day) INTO v_day FROM summary.day_state ds
    WHERE ds.summary_table = 'alert_daily' AND ds.status = 'complete';
    IF v_day IS NOT NULL THEN
      PERFORM core.queue_identity_days('alert', v_alr, array_fill(v_day, ARRAY[cardinality(v_alr)]),
                                       'cut-over windows changed (alert)');
    END IF;
  END IF;
  RETURN v_changed;
END $$;

-- Runs at commit (the constraint trigger on core.cutover_refresh_xact is deferred, and that table holds one row per
-- transaction, so this fires once however many customers, rows and statements there were: a merge_customer is a dozen
-- statements, a batched link load tens of thousands of customers). The request rows of the transaction are read and
-- removed in one pass, together with this transaction's row of core.cutover_refresh_xact. It takes the
-- advisory locks FIRST (inside core.cutover_refresh_run) and only then asks whether any cut-over row or any stored
-- window exists for the families: the locks make committers of the same family take turns, and the check that follows
-- runs on a fresh snapshot (READ COMMITTED) that already contains whatever the previous holder committed. So when two
-- transactions race, one confirming the first cut-over row and the other a link, whichever commits second sees the
-- other's rows and refreshes; neither can skip on a stale "no cut-over row" answer. It needs READ COMMITTED for that
-- reason (as the allocation share check does; under REPEATABLE READ the snapshot would not move). The stored-window
-- test also covers the last cut-over row being deleted: the stale windows are removed. The locks are held only from
-- here to the end of the commit, never during the transaction's own statements, so a session that confirms a link does
-- not wait for another open transaction (SET CONSTRAINTS ... IMMEDIATE takes them mid-transaction and keeps them to
-- its end: do not use it outside tests, and give application roles an idle_in_transaction_session_timeout, because a
-- session left idle after it holds the global key shared and stalls every full recompute). There is no lock_timeout on
-- this path.
CREATE FUNCTION core.cutover_refresh_at_commit() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE v_n bigint; v_full boolean; v_customers bigint[];
BEGIN
  SELECT count(*), COALESCE(bool_or(r.customer_id IS NULL), false),
         array_agg(r.customer_id) FILTER (WHERE r.customer_id IS NOT NULL)
    INTO v_n, v_full, v_customers
  FROM core.cutover_refresh_request r WHERE r.queued_xid = NEW.queued_xid;
  DELETE FROM core.cutover_refresh_xact WHERE queued_xid = NEW.queued_xid;
  IF v_n = 0 THEN RETURN NULL; END IF;
  DELETE FROM core.cutover_refresh_request WHERE queued_xid = NEW.queued_xid;
  PERFORM core.cutover_refresh_run(v_customers, v_full);
  RETURN NULL;
END $$;

-- Statement-level triggers. None refreshes inline: each records what the statement touched in
-- core.cutover_refresh_request (ON CONFLICT DO NOTHING) and the refresh runs at commit. A link or hierarchy change
-- records the customers it can affect when it can change coverage (a confirmed link was added, ended or changed, or a
-- customer's parent in effect or merge target changed: the customer of the link, the customer, its old and new parent
-- and its old and new merge target). A cut-over row for one customer records that customer; a cut-over row for
-- everyone, and a per-customer row that adds a system pair or removes the last row of one (a covered identity of
-- any family has a window row for every pair of the entity), record the full marker. There is deliberately no "does any
-- cut-over row exist" shortcut here, because this statement cannot see a cut-over row another transaction has not
-- committed yet (see the commit-time function).
CREATE FUNCTION core.cutover_refresh_request_add(p_customers bigint[], p_full boolean) RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  -- nothing to record (no customer, no full marker): no statement, so no trigger and no write at all
  IF NOT COALESCE(p_full, false)
     AND NOT EXISTS (SELECT 1 FROM unnest(p_customers) AS c WHERE c IS NOT NULL) THEN
    RETURN;
  END IF;
  INSERT INTO core.cutover_refresh_request (customer_id)
  SELECT DISTINCT c FROM unnest(p_customers) AS c WHERE c IS NOT NULL
  UNION ALL
  SELECT NULL::bigint WHERE p_full
  ON CONFLICT DO NOTHING;
END $$;

-- Arms the commit-time refresh: after any insert into the request table, makes sure this transaction has its one row
-- here (a second statement of the same transaction finds it and does nothing, so the constraint trigger below fires
-- once, however many customers were recorded). A statement that wrote no request row (the transition table is empty:
-- a rename, a proposal, an INSERT ... ON CONFLICT DO NOTHING that found its row) arms nothing: no row here, no deferred
-- trigger, no extra heap and index write and WAL per ordinary write transaction.
CREATE FUNCTION core.cutover_refresh_request_arm() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  INSERT INTO core.cutover_refresh_xact (queued_xid)
  SELECT pg_catalog.pg_current_xact_id() WHERE EXISTS (SELECT 1 FROM new_rows)
  ON CONFLICT DO NOTHING;
  RETURN NULL;
END $$;

CREATE FUNCTION core.cutover_refresh_request_force_xid() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  RETURN NEW;
END $$;

CREATE FUNCTION core.cutover_refresh_request_no_update() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are never updated', TG_TABLE_SCHEMA, TG_TABLE_NAME
    USING ERRCODE = 'restrict_violation';
END $$;

-- What the commit-time trigger calls: p_full true recomputes everything (global lock exclusive), otherwise only the
-- account families of the customers. A scoped refresh takes the global lock SHARED and then one lock per KEY exclusive,
-- in ascending key order (so two committers cannot deadlock on each other), where the keys are the roots of the
-- families AND the touched customers themselves: a customer that is re-parented or merged away was the top of its own
-- family a moment ago, and a committer that cannot see that change yet resolves it as a root and takes its key, so
-- the two meet on that lock (without the customer's own key they took different locks and ran in parallel, and the
-- stored windows were left wrong until the nightly refresh). The roots are re-resolved after the locks are held:
-- a family that changed while this one waited is locked too (an extra lock can be out
-- of order; a deadlock between two such committers is then detected and one of them fails, the transaction can be
-- retried). A transaction that needs more than 100 keys recomputes everything instead (one lock, and the lock table is
-- not exhausted by one advisory lock per customer or family). The limit comes from the lock table, not from the speed:
-- on a data set of 5,000 customers in families of 5 and 20,000 identities with 4,000 cut-over rows, a full recompute
-- took 80 to 90 ms and the scoped refresh 9 ms for 20 covered families, 19 ms for 100, 31 ms for 200, 52 ms for 400 and 73 ms
-- for 800 (one link confirmed in each; the plan of the earlier revision took 40 ms, 234 ms and 872 ms for 20, 50 and 100
-- families, which is why scoping lost to the full recompute from about 30 families on). Only then does it ask whether any cut-over row is on those families
-- or any identity of them has a stored window, and does nothing when none does: the locks come first for the same
-- reason as always (the answer must come from a snapshot that already holds what the previous holder committed; see the
-- commit-time function). The question is answered by a light test (a cut-over row of a family customer, or a stored
-- window of an identity with any confirmed link to one) that can say yes when the answer is no, never the reverse; the
-- recomputation then finds nothing to change. There is
-- deliberately no lock_timeout: waiting for a lock is the normal cost of a concurrent committer of the same
-- family, and a timeout would roll back the whole business transaction at COMMIT.
CREATE FUNCTION core.cutover_refresh_run(p_customers bigint[], p_full boolean) RETURNS integer
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_locked bigint[] := ARRAY[]::bigint[]; v_new bigint[]; v_roots bigint[]; v_keys bigint[]; v_r bigint; v_k integer;
  v_has boolean;
  v_max_keys CONSTANT integer := 100;
BEGIN
  IF NOT p_full THEN
    -- A transaction that touched many customers or families (a bulk load) recomputes everything instead: each key is
    -- one advisory lock in the shared lock table, and a few thousand of them would exhaust it.
    v_roots := core.cutover_family_roots(p_customers);
    SELECT count(DISTINCT k) INTO v_k FROM unnest(v_roots || COALESCE(p_customers, ARRAY[]::bigint[])) AS k WHERE k IS NOT NULL;
    IF v_k > v_max_keys THEN p_full := true; END IF;
  END IF;
  IF p_full THEN
    PERFORM pg_advisory_xact_lock(1128615218, 0);
    IF EXISTS (SELECT 1 FROM core.source_cutover) OR EXISTS (SELECT 1 FROM core.cutover_identity_window) THEN
      RETURN core.cutover_refresh_apply(NULL);
    END IF;
    RETURN 0;
  END IF;
  PERFORM pg_advisory_xact_lock_shared(1128615218, 0);
  LOOP
    v_roots := core.cutover_family_roots(p_customers);
    SELECT COALESCE(array_agg(DISTINCT k ORDER BY k), ARRAY[]::bigint[]) INTO v_keys
    FROM unnest(v_roots || COALESCE(p_customers, ARRAY[]::bigint[])) AS k WHERE k IS NOT NULL;
    SELECT COALESCE(array_agg(k ORDER BY k), ARRAY[]::bigint[]) INTO v_new FROM unnest(v_keys) AS k WHERE k <> ALL (v_locked);
    EXIT WHEN cardinality(v_new) = 0;
    FOREACH v_r IN ARRAY v_new LOOP
      v_k := pg_catalog.hashint8(v_r);
      PERFORM pg_advisory_xact_lock(1128615218, CASE WHEN v_k = 0 THEN 1 ELSE v_k END);   -- key 0 is the global lock
    END LOOP;
    v_locked := v_locked || v_new;
  END LOOP;
  IF cardinality(v_roots) = 0 THEN RETURN 0; END IF;
  WITH fam AS MATERIALIZED (SELECT f.customer_id FROM core.cutover_family_customers(v_roots) f)
  SELECT EXISTS (SELECT 1 FROM core.source_cutover s WHERE s.customer_id IN (SELECT customer_id FROM fam))
         OR EXISTS (SELECT 1 FROM core.identity_link l
                    JOIN core.cutover_identity_window w ON w.source_identity_id = l.source_identity_id
                    WHERE l.link_status = 'confirmed' AND l.customer_id IN (SELECT customer_id FROM fam))
    INTO v_has;
  IF v_has THEN
    RETURN core.cutover_refresh_apply(v_roots);
  END IF;
  RETURN 0;
END $$;

-- p_bundle and p_lines are the converted quantities (ratio and unit conversion applied). p_bundle_typed and
-- p_lines_typed are the totals as typed on the lines, before any conversion; the "1 means not stated" test
-- looks at those (NULL = same as the converted figure).
-- Unpinned and inlined on purpose. Every literal compared with a numeric is typed (0::numeric, 1::numeric): pg_catalog has no
-- numeric = integer operator, so an untyped 0 would resolve through an implicit cast and an operator planted in another
-- schema with exactly (numeric, integer) would win. With typed literals the exact pg_catalog operator is the only match
-- WHEN pg_catalog is searched first (the default). That is not enough for a caller whose search_path names a schema
-- BEFORE pg_catalog: an operator planted there with exactly (numeric, numeric) or (text, text) would win (proof: a
-- planted numeric = numeric that returns true made core.deal_quantity(NULL, 10, 3) return 3). So every operator and
-- the one function (abs) below is written OPERATOR(pg_catalog.x) / pg_catalog.abs, which no search path can redirect,
-- and the mode is tested with a searched CASE (a simple CASE would use the "=" of the search path). The function is
-- still inlined (an explicit schema on an operator does not stop inlining).
CREATE FUNCTION core.deal_quantity(p_mode text, p_bundle numeric, p_lines numeric, p_fixed numeric DEFAULT NULL::numeric, p_bundle_typed numeric DEFAULT NULL::numeric, p_lines_typed numeric DEFAULT NULL::numeric) RETURNS numeric
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT CASE
           WHEN p_mode OPERATOR(pg_catalog.=) 'sum'::text         THEN p_bundle OPERATOR(pg_catalog.+) p_lines
           WHEN p_mode OPERATOR(pg_catalog.=) 'bundle_only'::text THEN p_bundle
           WHEN p_mode OPERATOR(pg_catalog.=) 'lines_only'::text  THEN p_lines
           WHEN p_mode OPERATOR(pg_catalog.=) 'fixed'::text       THEN p_fixed
           WHEN p_mode OPERATOR(pg_catalog.=) 'ignore'::text      THEN 0::numeric
           ELSE CASE WHEN p_bundle OPERATOR(pg_catalog.=) 0::numeric THEN p_lines
                     WHEN p_lines  OPERATOR(pg_catalog.=) 0::numeric THEN p_bundle
                     WHEN pg_catalog.abs(COALESCE(p_bundle_typed, p_bundle)) OPERATOR(pg_catalog.=) 1::numeric
                          AND pg_catalog.abs(COALESCE(p_lines_typed, p_lines)) OPERATOR(pg_catalog.>) 1::numeric
                       THEN p_lines                                               -- a 1 typed on the bundle: not stated
                     WHEN pg_catalog.abs(COALESCE(p_lines_typed, p_lines)) OPERATOR(pg_catalog.=) 1::numeric
                          AND pg_catalog.abs(COALESCE(p_bundle_typed, p_bundle)) OPERATOR(pg_catalog.>) 1::numeric
                       THEN p_bundle                                              -- a 1 typed on the lines: not stated
                     ELSE GREATEST(p_bundle, p_lines) END   -- equal, or a mismatch counted provisionally
         END
$$;

-- Creates missing yearly partitions: UTC year bounds, named <table>_YYYY. There are no default partitions: a
-- row for a year with no partition is rejected at insert, so loaders check the partition range first and
-- record misfits in landing.rejected_row. Each year is attempted on its own and the years that were created are
-- kept: a year that fails is named in a WARNING and the call still returns the count made, so one bad year
-- never rolls back the others. The alarm is core.v_partition_horizon (below_minimum), not this call's status.
-- Schedule it daily, one statement
-- per table, as the table owner. The lock timeout and the search path belong to the function (SET clauses below), so it never
-- leaks into the caller's transaction. Each new partition gets the UTC guard trigger (statement triggers
-- on a parent do not reach its partitions), and each new landing.source_record partition also gets the
-- no-truncate trigger (the parent's trigger does not fire when a partition is truncated directly), and each new
-- core.alert partition also gets the two alert rebuild triggers (the parent's statement triggers do not fire for a
-- write addressed to a partition).
CREATE FUNCTION core.ensure_year_partitions(p_parent regclass, p_from_year integer, p_years integer) RETURNS integer
    LANGUAGE plpgsql
    SET lock_timeout TO '5s'
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_nsp text; v_rel text; v_keytype text; v_part text;
  v_year int; v_made int := 0; v_failed text := '';
BEGIN
  SELECT ns.nspname, c.relname, format_type(a.atttypid, NULL)
    INTO v_nsp, v_rel, v_keytype
  FROM pg_class c
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
  JOIN pg_partitioned_table pt ON pt.partrelid = c.oid
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = pt.partattrs[0]
  WHERE c.oid = p_parent;
  IF v_rel IS NULL THEN
    RAISE EXCEPTION '% is not a partitioned table', p_parent;
  END IF;
  FOR i IN 0 .. p_years - 1 LOOP
    v_year := p_from_year + i;
    v_part := v_rel || '_' || lpad(v_year::text, 4, '0');
    CONTINUE WHEN to_regclass(format('%I.%I', v_nsp, v_part)) IS NOT NULL;
    BEGIN
      EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.%I FOR VALUES FROM (%L) TO (%L)',
                     v_nsp, v_part, v_nsp, v_rel,
                     CASE WHEN v_keytype = 'date' THEN lpad(v_year::text, 4, '0') || '-01-01'
                          ELSE lpad(v_year::text, 4, '0') || '-01-01 00:00:00+00' END,
                     CASE WHEN v_keytype = 'date' THEN lpad((v_year + 1)::text, 4, '0') || '-01-01'
                          ELSE lpad((v_year + 1)::text, 4, '0') || '-01-01 00:00:00+00' END);
      EXECUTE format('CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON %I.%I '
                     'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', v_nsp, v_part);
      IF v_nsp = 'landing' AND v_rel = 'source_record' THEN   -- the change history is never truncated, partition by partition
        EXECUTE format('CREATE OR REPLACE TRIGGER no_truncate BEFORE TRUNCATE ON %I.%I '
                       'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', v_nsp, v_part);
      END IF;
      IF v_nsp = 'core' AND v_rel = 'alert' THEN   -- a write addressed to the partition queues the rollup rebuild too
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_ins AFTER INSERT ON %I.%I '
                       'REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                       v_nsp, v_part);
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_upd AFTER UPDATE ON %I.%I '
                       'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows '
                       'FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()', v_nsp, v_part);
        EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_del AFTER DELETE ON %I.%I '
                       'REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                       v_nsp, v_part);
      END IF;
      v_made := v_made + 1;
    EXCEPTION WHEN OTHERS THEN
      v_failed := v_failed || format(' %s (%s)', v_part, SQLERRM);
    END;
  END LOOP;
  IF v_failed <> '' THEN
    RAISE WARNING 'partition creation failed for:%', v_failed;
  END IF;
  RETURN v_made;
END $$;

-- Checked at commit: on every day an allocation of this identity starts within this row's dates (and on this
-- row's own start), the shares in force add up to at most 1.
CREATE FUNCTION core.identity_allocation_share_check() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET lock_timeout TO '5s'
    AS $$
DECLARE v_day date; v_total numeric;
BEGIN
  -- The check relies on seeing a concurrent session's committed rows once it holds the lock, which only a fresh
  -- snapshot per statement gives: under REPEATABLE READ or SERIALIZABLE both sessions could pass and together exceed 1.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'identity allocations must be written in a READ COMMITTED transaction (this one is %)',
      current_setting('transaction_isolation')
      USING HINT = 'Run the statement in a READ COMMITTED transaction, the default.';
  END IF;
  -- Serialize checks per identity: a concurrent transaction's commit-time check waits here, then sees our
  -- committed rows, so two sessions cannot each pass and together exceed 1. Two-key form: the first key is the CEM
  -- class (1128615217, 'CEM1' = 0x43454D31, the allocation share check), the second the identity folded to int4, so a session that takes advisory locks of its own
  -- on small numbers cannot hold this one; a collision of two identities only serializes them. Waits at most 5 s
  -- (the function's lock_timeout) and then fails, instead of stalling every writer behind a lock someone holds.
  PERFORM pg_advisory_xact_lock(1128615217, hashint8(NEW.source_identity_id));
  FOR v_day IN
    SELECT NEW.valid_from
    UNION
    SELECT a.valid_from FROM core.identity_allocation a
    WHERE a.source_identity_id = NEW.source_identity_id
      AND a.valid_from > NEW.valid_from
      AND (NEW.valid_to IS NULL OR a.valid_from < NEW.valid_to)
  LOOP
    SELECT COALESCE(sum(a.share), 0) INTO v_total
    FROM core.identity_allocation a
    WHERE a.source_identity_id = NEW.source_identity_id
      AND a.valid_from <= v_day AND (a.valid_to IS NULL OR a.valid_to > v_day);
    -- the same tolerance as the views: a total within 0.00001 of 1, the bound included, counts as 1 (three shares of 0.333334)
    IF v_total > 1 + 0.00001 THEN
      RAISE EXCEPTION 'identity %: allocation shares add up to % on %, above 1', NEW.source_identity_id, v_total, v_day;
    END IF;
  END LOOP;
  RETURN NULL;
END $$;

-- Link history is append-only: a link is never deleted, and once it has ended its end never moves. Its
-- start may change only while the link is still a proposal (including in the very update that confirms it);
-- once confirmed, the start is frozen. Status moves one way: proposed -> confirmed or rejected. A confirmed
-- link stays confirmed (it is ended by valid_to) and a rejected one is final, so history cannot be re-opened
-- by stepping a link back to proposed, re-dating it and confirming it again, nor hidden by rejecting it. Past
-- quantities and rollups are resolved through these dates, so rewriting them rewrites history; a proposal has
-- not been used yet, so correcting its start is safe.
CREATE FUNCTION core.identity_link_history_guard() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'a link is never deleted; end it (set valid_to) or reject it';
  END IF;
  IF NEW.link_status IS DISTINCT FROM OLD.link_status AND OLD.link_status <> 'proposed' THEN
    RAISE EXCEPTION 'a % link stays %; a link''s status moves only from proposed to confirmed or rejected',
      OLD.link_status, OLD.link_status;
  END IF;
  IF NEW.valid_from IS DISTINCT FROM OLD.valid_from AND OLD.link_status <> 'proposed' THEN
    RAISE EXCEPTION 'a link''s start moves only while it is a proposal; end it and create a new one';
  END IF;
  IF OLD.valid_to IS NOT NULL AND NEW.valid_to IS DISTINCT FROM OLD.valid_to THEN
    RAISE EXCEPTION 'an ended link''s end never moves; create a new link instead';
  END IF;
  RETURN NEW;
END $$;

-- Look up by ANY id from ANY system: returns every identity of the customer that id belongs to.
-- If the id's link was ended (an offboarded customer), the last customer is used and flagged.
-- Salesforce ids (source system code 'salesforce') match as lower(core.sf_id18(id)) on both sides, stored
-- 15-character keys included: a 15-character id finds its 18-character twin in any case, and two 15-character
-- ids that differ only by case stay apart (the checksum differs). Served by source_identity_sfkey_idx.
-- Keys in every other system match case-insensitively.
-- No SET search_path here, by measurement: with the clause, 300 lookups took 5.3 s instead of 1.5 s (the planner no longer
-- sees the key as a constant of the calling query). It applies no polymorphic built-in to a row and names every object
-- with its schema, so a planted function has nothing to take over.
CREATE FUNCTION core.lookup_by_any_id(p_key text) RETURNS TABLE(customer_id bigint, customer_name text, lifecycle_status text, source_system text, entity_kind text, source_key text, source_name text, source_status text, norm_status text, is_live boolean, link_is_current boolean, source_url text, matched_input boolean)
    LANGUAGE sql STABLE
    AS $$
  WITH hit AS (
    SELECT si.source_identity_id
    FROM core.source_identity si
    JOIN core.source_system hs ON hs.source_system_id = si.source_system_id
    WHERE (lower(si.source_key) IN (lower(p_key), lower(core.sf_id18(p_key)))      -- candidates: both indexes, one scan
           OR lower(core.sf_id18(si.source_key)) = lower(core.sf_id18(p_key)))
      AND CASE WHEN hs.key_format = 'sf_id'
               THEN lower(core.sf_id18(si.source_key)) = lower(core.sf_id18(p_key))
               ELSE lower(si.source_key) IN (lower(p_key), lower(core.sf_id18(p_key))) END
  ),
  last_link AS (       -- the most recent confirmed link of each hit identity
    SELECT DISTINCT ON (l.source_identity_id) l.source_identity_id, l.customer_id
    FROM core.identity_link l
    WHERE l.source_identity_id IN (SELECT source_identity_id FROM hit) AND l.link_status = 'confirmed'
    ORDER BY l.source_identity_id, l.valid_to DESC NULLS FIRST
  ),
  hit_customer AS (
    SELECT DISTINCT cr.resolved_customer_id AS customer_id
    FROM last_link ll JOIN core.v_customer_resolved cr ON cr.customer_id = ll.customer_id
  ),
  merged_from AS (     -- the survivor plus every customer merged into it
    SELECT cr.customer_id FROM core.v_customer_resolved cr
    WHERE cr.resolved_customer_id IN (SELECT hc.customer_id FROM hit_customer hc)
  ),
  wanted AS (
    SELECT source_identity_id FROM hit
    UNION
    SELECT l.source_identity_id
    FROM core.identity_link l
    WHERE l.customer_id IN (SELECT mf.customer_id FROM merged_from mf) AND l.link_status = 'confirmed'
  )
  SELECT c.customer_id, c.display_name, c.lifecycle_status,
         ss.code, si.entity_kind, si.source_key, si.source_name,
         si.source_status, si.norm_status, (ns.is_live AND si.source_deleted_at IS NULL),
         COALESCE(lc.is_current, false), si.source_url,
         si.source_identity_id IN (SELECT source_identity_id FROM hit)
  FROM wanted w
  JOIN core.source_identity si ON si.source_identity_id = w.source_identity_id
  JOIN core.source_system ss ON ss.source_system_id = si.source_system_id
  JOIN core.norm_identity_status ns ON ns.code = si.norm_status
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = si.source_identity_id
  LEFT JOIN core.customer c ON c.customer_id = lc.customer_id
  WHERE lc.customer_id IS NULL OR lc.customer_id IN (SELECT hc.customer_id FROM hit_customer hc)
$$;

-- The only way to merge a duplicate customer into a survivor. One transaction:
-- lifts the survivor out from under the duplicate if needed (the lift is a 'merge' override, which
-- gives way to Salesforce the next time its parent changes; it is skipped when the duplicate itself sits
-- under the survivor, where there is nothing to lift), moves the duplicate's children and current links to
-- the survivor, then marks the duplicate merged last: the guard on that mark accepts it only once no current
-- link and no child still points at the duplicate. A link that has not started yet is ended one microsecond
-- after its start (the end must be later than the start). Ended links and every other reference to the
-- duplicate (costs, service targets, past summaries) are resolved to the survivor when read, through
-- core.v_customer_resolved.
CREATE FUNCTION core.merge_customer(p_from bigint, p_into bigint, p_actor text) RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_now        timestamptz := clock_timestamp();
  v_from       core.customer; v_into core.customer;
  v_into_below boolean;      -- the survivor sits under the duplicate
  v_from_below boolean;      -- the duplicate sits under the survivor
  v_marked     bigint[];
  v_moved      bigint[];     -- identities whose confirmed link moved to the survivor
BEGIN
  IF p_from = p_into THEN RAISE EXCEPTION 'cannot merge a customer into itself'; END IF;
  SELECT * INTO v_from FROM core.customer WHERE customer_id = p_from FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'customer % does not exist', p_from; END IF;
  SELECT * INTO v_into FROM core.customer WHERE customer_id = p_into FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'customer % does not exist', p_into; END IF;
  IF v_from.merged_into_customer_id IS NOT NULL THEN RAISE EXCEPTION 'customer % is already merged', p_from; END IF;
  IF v_into.merged_into_customer_id IS NOT NULL THEN RAISE EXCEPTION 'customer % was itself merged away', p_into; END IF;

  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl FROM core.customer c WHERE c.customer_id = p_into
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id WHERE up.lvl < 20
  )
  SELECT COALESCE(bool_or(customer_id = p_from), false) INTO v_into_below FROM up;
  WITH RECURSIVE up AS (
    SELECT c.customer_id, c.parent_customer_id, 1 AS lvl FROM core.customer c WHERE c.customer_id = p_from
    UNION ALL
    SELECT c.customer_id, c.parent_customer_id, up.lvl + 1
    FROM core.customer c JOIN up ON c.customer_id = up.parent_customer_id WHERE up.lvl < 20
  )
  SELECT COALESCE(bool_or(customer_id = p_into), false) INTO v_from_below FROM up;

  -- the survivor takes the duplicate's place in the hierarchy when it sits anywhere under it
  -- (child, grandchild, ...) or has no parent; when the duplicate sits under the survivor, the survivor stays
  -- where it is (the duplicate's parent is the survivor or one of its descendants)
  IF NOT v_from_below
     AND (v_into_below OR (v_into.parent_customer_id IS NULL AND v_from.parent_customer_id IS NOT NULL)) THEN
    -- an existing merge-origin override is first stepped to 'steward' so that the write below counts as the
    -- origin being written by this statement
    UPDATE core.customer SET parent_override_origin = 'steward'
     WHERE customer_id = p_into AND parent_override_origin = 'merge';
    UPDATE core.customer
       SET parent_is_overridden = true, override_parent_customer_id = v_from.parent_customer_id,
           parent_override_origin = 'merge'
     WHERE customer_id = p_into;
  END IF;

  -- children move to the survivor; a child's merge-origin override is stepped to 'steward' around the move so
  -- that repointing it is not mistaken for Salesforce moving the parent, then set back
  WITH stepped AS (
    UPDATE core.customer SET parent_override_origin = 'steward'
     WHERE parent_override_origin = 'merge' AND customer_id <> p_into
       AND (source_parent_customer_id = p_from OR override_parent_customer_id = p_from)
    RETURNING customer_id
  )
  SELECT array_agg(customer_id) INTO v_marked FROM stepped;
  UPDATE core.customer
     SET source_parent_customer_id   = CASE WHEN source_parent_customer_id = p_from THEN p_into
                                            ELSE source_parent_customer_id END,
         override_parent_customer_id = CASE WHEN override_parent_customer_id = p_from THEN p_into
                                            ELSE override_parent_customer_id END
   WHERE (source_parent_customer_id = p_from OR override_parent_customer_id = p_from)
     AND customer_id <> p_into;
  IF v_marked IS NOT NULL THEN
    UPDATE core.customer SET parent_override_origin = 'merge'
     WHERE customer_id = ANY (v_marked) AND parent_is_overridden;
  END IF;

  WITH ended AS (
    UPDATE core.identity_link
       SET valid_to = GREATEST(v_now, valid_from + interval '1 microsecond')
    WHERE customer_id = p_from AND valid_to IS NULL AND link_status <> 'rejected'
    RETURNING source_identity_id, confidence, link_status, valid_to
  ), moved AS (
    INSERT INTO core.identity_link
      (source_identity_id, customer_id, match_method, confidence, link_status, valid_from, decided_by, decided_at, note)
    SELECT source_identity_id, p_into, 'merge', confidence, link_status, valid_to, p_actor, v_now,
           'moved by merge of customer ' || p_from
    FROM ended e
    -- a proposal is not moved when the survivor already holds a confirmed open link for that identity, or when the
    -- duplicate's own confirmed link for it moves in this same statement (which the NOT EXISTS on the table cannot see:
    -- it reads the statement's snapshot): it could never be confirmed (one customer per identity at a time); the
    -- duplicate's proposal is still ended above
    WHERE e.link_status <> 'proposed'
       OR (NOT EXISTS (SELECT 1 FROM core.identity_link k
                       WHERE k.source_identity_id = e.source_identity_id AND k.customer_id = p_into
                         AND k.link_status = 'confirmed' AND k.valid_to IS NULL)
           AND NOT EXISTS (SELECT 1 FROM ended c
                           WHERE c.source_identity_id = e.source_identity_id AND c.link_status = 'confirmed'))
    -- a proposal the survivor already holds for the same identity is not repeated (the duplicate's was still ended
    -- above); the conflict target is the open-proposal index only, so any other conflict still raises
    ON CONFLICT (source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL DO NOTHING
    RETURNING source_identity_id, link_status
  )
  SELECT array_agg(m.source_identity_id) FILTER (WHERE m.link_status = 'confirmed') INTO v_moved FROM moved m;
  -- the survivor's own open proposal for an identity whose confirmed link it has just received could never be confirmed
  -- either (the confirmation would overlap the moved link): it is ended, like the duplicate's
  IF v_moved IS NOT NULL THEN
    UPDATE core.identity_link p
       SET valid_to = GREATEST(v_now, p.valid_from + interval '1 microsecond')
     WHERE p.customer_id = p_into AND p.link_status = 'proposed' AND p.valid_to IS NULL
       AND p.source_identity_id = ANY (v_moved);
  END IF;

  UPDATE core.customer SET merged_into_customer_id = p_into WHERE customer_id = p_from;
END $$;

-- Guards: a link cannot be repointed; a merged-away customer holds no current links; a customer can only be
-- marked merged once nothing current points at it any more (no open link, no customer with it as the parent in
-- effect; a survivor's own Salesforce parent may still name it, its override having taken over), which is the
-- state core.merge_customer() leaves before it marks. No session setting authorizes any of this.
CREATE FUNCTION core.merge_guard() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE v_merged_into bigint;
BEGIN
  IF TG_TABLE_NAME = 'identity_link' THEN
    IF TG_OP = 'UPDATE' AND (NEW.customer_id <> OLD.customer_id OR NEW.source_identity_id <> OLD.source_identity_id) THEN
      RAISE EXCEPTION 'a link is never repointed; end it and create a new one';
    END IF;
    IF NEW.valid_to IS NULL AND NEW.link_status <> 'rejected' THEN
      -- The customer row is read FOR KEY SHARE, whatever its state: a merge mark in another transaction takes the row
      -- FOR UPDATE (in the branch below) before it looks for links, which conflicts with this lock, so this waits for
      -- the mark to commit and then reads it (a new statement, a new snapshot, under READ COMMITTED); and once this
      -- link is in, a later mark waits for this transaction. A plain EXISTS would lock nothing and let a pending mark
      -- and a pending link both pass. KEY SHARE does not conflict with an ordinary update of the customer (a
      -- Salesforce rename is a non-key update), nor with another KEY SHARE (two loaders never wait for each other, and
      -- the foreign key check of the link takes the same lock anyway). A tuple lock occupies no slot in the shared lock
      -- table: an advisory lock per customer exhausted it on a load of a few thousand links.
      SELECT c.merged_into_customer_id INTO v_merged_into
      FROM core.customer c WHERE c.customer_id = NEW.customer_id FOR KEY SHARE;
      IF v_merged_into IS NOT NULL THEN
        RAISE EXCEPTION 'customer % was merged away; link to its survivor', NEW.customer_id;
      END IF;
    END IF;
  ELSIF NEW.merged_into_customer_id IS DISTINCT FROM OLD.merged_into_customer_id THEN
    IF OLD.merged_into_customer_id IS NOT NULL OR NEW.merged_into_customer_id IS NULL THEN
      RAISE EXCEPTION 'a merge is never undone or redirected';
    END IF;
    -- The tests below must see every link and child another transaction has committed once this one holds the lock,
    -- which only a fresh snapshot per statement gives: a mark under REPEATABLE READ or SERIALIZABLE could pass on a
    -- stale snapshot while a link or re-parent commits beside it.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'a customer must be marked merged in a READ COMMITTED transaction (this one is %)',
        current_setting('transaction_isolation')
        USING HINT = 'Run core.merge_customer() in a READ COMMITTED transaction, the default.';
    END IF;
    -- The customer row is locked FOR UPDATE BEFORE the tests (the UPDATE itself only holds the weaker lock of a non-key
    -- update, which does not conflict with FOR KEY SHARE): this waits for every pending link to this customer and every
    -- pending child re-parent under it (they hold FOR KEY SHARE until they commit), and holds off new ones until this
    -- commits.
    PERFORM 1 FROM core.customer c WHERE c.customer_id = OLD.customer_id FOR UPDATE;
    IF EXISTS (SELECT 1 FROM core.identity_link l
               WHERE l.customer_id = OLD.customer_id AND l.valid_to IS NULL AND l.link_status <> 'rejected')
       OR EXISTS (SELECT 1 FROM core.customer ch
                  WHERE ch.parent_customer_id = OLD.customer_id AND ch.customer_id <> OLD.customer_id) THEN
      RAISE EXCEPTION 'use core.merge_customer() to merge customers: customer % still has current links or child customers', OLD.customer_id;
    END IF;
  END IF;
  RETURN NEW;
END $$;

-- Alerts: statement-level triggers with transition tables, so a bulk load queues once per identity. Every insert, delete
-- and update queues the identities it touches from the earliest received UTC day involved (an update: the old and the
-- new day, the old and the new identity). Nothing is filtered by date: an insert dated today queues too.
--
-- An UPDATE row is skipped only when nothing changed outside this list of housekeeping columns, which feed neither a
-- key nor a measure of summary.alert_daily (key: source system, identity, offering, severity; measures: received_at,
-- the disposition, its time and the time to it; summary.alert_step_daily is built from core.alert_step, not from
-- these columns):
--   updated_at, source_updated_at   bookkeeping
--   source_url, source_metrics      links and the source's own measures, verbatim
--   source_product, alert_type, source_severity
--                                   verbatim labels: only the normalized severity and the resolved offering key the rollup
--   source_status, norm_status      an alert's status feeds no rollup column
-- Everything else, including every column added later, queues: the columns to compare are read from the catalog each
-- time the trigger fires (core.row_compare_sql), so a column nobody thought of is covered by default.
--
-- Two sets of triggers cover the two ways to write. A write through the partitioned parent (core.alert) fires the
-- parent's statement triggers and only those: the partitions' own statement triggers are not run for rows routed
-- from the parent (verified, for insert, update and delete), so one statement queues once. A write addressed straight to
-- a partition (core.alert_2026) fires that partition's statement triggers, which are the same three triggers:
-- core.ensure_year_partitions attaches them to every alert partition it creates, and the block after the
-- partitions are created attaches them to the ones that exist. A partition added by hand needs them too. Should both
-- ever fire in one transaction, the queue's per-transaction check queues a day once.
CREATE FUNCTION core.queue_alert_rebuild() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $_$
DECLARE
  v_ignore text[] := ARRAY['updated_at', 'source_updated_at', 'source_url', 'source_metrics', 'source_product',
                           'alert_type', 'source_severity', 'source_status', 'norm_status'];
  v_ids bigint[]; v_days date[]; v_changed text;
BEGIN
  IF TG_OP = 'DELETE' THEN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN RETURN NULL; END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL;     -- an update has old rows exactly when it has new ones
  END IF;
  IF TG_OP = 'INSERT' THEN
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT n.source_identity_id AS i, min((n.received_at AT TIME ZONE 'UTC')::date) AS d
          FROM new_rows n GROUP BY n.source_identity_id) x;
  ELSIF TG_OP = 'DELETE' THEN
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT o.source_identity_id AS i, min((o.received_at AT TIME ZONE 'UTC')::date) AS d
          FROM old_rows o GROUP BY o.source_identity_id) x;
  ELSE
    v_changed := core.row_compare_sql('core.alert'::regclass, v_ignore, false);
    EXECUTE format($q$
    SELECT array_agg(x.i), array_agg(x.d)
    FROM (SELECT c.i, min(c.d) AS d FROM (
            SELECT n.source_identity_id AS i,
                   LEAST((o.received_at AT TIME ZONE 'UTC')::date, (n.received_at AT TIME ZONE 'UTC')::date) AS d
            FROM new_rows n JOIN old_rows o ON o.alert_id = n.alert_id
            WHERE %1$s
            UNION ALL
            SELECT o.source_identity_id,
                   LEAST((o.received_at AT TIME ZONE 'UTC')::date, (n.received_at AT TIME ZONE 'UTC')::date)
            FROM new_rows n JOIN old_rows o ON o.alert_id = n.alert_id
            WHERE o.source_identity_id IS DISTINCT FROM n.source_identity_id AND (%1$s)
          ) c GROUP BY c.i) x$q$, v_changed)
    INTO v_ids, v_days;
  END IF;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('alert', v_ids, v_days, 'alert ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $_$;

-- Queues one day-scope row per target for the triggers on tickets and alerts. p_kind is 'ticket' or 'alert'; the
-- arrays are parallel: the source identity (NULL = a record that names none, which gets the _noid_day scope) and
-- the earliest day to rebuild for it. A target is skipped only when THIS transaction already queued it from the
-- same or an earlier day and the row is still unprocessed.
CREATE FUNCTION core.queue_identity_days(p_kind text, p_ids bigint[], p_days date[], p_reason text) RETURNS void
    LANGUAGE sql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason)
  SELECT p_kind || '_day', x.i, x.d, p_reason
  FROM unnest(p_ids, p_days) AS x(i, d)
  WHERE x.i IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                    WHERE q.source_identity_id = x.i AND q.scope = p_kind || '_day'
                      AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id() AND q.from_day <= x.d)
  UNION ALL
  SELECT p_kind || '_noid_day', NULL, x.d, p_reason
  FROM unnest(p_ids, p_days) AS x(i, d)
  WHERE x.i IS NULL
    AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                    WHERE q.scope = p_kind || '_noid_day'
                      AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id() AND q.from_day <= x.d)
$$;

CREATE FUNCTION core.queue_rebuild() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_day date; v_deals bigint[];
  v_e text; v_scope text; v_table text; v_cut timestamptz; v_every boolean;
BEGIN
  IF TG_TABLE_NAME = 'identity_link' THEN
    IF NEW.link_status = 'confirmed' OR (TG_OP = 'UPDATE' AND OLD.link_status = 'confirmed') THEN
      -- once per transaction and identity, whichever customer the link names (a merge ends one link and makes another)
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, customer_id, reason)
      SELECT 'identity', NEW.source_identity_id, NEW.customer_id, 'identity link ' || lower(TG_OP)
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = NEW.source_identity_id AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    END IF;
  ELSIF TG_TABLE_NAME = 'identity_allocation' THEN
    INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
    SELECT 'identity', x.i, 'identity allocation ' || lower(TG_OP)
    FROM (SELECT DISTINCT i
          FROM unnest(CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.source_identity_id]
                                 WHEN 'DELETE' THEN ARRAY[OLD.source_identity_id]
                                 ELSE ARRAY[NEW.source_identity_id, OLD.source_identity_id] END) AS i) x
    WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.source_identity_id = x.i AND q.scope = 'identity'
                        AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  ELSIF TG_TABLE_NAME = 'source_cutover' THEN
    v_cut := CASE WHEN TG_OP = 'DELETE' THEN OLD.cutover_at ELSE NEW.cutover_at END;
    FOR v_e IN
      SELECT DISTINCT e FROM unnest(CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.entity]
                                               WHEN 'DELETE' THEN ARRAY[OLD.entity]
                                               ELSE ARRAY[NEW.entity, OLD.entity] END) AS e
    LOOP
      v_scope := CASE v_e WHEN 'ticket' THEN 'ticket_all_day' WHEN 'alert' THEN 'alert_all_day' WHEN 'measure' THEN 'all_sold' END;
      CONTINUE WHEN v_scope IS NULL;      -- health findings have no rollup
      v_table := CASE v_e WHEN 'ticket' THEN 'ticket_daily' WHEN 'alert' THEN 'alert_daily'
                          ELSE 'customer_offering_daily' END;
      IF v_e IN ('ticket', 'alert') THEN
        -- A row for everyone (customer_id NULL) queues every identity from the first completed day: whichever way
        -- the row changed (added, removed, re-pointed, only its date moved), a chain whose successor becomes a
        -- shadow switches its counted row on the chain's start day, which can be as old as history. A row for one
        -- customer queues nothing here while the SET of system pairs stays as it is (core.refresh_cutover_windows()
        -- queues the covered identities). When the change alters that set (the first row of a pair, the last row of
        -- a pair gone, a row moved to another pair or entity) core.v_cutover_default changes for every identity the
        -- row does not cover and for every record with no identity, and neither has a window row, so the whole
        -- entity is queued from the first completed day. An insert counts as the first row of its pair when no row
        -- of the pair has a lower id (the rows of one statement are all visible here, the lowest id queues).
        -- Everything below decides something (the pair tests, the day_state read) and runs after the BEFORE statement trigger
        -- core.source_cutover_edit_lock took the one lock of every cut-over edit (class CEM4, key 0; a BEFORE STATEMENT
        -- trigger fires before the first row is touched, so before any row trigger), and each query of this function gets a
        -- fresh snapshot (READ COMMITTED), so it sees what the previous editor committed: two transactions that delete the
        -- last two rows of a pair cannot each see the other's row and queue nothing, and the day_state read cannot be
        -- older than the wait. Outside READ COMMITTED the lock is not taken and the AFTER statement triggers refuse the
        -- change (see core.cutover_refresh_after_cutover_ins).
        v_every := COALESCE(TG_OP <> 'DELETE' AND NEW.entity = v_e AND NEW.customer_id IS NULL, false)
                   OR COALESCE(TG_OP <> 'INSERT' AND OLD.entity = v_e AND OLD.customer_id IS NULL, false)
                   OR CASE TG_OP
                        WHEN 'INSERT' THEN NEW.entity = v_e AND NOT EXISTS (
                          SELECT 1 FROM core.source_cutover s
                          WHERE s.entity = NEW.entity AND s.legacy_source_system_id = NEW.legacy_source_system_id
                            AND s.successor_source_system_id = NEW.successor_source_system_id
                            AND s.source_cutover_id < NEW.source_cutover_id)
                        WHEN 'DELETE' THEN OLD.entity = v_e AND NOT EXISTS (
                          SELECT 1 FROM core.source_cutover s
                          WHERE s.entity = OLD.entity AND s.legacy_source_system_id = OLD.legacy_source_system_id
                            AND s.successor_source_system_id = OLD.successor_source_system_id)
                        ELSE (NEW.entity, NEW.legacy_source_system_id, NEW.successor_source_system_id)
                             IS DISTINCT FROM (OLD.entity, OLD.legacy_source_system_id, OLD.successor_source_system_id)
                      END;
        CONTINUE WHEN NOT v_every;
        SELECT min(ds.day) INTO v_day FROM summary.day_state ds
        WHERE ds.summary_table = v_table AND ds.status = 'complete';
        CONTINUE WHEN v_day IS NULL;      -- nothing has been built yet, so nothing to rebuild
      ELSIF TG_OP = 'UPDATE'
         AND (NEW.legacy_source_system_id, NEW.successor_source_system_id, NEW.entity, NEW.customer_id)
             IS NOT DISTINCT FROM
             (OLD.legacy_source_system_id, OLD.successor_source_system_id, OLD.entity, OLD.customer_id) THEN
        v_day := (LEAST(OLD.cutover_at, NEW.cutover_at) AT TIME ZONE 'UTC')::date;   -- only the date moved
      ELSE
        -- a row added, removed or re-pointed can change which records count back to the start of history
        v_day := COALESCE((SELECT min(ds.day) FROM summary.day_state ds WHERE ds.summary_table = v_table),
                          (v_cut AT TIME ZONE 'UTC')::date);
      END IF;
      INSERT INTO summary.rebuild_queue (scope, from_day, reason)
      SELECT v_scope, v_day, 'source cut-over ' || lower(TG_OP) || ' (' || v_e || ')'
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.scope = v_scope AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id()
                          AND q.from_day <= v_day);
    END LOOP;
  ELSIF TG_TABLE_NAME = 'customer' THEN
    INSERT INTO summary.rebuild_queue (scope, customer_id, reason)
    SELECT DISTINCT 'customer', c, 'hierarchy or merge change of customer ' || NEW.customer_id
    FROM unnest(ARRAY[NEW.customer_id, OLD.parent_customer_id, NEW.parent_customer_id, NEW.merged_into_customer_id]) AS c
    WHERE c IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.customer_id = c AND q.scope = 'customer'
                        AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  ELSIF TG_TABLE_NAME IN ('deal', 'sold_line') THEN
    IF TG_TABLE_NAME = 'deal' THEN
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
      SELECT 'identity', x.i, 'deal ' || NEW.deal_id || ' changed'
      FROM (SELECT DISTINCT i FROM unnest(ARRAY[NEW.source_identity_id, OLD.source_identity_id]) AS i
            WHERE i IS NOT NULL) x
      WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = x.i AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    ELSE
      v_deals := CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.deal_id]
                            WHEN 'DELETE' THEN ARRAY[OLD.deal_id]
                            ELSE ARRAY[NEW.deal_id, OLD.deal_id] END;
      INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason)
      SELECT DISTINCT 'identity', d.source_identity_id, 'sold line ' || lower(TG_OP)
      FROM core.deal d
      WHERE d.deal_id = ANY (v_deals)
        AND NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                        WHERE q.source_identity_id = d.source_identity_id AND q.scope = 'identity'
                          AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
    END IF;
  ELSE
    INSERT INTO summary.rebuild_queue (scope, reason)
    SELECT 'all_sold', TG_TABLE_NAME || ' ' || lower(TG_OP)
    WHERE NOT EXISTS (SELECT 1 FROM summary.rebuild_queue q
                      WHERE q.scope = 'all_sold' AND q.processed_at IS NULL AND q.queued_xid = pg_current_xact_id());
  END IF;
  RETURN NULL;
END $$;

-- Tickets: statement-level triggers with transition tables, so a bulk load queues once per identity and day. Nothing
-- is filtered by date (an insert dated today queues too: a transaction that started before midnight and commits after
-- it can insert rows of a day the job has already completed) and a delete queues like any other change.
--
-- One queue row per (identity, statement), from the earliest day the statement can have changed for that identity.
-- The first day of one ticket is the earliest of its opened, resolved and closed UTC days and, when the ticket is in
-- a migration chain (a later hop, or a legacy ticket with a successor), the start of the whole chain: a migrated
-- ticket is counted at the chain's start (core.v_ticket_effective), and every hop's identity is queued, because the
-- counted row moves between identities when hops name different ones. An update queues the old and the new
-- identity, the old and the new days and both chains.
--
-- An UPDATE row is skipped only when nothing changed outside this list of housekeeping columns, which feed neither a
-- key nor a measure of summary.ticket_daily (its key is the source system, identity, offering, class and severity;
-- its measures come from status, the open, acknowledged, first response, resolved and closed times, reopen count,
-- time worked, the parent, audit mode, the deleted flag and core.ticket_sla_result):
--   updated_at, created_at, source_updated_at   bookkeeping
--   source_url, source_number                   links and labels for people
--   source_product, source_class, source_severity, source_priority, norm_priority
--                                               verbatim or unused: only the normalized class and severity key the rollup
--   assignee_id, team_id, on_hold_seconds, reassignment_count, opened_at_is_estimated
--                                               not in any rollup column
--   source_metrics                              the source's own measures, verbatim
-- Everything else, including every column added later, queues: the columns to compare are read from the catalog each
-- time the trigger fires (core.row_compare_sql), so no list of rollup columns exists to fall out of date.
--
-- EXCEPTION, so that hourly status churn stays cheap: when the only columns that changed outside that list are
-- norm_status, source_status, resolved_at and closed_at, the day is the current UTC day or the old or new resolved or
-- closed day, whichever is earliest, with no chain start.
CREATE FUNCTION core.queue_ticket_rebuild() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $_$
DECLARE
  v_ignore text[] := ARRAY['updated_at', 'created_at', 'source_updated_at', 'source_url', 'source_number',
                           'source_product', 'source_class', 'source_severity', 'source_priority', 'norm_priority',
                           'assignee_id', 'team_id', 'on_hold_seconds', 'reassignment_count', 'source_metrics',
                           'opened_at_is_estimated'];
  v_status text[] := ARRAY['norm_status', 'source_status', 'resolved_at', 'closed_at'];
  v_today date := core.utc_today();
  v_ids bigint[]; v_days date[]; v_changed text; v_rest text;
BEGIN
  -- a statement that touched no row (its transition tables are empty) has nothing to queue
  IF TG_OP = 'DELETE' THEN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN RETURN NULL; END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL;     -- an update has old rows exactly when it has new ones
  END IF;
  IF TG_OP = 'INSERT' THEN
    WITH r AS (
      SELECT n.source_identity_id AS i, n.chain_root_ticket_id AS root, n.chain_depth > 0 AS chained,
             (LEAST(n.opened_at, n.resolved_at, n.closed_at,
                    CASE WHEN n.chain_depth > 0 THEN core.ticket_chain_start(n.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM new_rows n
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSIF TG_OP = 'DELETE' THEN
    -- The chain start is read from the rows that remain (core.ticket_chain_start) AND from the deleted rows of the same
    -- chain themselves: when a whole chain goes in one statement nothing remains to read, and each deleted hop's
    -- identity still has to be queued from the start of the chain, because the day its rows were counted on was the
    -- chain's start, not its own opened day.
    WITH r AS (
      SELECT o.source_identity_id AS i, o.chain_root_ticket_id AS root, o.chain_depth > 0 AS chained,
             (LEAST(o.opened_at, o.resolved_at, o.closed_at,
                    min(o.opened_at) OVER (PARTITION BY o.chain_root_ticket_id),
                    CASE WHEN o.chain_depth > 0 THEN core.ticket_chain_start(o.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM old_rows o
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSE
    v_changed := core.row_compare_sql('core.ticket'::regclass, v_ignore, false);
    v_rest := core.row_compare_sql('core.ticket'::regclass, v_ignore || v_status, true);
    EXECUTE format($q$
    WITH j AS MATERIALIZED (            -- the rows that changed outside the housekeeping list
      SELECT n.source_identity_id AS ni, o.source_identity_id AS oi,
             n.chain_root_ticket_id AS nroot, o.chain_root_ticket_id AS oroot,
             n.opened_at AS n_opened, o.opened_at AS o_opened,
             n.resolved_at AS n_res, o.resolved_at AS o_res, n.closed_at AS n_clo, o.closed_at AS o_clo,
             (%2$s) AS status_only,        -- nothing changed but status, resolved and closed (and housekeeping)
             n.chain_depth > 0 OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = n.ticket_id) AS nchained
      FROM new_rows n
      JOIN old_rows o ON o.ticket_id = n.ticket_id
      WHERE %1$s
    ), r AS (
      SELECT j.*,
             CASE WHEN j.status_only
                  THEN LEAST($1, (LEAST(j.o_res, j.n_res, j.o_clo, j.n_clo) AT TIME ZONE 'UTC')::date)
                  ELSE (LEAST(j.o_opened, j.n_opened, j.o_res, j.n_res, j.o_clo, j.n_clo,
                              CASE WHEN j.nchained THEN core.ticket_chain_start(j.nroot) END,
                              CASE WHEN j.oroot IS DISTINCT FROM j.nroot THEN core.ticket_chain_start(j.oroot) END)
                        AT TIME ZONE 'UTC')::date END AS d
      FROM j
    ), c AS (
      SELECT r.ni AS i, r.d FROM r
      UNION ALL
      SELECT r.oi, r.d FROM r WHERE r.oi IS DISTINCT FROM r.ni
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.nroot) AS ci(i)
      WHERE NOT r.status_only AND r.nchained
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.oroot) AS ci(i)
      WHERE NOT r.status_only AND r.oroot IS DISTINCT FROM r.nroot
    )
    SELECT array_agg(x.i), array_agg(x.d)
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x$q$, v_changed, v_rest)
    INTO v_ids, v_days USING v_today;
  END IF;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('ticket', v_ids, v_days, 'ticket ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $_$;

-- Service-time results feed sla_met_count and sla_missed_count. A result that is inserted or deleted queues its
-- ticket's identities from the ticket's first day (the earliest of its opened, resolved and closed days and, in a
-- migration chain, the chain's start); so does an update that changes any column but evaluated_at (a re-evaluation
-- that changes nothing else is silent). Columns are compared from the catalog, so a new column queues by default.
CREATE FUNCTION core.queue_ticket_sla_rebuild() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $_$
DECLARE
  v_t bigint[]; v_ids bigint[]; v_days date[]; v_cols text;
BEGIN
  IF TG_OP = 'INSERT' THEN
    SELECT array_agg(DISTINCT n.ticket_id) INTO v_t FROM new_rows n;
  ELSIF TG_OP = 'DELETE' THEN
    SELECT array_agg(DISTINCT o.ticket_id) INTO v_t FROM old_rows o;
  ELSE
    -- Every ticket named by an old row with no identical new row, and by a new row with no identical old row (a match
    -- is on the whole row but evaluated_at, never on ticket_id and sla_policy_id alone): an update that moves a result
    -- to another ticket or another policy queues both tickets, and a re-evaluation that changes nothing queues none.
    IF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL; END IF;
    v_cols := core.row_cols_sql('core.ticket_sla_result'::regclass, ARRAY['evaluated_at']);
    EXECUTE format($q$
      SELECT array_agg(DISTINCT x.ticket_id) FROM (
        SELECT d.ticket_id FROM (SELECT %1$s FROM old_rows EXCEPT SELECT %1$s FROM new_rows) d
        UNION ALL
        SELECT d.ticket_id FROM (SELECT %1$s FROM new_rows EXCEPT SELECT %1$s FROM old_rows) d) x$q$, v_cols)
    INTO v_t;
  END IF;
  IF v_t IS NULL THEN RETURN NULL; END IF;
  WITH b AS (
    SELECT t.source_identity_id AS i, t.chain_root_ticket_id AS root, ch.chained,
           (LEAST(t.opened_at, t.resolved_at, t.closed_at,
                  CASE WHEN ch.chained THEN core.ticket_chain_start(t.chain_root_ticket_id) END)
            AT TIME ZONE 'UTC')::date AS d
    FROM unnest(v_t) AS u(ticket_id)
    JOIN core.ticket t ON t.ticket_id = u.ticket_id
    CROSS JOIN LATERAL (SELECT t.chain_depth > 0
                               OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = t.ticket_id) AS chained) ch
  ), c AS (
    SELECT b.i, b.d FROM b
    UNION ALL
    SELECT ci.i, b.d FROM b CROSS JOIN LATERAL core.ticket_chain_identities(b.root) AS ci(i) WHERE b.chained
  )
  SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
  FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('ticket', v_ids, v_days, 'ticket service-time result ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $_$;

-- The full recompute, for the nightly safety net and for a person: takes the global lock exclusive (class
-- 1128615218 'CEM2', key 0), so it waits for every scoped refresh in flight and holds every later one off until
-- this transaction ends, waited for at most 5 s.
CREATE FUNCTION core.refresh_cutover_windows() RETURNS integer
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET lock_timeout TO '5s'
    AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(1128615218, 0);
  RETURN core.cutover_refresh_apply(NULL);
END $$;

CREATE FUNCTION core.refuse_alert_id_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'core.alert.alert_id cannot be changed (alert % -> %)', OLD.alert_id, NEW.alert_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

-- The id is GENERATED ALWAYS, which still allows UPDATE ... SET source_cutover_id = DEFAULT (a new id from the sequence). The
-- cut-over statement triggers match the rows of the old and the new transition table on the id, so a row whose id moved
-- matched nothing there: no isolation refusal and no refresh request (and an id-only change can change which
-- row of a pair wins, the lowest id). Like core.ticket and core.alert, the id never changes; the trigger fires before
-- core.source_cutover_updated (names sort). It is an ordinary row trigger (not ENABLE ALWAYS), so, like every trigger of this
-- file, it does not fire in a session with session_replication_role = replica (a privileged setting).
CREATE FUNCTION core.refuse_cutover_id_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)', OLD.source_cutover_id, NEW.source_cutover_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

-- The key of a ticket and of an alert never changes. An UPDATE that does change it (SET ticket_id = DEFAULT draws a new
-- identity value) would make the old and the new key two rows to the rebuild triggers, which join old and new rows on
-- the key, so it would queue nothing. A row trigger on the parent: for core.alert it is cloned to every partition,
-- existing and created later (a row trigger, unlike the statement triggers below, is inherited), so a write addressed
-- to a partition and a partition-moving update are covered with nothing to attach in core.ensure_year_partitions.
CREATE FUNCTION core.refuse_ticket_id_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'core.ticket.ticket_id cannot be changed (ticket % -> %)', OLD.ticket_id, NEW.ticket_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

-- Refuses TRUNCATE. Attached to the audit logs, the cost table, the identity links, the cut-over rows and the landing
-- change history (parent and every partition), which are never emptied.
CREATE FUNCTION core.refuse_truncate() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION '%.% is never truncated', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

-- Rejects a loop in a single-column self-reference (ticket parent, migration chain, merge chain, ...).
-- Args: 0 = primary key column, 1 = self-referencing column.
-- Attach on UPDATE only, WHEN (NEW.col IS DISTINCT FROM OLD.col), so rows that do not touch the reference
-- never pay for it. There is no INSERT trigger: keys are GENERATED ALWAYS, so no existing row can point at a
-- row that is still being inserted, and a row pointing at itself is refused by a CHECK on each table.
CREATE FUNCTION core.reject_cycle() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $_$
DECLARE
  v_self  bigint := (to_jsonb(NEW) ->> TG_ARGV[0])::bigint;
  v_start bigint := (to_jsonb(NEW) ->> TG_ARGV[1])::bigint;
  v_hit   boolean;
BEGIN
  IF v_start IS NULL THEN RETURN NEW; END IF;
  EXECUTE format($q$
    WITH RECURSIVE up AS (
      SELECT t.%1$I AS id, t.%2$I AS nxt, 1 AS lvl FROM %3$I.%4$I t WHERE t.%1$I = $1
      UNION ALL
      SELECT t.%1$I, t.%2$I, up.lvl + 1 FROM %3$I.%4$I t JOIN up ON t.%1$I = up.nxt WHERE up.lvl < 200
    )
    SELECT COALESCE(bool_or(id = $2), false) FROM up$q$,
    TG_ARGV[0], TG_ARGV[1], TG_TABLE_SCHEMA, TG_TABLE_NAME)
  INTO v_hit USING v_start, v_self;
  IF v_hit THEN
    RAISE EXCEPTION '%.%: % = % would create a loop', TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_ARGV[1], v_start;
  END IF;
  RETURN NEW;
END $_$;

-- Refuses a write from a session that is not in UTC, or whose DateStyle is not exactly ISO, MDY. Attached to every
-- table and partition at the end of this file, and to each partition ensure_year_partitions creates.
-- A zone counts as UTC only if it is on the alias list below AND its offset right now is zero. A zone
-- that merely has offset 0 today (Europe/London in winter) is refused.
CREATE FUNCTION core.require_utc_session() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF EXTRACT(timezone FROM now()) <> 0
     OR upper(current_setting('TimeZone')) NOT IN
          ('UTC', 'ETC/UTC', 'UCT', 'ETC/UCT', 'ZULU', 'ETC/ZULU', 'UNIVERSAL', 'ETC/UNIVERSAL',
           'GMT', 'ETC/GMT', 'GMT0', 'ETC/GMT0', 'GMT+0', 'GMT-0', 'ETC/GMT+0', 'ETC/GMT-0',
           'GREENWICH', 'ETC/GREENWICH', 'UTC0', 'UTC+0', 'UTC-0',
           '+00', '-00', '+0', '-0', '+00:00', '-00:00',
           '<+00>-00', '<+00>+00', '<-00>-00', '<-00>+00') THEN   -- the last four: how PostgreSQL spells '+00'
    RAISE EXCEPTION 'CEM accepts writes only from a UTC session; this session is in %', current_setting('TimeZone')
      USING HINT = 'SET timezone = ''UTC'' on the connection or the role.';
  END IF;
  IF current_setting('DateStyle') <> 'ISO, MDY' THEN
    RAISE EXCEPTION 'CEM accepts writes only from a session with DateStyle ISO, MDY (one fixed day/month order); this session has %', current_setting('DateStyle')
      USING HINT = 'SET datestyle = ''ISO, MDY'' on the connection or the role.';
  END IF;
  RETURN NULL;
END $$;

-- The same column list as a select list (a column with no equality operator as text), for EXCEPT: the rows of one
-- transition table with no identical row in the other.
CREATE FUNCTION core.row_cols_sql(p_table regclass, p_skip text[]) RETURNS text
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  SELECT string_agg(format('%I%s', a.attname, CASE WHEN a.atttypid IN (SELECT c.opcintype FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                                                 WHERE c.opcdefault AND m.amname IN ('btree', 'hash') AND c.opcnamespace = 'pg_catalog'::regnamespace)
                           OR core.type_has_equality(a.atttypid) THEN '' ELSE '::text' END),
                    ', ' ORDER BY a.attnum)
  FROM pg_attribute a
  WHERE a.attrelid = p_table AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> ALL (p_skip)
$$;

-- The comparison the update triggers on tickets and alerts use, written from the CATALOG each time they fire, so a
-- column added later is compared with no change to a trigger. Returns a boolean SQL expression over the aliases n (new
-- row) and o (old row) for every column of p_table except the ones in p_skip: with p_same false, "some column
-- differs"; with p_same true, "every column is the same". Comparing the columns directly costs a fraction of
-- converting both rows to jsonb (measured: 100,000 changed rows, 3.5 s against 0.2 s). A column whose type has no
-- equality operator (json, xml, point, ...; see core.type_has_equality) is compared as text, so an update never errors
-- on one. (core.set_updated_at(), which compares whole rows, would still fail on such a table: such a column is not
-- part of this design.)
CREATE FUNCTION core.row_compare_sql(p_table regclass, p_skip text[], p_same boolean) RETURNS text
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $_$
  SELECT COALESCE(
    string_agg(format('n.%1$I%3$s %2$s o.%1$I%3$s', a.attname,
                      CASE WHEN p_same THEN 'IS NOT DISTINCT FROM' ELSE 'IS DISTINCT FROM' END,
                      CASE WHEN a.atttypid IN (SELECT c.opcintype FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                                                 WHERE c.opcdefault AND m.amname IN ('btree', 'hash') AND c.opcnamespace = 'pg_catalog'::regnamespace)
                           OR core.type_has_equality(a.atttypid) THEN '' ELSE '::text' END),
               CASE WHEN p_same THEN ' AND ' ELSE ' OR ' END ORDER BY a.attnum),
    CASE WHEN p_same THEN 'true' ELSE 'false' END)
  FROM pg_attribute a
  WHERE a.attrelid = p_table AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> ALL (p_skip)
$_$;

-- Bumps updated_at only when something actually changed, so a re-pull of unchanged rows
-- does not mark them "changed today".
CREATE FUNCTION core.set_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF NEW IS DISTINCT FROM OLD THEN
    NEW.updated_at := now();
  END IF;
  RETURN NEW;
END $$;

-- Salesforce 15-character ids are case-sensitive; the 18-character form is not. Loaders store the
-- 18-character form; this converts a 15-character id typed into a lookup.
-- No SET search_path, deliberately: the function is an index expression (source_identity_sfkey_idx) and a
-- clause would stop the planner folding it into the calling query. It is safe unpinned because nothing in the body
-- needs an implicit cast: every operator has int4 or text on both sides, every call (length, ascii, substr,
-- generate_series, string_agg) takes exactly the types it is given, and the literals are typed. A planted
-- operator or function in another schema therefore never beats the pg_catalog one (tests/schema/round6_guards.sql).
CREATE FUNCTION core.sf_id18(p text) RETURNS text
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT CASE WHEN length(p) <> 15 THEN p ELSE p || (
    SELECT string_agg(
             substr('ABCDEFGHIJKLMNOPQRSTUVWXYZ012345'::text,
                    1 + (SELECT COALESCE(sum(1 << (i - 1)), 0)::int
                         FROM generate_series(1, 5) AS i
                         WHERE ascii(substr(p, c * 5 + i, 1)) BETWEEN 65 AND 90),
                    1),
             ''::text ORDER BY c)
    FROM generate_series(0, 2) AS c)
  END
$$;

-- Each sold line broken down to offerings through the SKU mapping in force when the line started. If
-- the line's SKU has none in force, the replacement chain is walked and the first SKU with a mapping in
-- force on that date is used. A line with no start date uses its deal's close date, then the day the line
-- was created (start_is_fallback = true in that last case); mapping and start_date use the same date.
-- Quantities are converted to the offering's default unit through core.unit_conversion where a conversion
-- exists (an offering's own conversion wins over the general one; the no-overlap rule on the table means each
-- finds at most one row); where none does, the line keeps its own unit. Lines with no mapping appear once with
-- offering_id NULL and their raw quantity, so unmapped quantity is visible and never silently zero.
-- With a day, only the lines in force on that day are broken down (start_date on or before it, end_date on or
-- after it or empty): the work then follows the lines in force instead of every line ever sold. With NULL, every
-- line: that is core.v_sold_line_offering.
CREATE FUNCTION core.sold_line_offering_as_of(p_day date) RETURNS TABLE(sold_line_id bigint, deal_id bigint, source_identity_id bigint, sku_id bigint, is_bundle boolean, is_ignored boolean, offering_id integer, unit_code text, default_unit_code text, line_quantity numeric, offering_quantity numeric, is_mapped boolean, start_date date, end_date date, start_is_fallback boolean)
    LANGUAGE sql STABLE PARALLEL SAFE
    AS $$
WITH line AS (
  SELECT sl.sold_line_id, sl.deal_id, d.source_identity_id, sl.sku_id, s.is_bundle, s.is_ignored,
         sl.quantity, sl.unit_code AS line_unit_code, sl.end_date,
         COALESCE(sl.start_date, d.close_date, (sl.created_at AT TIME ZONE 'UTC'::text)::date) AS start_date,
         (sl.start_date IS NULL AND d.close_date IS NULL) AS start_is_fallback
  FROM core.sold_line sl
  JOIN core.deal d ON d.deal_id = sl.deal_id
  JOIN core.sku s ON s.sku_id = sl.sku_id
  WHERE sl.source_deleted_at IS NULL AND d.source_deleted_at IS NULL AND NOT s.is_ignored
    AND (p_day IS NULL
         OR (COALESCE(sl.start_date, d.close_date, (sl.created_at AT TIME ZONE 'UTC'::text)::date) <= p_day
             AND (sl.end_date IS NULL OR sl.end_date >= p_day)))
),
cm AS (         -- every mapping row reachable from each SKU along its replacement chain
  SELECT c.sku_id, c.lvl, m.offering_id, m.quantity_rule, m.quantity_ratio, m.unit_code, m.valid_from, m.valid_to
  FROM core.v_sku_chain c
  JOIN core.sku_offering_map m ON m.sku_id = c.hop_sku_id
),
hit AS (        -- the mapping rows of the nearest SKU on the chain that has any in force on the line's date
  SELECT l.sold_line_id, cm.offering_id, cm.quantity_rule, cm.quantity_ratio, cm.unit_code
  FROM line l
  JOIN cm ON cm.sku_id = l.sku_id AND daterange(cm.valid_from, cm.valid_to) OPERATOR(pg_catalog.@>) l.start_date
  WHERE NOT EXISTS (SELECT 1 FROM cm nearer
                    WHERE nearer.sku_id = cm.sku_id AND nearer.lvl < cm.lvl
                      AND daterange(nearer.valid_from, nearer.valid_to) OPERATOR(pg_catalog.@>) l.start_date)
)
SELECT l.sold_line_id, l.deal_id, l.source_identity_id, l.sku_id, l.is_bundle, l.is_ignored,
       h.offering_id,
       CASE WHEN h.offering_id IS NULL THEN l.line_unit_code
            WHEN COALESCE(cs.factor, cg.factor) IS NOT NULL THEN o.default_unit_code
            ELSE COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code) END AS unit_code,
       o.default_unit_code,
       l.quantity AS line_quantity,
       CASE WHEN h.offering_id IS NULL THEN l.quantity
            WHEN h.quantity_rule = 'inherit' THEN l.quantity * COALESCE(cs.factor, cg.factor, 1)
            WHEN h.quantity_rule = 'ratio'   THEN l.quantity * h.quantity_ratio * COALESCE(cs.factor, cg.factor, 1)
            ELSE 0 END AS offering_quantity,
       (h.offering_id IS NOT NULL) AS is_mapped,
       l.start_date, l.end_date, l.start_is_fallback
FROM line l
LEFT JOIN hit h ON h.sold_line_id = l.sold_line_id
LEFT JOIN core.offering o ON o.offering_id = h.offering_id
LEFT JOIN core.unit_conversion cs
       ON cs.offering_id = h.offering_id
      AND cs.from_unit_code = COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code)
      AND cs.to_unit_code = o.default_unit_code
      AND daterange(cs.valid_from, cs.valid_to) OPERATOR(pg_catalog.@>) l.start_date
LEFT JOIN core.unit_conversion cg
       ON cg.offering_id IS NULL
      AND cg.from_unit_code = COALESCE(h.unit_code, l.line_unit_code, o.default_unit_code)
      AND cg.to_unit_code = o.default_unit_code
      AND daterange(cg.valid_from, cg.valid_to) OPERATOR(pg_catalog.@>) l.start_date
$$;

-- Sold quantity in force on a given day, per account, offering and unit. Only won deals count.
-- Within a deal the bundle/lines rule applies to the lines in force that day; across deals the
-- quantities add up (so a negative amendment deal nets off, and a mid-term add-on adds from its
-- own start date). offering_id NULL = quantity on unmapped SKUs, all lines added (bundle or not).
-- A 'fixed' override states the deal's quantity for the offering in its default unit.
CREATE FUNCTION core.sold_quantity_as_of(p_day date) RETURNS TABLE(customer_id bigint, source_identity_id bigint, offering_id integer, unit_code text, sold_quantity numeric)
    LANGUAGE sql STABLE
    AS $$
  SELECT lc.customer_id, g.source_identity_id, g.offering_id, g.unit_code,
         sum(CASE WHEN g.offering_id IS NULL THEN g.bundle_quantity + g.line_quantity
                  ELSE core.deal_quantity(g.ov_mode, g.bundle_quantity, g.line_quantity, g.ov_fixed,
                                          g.bundle_typed, g.lines_typed) END)
  FROM (
    SELECT lo.deal_id, lo.source_identity_id, lo.offering_id,
           CASE WHEN ov.mode = 'fixed' THEN lo.default_unit_code ELSE lo.unit_code END AS unit_code,
           ov.mode AS ov_mode, ov.fixed_quantity AS ov_fixed,
           COALESCE(sum(lo.offering_quantity) FILTER (WHERE lo.is_bundle), 0)     AS bundle_quantity,
           COALESCE(sum(lo.offering_quantity) FILTER (WHERE NOT lo.is_bundle), 0) AS line_quantity,
           COALESCE(sum(lo.line_quantity) FILTER (WHERE lo.is_bundle), 0)         AS bundle_typed,
           COALESCE(sum(lo.line_quantity) FILTER (WHERE NOT lo.is_bundle), 0)     AS lines_typed
    FROM core.sold_line_offering_as_of(p_day) lo      -- only the lines in force on p_day
    JOIN core.deal d ON d.deal_id = lo.deal_id
    JOIN core.norm_deal_stage st ON st.code = d.norm_stage
    LEFT JOIN core.deal_offering_override ov ON ov.deal_id = lo.deal_id AND ov.offering_id = lo.offering_id
    WHERE st.is_won
    GROUP BY lo.deal_id, lo.source_identity_id, lo.offering_id, 4, ov.mode, ov.fixed_quantity
  ) g
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = g.source_identity_id
  GROUP BY lc.customer_id, g.source_identity_id, g.offering_id, g.unit_code
$$;

-- Every source identity named by a member of a migration chain (NULL once when a member names none). A change to
-- any member can move the chain's counted row from one identity's rollup to another's, so each of them is queued.
CREATE FUNCTION core.ticket_chain_identities(p_chain_root bigint) RETURNS SETOF bigint
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  SELECT t.source_identity_id FROM core.ticket t WHERE t.ticket_id = p_chain_root
  UNION
  SELECT t.source_identity_id FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
$$;

-- The earliest open time in a ticket's whole migration chain (every hop, earlier and later). A change to any
-- hop can alter the days from the start of the chain onward. Takes the chain root; the root row is read by
-- its primary key and the later hops through ticket_chain_idx.
CREATE FUNCTION core.ticket_chain_start(p_chain_root bigint) RETURNS timestamp with time zone
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  SELECT min(o) FROM (
    SELECT t.opened_at AS o FROM core.ticket t WHERE t.ticket_id = p_chain_root
    UNION ALL
    SELECT t.opened_at FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
  ) x
$$;

-- Passes a changed root and depth down to the later hops. It writes only rows whose root or depth differ, so the
-- trigger that fires for each updated descendant finds every row already correct and writes nothing: re-pointing a
-- ticket with 4 later hops costs 5 row updates. No session state is involved.
CREATE FUNCTION core.ticket_propagate_chain() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  WITH RECURSIVE down AS (
    SELECT t.ticket_id, NEW.chain_root_ticket_id AS root, NEW.chain_depth + 1 AS depth
    FROM core.ticket t WHERE t.migrated_from_ticket_id = NEW.ticket_id
    UNION ALL
    SELECT t.ticket_id, d.root, d.depth + 1
    FROM core.ticket t JOIN down d ON t.migrated_from_ticket_id = d.ticket_id
    WHERE d.depth <= 21
  )
  UPDATE core.ticket t SET chain_root_ticket_id = d.root, chain_depth = d.depth
  FROM down d
  WHERE t.ticket_id = d.ticket_id
    AND (t.chain_root_ticket_id, t.chain_depth) IS DISTINCT FROM (d.root, d.depth);
  RETURN NULL;
END $$;

-- Keeps chain_root_ticket_id and chain_depth: taken from the legacy ticket on insert and whenever
-- migrated_from_ticket_id changes. The BEFORE triggers sort first by name, so the chain is set before the loop
-- checks run. When a ticket's own root or depth changes, the AFTER trigger passes it down to its later hops
-- (rare: only a re-linked chain). A chain deeper than 20 hops fails the CHECK on chain_depth.
CREATE FUNCTION core.ticket_set_chain() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE v_root bigint; v_depth int;
BEGIN
  IF NEW.migrated_from_ticket_id IS NULL THEN
    NEW.chain_root_ticket_id := NEW.ticket_id;
    NEW.chain_depth := 0;
  ELSE
    SELECT p.chain_root_ticket_id, p.chain_depth + 1 INTO v_root, v_depth
    FROM core.ticket p WHERE p.ticket_id = NEW.migrated_from_ticket_id;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'legacy ticket % does not exist', NEW.migrated_from_ticket_id USING ERRCODE = 'foreign_key_violation';
    END IF;
    NEW.chain_root_ticket_id := v_root;
    NEW.chain_depth := v_depth;     -- above 20 fails the CHECK
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION core.touch_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;

-- Whether a value of this type can be compared with "=" (so IS DISTINCT FROM and EXCEPT work on it) in the way the
-- generated comparison needs. json, xml and point have no equality operator, and box has one that compares AREAS (two
-- different boxes of the same area are "equal", so a real change would go unseen, and EXCEPT cannot hash or sort it).
-- The test is therefore not "an = operator exists" (any schema may hold one: a role with CREATE anywhere could plant
-- x.= (json, json) and make the generated SQL fail under the pinned path) but "the type has a DEFAULT btree or hash
-- operator class in pg_catalog": that class is the type's definition of equality, nobody but the superuser can add to
-- it, and the "=" the generated SQL resolves (pg_catalog is first on the pinned path) is its operator. The answer errs
-- toward false, which is safe: a column judged not comparable is compared as text, and two equal values never differ as
-- text, so the worst case is a spurious change (an extra queue row), never a missed one or an error. The two callers
-- below test the common case (the type has such a class of its own) in one set lookup and call this function only for the
-- rest, which keeps the per-statement catalog cost low. A domain is judged by its base type, an array by its element
-- type; enums, ranges and multiranges always compare; any other type needs such a class.
CREATE FUNCTION core.type_has_equality(p_type oid) RETURNS boolean
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  SELECT CASE
           WHEN t.typtype = 'd' THEN core.type_has_equality(t.typbasetype)
           WHEN t.typcategory = 'A' AND t.typelem <> 0 THEN core.type_has_equality(t.typelem)
           WHEN t.typtype IN ('e', 'r', 'm') THEN true
           ELSE EXISTS (SELECT 1 FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                        WHERE c.opcintype = t.oid AND c.opcdefault AND m.amname IN ('btree', 'hash')
                          AND c.opcnamespace = 'pg_catalog'::regnamespace)
         END
  FROM pg_type t WHERE t.oid = p_type
$$;

-- Shared helpers
-- Today as a UTC day, whatever the session's time zone. Unpinned and inlined on purpose (see core.deal_quantity):
-- every call in the body matches pg_catalog signatures exactly, with no implicit cast (the zone is typed text).
CREATE FUNCTION core.utc_today() RETURNS date
    LANGUAGE sql STABLE PARALLEL SAFE
    AS $$
  SELECT (now() AT TIME ZONE 'UTC'::text)::date
$$;


-- ===========================================================================
-- Functions: fin
-- ===========================================================================

CREATE FUNCTION fin.cost_entry_guard() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'cost entries are never deleted; enter a superseding row';
  ELSIF TG_OP = 'INSERT' THEN
    NEW.is_superseded := false;
    RETURN NEW;
  END IF;
  -- UPDATE: only the superseded flag may change, only to true, and only for a row that a superseding row
  -- already points at. The flag is set by fin.cost_entry_mark_superseded() right after that row is inserted;
  -- no session setting can authorize it, so a cost cannot be hidden without a replacement.
  IF (to_jsonb(NEW) - 'is_superseded') IS DISTINCT FROM (to_jsonb(OLD) - 'is_superseded')
     OR (OLD.is_superseded AND NOT NEW.is_superseded) THEN
    RAISE EXCEPTION 'cost entries are immutable; enter a superseding row';
  END IF;
  IF NEW.is_superseded AND NOT OLD.is_superseded
     AND NOT EXISTS (SELECT 1 FROM fin.cost_entry s WHERE s.supersedes_entry_id = NEW.cost_entry_id) THEN
    RAISE EXCEPTION 'a cost entry is superseded only by inserting its superseding row';
  END IF;
  RETURN NEW;
END $$;

-- Marks the row a new entry supersedes. Runs after the insert, so the superseding row exists when the guard
-- above checks the flag change.
CREATE FUNCTION fin.cost_entry_mark_superseded() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  UPDATE fin.cost_entry SET is_superseded = true
  WHERE cost_entry_id = NEW.supersedes_entry_id AND NOT is_superseded;
  RETURN NULL;
END $$;


-- ===========================================================================
-- Functions: landing
-- ===========================================================================

-- The deleted version's payload: an empty object. Its hash equals the Python side's
-- payload_hash({}) (sha256 of the canonical JSON '{}'), so a source that later reports the record as
-- deleted with an empty payload is recognised as unchanged, and a record that comes back differs.
-- Deliberately NOT pinned: a SET clause stops inlining, and inlined this IMMUTABLE constant folds
-- into the sweep's UPDATE / INSERT once instead of being called per row. It references only
-- schema-qualified pg_catalog functions, so the caller's search_path cannot redirect it.
CREATE FUNCTION landing.empty_payload_hash() RETURNS bytea
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT pg_catalog.sha256(pg_catalog.convert_to('{}', 'UTF8')) $$;

-- ---- sweep start: how much would be marked -----------------------------------------------------
-- live: current keys of the feed not deleted and last received before the run began.
-- missing: those not in the seen set. The runner compares missing/live with its safety ratio before
-- any key is marked. One anti-join scan over the feed's current rows.
CREATE FUNCTION landing.full_compare_candidates(p_job_id bigint, p_source_system_id smallint, p_entity text, p_started_before timestamp with time zone) RETURNS TABLE(live bigint, missing bigint)
    LANGUAGE sql STABLE
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  SELECT count(*),
         count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                                            WHERE s.job_id = p_job_id AND s.source_key = c.source_key))
  FROM landing.source_record_current c
  WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
    AND NOT c.is_deleted AND c.last_received_at < p_started_before
$$;

-- ---- one sweep slice ------------------------------------------------------------------------------
-- Scans up to p_batch current keys of the feed after p_after_key (all current keys, deleted or not,
-- so the keyset walk is a plain PK range scan), marks the unseen live ones deleted, and returns
-- (marked, scanned, last_key). last_key NULL means the feed is fully swept. Marked rows are locked
-- and re-checked, so a concurrent writer that just changed a key wins. The caller runs one slice per
-- transaction and stores last_key in full_compare_state in the same transaction.
--
-- Every slice re-checks, in its own transaction and before marking anything (cold review,
-- 2026-11-29), so no caller path can sweep unsafely:
--   * the job's state is in phase 'sweep'                                  else SQLSTATE CF003;
--   * the seen keys are still there: a crash or failover empties the UNLOGGED table whole, so
--     seen_count > 0 with no seen row left means they were lost           -> SQLSTATE CF001 (restart);
--   * the pass saw something (seen_count > 0 when the feed has live keys) -> SQLSTATE CF002 (refused);
--   * the stored share to mark is within the limit given by the caller (p_max_delete_ratio, or at
--     most p_always_allow keys whatever the share)                        -> SQLSTATE CF002 (refused).
CREATE FUNCTION landing.full_compare_sweep(p_job_id bigint, p_source_system_id smallint, p_entity text, p_load_batch_id bigint, p_started_before timestamp with time zone, p_after_key text, p_batch integer, p_max_delete_ratio numeric DEFAULT 0.2, p_always_allow bigint DEFAULT 0) RETURNS TABLE(marked bigint, scanned bigint, last_key text)
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET plan_cache_mode TO 'force_custom_plan'
    AS $$
DECLARE
  v_last    text;
  v_scanned bigint;
  v_marked  bigint;
  v_state   landing.full_compare_state%ROWTYPE;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;
  IF p_max_delete_ratio IS NULL OR p_max_delete_ratio <= 0 OR p_max_delete_ratio > 1
     OR p_always_allow IS NULL OR p_always_allow < 0 THEN
    RAISE EXCEPTION 'p_max_delete_ratio must be in (0, 1] and p_always_allow >= 0';
  END IF;

  SELECT * INTO v_state FROM landing.full_compare_state fs WHERE fs.job_id = p_job_id FOR SHARE;
  IF NOT FOUND OR v_state.phase <> 'sweep' THEN
    RAISE EXCEPTION 'full_compare job % is not in its sweep phase', p_job_id USING ERRCODE = 'CF003';
  END IF;
  -- The pass writes a sentinel seen key '' in its first page's transaction; a restart deletes it
  -- first. Its absence while keys were counted means the seen set is not whole.
  IF v_state.seen_count > 0
     AND NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                     WHERE s.job_id = p_job_id AND s.source_key = '') THEN
    RAISE EXCEPTION 'full_compare job %: seen keys were lost (crash or failover); the pass must restart',
      p_job_id USING ERRCODE = 'CF001';
  END IF;
  IF v_state.live_count > 0 AND v_state.seen_count = 0 THEN
    RAISE EXCEPTION 'full_compare job %: the source listed nothing but % live records exist; nothing marked',
      p_job_id, v_state.live_count USING ERRCODE = 'CF002';
  END IF;
  IF v_state.candidate_count > p_always_allow
     AND v_state.candidate_count::numeric > p_max_delete_ratio * v_state.live_count THEN
    RAISE EXCEPTION 'full_compare job %: % of % live records would be marked deleted, above the limit',
      p_job_id, v_state.candidate_count, v_state.live_count USING ERRCODE = 'CF002';
  END IF;

  SELECT max(k.source_key), count(*) INTO v_last, v_scanned
  FROM (SELECT c.source_key FROM landing.source_record_current c
        WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
          AND (p_after_key IS NULL OR c.source_key > p_after_key)
        ORDER BY c.source_key LIMIT p_batch) k;

  IF v_scanned = 0 THEN
    RETURN QUERY SELECT 0::bigint, 0::bigint, NULL::text;
    RETURN;
  END IF;

  WITH doomed AS (
    SELECT c.source_key
    FROM landing.source_record_current c
    WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity
      AND (p_after_key IS NULL OR c.source_key > p_after_key) AND c.source_key <= v_last
      AND NOT c.is_deleted AND c.last_received_at < p_started_before
      AND NOT EXISTS (SELECT 1 FROM landing.full_compare_seen s
                      WHERE s.job_id = p_job_id AND s.source_key = c.source_key)
    FOR UPDATE OF c
  ),
  upd AS (
    UPDATE landing.source_record_current c
    SET is_deleted = true, payload_hash = landing.empty_payload_hash(), last_received_at = now()
    FROM doomed d
    WHERE c.source_system_id = p_source_system_id AND c.entity = p_entity AND c.source_key = d.source_key
      AND NOT c.is_deleted AND c.last_received_at < p_started_before   -- re-checked after the lock
    RETURNING c.source_key
  )
  INSERT INTO landing.source_record (source_system_id, entity, source_key, load_batch_id,
                                     payload, payload_hash, is_deleted, source_updated_at)
  SELECT p_source_system_id, p_entity, u.source_key, p_load_batch_id,
         '{}'::jsonb, landing.empty_payload_hash(), true, NULL
  FROM upd u;
  GET DIAGNOSTICS v_marked = ROW_COUNT;

  IF v_scanned < p_batch THEN
    RETURN QUERY SELECT v_marked, v_scanned, NULL::text;   -- last slice
  ELSE
    RETURN QUERY SELECT v_marked, v_scanned, v_last;
  END IF;
END $$;

CREATE FUNCTION landing.ingest_job_refuse_attempt_edit() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'ingest job % is % and keeps its attempt record (attempts, last_error)', OLD.job_id, OLD.status;
END $$;

-- A finished job is history: its status cannot change again. A retry puts a running job back to
-- queued with a later not_before; it never reopens a terminal row.
CREATE FUNCTION landing.ingest_job_refuse_reopen() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF OLD.status IN ('succeeded','failed','cancelled') AND NEW.status IS DISTINCT FROM OLD.status THEN
    RAISE EXCEPTION 'ingest job % is % and cannot become %', OLD.job_id, OLD.status, NEW.status;
  END IF;
  RETURN NEW;
END $$;

-- Only a running job can succeed. The worker ends a job it holds the lease of ('WHERE status = 'running''); a
-- job that was never claimed, or is paused, cannot be marked succeeded by a bare UPDATE (a role with column
-- UPDATE on status could otherwise forge it and leave the lease, the load batches and the checkpoint behind).
CREATE FUNCTION landing.ingest_job_refuse_unearned_success() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'ingest job % is % and cannot become succeeded; only a running job can', OLD.job_id, OLD.status;
END $$;

-- A closed parity run is history: its status, finish time and error cannot change again. The worker closes a
-- run only 'WHERE status = 'running'', and parity_close_with_job closes only running runs.
CREATE FUNCTION landing.parity_refuse_closed_edit() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'parity run % is % and keeps its result (status, finished_at, error)', OLD.parity_id, OLD.status;
END $$;

-- A parity run cannot outlive its job: when a parity job reaches a terminal status while its run is
-- still 'running' (cancelled while queued or paused, failed by lease reclaim, or ended without
-- finishing the compare), the run is closed 'failed' in the same transaction. Its scratch pairs are
-- NOT deleted here (this fires inside claim and cancel transactions; a run may hold tens of millions
-- of pairs): landing.purge_parity_pairs removes the pairs of closed runs in key batches.
-- SECURITY DEFINER (the one function that is): a cancel runs as the API role, which holds no UPDATE on
-- parity_run (a column grant would let it write a result), and the trigger closes the run as the owner.
-- Search path pinned, every name schema-qualified; it takes no argument and is reachable only as a trigger.
CREATE FUNCTION landing.parity_close_with_job() RETURNS trigger
    LANGUAGE plpgsql
    SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  UPDATE landing.parity_run
  SET status = 'failed', finished_at = now(),
      error = COALESCE(error, 'parity job ended ' || NEW.status || ' before the comparison finished')
  WHERE job_id = NEW.job_id AND status = 'running';
  RETURN NULL;
END $$;

-- A parity run cannot start against a shadow job whose hashes were purged.
CREATE FUNCTION landing.parity_refuse_purged_shadow() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  j record;
BEGIN
  -- Lock first, test after: a row lock that waits for a purge call re-reads the committed version,
  -- whereas a WHERE on the purge columns would be judged on the old version and skip the wait.
  FOR j IN
    SELECT i.job_id, i.shadow_purge_started_at, i.shadow_purged_at
    FROM landing.ingest_job i
    WHERE i.job_id IN (NEW.left_shadow_job_id, NEW.right_shadow_job_id)
    ORDER BY i.job_id
    FOR SHARE
  LOOP
    IF j.shadow_purge_started_at IS NOT NULL OR j.shadow_purged_at IS NOT NULL THEN
      RAISE EXCEPTION 'parity run refers to a shadow job whose records were purged'
        USING ERRCODE = 'U0001';   -- shadow_purged: cem maps it to ShadowPurgedError (HTTP 409)
    END IF;
  END LOOP;
  RETURN NEW;
END $$;

-- ---- seen-key purge ---------------------------------------------------------------------------------
-- Seen keys are needed only until the sweep ends. Deletes up to p_batch seen keys of one job whose
-- state is 'done' or whose job is finished (succeeded, failed, cancelled), in key order after
-- p_after_key, and returns (deleted, job_id, last_key) — the same calling contract as
-- landing.purge_parity_pairs: pass job_id and last_key back while last_key is not NULL; stop when
-- job_id is NULL. A job still queued, running or paused keeps its keys (it may resume).
CREATE FUNCTION landing.purge_full_compare_seen(p_batch integer DEFAULT 50000, p_job_id bigint DEFAULT NULL::bigint, p_after_key text DEFAULT NULL::text) RETURNS TABLE(deleted bigint, job_id bigint, last_key text)
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET plan_cache_mode TO 'force_custom_plan'
    AS $$   -- see full_compare_sweep: keeps the key bounds usable
DECLARE
  v_job   bigint;
  v_hi    text;
  v_count bigint;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;

  IF p_job_id IS NOT NULL THEN
    -- A named job (every call after the first of a drain): read its state by primary key. The loose
    -- index scan below would restart at the job's lowest key and walk every dead index entry of the
    -- batches already deleted (nothing vacuums between them).
    SELECT j.job_id INTO v_job
    FROM landing.ingest_job j
    LEFT JOIN landing.full_compare_state st ON st.job_id = j.job_id
    WHERE j.job_id = p_job_id AND (st.phase = 'done' OR j.status IN ('succeeded','failed','cancelled'));
  ELSE
    -- Driven from the seen table (a loose index scan over its distinct job ids), not from
    -- full_compare_state, which grows forever: the cost is the number of jobs that still hold keys.
    WITH RECURSIVE held(job_id) AS (
      SELECT min(x.job_id) FROM landing.full_compare_seen x
      UNION ALL
      SELECT (SELECT min(x.job_id) FROM landing.full_compare_seen x WHERE x.job_id > h.job_id)
      FROM held h WHERE h.job_id IS NOT NULL
    )
    SELECT h.job_id INTO v_job
    FROM held h
    JOIN landing.ingest_job j ON j.job_id = h.job_id
    LEFT JOIN landing.full_compare_state st ON st.job_id = h.job_id
    WHERE st.phase = 'done' OR j.status IN ('succeeded','failed','cancelled')
    ORDER BY h.job_id
    LIMIT 1;
  END IF;

  IF v_job IS NULL THEN
    IF p_job_id IS NOT NULL THEN
      -- The named job has nothing left (its last batch drained exactly): report it finished so the
      -- caller moves on to the next job instead of reading "nothing due".
      RETURN QUERY SELECT 0::bigint, p_job_id, NULL::text;
    ELSE
      RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
    END IF;
    RETURN;
  END IF;

  SELECT max(k.source_key) INTO v_hi
  FROM (SELECT x.source_key FROM landing.full_compare_seen x
        WHERE x.job_id = v_job AND (p_after_key IS NULL OR x.source_key > p_after_key)
        ORDER BY x.source_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
  ELSE
    DELETE FROM landing.full_compare_seen x
    WHERE x.job_id = v_job AND (p_after_key IS NULL OR x.source_key > p_after_key)
      AND x.source_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
  END IF;

  IF v_count < p_batch THEN
    RETURN QUERY SELECT v_count, v_job, NULL::text;
  ELSE
    RETURN QUERY SELECT v_count, v_job, v_hi;
  END IF;
END $$;

-- ---- parity scratch purge ------------------------------------------------------------------------
-- Deletes up to p_batch pairs of ONE closed run (status 'completed' or 'failed'; a running run keeps
-- its pairs, it may resume) in left-key order after p_after_key and returns (deleted, parity_id,
-- last_key): the calling contract of landing.purge_full_compare_seen. Pass parity_id and last_key
-- back while last_key is not NULL; stop when parity_id is NULL. Driven from the pair table (a loose
-- index scan over its distinct parity ids), not from parity_run, which grows forever.
CREATE FUNCTION landing.purge_parity_pairs(p_batch integer DEFAULT 50000, p_parity_id bigint DEFAULT NULL::bigint, p_after_key text DEFAULT NULL::text) RETURNS TABLE(deleted bigint, parity_id bigint, last_key text)
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET plan_cache_mode TO 'force_custom_plan'
    AS $$
DECLARE
  v_run   bigint;
  v_hi    text;
  v_count bigint;
BEGIN
  IF p_batch < 1 THEN
    RAISE EXCEPTION 'p_batch must be positive';
  END IF;

  IF p_parity_id IS NOT NULL THEN
    -- A named run (every call after the first of a drain): read its status by primary key and let
    -- the keyset probe below, from p_after_key, find the keys. The loose index scan in the other
    -- branch would restart at the run's lowest left_key and walk every dead index entry of the
    -- batches already deleted (nothing vacuums between them): quadratic in the run's size.
    SELECT r.parity_id INTO v_run FROM landing.parity_run r
    WHERE r.parity_id = p_parity_id AND r.status <> 'running';
  ELSE
    WITH RECURSIVE held(parity_id) AS (
      SELECT min(x.parity_id) FROM landing.parity_pair x
      UNION ALL
      SELECT (SELECT min(x.parity_id) FROM landing.parity_pair x WHERE x.parity_id > h.parity_id)
      FROM held h WHERE h.parity_id IS NOT NULL
    )
    SELECT h.parity_id INTO v_run
    FROM held h
    JOIN landing.parity_run r ON r.parity_id = h.parity_id
    WHERE r.status <> 'running'
    ORDER BY h.parity_id
    LIMIT 1;
  END IF;

  IF v_run IS NULL THEN
    IF p_parity_id IS NOT NULL THEN
      -- The named run has nothing left (its last batch drained exactly), or is still running:
      -- report it finished so the caller moves on instead of reading "nothing due".
      RETURN QUERY SELECT 0::bigint, p_parity_id, NULL::text;
    ELSE
      RETURN QUERY SELECT 0::bigint, NULL::bigint, NULL::text;
    END IF;
    RETURN;
  END IF;

  SELECT max(k.left_key) INTO v_hi
  FROM (SELECT x.left_key FROM landing.parity_pair x
        WHERE x.parity_id = v_run AND (p_after_key IS NULL OR x.left_key > p_after_key)
        ORDER BY x.left_key LIMIT p_batch) k;

  IF v_hi IS NULL THEN
    v_count := 0;
  ELSE
    DELETE FROM landing.parity_pair x
    WHERE x.parity_id = v_run AND (p_after_key IS NULL OR x.left_key > p_after_key)
      AND x.left_key <= v_hi;
    GET DIAGNOSTICS v_count = ROW_COUNT;
  END IF;

  IF v_count < p_batch THEN
    RETURN QUERY SELECT v_count, v_run, NULL::text;
  ELSE
    RETURN QUERY SELECT v_count, v_run, v_hi;
  END IF;
END $$;

-- Job history is kept forever (owner, 2026-11-28): jobs, their batch links and parity results are
CREATE FUNCTION landing.refuse_delete() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are kept forever and cannot be deleted', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

-- Append-only: rows are never changed or removed.
CREATE FUNCTION landing.refuse_update() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are append-only and cannot be changed', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

-- Creates (idempotently) the partition of one running shadow job. The shadow run calls it in its own
-- short transaction before the first page. CREATE TABLE standalone + CHECK + ATTACH PARTITION: ATTACH
-- takes SHARE UPDATE EXCLUSIVE on the parent (readers and writers of other partitions go on) and
-- skips the validation scan thanks to the CHECK, where CREATE TABLE ... PARTITION OF would take
-- ACCESS EXCLUSIVE on the parent. The function-level lock_timeout bounds the wait (behind a running
-- DETACH ... CONCURRENTLY, say): a timeout is a transient, retryable failure of the run (55P03; the
-- worker defers the job without counting an attempt). Two callers for one job (a reclaim overlapping
-- the old owner's ensure) are serialized on the job row, FOR NO KEY UPDATE, held to the end of the
-- caller's transaction: no advisory lock (no session state across a transaction-mode pooler), and
-- the job's kind / finished state is re-checked under the lock.
CREATE FUNCTION landing.shadow_partition_ensure(p_job_id bigint) RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET lock_timeout TO '5s'
    AS $$
DECLARE
  v_name text;
  v_rel  regclass;
BEGIN
  -- Lock the job row first (NO KEY UPDATE: it conflicts with another ensure and with the runner's
  -- gate, not with the foreign-key checks of the checkpoint / batch-link inserts).
  PERFORM 1 FROM landing.ingest_job j
  WHERE j.job_id = p_job_id AND j.kind = 'shadow' AND j.finished_at IS NULL
  FOR NO KEY UPDATE;
  IF p_job_id IS NULL OR NOT FOUND THEN
    RAISE EXCEPTION 'job % is not a running shadow job: no shadow_record partition is created for it', p_job_id;
  END IF;
  v_name := format('shadow_record_j%s', p_job_id);

  v_rel := to_regclass(format('landing.%I', v_name));
  IF v_rel IS NOT NULL AND EXISTS (SELECT 1 FROM pg_inherits i
                                   WHERE i.inhrelid = v_rel
                                     AND i.inhparent = 'landing.shadow_record'::regclass) THEN
    RETURN;   -- attached already
  END IF;

  -- Not attached: create what is missing (a standalone table left by an earlier attempt is reused).
  IF v_rel IS NULL THEN
    EXECUTE format('CREATE TABLE landing.%I (LIKE landing.shadow_record INCLUDING DEFAULTS INCLUDING INDEXES)', v_name);
    v_rel := to_regclass(format('landing.%I', v_name));
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = v_rel AND conname = v_name || '_job_id_chk') THEN
    EXECUTE format('ALTER TABLE landing.%I ADD CONSTRAINT %I CHECK (job_id = %s)', v_name, v_name || '_job_id_chk', p_job_id);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = v_rel AND tgname = 'utc_guard') THEN
    EXECUTE format('CREATE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', v_name);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = v_rel AND tgname = 'refuse_truncate') THEN
    EXECUTE format('CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', v_name);
  END IF;
  EXECUTE format('ALTER TABLE landing.shadow_record ATTACH PARTITION landing.%I FOR VALUES IN (%s)', v_name, p_job_id);
END $$;

-- Step 1 of the shadow purge. Picks the oldest due shadow job, locks it, marks the purge started and
-- reports its partition. The caller then runs step 2 (below) and step 3, landing.shadow_purge_finish.
CREATE FUNCTION landing.shadow_purge_begin(p_keep interval DEFAULT '30 days'::interval, p_job_id bigint DEFAULT NULL::bigint) RETURNS TABLE(job_id bigint, partition_name text, state text)
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  v_job  bigint;
  v_name text;
  v_skip bigint[] := '{}';
BEGIN
  IF p_keep < interval '30 days' THEN
    RAISE EXCEPTION 'shadow records are kept at least 30 days; % asked', p_keep;
  END IF;
  -- The re-check below relies on each statement taking a NEW snapshot. Under REPEATABLE READ or
  -- SERIALIZABLE every statement shares the transaction's first snapshot, so a parity run committed
  -- after it stays invisible and the re-check would silently pass: refuse to run there.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'landing.shadow_purge_begin must run under READ COMMITTED, not %',
      current_setting('transaction_isolation');
  END IF;

  -- The row lock is held to commit: a second purger skips this job (it takes another due job, or
  -- gets no row), and a parity run being created waits on it (see the trigger below).
  LOOP
    SELECT j.job_id INTO v_job
    FROM landing.ingest_job j
    WHERE j.kind = 'shadow' AND j.finished_at IS NOT NULL AND j.shadow_purged_at IS NULL
      AND j.finished_at < now() - p_keep
      AND (p_job_id IS NULL OR j.job_id = p_job_id)
      AND j.job_id <> ALL (v_skip)
      AND NOT EXISTS (SELECT 1 FROM landing.parity_run p
                      WHERE p.status = 'running'
                        AND j.job_id IN (p.left_shadow_job_id, p.right_shadow_job_id))
    ORDER BY j.finished_at, j.job_id
    LIMIT 1
    FOR UPDATE OF j SKIP LOCKED;

    IF v_job IS NULL THEN
      RETURN;   -- nothing is due
    END IF;

    -- Re-check under the lock, in a new statement (fresh snapshot): the NOT EXISTS above was judged
    -- on the snapshot taken before the lock, so a parity run committed in between is missed there.
    EXIT WHEN NOT EXISTS (SELECT 1 FROM landing.parity_run p
                          WHERE p.status = 'running'
                            AND v_job IN (p.left_shadow_job_id, p.right_shadow_job_id));
    v_skip := v_skip || v_job;   -- in use by a running parity run: try the next due job
  END LOOP;

  -- From here a new parity run against this job is refused (landing.parity_refuse_purged_shadow).
  -- A job whose purge started earlier but did not finish is still due: this call resumes it.
  UPDATE landing.ingest_job SET shadow_purge_started_at = now()
  WHERE ingest_job.job_id = v_job AND shadow_purge_started_at IS NULL;

  v_name := format('shadow_record_j%s', v_job);
  RETURN QUERY
  SELECT v_job, v_name,
         CASE WHEN i.inhrelid IS NOT NULL AND i.inhdetachpending THEN 'detach_pending'
              WHEN i.inhrelid IS NOT NULL THEN 'attached'
              WHEN c.oid IS NOT NULL THEN 'detached'
              ELSE 'absent' END
  FROM (SELECT 1) AS one
  LEFT JOIN pg_class c ON c.relname = v_name AND c.relnamespace = 'landing'::regnamespace
  LEFT JOIN pg_inherits i ON i.inhrelid = c.oid AND i.inhparent = 'landing.shadow_record'::regclass;
END $$;

-- Step 3: requires the purge to have started and the partition to be detached or gone, drops the
-- detached table and stamps the job. Returns the rows removed: pg_class.reltuples (an estimate), or
-- an exact count when the table was never analyzed (reltuples = -1). Idempotent: a job already
-- stamped returns 0.
CREATE FUNCTION landing.shadow_purge_finish(p_job_id bigint) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    SET lock_timeout TO '5s'
    AS $$
DECLARE
  v_started timestamptz;
  v_purged  timestamptz;
  v_name    text := format('shadow_record_j%s', p_job_id);
  v_rel     regclass;
  v_rows    bigint := 0;
  v_est     real;
BEGIN
  SELECT j.shadow_purge_started_at, j.shadow_purged_at INTO v_started, v_purged
  FROM landing.ingest_job j
  WHERE j.job_id = p_job_id AND j.kind = 'shadow'
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'job % is not a shadow job', p_job_id;
  END IF;
  IF v_purged IS NOT NULL THEN
    RETURN 0;
  END IF;
  IF v_started IS NULL THEN
    RAISE EXCEPTION 'the purge of shadow job % was not started (landing.shadow_purge_begin)', p_job_id;
  END IF;

  v_rel := to_regclass(format('landing.%I', v_name));
  IF v_rel IS NOT NULL THEN
    IF EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = v_rel) THEN
      RAISE EXCEPTION 'partition % of shadow job % is still attached or detaching: detach it first', v_name, p_job_id;
    END IF;
    SELECT c.reltuples INTO v_est FROM pg_class c WHERE c.oid = v_rel;
    IF v_est >= 0 THEN
      v_rows := v_est::bigint;
    ELSE
      EXECUTE format('SELECT count(*) FROM landing.%I', v_name) INTO v_rows;
    END IF;
    EXECUTE format('DROP TABLE landing.%I', v_name);
  END IF;

  UPDATE landing.ingest_job SET shadow_purged_at = clock_timestamp() WHERE ingest_job.job_id = p_job_id;
  RETURN v_rows;
END $$;


-- ===========================================================================
-- Functions: summary
-- ===========================================================================

-- The job's claim. ONE statement marks every unprocessed row processed and returns what it marked, coalesced
-- to one row per scope and target (customer_id is set only for the 'customer' scope; an identity is one target
-- whatever customer its link named, and the ticket_day and alert_day scopes carry the identity to rebuild) with the earliest from_day (NULL when any row asks for the whole history)
-- and the number of rows behind it. Only rows already committed are seen, so a writer's row that commits later
-- is claimed by the next call, and a writer never has to look at the queue. The job rebuilds from what this
-- returns, in the same transaction.
-- Supersession: a ticket_all_day (alert_all_day) row rebuilds every identity from its from_day, so it covers every
-- ticket_day and ticket_noid_day (alert_day, alert_noid_day) row of the same entity whose from_day is on or after its
-- own; the job may drop those rows from what it rebuilds. A row for an earlier from_day is not covered.
CREATE FUNCTION summary.claim_rebuild() RETURNS TABLE(scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
    LANGUAGE sql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
  WITH claimed AS (
    UPDATE summary.rebuild_queue q
    SET processed_at = pg_catalog.now()
    WHERE q.processed_at IS NULL
    RETURNING q.scope, q.source_identity_id, q.customer_id, q.from_day
  )
  SELECT c.scope,
         c.source_identity_id,
         CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END,
         CASE WHEN pg_catalog.bool_or(c.from_day IS NULL) THEN NULL ELSE pg_catalog.min(c.from_day) END,
         pg_catalog.count(*)
  FROM claimed c
  GROUP BY c.scope, c.source_identity_id, CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END
$$;

-- The job's claim. ONE statement marks every unprocessed row processed and returns what it marked, coalesced
-- to one row per scope and target (customer_id is set only for the 'customer' scope; an identity is one target
-- whatever customer its link named, and the ticket_day and alert_day scopes carry the identity to rebuild) with the earliest from_day (NULL when any row asks for the whole history)
-- and the number of rows behind it. Only rows already committed are seen, so a writer's row that commits later
-- is claimed by the next call, and a writer never has to look at the queue. The job rebuilds from what this
-- returns, in the same transaction.
-- Supersession: a ticket_all_day (alert_all_day) row rebuilds every identity from its from_day, so it covers every
-- ticket_day and ticket_noid_day (alert_day, alert_noid_day) row of the same entity whose from_day is on or after its
-- own; the job may drop those rows from what it rebuilds. A row for an earlier from_day is not covered.
CREATE FUNCTION summary.claim_rebuild(p_scopes text[]) RETURNS TABLE(scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
#variable_conflict use_column
DECLARE
  v_known text[] := ARRAY['identity', 'customer', 'ticket_day', 'ticket_noid_day', 'ticket_all_day',
                          'alert_day', 'alert_noid_day', 'alert_all_day', 'all_sold'];
  v_bad   text;
BEGIN
  IF p_scopes IS NULL THEN
    RAISE EXCEPTION 'summary.claim_rebuild: the scope list must not be NULL (use claim_rebuild() to claim every scope)'
      USING ERRCODE = '22023';
  END IF;
  SELECT pg_catalog.string_agg(pg_catalog.format('%L', u.s), ', ') INTO v_bad
  FROM (SELECT DISTINCT s FROM pg_catalog.unnest(p_scopes) AS t(s)
        WHERE s IS NULL OR s <> ALL (v_known)) AS u;
  IF v_bad IS NOT NULL THEN
    RAISE EXCEPTION 'summary.claim_rebuild: unknown rebuild scope(s): %', v_bad
      USING ERRCODE = '22023';
  END IF;
  RETURN QUERY
  WITH picked AS (
    SELECT q.rebuild_id
    FROM summary.rebuild_queue q
    WHERE q.processed_at IS NULL AND q.scope = ANY (p_scopes)
    ORDER BY q.rebuild_id
    FOR UPDATE OF q SKIP LOCKED
  ),
  claimed AS (
    UPDATE summary.rebuild_queue q
    SET processed_at = pg_catalog.now()
    FROM picked p
    WHERE q.rebuild_id = p.rebuild_id
    RETURNING q.scope, q.source_identity_id, q.customer_id, q.from_day
  )
  SELECT c.scope,
         c.source_identity_id,
         CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END,
         CASE WHEN pg_catalog.bool_or(c.from_day IS NULL) THEN NULL ELSE pg_catalog.min(c.from_day) END,
         pg_catalog.count(*)
  FROM claimed c
  GROUP BY c.scope, c.source_identity_id, CASE WHEN c.source_identity_id IS NULL THEN c.customer_id END;
END $$;

-- Deletes rows the job processed more than p_keep ago. Schedule it daily; returns the number of rows deleted.
-- Unprocessed rows are never deleted.
CREATE FUNCTION summary.purge_rebuild_queue(p_keep interval DEFAULT '30 days'::interval) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE v_n bigint;
BEGIN
  DELETE FROM summary.rebuild_queue q
  WHERE q.processed_at IS NOT NULL AND q.processed_at < pg_catalog.now() - p_keep;
  GET DIAGNOSTICS v_n = ROW_COUNT;
  RETURN v_n;
END $$;

-- A writer cannot choose its de-duplication key: queued_xid is always the writer's own transaction and a new row is
-- always unprocessed. Without this a writer could plant rows carrying the ids of transactions yet to come, and
-- those transactions would skip queuing because they believed they had already queued.
CREATE FUNCTION summary.rebuild_queue_force_xid() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  NEW.processed_at := NULL;
  RETURN NEW;
END $$;

-- A queue row is immutable once written, except that the job marks it processed (processed_at NULL -> not NULL, which
-- is all summary.claim_rebuild() does). Without this a writer could insert a row and then UPDATE its queued_xid to
-- the id of a transaction yet to come (directly or through INSERT ... ON CONFLICT (rebuild_id) DO UPDATE), and that
-- transaction would believe it had already queued and skip its own rows. WHEN: the function runs only for an update
-- that changes a column other than processed_at, or that changes a processed time already set (un-processing a row, or
-- re-dating it), so the claim itself pays no function call per row.
CREATE FUNCTION summary.rebuild_queue_refuse_update() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  RAISE EXCEPTION 'summary.rebuild_queue rows cannot be changed (only marked processed): rebuild_id %', OLD.rebuild_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;


-- ===========================================================================
-- Tables: core
-- ===========================================================================

-- Alert metadata. Partitioned by year, kept permanently, no default partition.
-- received_at is part of the alert's identity: every loader event for an alert must carry the
-- alert's original received time. Deliberately few indexes: highest-volume table.
CREATE TABLE core.alert (
    alert_id bigint NOT NULL,
    received_at timestamp with time zone NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    alert_type text,  -- category label only, never the alert body
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text NOT NULL,
    disposition text DEFAULT 'pending'::text NOT NULL,
    disposition_at timestamp with time zone,
    disposition_rule_id bigint,  -- the rule that decided it, if one did
    ticket_id bigint,  -- many alerts can fold into one ticket
    closed_at timestamp with time zone,
    source_metrics jsonb DEFAULT '{}'::jsonb NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_check CHECK (((ticket_id IS NULL) OR (disposition <> ALL (ARRAY['pending'::text, 'excluded_by_rule'::text])))),
    CONSTRAINT alert_check1 CHECK (((disposition = 'pending'::text) = (disposition_at IS NULL))),
    CONSTRAINT alert_disposition_check CHECK ((disposition = ANY (ARRAY['pending'::text, 'routed_to_customer'::text, 'excluded_by_rule'::text, 'closed_by_automation'::text, 'handed_to_person'::text]))),
    CONSTRAINT alert_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
)
PARTITION BY RANGE (received_at);

CREATE TABLE core.alert_2025 (
    alert_id bigint CONSTRAINT alert_alert_id_not_null NOT NULL,
    received_at timestamp with time zone CONSTRAINT alert_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT alert_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT alert_source_key_not_null NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    alert_type text,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text CONSTRAINT alert_norm_severity_not_null NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text CONSTRAINT alert_norm_status_not_null NOT NULL,
    disposition text DEFAULT 'pending'::text CONSTRAINT alert_disposition_not_null NOT NULL,
    disposition_at timestamp with time zone,
    disposition_rule_id bigint,
    ticket_id bigint,
    closed_at timestamp with time zone,
    source_metrics jsonb DEFAULT '{}'::jsonb CONSTRAINT alert_source_metrics_not_null NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() CONSTRAINT alert_updated_at_not_null NOT NULL,
    CONSTRAINT alert_check CHECK (((ticket_id IS NULL) OR (disposition <> ALL (ARRAY['pending'::text, 'excluded_by_rule'::text])))),
    CONSTRAINT alert_check1 CHECK (((disposition = 'pending'::text) = (disposition_at IS NULL))),
    CONSTRAINT alert_disposition_check CHECK ((disposition = ANY (ARRAY['pending'::text, 'routed_to_customer'::text, 'excluded_by_rule'::text, 'closed_by_automation'::text, 'handed_to_person'::text]))),
    CONSTRAINT alert_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.alert_2026 (
    alert_id bigint CONSTRAINT alert_alert_id_not_null NOT NULL,
    received_at timestamp with time zone CONSTRAINT alert_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT alert_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT alert_source_key_not_null NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    alert_type text,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text CONSTRAINT alert_norm_severity_not_null NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text CONSTRAINT alert_norm_status_not_null NOT NULL,
    disposition text DEFAULT 'pending'::text CONSTRAINT alert_disposition_not_null NOT NULL,
    disposition_at timestamp with time zone,
    disposition_rule_id bigint,
    ticket_id bigint,
    closed_at timestamp with time zone,
    source_metrics jsonb DEFAULT '{}'::jsonb CONSTRAINT alert_source_metrics_not_null NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() CONSTRAINT alert_updated_at_not_null NOT NULL,
    CONSTRAINT alert_check CHECK (((ticket_id IS NULL) OR (disposition <> ALL (ARRAY['pending'::text, 'excluded_by_rule'::text])))),
    CONSTRAINT alert_check1 CHECK (((disposition = 'pending'::text) = (disposition_at IS NULL))),
    CONSTRAINT alert_disposition_check CHECK ((disposition = ANY (ARRAY['pending'::text, 'routed_to_customer'::text, 'excluded_by_rule'::text, 'closed_by_automation'::text, 'handed_to_person'::text]))),
    CONSTRAINT alert_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.alert_2027 (
    alert_id bigint CONSTRAINT alert_alert_id_not_null NOT NULL,
    received_at timestamp with time zone CONSTRAINT alert_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT alert_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT alert_source_key_not_null NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    alert_type text,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text CONSTRAINT alert_norm_severity_not_null NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text CONSTRAINT alert_norm_status_not_null NOT NULL,
    disposition text DEFAULT 'pending'::text CONSTRAINT alert_disposition_not_null NOT NULL,
    disposition_at timestamp with time zone,
    disposition_rule_id bigint,
    ticket_id bigint,
    closed_at timestamp with time zone,
    source_metrics jsonb DEFAULT '{}'::jsonb CONSTRAINT alert_source_metrics_not_null NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() CONSTRAINT alert_updated_at_not_null NOT NULL,
    CONSTRAINT alert_check CHECK (((ticket_id IS NULL) OR (disposition <> ALL (ARRAY['pending'::text, 'excluded_by_rule'::text])))),
    CONSTRAINT alert_check1 CHECK (((disposition = 'pending'::text) = (disposition_at IS NULL))),
    CONSTRAINT alert_disposition_check CHECK ((disposition = ANY (ARRAY['pending'::text, 'routed_to_customer'::text, 'excluded_by_rule'::text, 'closed_by_automation'::text, 'handed_to_person'::text]))),
    CONSTRAINT alert_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.alert_2028 (
    alert_id bigint CONSTRAINT alert_alert_id_not_null NOT NULL,
    received_at timestamp with time zone CONSTRAINT alert_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT alert_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT alert_source_key_not_null NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    alert_type text,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text CONSTRAINT alert_norm_severity_not_null NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text CONSTRAINT alert_norm_status_not_null NOT NULL,
    disposition text DEFAULT 'pending'::text CONSTRAINT alert_disposition_not_null NOT NULL,
    disposition_at timestamp with time zone,
    disposition_rule_id bigint,
    ticket_id bigint,
    closed_at timestamp with time zone,
    source_metrics jsonb DEFAULT '{}'::jsonb CONSTRAINT alert_source_metrics_not_null NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() CONSTRAINT alert_updated_at_not_null NOT NULL,
    CONSTRAINT alert_check CHECK (((ticket_id IS NULL) OR (disposition <> ALL (ARRAY['pending'::text, 'excluded_by_rule'::text])))),
    CONSTRAINT alert_check1 CHECK (((disposition = 'pending'::text) = (disposition_at IS NULL))),
    CONSTRAINT alert_disposition_check CHECK ((disposition = ANY (ARRAY['pending'::text, 'routed_to_customer'::text, 'excluded_by_rule'::text, 'closed_by_automation'::text, 'handed_to_person'::text]))),
    CONSTRAINT alert_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.alert ALTER COLUMN alert_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.alert_alert_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- The variable path an alert takes before it is closed or reaches a person. Partitioned by year like its alert.
CREATE TABLE core.alert_step (
    alert_step_id bigint NOT NULL,
    alert_id bigint NOT NULL,
    alert_received_at timestamp with time zone NOT NULL,  -- same partition key as the alert
    step_seq smallint NOT NULL,
    step_kind text NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text NOT NULL,
    started_at timestamp with time zone NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT alert_step_check CHECK (((step_kind = 'evaluation'::text) OR (outcome <> ALL (ARRAY['matched'::text, 'not_matched'::text])))),
    CONSTRAINT alert_step_check1 CHECK (((step_kind <> 'evaluation'::text) OR (outcome <> 'succeeded'::text))),
    CONSTRAINT alert_step_check2 CHECK (((ended_at IS NULL) OR (ended_at >= started_at))),
    CONSTRAINT alert_step_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'skipped'::text, 'matched'::text, 'not_matched'::text]))),
    CONSTRAINT alert_step_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
)
PARTITION BY RANGE (alert_received_at);

CREATE TABLE core.alert_step_2025 (
    alert_step_id bigint CONSTRAINT alert_step_alert_step_id_not_null NOT NULL,
    alert_id bigint CONSTRAINT alert_step_alert_id_not_null NOT NULL,
    alert_received_at timestamp with time zone CONSTRAINT alert_step_alert_received_at_not_null NOT NULL,
    step_seq smallint CONSTRAINT alert_step_step_seq_not_null NOT NULL,
    step_kind text CONSTRAINT alert_step_step_kind_not_null NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text CONSTRAINT alert_step_outcome_not_null NOT NULL,
    started_at timestamp with time zone CONSTRAINT alert_step_started_at_not_null NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT alert_step_check CHECK (((step_kind = 'evaluation'::text) OR (outcome <> ALL (ARRAY['matched'::text, 'not_matched'::text])))),
    CONSTRAINT alert_step_check1 CHECK (((step_kind <> 'evaluation'::text) OR (outcome <> 'succeeded'::text))),
    CONSTRAINT alert_step_check2 CHECK (((ended_at IS NULL) OR (ended_at >= started_at))),
    CONSTRAINT alert_step_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'skipped'::text, 'matched'::text, 'not_matched'::text]))),
    CONSTRAINT alert_step_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

CREATE TABLE core.alert_step_2026 (
    alert_step_id bigint CONSTRAINT alert_step_alert_step_id_not_null NOT NULL,
    alert_id bigint CONSTRAINT alert_step_alert_id_not_null NOT NULL,
    alert_received_at timestamp with time zone CONSTRAINT alert_step_alert_received_at_not_null NOT NULL,
    step_seq smallint CONSTRAINT alert_step_step_seq_not_null NOT NULL,
    step_kind text CONSTRAINT alert_step_step_kind_not_null NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text CONSTRAINT alert_step_outcome_not_null NOT NULL,
    started_at timestamp with time zone CONSTRAINT alert_step_started_at_not_null NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT alert_step_check CHECK (((step_kind = 'evaluation'::text) OR (outcome <> ALL (ARRAY['matched'::text, 'not_matched'::text])))),
    CONSTRAINT alert_step_check1 CHECK (((step_kind <> 'evaluation'::text) OR (outcome <> 'succeeded'::text))),
    CONSTRAINT alert_step_check2 CHECK (((ended_at IS NULL) OR (ended_at >= started_at))),
    CONSTRAINT alert_step_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'skipped'::text, 'matched'::text, 'not_matched'::text]))),
    CONSTRAINT alert_step_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

CREATE TABLE core.alert_step_2027 (
    alert_step_id bigint CONSTRAINT alert_step_alert_step_id_not_null NOT NULL,
    alert_id bigint CONSTRAINT alert_step_alert_id_not_null NOT NULL,
    alert_received_at timestamp with time zone CONSTRAINT alert_step_alert_received_at_not_null NOT NULL,
    step_seq smallint CONSTRAINT alert_step_step_seq_not_null NOT NULL,
    step_kind text CONSTRAINT alert_step_step_kind_not_null NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text CONSTRAINT alert_step_outcome_not_null NOT NULL,
    started_at timestamp with time zone CONSTRAINT alert_step_started_at_not_null NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT alert_step_check CHECK (((step_kind = 'evaluation'::text) OR (outcome <> ALL (ARRAY['matched'::text, 'not_matched'::text])))),
    CONSTRAINT alert_step_check1 CHECK (((step_kind <> 'evaluation'::text) OR (outcome <> 'succeeded'::text))),
    CONSTRAINT alert_step_check2 CHECK (((ended_at IS NULL) OR (ended_at >= started_at))),
    CONSTRAINT alert_step_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'skipped'::text, 'matched'::text, 'not_matched'::text]))),
    CONSTRAINT alert_step_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

CREATE TABLE core.alert_step_2028 (
    alert_step_id bigint CONSTRAINT alert_step_alert_step_id_not_null NOT NULL,
    alert_id bigint CONSTRAINT alert_step_alert_id_not_null NOT NULL,
    alert_received_at timestamp with time zone CONSTRAINT alert_step_alert_received_at_not_null NOT NULL,
    step_seq smallint CONSTRAINT alert_step_step_seq_not_null NOT NULL,
    step_kind text CONSTRAINT alert_step_step_kind_not_null NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text CONSTRAINT alert_step_outcome_not_null NOT NULL,
    started_at timestamp with time zone CONSTRAINT alert_step_started_at_not_null NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT alert_step_check CHECK (((step_kind = 'evaluation'::text) OR (outcome <> ALL (ARRAY['matched'::text, 'not_matched'::text])))),
    CONSTRAINT alert_step_check1 CHECK (((step_kind <> 'evaluation'::text) OR (outcome <> 'succeeded'::text))),
    CONSTRAINT alert_step_check2 CHECK (((ended_at IS NULL) OR (ended_at >= started_at))),
    CONSTRAINT alert_step_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'skipped'::text, 'matched'::text, 'not_matched'::text]))),
    CONSTRAINT alert_step_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

ALTER TABLE core.alert_step ALTER COLUMN alert_step_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.alert_step_alert_step_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Company staff and groups that tickets are assigned to. Never a customer's person.
CREATE TABLE core.assignee (
    assignee_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,  -- the source's user or group id
    username text,
    display_name text,
    email text,
    kind text DEFAULT 'person'::text NOT NULL,
    team_id integer,  -- steward-curated; loaders do not overwrite it
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT assignee_kind_check CHECK ((kind = ANY (ARRAY['person'::text, 'group'::text, 'automation'::text])))
);

ALTER TABLE core.assignee ALTER COLUMN assignee_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.assignee_assignee_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Audit of curated (human-decided) data. Money tables audit into fin.
CREATE TABLE core.audit_log (
    audit_id bigint NOT NULL,
    table_name text NOT NULL,
    row_pk text NOT NULL,
    action text NOT NULL,
    actor text NOT NULL,  -- the signed-in person, supplied by the app: set_config('cem.actor', ..., true)
    db_user text NOT NULL,  -- the database login that made the change
    before_row jsonb,
    after_row jsonb,
    at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT audit_log_action_check CHECK ((action = ANY (ARRAY['INSERT'::text, 'UPDATE'::text, 'DELETE'::text])))
);

ALTER TABLE core.audit_log ALTER COLUMN audit_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.audit_log_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: automation platform (alerts, the steps they pass through, the rules that judge them)
-- CEM is not an observability platform: it records that a step ran, whether it completed, and how
-- long it took. Nothing about what the step saw.
-- ===========================================================================
CREATE TABLE core.automation_job (
    automation_job_id integer NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,
    name text NOT NULL,
    step_kind text NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT automation_job_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

ALTER TABLE core.automation_job ALTER COLUMN automation_job_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.automation_job_automation_job_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Rule metadata only; the rule logic stays in the platform.
CREATE TABLE core.automation_rule (
    automation_rule_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,
    source_version text,
    name text NOT NULL,
    rule_kind text NOT NULL,
    scope text NOT NULL,
    source_identity_id bigint,  -- the customer, for customer-scoped rules
    migrated_from_rule_id bigint,  -- the same rule on the old platform
    is_active boolean DEFAULT true NOT NULL,
    source_url text,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT automation_rule_check CHECK (((scope = 'customer'::text) = (source_identity_id IS NOT NULL))),
    CONSTRAINT automation_rule_check1 CHECK (((migrated_from_rule_id IS NULL) OR (migrated_from_rule_id <> automation_rule_id))),
    CONSTRAINT automation_rule_rule_kind_check CHECK ((rule_kind = ANY (ARRAY['threshold'::text, 'pattern'::text, 'exclusion'::text]))),
    CONSTRAINT automation_rule_scope_check CHECK ((scope = ANY (ARRAY['global'::text, 'customer'::text]))),
    CONSTRAINT automation_rule_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.automation_rule ALTER COLUMN automation_rule_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.automation_rule_automation_rule_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Per-source translation of status / stage / severity / priority / class. Adding a source = adding rows.
CREATE TABLE core.code_map (
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    code_kind text NOT NULL,
    source_value text NOT NULL,
    norm_status text,
    norm_identity_status text,
    norm_deal_stage text,
    norm_severity text,
    norm_priority text,
    norm_class text,
    note text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT code_map_check CHECK ((num_nonnulls(norm_status, norm_identity_status, norm_deal_stage, norm_severity, norm_priority, norm_class) = 1)),
    CONSTRAINT code_map_check1 CHECK (
CASE
    WHEN (code_kind = 'severity'::text) THEN (norm_severity IS NOT NULL)
    WHEN (code_kind = 'priority'::text) THEN (norm_priority IS NOT NULL)
    WHEN (code_kind = 'class'::text) THEN (norm_class IS NOT NULL)
    WHEN (entity = 'identity'::text) THEN (norm_identity_status IS NOT NULL)
    WHEN (entity = 'deal'::text) THEN (norm_deal_stage IS NOT NULL)
    ELSE (norm_status IS NOT NULL)
END),
    CONSTRAINT code_map_code_kind_check CHECK ((code_kind = ANY (ARRAY['status'::text, 'severity'::text, 'priority'::text, 'class'::text]))),
    CONSTRAINT code_map_entity_check CHECK ((entity = ANY (ARRAY['ticket'::text, 'alert'::text, 'health_finding'::text, 'identity'::text, 'deal'::text])))
);

-- ===========================================================================
-- CORE: identity spine
-- ===========================================================================
-- The neutral customer record. The hierarchy follows Salesforce (source_parent_customer_id, kept by
-- the loader) unless a steward overrides it; parent_customer_id is the parent in effect and is set
-- by trigger, never written directly. An override made by a steward stays until a steward removes it;
-- an override made by core.merge_customer() (parent_override_origin = 'merge') is dropped the next time
-- Salesforce changes source_parent_customer_id, so Salesforce leads again.
CREATE TABLE core.customer (
    customer_id bigint NOT NULL,
    public_id uuid DEFAULT gen_random_uuid() NOT NULL,
    display_name text NOT NULL,
    lifecycle_status text DEFAULT 'active'::text NOT NULL,
    source_parent_customer_id bigint,  -- what Salesforce says
    parent_is_overridden boolean DEFAULT false NOT NULL,
    override_parent_customer_id bigint,  -- what a steward says (NULL = top level)
    parent_override_origin text,  -- who made the override; trigger-set, NULL = no override
    parent_customer_id bigint,  -- in effect; trigger-maintained
    merged_into_customer_id bigint,  -- set only by core.merge_customer()
    onboarded_on date,
    offboarded_on date,
    version integer DEFAULT 1 NOT NULL,  -- optimistic lock for steward edits
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT customer_check CHECK (((parent_customer_id IS NULL) OR (parent_customer_id <> customer_id))),
    CONSTRAINT customer_check1 CHECK (((source_parent_customer_id IS NULL) OR (source_parent_customer_id <> customer_id))),
    CONSTRAINT customer_check2 CHECK (((override_parent_customer_id IS NULL) OR (override_parent_customer_id <> customer_id))),
    CONSTRAINT customer_check3 CHECK ((parent_is_overridden OR (override_parent_customer_id IS NULL))),
    CONSTRAINT customer_check4 CHECK ((parent_is_overridden = (parent_override_origin IS NOT NULL))),
    CONSTRAINT customer_check5 CHECK (((merged_into_customer_id IS NULL) OR (merged_into_customer_id <> customer_id))),
    CONSTRAINT customer_check6 CHECK (((lifecycle_status <> 'offboarded'::text) OR (offboarded_on IS NOT NULL))),
    CONSTRAINT customer_lifecycle_status_check CHECK ((lifecycle_status = ANY (ARRAY['prospect'::text, 'onboarding'::text, 'active'::text, 'offboarding'::text, 'offboarded'::text]))),
    CONSTRAINT customer_parent_override_origin_check CHECK ((parent_override_origin = ANY (ARRAY['steward'::text, 'merge'::text])))
);

ALTER TABLE core.customer ALTER COLUMN customer_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.customer_customer_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ---- Cut-over ---------------------------------------------------------------------------------
-- The windows are kept in a table, not computed per query. core.cutover_identity_window holds, for every source
-- identity covered by a customer-specific row of core.source_cutover (a row covers the identities whose last
-- customer is in the row's account family: the top of the family, everything below it, and customers merged into
-- any of them), one row per system pair of that entity: the date that applies to the identity. The pair's own
-- customer row wins (the lowest source_cutover_id if several cover the identity); where none of that pair covers
-- the identity, the pair's row for everyone applies; where there is none either, the date is 'infinity' (the
-- customer has not cut over). Identities covered by no customer row have no row here: they follow the pair's row
-- for everyone, which core.v_cutover_default carries (a handful of rows). core.refresh_cutover_windows() keeps the
-- table equal to core.v_cutover_window_expected and applies the difference. Statement triggers on
-- core.source_cutover, core.identity_link and core.customer do not refresh inline: they record in
-- core.cutover_refresh_request WHICH customers the transaction touched (or a full marker), and a deferred constraint
-- trigger on core.cutover_refresh_xact (one row per transaction) runs the refresh once, at commit, for the account families of those customers only, under
-- advisory locks (see there). core.v_cutover_window_drift lists any disagreement (it must be empty); a nightly direct
-- call of core.refresh_cutover_windows(), which recomputes everything, is the safety net.
-- Two things to know when reading the windows. (1) A read inside a transaction sees the windows as of the last
-- commit: this transaction's own changes to cut-over rows, links or the hierarchy show in the views only after it
-- commits (a test may run core.refresh_cutover_windows() or SET CONSTRAINTS core.cutover_refresh_at_commit IMMEDIATE to see them earlier, but both hold the global refresh lock to the end of the transaction and stall every coverage commit: never in application code). (2) The table is writable by
-- every role that can write the core schema, as every core table is (nothing here is SECURITY DEFINER): a direct
-- insert or update can forge a window, and the views and rollups then drop or keep records accordingly until the next
-- full refresh (a commit refreshes only the account families it touched, so a forged row in any other family stays until
-- the nightly full refresh). No audit trigger is added: a trigger cannot tell the refresh's own writes from a loader's direct write
-- (both run as the same role, and the nightly job calls the function outside any trigger, exactly as a loader calls
-- an INSERT) without a session setting, which a loader could set too. So core.v_cutover_window_drift MUST be
-- monitored (alert when it has any row: the alert is mandatory, it is the only thing that tells a forged row from a
-- refresh not yet run); the nightly refresh repairs a tampered row, the audit of who wrote it is not kept.
CREATE TABLE core.cutover_identity_window (
    entity text NOT NULL,
    source_identity_id bigint NOT NULL,
    legacy_source_system_id smallint NOT NULL,
    successor_source_system_id smallint NOT NULL,
    cutover_at timestamp with time zone NOT NULL,  -- 'infinity' = this pair has not cut over for the identity
    CONSTRAINT cutover_identity_window_entity_check CHECK ((entity = ANY (ARRAY['ticket'::text, 'alert'::text, 'health_finding'::text, 'measure'::text])))
);

-- What a transaction changed that the windows depend on, inserted by the statement triggers below and deleted again
-- by the commit-time refresh, so the table is empty outside a transaction's last moments. One row per touched
-- customer (customer_id: the customer of a confirmed or ended link, a customer whose parent in effect or merge
-- target changed, with its old and new parent and merge target, the customer of a per-customer cut-over row), plus
-- one row with customer_id NULL, the full marker, for a change that can alter windows outside one account family (a
-- cut-over row for everyone, or a per-customer row that adds or removes a system pair). The refresh at commit
-- resolves the customers to account families and recomputes only those. queued_xid is always the writer's own
-- transaction (forced below, like summary.rebuild_queue), so a second insert of the same customer in the same
-- transaction conflicts with the first and does nothing, and a writer cannot plant a row for another transaction. No
-- row is ever updated (a trigger refuses it): ON CONFLICT DO UPDATE or a plain UPDATE could otherwise retarget
-- queued_xid at a future transaction and make that transaction's refresh believe it was already requested.
-- This table carries NO commit-time trigger: a deferred constraint trigger is FOR EACH ROW, and one firing per touched
-- customer made a bulk transaction quadratic (every firing after the first counted the rows the first had deleted).
-- The trigger sits on core.cutover_refresh_xact below, which holds one row per transaction; a statement trigger here
-- arms it, so a direct insert into this table is picked up too.
CREATE TABLE core.cutover_refresh_request (
    queued_xid xid8 DEFAULT pg_current_xact_id() NOT NULL,
    customer_id bigint  -- NULL = the full marker: recompute everything
);

-- One row per transaction that has request rows waiting: the carrier of the commit-time constraint trigger. The key is
-- the writer's own transaction (forced like the request rows) and the row is never updated.
CREATE TABLE core.cutover_refresh_xact (
    queued_xid xid8 DEFAULT pg_current_xact_id() NOT NULL
);

-- ===========================================================================
-- CORE: deals (Salesforce opportunities) and what they sold
-- ===========================================================================
-- One row per opportunity. Its type and stage drive the contract status (core.v_contract): past the product
-- end date with a renewal still open = out of compliance; past it with the renewal closed lost = due for
-- offboarding. renews_deal_id links a renewal (auto-generated by the source) to the deal it renews;
-- parent_deal_id links an add-on ('expansion') or an 'amendment' to the deal it attaches to, so their
-- lines extend that contract's term instead of forming a contract of their own.
CREATE TABLE core.deal (
    deal_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,  -- opportunity id
    source_identity_id bigint NOT NULL,  -- the account on the opportunity
    deal_type text DEFAULT 'other'::text NOT NULL,
    source_stage text,
    norm_stage text DEFAULT 'unknown'::text NOT NULL,
    close_date date,
    renews_deal_id bigint,  -- the deal this one renews, where the source links them
    parent_deal_id bigint,  -- the deal an add-on or amendment attaches to
    source_url text,
    source_deleted_at timestamp with time zone,
    source_updated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT deal_check CHECK (((renews_deal_id IS NULL) OR (renews_deal_id <> deal_id))),
    CONSTRAINT deal_check1 CHECK (((parent_deal_id IS NULL) OR (parent_deal_id <> deal_id))),
    CONSTRAINT deal_deal_type_check CHECK ((deal_type = ANY (ARRAY['new'::text, 'renewal'::text, 'expansion'::text, 'amendment'::text, 'other'::text]))),
    CONSTRAINT deal_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.deal ALTER COLUMN deal_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.deal_deal_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- How the bundle line and the offering lines of ONE deal combine for ONE offering.
-- Default (no row) is 'match': the two are expected to agree. A quantity only on the bundle applies
-- to each offering in it; a quantity only on the offering lines is used as is; equal on both is that
-- quantity. A quantity of exactly 1 (or -1) on one side, against more than 1 in absolute value on the
-- other, means "not stated" (someone typed 1 instead of a discount): the other side is used and nothing is
-- flagged. If both sides are above 1 in absolute value and they differ, that is treated as a data-entry
-- error: the deal goes to the review list and the larger is counted PROVISIONALLY (so no overage is claimed
-- on the strength of a typo) until Salesforce is corrected or a steward records which side is right.
-- The same holds when several bundle SKUs of one deal cover the same offering (their quantities are added
-- provisionally) and when the lines of one offering are in units that cannot be converted: the deal goes
-- to the review list until a steward decides.
CREATE TABLE core.deal_offering_override (
    deal_id bigint NOT NULL,
    offering_id integer NOT NULL,
    mode text NOT NULL,
    fixed_quantity numeric(18,4),  -- required when mode = 'fixed', NULL otherwise; counted while any line of the offering is in force
    decided_by text NOT NULL,
    note text,
    decided_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT deal_offering_override_check CHECK (((mode = 'fixed'::text) = (fixed_quantity IS NOT NULL))),
    CONSTRAINT deal_offering_override_mode_check CHECK ((mode = ANY (ARRAY['bundle_only'::text, 'lines_only'::text, 'sum'::text, 'fixed'::text, 'ignore'::text])))
);

-- Health findings: metadata and a link back to the source, like tickets.
CREATE TABLE core.health_finding (
    health_finding_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,
    source_url text,
    source_identity_id bigint,
    offering_id integer,
    source_product text,
    finding_type text NOT NULL,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text NOT NULL,
    detected_at timestamp with time zone NOT NULL,
    resolved_at timestamp with time zone,
    ticket_id bigint,  -- the ticket handling it, if any
    migrated_from_finding_id bigint,  -- the same finding in the old health source
    source_deleted_at timestamp with time zone,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT health_finding_check CHECK (((migrated_from_finding_id IS NULL) OR (migrated_from_finding_id <> health_finding_id))),
    CONSTRAINT health_finding_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.health_finding ALTER COLUMN health_finding_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.health_finding_health_finding_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Splits one source identity across several customers when the source cannot tell the accounts apart (one
-- shared tenant that serves several customers). The default is no row: the identity belongs to the customer
-- it is linked to. Where the source does tell them apart (a site or sub-tenant), load each as its own
-- source_identity (entity_kind 'site' or 'tenant', source_parent_key set) and link each to its own customer;
-- no allocation is needed then. An allocation never replaces the link, so "one customer per identity at a time"
-- still holds: the allocated customers should be the linked customer or its descendants (core.v_allocation_issue
-- lists any that are not). Shares are fractions of the identity's activity. They may add up to less than 1:
-- the remainder stays with the linked customer. A deferred constraint trigger refuses a total above 1.
-- Only the allocated views (summary.v_ticket_daily_allocated, v_alert_daily_allocated) use this table.
CREATE TABLE core.identity_allocation (
    identity_allocation_id bigint NOT NULL,
    source_identity_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    share numeric(7,6) NOT NULL,
    valid_from date NOT NULL,
    valid_to date,  -- exclusive; NULL = open
    note text,
    decided_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT identity_allocation_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT identity_allocation_share_check CHECK (((share > (0)::numeric) AND (share <= (1)::numeric)))
);

ALTER TABLE core.identity_allocation ALTER COLUMN identity_allocation_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.identity_allocation_identity_allocation_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Dated link from a source identity to the CEM customer. A confirmed link is never repointed, deleted or
-- re-dated: it is ended and a new one is created, so "who owned this identity on date D" always has one
-- answer. While a link is only proposed, its start may still be corrected.
-- An identity shared by several accounts (one tenant serving a parent and its children) is linked
-- to their common ancestor by default; core.identity_allocation splits one identity across customers when
-- the source cannot tell the accounts apart.
CREATE TABLE core.identity_link (
    identity_link_id bigint NOT NULL,
    source_identity_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    match_method text NOT NULL,
    confidence numeric(4,3) NOT NULL,
    link_status text DEFAULT 'proposed'::text NOT NULL,
    valid_from timestamp with time zone DEFAULT now() NOT NULL,
    valid_to timestamp with time zone,
    decided_by text,
    decided_at timestamp with time zone,
    note text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT identity_link_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT identity_link_check1 CHECK (((link_status = 'proposed'::text) OR (decided_by IS NOT NULL))),
    CONSTRAINT identity_link_confidence_check CHECK (((confidence >= (0)::numeric) AND (confidence <= (1)::numeric))),
    CONSTRAINT identity_link_link_status_check CHECK ((link_status = ANY (ARRAY['proposed'::text, 'confirmed'::text, 'rejected'::text]))),
    CONSTRAINT identity_link_match_method_check CHECK ((match_method = ANY (ARRAY['shared_key'::text, 'reference'::text, 'name_suggested'::text, 'manual'::text, 'merge'::text])))
);

ALTER TABLE core.identity_link ALTER COLUMN identity_link_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.identity_link_identity_link_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Evidence that one system's record points at another system's record ("this ServiceNow company
-- carries Salesforce account id X"). Used to discover links transitively; never a link by itself.
CREATE TABLE core.identity_xref (
    identity_xref_id bigint NOT NULL,
    source_identity_id bigint NOT NULL,  -- the record carrying the reference
    ref_source_system_id smallint NOT NULL,
    ref_source_key text NOT NULL,
    ref_identity_id bigint,  -- filled once that record is known
    evidence text DEFAULT 'field_reference'::text NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT identity_xref_check CHECK (((ref_identity_id IS NULL) OR (ref_identity_id <> source_identity_id))),
    CONSTRAINT identity_xref_evidence_check CHECK ((evidence = ANY (ARRAY['field_reference'::text, 'manual'::text])))
);

ALTER TABLE core.identity_xref ALTER COLUMN identity_xref_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.identity_xref_identity_xref_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE core.journey_event (
    journey_event_id bigint NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    event_type text NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,
    source_identity_id bigint NOT NULL,
    offering_id integer,
    channel text,  -- campaign, landing page or channel label
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT journey_event_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
)
PARTITION BY RANGE (occurred_at);

CREATE TABLE core.journey_event_2025 (
    journey_event_id bigint CONSTRAINT journey_event_journey_event_id_not_null NOT NULL,
    occurred_at timestamp with time zone CONSTRAINT journey_event_occurred_at_not_null NOT NULL,
    event_type text CONSTRAINT journey_event_event_type_not_null NOT NULL,
    source_system_id smallint CONSTRAINT journey_event_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT journey_event_source_key_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT journey_event_source_identity_id_not_null NOT NULL,
    offering_id integer,
    channel text,
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb CONSTRAINT journey_event_attributes_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT journey_event_loaded_at_not_null NOT NULL,
    CONSTRAINT journey_event_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.journey_event_2026 (
    journey_event_id bigint CONSTRAINT journey_event_journey_event_id_not_null NOT NULL,
    occurred_at timestamp with time zone CONSTRAINT journey_event_occurred_at_not_null NOT NULL,
    event_type text CONSTRAINT journey_event_event_type_not_null NOT NULL,
    source_system_id smallint CONSTRAINT journey_event_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT journey_event_source_key_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT journey_event_source_identity_id_not_null NOT NULL,
    offering_id integer,
    channel text,
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb CONSTRAINT journey_event_attributes_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT journey_event_loaded_at_not_null NOT NULL,
    CONSTRAINT journey_event_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.journey_event_2027 (
    journey_event_id bigint CONSTRAINT journey_event_journey_event_id_not_null NOT NULL,
    occurred_at timestamp with time zone CONSTRAINT journey_event_occurred_at_not_null NOT NULL,
    event_type text CONSTRAINT journey_event_event_type_not_null NOT NULL,
    source_system_id smallint CONSTRAINT journey_event_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT journey_event_source_key_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT journey_event_source_identity_id_not_null NOT NULL,
    offering_id integer,
    channel text,
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb CONSTRAINT journey_event_attributes_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT journey_event_loaded_at_not_null NOT NULL,
    CONSTRAINT journey_event_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

CREATE TABLE core.journey_event_2028 (
    journey_event_id bigint CONSTRAINT journey_event_journey_event_id_not_null NOT NULL,
    occurred_at timestamp with time zone CONSTRAINT journey_event_occurred_at_not_null NOT NULL,
    event_type text CONSTRAINT journey_event_event_type_not_null NOT NULL,
    source_system_id smallint CONSTRAINT journey_event_source_system_id_not_null NOT NULL,
    source_key text CONSTRAINT journey_event_source_key_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT journey_event_source_identity_id_not_null NOT NULL,
    offering_id integer,
    channel text,
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb CONSTRAINT journey_event_attributes_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT journey_event_loaded_at_not_null NOT NULL,
    CONSTRAINT journey_event_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.journey_event ALTER COLUMN journey_event_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.journey_event_journey_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: customer journey and churn risk
-- Today the journey runs from purchase to offboarding. Marketing and lead events are future state:
-- the types exist so that adding a marketing source later needs no schema change.
-- ===========================================================================
CREATE TABLE core.journey_event_type (
    code text NOT NULL,
    stage text NOT NULL,
    name text NOT NULL,
    is_future boolean DEFAULT false NOT NULL,
    sort_order smallint NOT NULL,
    CONSTRAINT journey_event_type_stage_check CHECK ((stage = ANY (ARRAY['awareness'::text, 'evaluation'::text, 'purchase'::text, 'onboarding'::text, 'adoption'::text, 'renewal'::text, 'expansion'::text, 'contraction'::text, 'at_risk'::text, 'offboarding'::text])))
);

-- One value per measure, customer identity, offering and reporting day (a daily snapshot).
CREATE TABLE core.measure_daily (
    measure_date date NOT NULL,
    measure_id integer NOT NULL,
    source_identity_id bigint NOT NULL,
    offering_id integer,  -- NULL = customer-wide measure
    value numeric(20,4) NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL
)
PARTITION BY RANGE (measure_date);

CREATE TABLE core.measure_daily_2025 (
    measure_date date CONSTRAINT measure_daily_measure_date_not_null NOT NULL,
    measure_id integer CONSTRAINT measure_daily_measure_id_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT measure_daily_source_identity_id_not_null NOT NULL,
    offering_id integer,
    value numeric(20,4) CONSTRAINT measure_daily_value_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT measure_daily_loaded_at_not_null NOT NULL
);

CREATE TABLE core.measure_daily_2026 (
    measure_date date CONSTRAINT measure_daily_measure_date_not_null NOT NULL,
    measure_id integer CONSTRAINT measure_daily_measure_id_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT measure_daily_source_identity_id_not_null NOT NULL,
    offering_id integer,
    value numeric(20,4) CONSTRAINT measure_daily_value_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT measure_daily_loaded_at_not_null NOT NULL
);

CREATE TABLE core.measure_daily_2027 (
    measure_date date CONSTRAINT measure_daily_measure_date_not_null NOT NULL,
    measure_id integer CONSTRAINT measure_daily_measure_id_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT measure_daily_source_identity_id_not_null NOT NULL,
    offering_id integer,
    value numeric(20,4) CONSTRAINT measure_daily_value_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT measure_daily_loaded_at_not_null NOT NULL
);

CREATE TABLE core.measure_daily_2028 (
    measure_date date CONSTRAINT measure_daily_measure_date_not_null NOT NULL,
    measure_id integer CONSTRAINT measure_daily_measure_id_not_null NOT NULL,
    source_identity_id bigint CONSTRAINT measure_daily_source_identity_id_not_null NOT NULL,
    offering_id integer,
    value numeric(20,4) CONSTRAINT measure_daily_value_not_null NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() CONSTRAINT measure_daily_loaded_at_not_null NOT NULL
);

-- ===========================================================================
-- CORE: health, usage and telemetry
-- ===========================================================================
-- A measure is a row, not a column: moving from endpoints to identities, replacing the health
-- database, or adding product telemetry means inserting a definition. When a source is replaced, the
-- new measure supersedes the old and the validity dates say which one counts on a given day.
CREATE TABLE core.measure_definition (
    measure_id integer NOT NULL,
    code text NOT NULL,
    name text NOT NULL,
    measure_kind text NOT NULL,
    source_system_id smallint NOT NULL,
    unit_code text,
    rollup text DEFAULT 'last'::text NOT NULL,
    is_overage_basis boolean DEFAULT false NOT NULL,  -- compare against sold quantity
    higher_is_better boolean,
    supersedes_measure_id integer,
    valid_from date DEFAULT '1900-01-01'::date NOT NULL,
    valid_to date,
    is_active boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT measure_definition_check CHECK (((NOT is_overage_basis) OR ((measure_kind = 'quantity'::text) AND (unit_code IS NOT NULL)))),
    CONSTRAINT measure_definition_check1 CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT measure_definition_check2 CHECK (((supersedes_measure_id IS NULL) OR (supersedes_measure_id <> measure_id))),
    CONSTRAINT measure_definition_measure_kind_check CHECK ((measure_kind = ANY (ARRAY['quantity'::text, 'adoption'::text, 'usage'::text, 'maturity'::text, 'telemetry'::text, 'score'::text]))),
    CONSTRAINT measure_definition_rollup_check CHECK ((rollup = ANY (ARRAY['last'::text, 'sum'::text, 'avg'::text, 'max'::text])))
);

ALTER TABLE core.measure_definition ALTER COLUMN measure_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.measure_definition_measure_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE core.norm_class (
    code text NOT NULL,
    description text NOT NULL
);

CREATE TABLE core.norm_deal_stage (
    code text NOT NULL,
    is_open boolean NOT NULL,
    is_won boolean NOT NULL,
    sort_order smallint NOT NULL,
    CONSTRAINT norm_deal_stage_check CHECK ((NOT (is_open AND is_won)))
);

CREATE TABLE core.norm_identity_status (
    code text NOT NULL,
    is_live boolean NOT NULL,
    sort_order smallint NOT NULL
);

CREATE TABLE core.norm_priority (
    code text NOT NULL,
    rank smallint NOT NULL  -- 1 = most urgent
);

CREATE TABLE core.norm_severity (
    code text NOT NULL,
    rank smallint NOT NULL  -- 1 = most severe
);

-- Normalized vocabularies (small, CEM-owned; rows are never deleted)
CREATE TABLE core.norm_status (
    code text NOT NULL,
    is_open boolean NOT NULL,
    sort_order smallint NOT NULL
);

CREATE TABLE core.offering (
    offering_id integer NOT NULL,
    product_family_id integer NOT NULL,
    code text NOT NULL,
    name text NOT NULL,
    default_unit_code text DEFAULT 'each'::text NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

ALTER TABLE core.offering ALTER COLUMN offering_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.offering_offering_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE core.product_family (
    product_family_id integer NOT NULL,
    code text NOT NULL,
    name text NOT NULL,  -- the family is the business unit
    is_active boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

ALTER TABLE core.product_family ALTER COLUMN product_family_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.product_family_product_family_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Translates the product text on a ticket, alert or finding to an offering. Unmapped values queue up.
CREATE TABLE core.product_map (
    source_system_id smallint NOT NULL,
    source_product text NOT NULL,
    offering_id integer,
    map_status text DEFAULT 'unmapped'::text NOT NULL,
    decided_by text,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT product_map_check CHECK (((map_status = 'mapped'::text) = (offering_id IS NOT NULL))),
    CONSTRAINT product_map_map_status_check CHECK ((map_status = ANY (ARRAY['unmapped'::text, 'mapped'::text, 'ignored'::text])))
);

-- A scoring method and its version. The method itself is defined outside the schema.
CREATE TABLE core.risk_model (
    risk_model_id integer NOT NULL,
    code text NOT NULL,
    version integer NOT NULL,
    description text NOT NULL,
    is_current boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT risk_model_version_check CHECK ((version > 0))
);

ALTER TABLE core.risk_model ALTER COLUMN risk_model_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.risk_model_risk_model_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Two systems that use the same customer ID. Declared per pair, because a short numeric id that
-- happens to exist in two unrelated systems must not be treated as a match.
-- Keys are compared case-insensitively, except for a rule whose keys are Salesforce account ids
-- (key_is_salesforce_id): those are compared in their 18-character form, case-sensitively, so two
-- 15-character ids that differ only by case stay different and a 15-character id meets its 18-character twin.
CREATE TABLE core.shared_key_rule (
    source_system_a smallint NOT NULL,
    source_system_b smallint NOT NULL,
    note text,
    key_is_salesforce_id boolean DEFAULT false NOT NULL,
    CONSTRAINT shared_key_rule_check CHECK ((source_system_a < source_system_b))
);

-- Every SKU ever seen in a source, active or not. Never deleted. A SKU with no mapping rows is
-- "unmapped" unless a steward marks it ignored (is_ignored and replaced_by_sku_id are steward-owned;
-- loaders do not overwrite them).
CREATE TABLE core.sku (
    sku_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    sku_code text NOT NULL,
    name text,
    source_status text,
    is_active boolean DEFAULT true NOT NULL,
    is_bundle boolean DEFAULT false NOT NULL,
    is_ignored boolean DEFAULT false NOT NULL,  -- not a countable product (fees, services, ...)
    replaced_by_sku_id bigint,  -- SKU migration chain
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sku_check CHECK (((replaced_by_sku_id IS NULL) OR (replaced_by_sku_id <> sku_id)))
);

-- What a SKU delivers. Plain SKU = one row; bundle = several rows, possibly across families.
-- A line whose SKU has no row in force on the line's date uses the rows of the SKU that replaced it, and
-- so on down the replacement chain (core.v_sku_chain, up to 10 steps): the first SKU with a row in force wins.
CREATE TABLE core.sku_offering_map (
    sku_offering_map_id bigint NOT NULL,
    sku_id bigint NOT NULL,
    offering_id integer NOT NULL,
    quantity_rule text NOT NULL,
    quantity_ratio numeric(12,4),
    unit_code text,
    valid_from date DEFAULT '1900-01-01'::date NOT NULL,
    valid_to date,
    decided_by text NOT NULL,
    note text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sku_offering_map_check CHECK (((quantity_rule = 'ratio'::text) = (quantity_ratio IS NOT NULL))),
    CONSTRAINT sku_offering_map_check1 CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT sku_offering_map_quantity_ratio_check CHECK ((quantity_ratio > (0)::numeric)),
    CONSTRAINT sku_offering_map_quantity_rule_check CHECK ((quantity_rule = ANY (ARRAY['inherit'::text, 'ratio'::text, 'included_not_counted'::text])))
);

ALTER TABLE core.sku_offering_map ALTER COLUMN sku_offering_map_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.sku_offering_map_sku_offering_map_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

ALTER TABLE core.sku ALTER COLUMN sku_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.sku_sku_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Service-time targets. Each ticketing system has its own targets; the measurements are the same
-- four everywhere. When several rows match a ticket the highest precedence wins, and the lowest
-- sla_policy_id breaks a tie. CEM evaluates wall-clock targets; a business-hours target is recorded
-- from the source's own verdict (ticket_sla_result.source_reported).
CREATE TABLE core.sla_policy (
    sla_policy_id integer NOT NULL,
    source_system_id smallint NOT NULL,
    name text NOT NULL,
    metric text NOT NULL,
    norm_priority text,  -- NULL = any
    norm_severity text,  -- NULL = any
    norm_class text,  -- NULL = any
    customer_id bigint,  -- NULL = every customer
    precedence smallint DEFAULT 0 NOT NULL,
    target_seconds integer NOT NULL,
    business_hours_only boolean DEFAULT false NOT NULL,
    valid_from date DEFAULT '1900-01-01'::date NOT NULL,
    valid_to date,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sla_policy_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT sla_policy_metric_check CHECK ((metric = ANY (ARRAY['time_to_acknowledge'::text, 'time_to_first_response'::text, 'time_to_resolve'::text, 'time_to_close'::text]))),
    CONSTRAINT sla_policy_target_seconds_check CHECK ((target_seconds > 0))
);

ALTER TABLE core.sla_policy ALTER COLUMN sla_policy_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.sla_policy_sla_policy_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- One row per product line on a deal: SKU, quantity, product start and end date.
-- A bundle SKU and the offerings inside it may both appear as lines of the same deal, with the
-- quantity on either or on both; core.v_deal_offering resolves that per deal. A line with no start date
-- starts on its deal's close date, or failing that on the day the line was created.
CREATE TABLE core.sold_line (
    sold_line_id bigint NOT NULL,
    deal_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,  -- opportunity line id
    sku_id bigint NOT NULL,
    quantity numeric(18,4) NOT NULL,  -- may be negative on an amendment deal
    unit_code text,  -- only when the source line states it
    start_date date,  -- product start
    end_date date,  -- product end, inclusive
    source_status text,
    source_url text,
    source_deleted_at timestamp with time zone,
    source_updated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sold_line_check CHECK (((end_date IS NULL) OR (start_date IS NULL) OR (end_date >= start_date))),
    CONSTRAINT sold_line_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.sold_line ALTER COLUMN sold_line_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.sold_line_sold_line_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Phased cut-over from a legacy source system to its successor, per entity. While a successor system is in
-- audit mode its records are shadows. Once a cut-over is configured, the successor's records dated before
-- cutover_at are shadows (not counted) and the legacy system's records dated on or after it are not counted
-- (core.v_after_cutover_record lists them). A row with a customer applies to that customer's whole account
-- family and wins over the row with customer_id NULL, which applies to everyone. Cut-over is phased by
-- customer, so the per-customer row is the normal case. Three cases, for one system pair and entity:
--   1. no row at all: nothing changes (tickets still obey is_audit_mode from the source);
--   2. rows exist but none applies to the record's customer (no row for its family, no row for everyone): the
--      customer has not cut over, so the successor's records are shadows and the legacy records count;
--   3. a row applies: the before / after rule above.
-- A record with no customer reference follows the row for everyone if there is one, otherwise case 2.
-- Applied by core.v_ticket_effective, v_ticket_audit_mode, v_alert_effective and v_health_finding_effective
-- (through core.cutover_window). A measure has no effective view: the summary job must apply this table
-- to measure_daily, using the source system of the measure's definition and the measure date.
CREATE TABLE core.source_cutover (
    source_cutover_id bigint NOT NULL,
    legacy_source_system_id smallint NOT NULL,
    successor_source_system_id smallint NOT NULL,
    entity text NOT NULL,
    customer_id bigint,  -- NULL = everyone
    cutover_at timestamp with time zone NOT NULL,
    note text,
    decided_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT source_cutover_check CHECK ((legacy_source_system_id <> successor_source_system_id)),
    CONSTRAINT source_cutover_entity_check CHECK ((entity = ANY (ARRAY['ticket'::text, 'alert'::text, 'health_finding'::text, 'measure'::text])))
);

ALTER TABLE core.source_cutover ALTER COLUMN source_cutover_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.source_cutover_source_cutover_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- One row per record that represents a customer (or, later, a lead) in any source system.
-- Salesforce keys are stored in their 18-character form.
CREATE TABLE core.source_identity (
    source_identity_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    entity_kind text DEFAULT 'account'::text NOT NULL,
    source_key text NOT NULL,  -- the ID exactly as the source writes it
    source_name text,  -- company name, never a person's
    source_status text,  -- verbatim
    norm_status text DEFAULT 'unknown'::text NOT NULL,
    source_parent_key text,  -- the source's own idea of the parent, verbatim
    source_url text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,  -- rarely-filtered extras only
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,  -- bumped on every pull; does not move updated_at
    source_deleted_at timestamp with time zone,  -- when the source stopped returning this record
    source_updated_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT source_identity_entity_kind_check CHECK ((entity_kind = ANY (ARRAY['account'::text, 'organization'::text, 'tenant'::text, 'site'::text, 'lead'::text]))),
    CONSTRAINT source_identity_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text)))
);

ALTER TABLE core.source_identity ALTER COLUMN source_identity_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.source_identity_source_identity_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: source systems and normalization
-- ===========================================================================
-- What kind of system a source system is (crm, ticketing, ...). A lookup table, not a CHECK: an adopter adds
-- the kinds of system it has (billing, hr, ...). The rows below are the families of data CEM itself models.
CREATE TABLE core.source_domain (
    code text NOT NULL,
    name text NOT NULL
);

CREATE TABLE core.source_system (
    source_system_id smallint NOT NULL,
    code text NOT NULL,  -- 'salesforce', 'servicenow', 'tix_legacy', 'tix_new', ...
    name text NOT NULL,
    domain text NOT NULL,  -- core.source_domain.code
    lifecycle text DEFAULT 'active'::text NOT NULL,
    successor_source_system_id smallint,
    record_url_template text,  -- e.g. https://x.service-now.com/incident.do?sys_id={key}
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    key_format text DEFAULT 'plain'::text NOT NULL,
    CONSTRAINT source_system_check CHECK (((successor_source_system_id IS NULL) OR (successor_source_system_id <> source_system_id))),
    CONSTRAINT source_system_key_format_check CHECK ((key_format = ANY (ARRAY['plain'::text, 'sf_id'::text]))),
    CONSTRAINT source_system_lifecycle_check CHECK ((lifecycle = ANY (ARRAY['planned'::text, 'active'::text, 'migrating_out'::text, 'retired'::text]))),
    CONSTRAINT source_system_record_url_template_check CHECK (((record_url_template IS NULL) OR (record_url_template ~* '^https?://'::text)))
);

ALTER TABLE core.source_system ALTER COLUMN source_system_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.source_system_source_system_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: people and teams (our own staff only; also the basis for labor cost)
-- ===========================================================================
-- The kind of work a team does (support, soc, ...). A lookup table, not a CHECK: the functions of a team are the
-- adopter's. The baseline seeds only 'other' (the default); seeds/example/ holds a sample list.
CREATE TABLE core.team_function (
    code text NOT NULL,
    name text NOT NULL
);

CREATE TABLE core.team (
    team_id integer NOT NULL,
    code text NOT NULL,
    name text NOT NULL,
    tier smallint,  -- support tier, where it applies
    function text DEFAULT 'other'::text NOT NULL,  -- core.team_function.code
    is_active boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT team_tier_check CHECK (((tier >= 0) AND (tier <= 5)))
);

ALTER TABLE core.team ALTER COLUMN team_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.team_team_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: tickets (legacy and new systems side by side)
-- ===========================================================================
CREATE TABLE core.ticket (
    ticket_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    source_key text NOT NULL,  -- the source's immutable id
    source_number text,  -- the number people quote, e.g. INC0012345
    source_url text,
    source_identity_id bigint,  -- customer as that system knows it
    offering_id integer,  -- resolved through core.product_map
    source_product text,  -- verbatim, kept even when offering_id resolves
    origin text DEFAULT 'other'::text NOT NULL,
    is_audit_mode boolean DEFAULT false NOT NULL,
    source_class text,
    norm_class text DEFAULT 'other'::text NOT NULL,
    source_status text,
    norm_status text DEFAULT 'unknown'::text NOT NULL,
    source_severity text,
    norm_severity text DEFAULT 'unknown'::text NOT NULL,
    source_priority text,
    norm_priority text DEFAULT 'unknown'::text NOT NULL,
    assignee_id bigint,
    team_id integer,
    parent_ticket_id bigint,  -- may cross source systems
    migrated_from_ticket_id bigint,  -- the same work item in the legacy system
    chain_root_ticket_id bigint NOT NULL,  -- the oldest ticket of this migration chain; its own id when it has none before it. Trigger-set
    chain_depth smallint DEFAULT 0 NOT NULL,  -- 0 at the root, +1 for each later hop. Trigger-set
    opened_at timestamp with time zone NOT NULL,  -- if the source has none: first-seen time, flagged below
    opened_at_is_estimated boolean DEFAULT false NOT NULL,
    acknowledged_at timestamp with time zone,
    first_response_at timestamp with time zone,
    resolved_at timestamp with time zone,
    closed_at timestamp with time zone,
    time_worked_seconds bigint,  -- effort, where the source records it
    on_hold_seconds bigint,  -- paused time, where the source records it
    reopen_count integer DEFAULT 0 NOT NULL,
    reassignment_count integer DEFAULT 0 NOT NULL,
    source_metrics jsonb DEFAULT '{}'::jsonb NOT NULL,  -- that system's own success measures, verbatim
    source_deleted_at timestamp with time zone,
    source_updated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ticket_chain_depth_check CHECK (((chain_depth >= 0) AND (chain_depth <= 20))),
    CONSTRAINT ticket_check CHECK (((parent_ticket_id IS NULL) OR (parent_ticket_id <> ticket_id))),
    CONSTRAINT ticket_check1 CHECK (((migrated_from_ticket_id IS NULL) OR (migrated_from_ticket_id <> ticket_id))),
    CONSTRAINT ticket_check2 CHECK (((chain_depth = 0) = (migrated_from_ticket_id IS NULL))),
    CONSTRAINT ticket_on_hold_seconds_check CHECK ((on_hold_seconds >= 0)),
    CONSTRAINT ticket_origin_check CHECK ((origin = ANY (ARRAY['alert'::text, 'customer'::text, 'internal'::text, 'health_finding'::text, 'other'::text]))),
    CONSTRAINT ticket_reassignment_count_check CHECK ((reassignment_count >= 0)),
    CONSTRAINT ticket_reopen_count_check CHECK ((reopen_count >= 0)),
    CONSTRAINT ticket_source_url_check CHECK (((source_url IS NULL) OR (source_url ~* '^https?://'::text))),
    CONSTRAINT ticket_time_worked_seconds_check CHECK ((time_worked_seconds >= 0))
);

CREATE TABLE core.ticket_sla_result (
    ticket_id bigint NOT NULL,
    sla_policy_id integer NOT NULL,
    elapsed_seconds integer,  -- NULL while the clock is still running
    met boolean,  -- NULL while still running and not yet breached
    source_reported boolean DEFAULT false NOT NULL,  -- true = the source's own verdict, not CEM's
    evaluated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ticket_sla_result_elapsed_seconds_check CHECK ((elapsed_seconds >= 0))
);

ALTER TABLE core.ticket ALTER COLUMN ticket_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.ticket_ticket_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- CORE: catalog (family = business unit -> offering -> SKU)
-- ===========================================================================
CREATE TABLE core.unit (
    unit_code text NOT NULL,
    description text NOT NULL
);

-- A conversion lets sold and observed quantities be compared when their units differ.
CREATE TABLE core.unit_conversion (
    unit_conversion_id integer NOT NULL,
    offering_id integer,  -- NULL = applies to every offering
    from_unit_code text NOT NULL,
    to_unit_code text NOT NULL,
    factor numeric(18,6) NOT NULL,
    valid_from date DEFAULT '1900-01-01'::date NOT NULL,
    valid_to date,
    CONSTRAINT unit_conversion_check CHECK ((from_unit_code <> to_unit_code)),
    CONSTRAINT unit_conversion_check1 CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT unit_conversion_factor_check CHECK ((factor > (0)::numeric))
);

ALTER TABLE core.unit_conversion ALTER COLUMN unit_conversion_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME core.unit_conversion_unit_conversion_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


-- ===========================================================================
-- Tables and views: core
-- ===========================================================================

-- Every system pair that has any cut-over row, with the row for everyone (NULL = none).
CREATE VIEW core.v_cutover_pair AS
 SELECT entity,
    legacy_source_system_id,
    successor_source_system_id,
    max(cutover_at) FILTER (WHERE (customer_id IS NULL)) AS everyone_cutover_at
   FROM core.source_cutover c
  GROUP BY entity, legacy_source_system_id, successor_source_system_id;

-- The window that applies to a record that no customer row covers (and to a record with no customer reference):
-- for each system on either side of a pair, the dates outside which its records do not count. Records of the system
-- dated before shadow_before are shadows (the system is a successor and the record predates the cut-over, or the
-- customer has not cut over); records dated at or after stop_from are not counted (the system is a legacy system
-- and the customer has cut over). A system on neither side has no row, so its records are never excluded. A pair
-- with no rows at all gives no row (case 1 in core.source_cutover).
CREATE VIEW core.v_cutover_default AS
 SELECT entity,
    system_id AS source_system_id,
    max(shadow_before) AS shadow_before,
    min(stop_from) AS stop_from
   FROM ( SELECT p.entity,
            p.successor_source_system_id AS system_id,
            COALESCE(p.everyone_cutover_at, 'infinity'::timestamp with time zone) AS shadow_before,
            'infinity'::timestamp with time zone AS stop_from
           FROM core.v_cutover_pair p
        UNION ALL
         SELECT p.entity,
            p.legacy_source_system_id,
            '-infinity'::timestamp with time zone AS timestamptz,
            COALESCE(p.everyone_cutover_at, 'infinity'::timestamp with time zone) AS "coalesce"
           FROM core.v_cutover_pair p) r
  GROUP BY entity, system_id;

-- Records dated after a cut-over on the legacy system: not counted anywhere, listed here so someone can look
-- at what is still being written to the old system. A record_id is the ticket, alert or finding id.
CREATE VIEW core.v_after_cutover_record AS
 SELECT 'ticket'::text AS entity,
    t.ticket_id AS record_id,
    t.source_system_id,
    t.source_key,
    t.source_identity_id,
    t.opened_at AS record_at,
    COALESCE(t_l.cutover_at, t_d.stop_from) AS cutover_at
   FROM (((core.ticket t
     LEFT JOIN core.v_cutover_default t_d ON (((t_d.entity = 'ticket'::text) AND (t_d.source_system_id = t.source_system_id))))
     LEFT JOIN core.cutover_identity_window t_s ON (((t_s.entity = 'ticket'::text) AND (t_s.source_identity_id = t.source_identity_id) AND (t_s.successor_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_s.entity) AND (x.source_identity_id = t_s.source_identity_id) AND (x.successor_source_system_id = t_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(t_s.cutover_at, t_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window t_l ON (((t_l.entity = 'ticket'::text) AND (t_l.source_identity_id = t.source_identity_id) AND (t_l.legacy_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_l.entity) AND (x.source_identity_id = t_l.source_identity_id) AND (x.legacy_source_system_id = t_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(t_l.cutover_at, t_l.successor_source_system_id)))))))))
  WHERE ((t.source_deleted_at IS NULL) AND (t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamp with time zone)))
UNION ALL
 SELECT 'alert'::text AS entity,
    a.alert_id AS record_id,
    a.source_system_id,
    a.source_key,
    a.source_identity_id,
    a.received_at AS record_at,
    COALESCE(a_l.cutover_at, a_d.stop_from) AS cutover_at
   FROM (((core.alert a
     LEFT JOIN core.v_cutover_default a_d ON (((a_d.entity = 'alert'::text) AND (a_d.source_system_id = a.source_system_id))))
     LEFT JOIN core.cutover_identity_window a_s ON (((a_s.entity = 'alert'::text) AND (a_s.source_identity_id = a.source_identity_id) AND (a_s.successor_source_system_id = a.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = a_s.entity) AND (x.source_identity_id = a_s.source_identity_id) AND (x.successor_source_system_id = a_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(a_s.cutover_at, a_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window a_l ON (((a_l.entity = 'alert'::text) AND (a_l.source_identity_id = a.source_identity_id) AND (a_l.legacy_source_system_id = a.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = a_l.entity) AND (x.source_identity_id = a_l.source_identity_id) AND (x.legacy_source_system_id = a_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(a_l.cutover_at, a_l.successor_source_system_id)))))))))
  WHERE (a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamp with time zone))
UNION ALL
 SELECT 'health_finding'::text AS entity,
    f.health_finding_id AS record_id,
    f.source_system_id,
    f.source_key,
    f.source_identity_id,
    f.detected_at AS record_at,
    COALESCE(h_l.cutover_at, h_d.stop_from) AS cutover_at
   FROM (((core.health_finding f
     LEFT JOIN core.v_cutover_default h_d ON (((h_d.entity = 'health_finding'::text) AND (h_d.source_system_id = f.source_system_id))))
     LEFT JOIN core.cutover_identity_window h_s ON (((h_s.entity = 'health_finding'::text) AND (h_s.source_identity_id = f.source_identity_id) AND (h_s.successor_source_system_id = f.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = h_s.entity) AND (x.source_identity_id = h_s.source_identity_id) AND (x.successor_source_system_id = h_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(h_s.cutover_at, h_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window h_l ON (((h_l.entity = 'health_finding'::text) AND (h_l.source_identity_id = f.source_identity_id) AND (h_l.legacy_source_system_id = f.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = h_l.entity) AND (x.source_identity_id = h_l.source_identity_id) AND (x.legacy_source_system_id = h_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(h_l.cutover_at, h_l.successor_source_system_id)))))))))
  WHERE ((f.source_deleted_at IS NULL) AND (f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamp with time zone)));

-- ---- Tickets ----------------------------------------------------------------------------------
-- Every ticket with is_live: not deleted in the source, not in audit mode, and not excluded by a cut-over
-- (core.source_cutover: the successor's tickets before its cut-over date, the legacy system's tickets from it on).
-- The cut-over dates come from core.cutover_identity_window by a plain join, never computed per ticket.
CREATE VIEW core.v_ticket_live AS
 SELECT t.ticket_id,
    t.source_system_id,
    t.source_key,
    t.source_number,
    t.source_url,
    t.source_identity_id,
    t.offering_id,
    t.source_product,
    t.origin,
    t.is_audit_mode,
    t.source_class,
    t.norm_class,
    t.source_status,
    t.norm_status,
    t.source_severity,
    t.norm_severity,
    t.source_priority,
    t.norm_priority,
    t.assignee_id,
    t.team_id,
    t.parent_ticket_id,
    t.migrated_from_ticket_id,
    t.chain_root_ticket_id,
    t.chain_depth,
    t.opened_at,
    t.opened_at_is_estimated,
    t.acknowledged_at,
    t.first_response_at,
    t.resolved_at,
    t.closed_at,
    t.time_worked_seconds,
    t.on_hold_seconds,
    t.reopen_count,
    t.reassignment_count,
    t.source_metrics,
    t.source_deleted_at,
    t.source_updated_at,
    t.created_at,
    t.updated_at,
    ((t.source_deleted_at IS NULL) AND (NOT t.is_audit_mode) AND (NOT ((t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamp with time zone)) OR (t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamp with time zone))))) AS is_live
   FROM (((core.ticket t
     LEFT JOIN core.v_cutover_default t_d ON (((t_d.entity = 'ticket'::text) AND (t_d.source_system_id = t.source_system_id))))
     LEFT JOIN core.cutover_identity_window t_s ON (((t_s.entity = 'ticket'::text) AND (t_s.source_identity_id = t.source_identity_id) AND (t_s.successor_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_s.entity) AND (x.source_identity_id = t_s.source_identity_id) AND (x.successor_source_system_id = t_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(t_s.cutover_at, t_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window t_l ON (((t_l.entity = 'ticket'::text) AND (t_l.source_identity_id = t.source_identity_id) AND (t_l.legacy_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_l.entity) AND (x.source_identity_id = t_l.source_identity_id) AND (x.legacy_source_system_id = t_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(t_l.cutover_at, t_l.successor_source_system_id)))))))));

-- Alerts that count: not excluded by a cut-over (date = received_at). effective_ticket_id is the ticket that
-- stands for the alert's linked ticket in core.v_ticket_effective: the newest live member of that ticket's
-- migration chain (found by an inline index probe), so an alert linked to a legacy ticket follows it to its successor.
-- NULL when the alert has no ticket or no member of the chain is live. Always filter by received_at: the table
-- is partitioned by time.
CREATE VIEW core.v_alert_effective AS
 SELECT a.alert_id,
    a.received_at,
    a.source_system_id,
    a.source_key,
    a.source_url,
    a.source_identity_id,
    a.offering_id,
    a.source_product,
    a.alert_type,
    a.source_severity,
    a.norm_severity,
    a.source_status,
    a.norm_status,
    a.disposition,
    a.disposition_at,
    a.disposition_rule_id,
    a.ticket_id,
    a.closed_at,
    a.source_metrics,
    a.source_updated_at,
    a.updated_at,
    ah.head_ticket_id AS effective_ticket_id
   FROM ((((core.alert a
     LEFT JOIN core.v_cutover_default a_d ON (((a_d.entity = 'alert'::text) AND (a_d.source_system_id = a.source_system_id))))
     LEFT JOIN core.cutover_identity_window a_s ON (((a_s.entity = 'alert'::text) AND (a_s.source_identity_id = a.source_identity_id) AND (a_s.successor_source_system_id = a.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = a_s.entity) AND (x.source_identity_id = a_s.source_identity_id) AND (x.successor_source_system_id = a_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(a_s.cutover_at, a_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window a_l ON (((a_l.entity = 'alert'::text) AND (a_l.source_identity_id = a.source_identity_id) AND (a_l.legacy_source_system_id = a.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = a_l.entity) AND (x.source_identity_id = a_l.source_identity_id) AND (x.legacy_source_system_id = a_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(a_l.cutover_at, a_l.successor_source_system_id)))))))))
     LEFT JOIN LATERAL ( SELECT ( SELECT m.ticket_id
                   FROM ( SELECT l2.ticket_id,
                            l2.chain_depth
                           FROM core.v_ticket_live l2
                          WHERE ((l2.chain_root_ticket_id = ap.chain_root_ticket_id) AND (l2.chain_depth > 0) AND l2.is_live)
                        UNION ALL
                         SELECT l2.ticket_id,
                            l2.chain_depth
                           FROM core.v_ticket_live l2
                          WHERE ((l2.ticket_id = ap.chain_root_ticket_id) AND l2.is_live)) m
                  ORDER BY m.chain_depth DESC
                 LIMIT 1) AS head_ticket_id
           FROM core.ticket ap
          WHERE ((a.ticket_id IS NOT NULL) AND (ap.ticket_id = a.ticket_id))
         LIMIT 1) ah ON (true))
  WHERE (NOT ((a.received_at < COALESCE(a_s.cutover_at, a_d.shadow_before, '-infinity'::timestamp with time zone)) OR (a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamp with time zone))));

-- Alerts handed to a person more than an hour ago that still have no ticket link.
CREATE VIEW core.v_alert_missing_ticket AS
 SELECT alert_id,
    received_at,
    source_system_id,
    source_key,
    disposition_at
   FROM core.alert
  WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL) AND (disposition_at < (now() - '01:00:00'::interval)));

-- ===========================================================================
-- VIEWS AND FUNCTIONS: the questions the hub exists to answer
-- ===========================================================================
-- A merged-away customer resolves to its final survivor.
CREATE VIEW core.v_customer_resolved AS
 WITH RECURSIVE r AS (
         SELECT customer.customer_id,
            customer.customer_id AS resolved_customer_id,
            customer.merged_into_customer_id AS nxt,
            0 AS lvl
           FROM core.customer
        UNION ALL
         SELECT r_1.customer_id,
            c.customer_id,
            c.merged_into_customer_id,
            (r_1.lvl + 1)
           FROM (r r_1
             JOIN core.customer c ON ((c.customer_id = r_1.nxt)))
          WHERE (r_1.lvl < 50)
        )
 SELECT customer_id,
    resolved_customer_id
   FROM r
  WHERE (nxt IS NULL);

-- Hierarchy flattened: each customer with its top-level ancestor (its account family) and its path.
CREATE VIEW core.v_customer_tree AS
 WITH RECURSIVE t AS (
         SELECT customer.customer_id,
            customer.customer_id AS root_customer_id,
            0 AS depth,
            ARRAY[customer.customer_id] AS path
           FROM core.customer
          WHERE ((customer.parent_customer_id IS NULL) AND (customer.merged_into_customer_id IS NULL))
        UNION ALL
         SELECT c.customer_id,
            t_1.root_customer_id,
            (t_1.depth + 1),
            (t_1.path || c.customer_id)
           FROM (core.customer c
             JOIN t t_1 ON ((c.parent_customer_id = t_1.customer_id)))
          WHERE ((t_1.depth < 20) AND (c.merged_into_customer_id IS NULL))
        )
 SELECT customer_id,
    root_customer_id,
    depth,
    path
   FROM t;

-- The customer each identity belongs to now, or last belonged to if its link was ended, resolved
-- through merges. Reports and offboarding checks use this, so ending a link (as offboarding does)
-- neither hides a still-live identity nor moves past activity into the "unmatched" bucket.
CREATE VIEW core.v_identity_last_customer AS
 SELECT x.source_identity_id,
    cr.resolved_customer_id AS customer_id,
    x.is_current
   FROM (( SELECT DISTINCT ON (l.source_identity_id) l.source_identity_id,
            l.customer_id,
            (l.valid_to IS NULL) AS is_current
           FROM core.identity_link l
          WHERE (l.link_status = 'confirmed'::text)
          ORDER BY l.source_identity_id, l.valid_to DESC) x
     JOIN core.v_customer_resolved cr ON ((cr.customer_id = x.customer_id)));

-- Identities whose allocation needs a look: the shares in force today do not add up to 1, or an allocated
-- customer is not the identity's linked customer or one of its descendants. Identities with no allocation in
-- force today are not listed.
CREATE VIEW core.v_allocation_issue AS
 WITH today AS (
         SELECT a.source_identity_id,
            sum(a.share) AS share_total
           FROM core.identity_allocation a
          WHERE ((a.valid_from <= core.utc_today()) AND ((a.valid_to IS NULL) OR (a.valid_to > core.utc_today())))
          GROUP BY a.source_identity_id
        )
 SELECT t.source_identity_id,
    'shares_not_one'::text AS issue,
    t.share_total,
    NULL::bigint AS customer_id
   FROM today t
  WHERE (abs(((1)::numeric - t.share_total)) > 0.00001)
UNION ALL
 SELECT a.source_identity_id,
    'customer_outside_linked_family'::text AS issue,
    NULL::numeric AS share_total,
    a.customer_id
   FROM (((core.identity_allocation a
     JOIN core.v_customer_resolved cr ON ((cr.customer_id = a.customer_id)))
     LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = a.source_identity_id)))
     LEFT JOIN core.v_customer_tree t ON ((t.customer_id = cr.resolved_customer_id)))
  WHERE ((a.valid_from <= core.utc_today()) AND ((a.valid_to IS NULL) OR (a.valid_to > core.utc_today())) AND ((lc.customer_id IS NULL) OR (t.customer_id IS NULL) OR (NOT (lc.customer_id = ANY (t.path)))));

CREATE VIEW core.v_sold_line_offering AS
 SELECT sold_line_id,
    deal_id,
    source_identity_id,
    sku_id,
    is_bundle,
    is_ignored,
    offering_id,
    unit_code,
    default_unit_code,
    line_quantity,
    offering_quantity,
    is_mapped,
    start_date,
    end_date,
    start_is_fallback
   FROM core.sold_line_offering_as_of(NULL::date) sold_line_offering_as_of(sold_line_id, deal_id, source_identity_id, sku_id, is_bundle, is_ignored, offering_id, unit_code, default_unit_code, line_quantity, offering_quantity, is_mapped, start_date, end_date, start_is_fallback);

-- One row per contract: a won deal that is not attached to another deal, with a counted product line of its
-- own or on a deal attached to it (add-ons and amendments, to any depth up to 10). A deal is attached only to a
-- parent that is itself a live won deal; with no parent_deal_id, or a parent that is deleted or not won, it is
-- unattached and a won add-on or amendment then counts as a contract of its own (core.v_deal_unattached lists
-- them). A deal below an unattached one belongs to that unattached deal's contract, not to a higher one. A won deal with no counted product line is not a contract. The term comes only from product lines:
-- mapped to an offering, not ignored, positive quantity, on a won deal that is not deleted; fees and other
-- non-product lines do not extend it. term_end is 'infinity' when any counted line has no end date.
-- The renewal is the deal whose renews_deal_id is this contract (the latest by close date, then creation time;
-- a renewal with no close date counts from its creation day). Where none is linked, the family's latest renewal
-- deal closed or created after the term end stands in (renewal_is_fallback). contract_status:
--   in_term              term_end is today or later ('infinity' included)
--   needs_stage_mapping  past the end, and the renewal's stage is 'unknown'
--   out_of_compliance    past the end, and the renewal is still open
--   offboard_due         past the end, and the renewal was closed lost
--   renewed              past the end, and the renewal was won (the renewal is its own contract)
--   lapsed_no_renewal    past the end, with no renewal linked and none found for the family after the end
CREATE VIEW core.v_contract AS
 WITH RECURSIVE base AS (
         SELECT d.deal_id,
            d.source_identity_id,
            d.deal_type
           FROM (core.deal d
             JOIN core.norm_deal_stage st ON (((st.code = d.norm_stage) AND st.is_won)))
          WHERE ((d.source_deleted_at IS NULL) AND (NOT (EXISTS ( SELECT 1
                   FROM (core.deal p
                     JOIN core.norm_deal_stage ps ON (((ps.code = p.norm_stage) AND ps.is_won)))
                  WHERE ((p.deal_id = d.parent_deal_id) AND (p.source_deleted_at IS NULL))))))
        ), member(base_deal_id, deal_id, lvl) AS (
         SELECT base.deal_id,
            base.deal_id,
            0 AS "?column?"
           FROM base
        UNION ALL
         SELECT m.base_deal_id,
            d.deal_id,
            (m.lvl + 1)
           FROM ((member m
             JOIN core.deal d ON ((d.parent_deal_id = m.deal_id)))
             JOIN core.norm_deal_stage ds ON (((ds.code = d.norm_stage) AND ds.is_won)))
          WHERE ((m.lvl < 10) AND (d.source_deleted_at IS NULL))
        ), term AS MATERIALIZED (
         SELECT m.base_deal_id,
            min(lo.start_date) AS term_start,
                CASE
                    WHEN bool_or((lo.end_date IS NULL)) THEN 'infinity'::date
                    ELSE max(lo.end_date)
                END AS term_end
           FROM (((member m
             JOIN core.deal d ON ((d.deal_id = m.deal_id)))
             JOIN core.norm_deal_stage st ON (((st.code = d.norm_stage) AND st.is_won)))
             JOIN core.v_sold_line_offering lo ON ((lo.deal_id = m.deal_id)))
          WHERE (lo.is_mapped AND (lo.line_quantity > (0)::numeric) AND ((lo.end_date IS NULL) OR (lo.end_date >= lo.start_date)))
          GROUP BY m.base_deal_id
        ), c AS MATERIALIZED (
         SELECT b.deal_id,
            b.source_identity_id,
            b.deal_type,
            t.root_customer_id,
            tm.term_start,
            tm.term_end
           FROM (((base b
             JOIN term tm ON ((tm.base_deal_id = b.deal_id)))
             LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = b.source_identity_id)))
             LEFT JOIN core.v_customer_tree t ON ((t.customer_id = lc.customer_id)))
        ), linked AS MATERIALIZED (
         SELECT DISTINCT ON (r.renews_deal_id) r.renews_deal_id AS base_deal_id,
            r.deal_id,
            r.norm_stage
           FROM core.deal r
          WHERE ((r.renews_deal_id IS NOT NULL) AND (r.source_deleted_at IS NULL))
          ORDER BY r.renews_deal_id, COALESCE(r.close_date, ((r.created_at AT TIME ZONE 'UTC'::text))::date) DESC, r.created_at DESC, r.deal_id DESC
        ), fam_renewal AS MATERIALIZED (
         SELECT r.deal_id,
            r.norm_stage,
            r.close_date,
            r.created_at,
            t.root_customer_id
           FROM ((core.deal r
             JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = r.source_identity_id)))
             JOIN core.v_customer_tree t ON ((t.customer_id = lc.customer_id)))
          WHERE ((r.deal_type = 'renewal'::text) AND (r.source_deleted_at IS NULL))
        ), fallback AS MATERIALIZED (
         SELECT DISTINCT ON (c_1.deal_id) c_1.deal_id AS base_deal_id,
            f.deal_id,
            f.norm_stage
           FROM (c c_1
             JOIN fam_renewal f ON (((f.root_customer_id = c_1.root_customer_id) AND (f.deal_id <> c_1.deal_id) AND ((f.close_date > c_1.term_end) OR (((f.created_at AT TIME ZONE 'UTC'::text))::date > c_1.term_end)))))
          WHERE ((c_1.term_end < core.utc_today()) AND (NOT (EXISTS ( SELECT 1
                   FROM linked ln_1
                  WHERE (ln_1.base_deal_id = c_1.deal_id)))))
          ORDER BY c_1.deal_id, COALESCE(f.close_date, ((f.created_at AT TIME ZONE 'UTC'::text))::date) DESC, f.created_at DESC, f.deal_id DESC
        )
 SELECT c.deal_id,
    c.source_identity_id,
    c.root_customer_id,
    c.deal_type,
    c.term_start,
    c.term_end,
    COALESCE(ln.deal_id, fb.deal_id) AS renewal_deal_id,
    COALESCE(ln.norm_stage, fb.norm_stage) AS renewal_stage,
    ((ln.deal_id IS NULL) AND (fb.deal_id IS NOT NULL)) AS renewal_is_fallback,
    (c.deal_type = ANY (ARRAY['expansion'::text, 'amendment'::text])) AS is_unattached_addon,
        CASE
            WHEN (c.term_end >= core.utc_today()) THEN 'in_term'::text
            WHEN (COALESCE(ln.norm_stage, fb.norm_stage) = 'unknown'::text) THEN 'needs_stage_mapping'::text
            WHEN (COALESCE(ln.deal_id, fb.deal_id) IS NULL) THEN 'lapsed_no_renewal'::text
            WHEN rs.is_open THEN 'out_of_compliance'::text
            WHEN (rs.code = 'lost'::text) THEN 'offboard_due'::text
            WHEN rs.is_won THEN 'renewed'::text
            ELSE 'lapsed_no_renewal'::text
        END AS contract_status
   FROM (((c
     LEFT JOIN linked ln ON ((ln.base_deal_id = c.deal_id)))
     LEFT JOIN fallback fb ON ((fb.base_deal_id = c.deal_id)))
     LEFT JOIN core.norm_deal_stage rs ON ((rs.code = COALESCE(ln.norm_stage, fb.norm_stage))));

-- The same windows for a person to read: one row per system and covered identity, plus the default row of each
-- system (identity NULL), for every entity.
CREATE VIEW core.v_cutover_window AS
 SELECT d.entity,
    d.source_system_id,
    NULL::bigint AS source_identity_id,
    d.shadow_before,
    d.stop_from
   FROM core.v_cutover_default d
UNION ALL
 SELECT r.entity,
    r.system_id AS source_system_id,
    r.source_identity_id,
    max(r.shadow_before) AS shadow_before,
    min(r.stop_from) AS stop_from
   FROM ( SELECT w.entity,
            w.source_identity_id,
            w.successor_source_system_id AS system_id,
            w.cutover_at AS shadow_before,
            'infinity'::timestamp with time zone AS stop_from
           FROM core.cutover_identity_window w
        UNION ALL
         SELECT w.entity,
            w.source_identity_id,
            w.legacy_source_system_id,
            '-infinity'::timestamp with time zone AS timestamptz,
            w.cutover_at
           FROM core.cutover_identity_window w) r
  GROUP BY r.entity, r.source_identity_id, r.system_id;

-- What core.cutover_identity_window should hold, computed from the cut-over rows outwards, so its size follows the
-- rows, not the number of identities. Every identity of a covered customer gets a row for every pair of the entity,
-- whatever system the identity is on: a record may carry an identity of another system (a ticket that references the
-- Salesforce account), and it must follow its customer's phased cut-over. The recursion goes up from each customer row to the top of its family, then
-- down through children and merged customers; an identity is covered when its last confirmed link is to one of them.
-- Every cut-over row of a family covers every identity of the whole family, so the rows are reduced FIRST to the one that
-- wins per (family top, entity, system pair) (the lowest source_cutover_id) and only that row is joined to the family's
-- identities: the work is pairs x identities, not cut-over rows x identities (a family of 500 customers with 10,000
-- cut-over rows took 15 s when every row was joined to every identity and the duplicates were dropped afterwards).
CREATE VIEW core.v_cutover_window_expected AS
 WITH RECURSIVE up(source_cutover_id, customer_id, lvl) AS (
         SELECT source_cutover.source_cutover_id,
            source_cutover.customer_id,
            0 AS "?column?"
           FROM core.source_cutover
          WHERE (source_cutover.customer_id IS NOT NULL)
        UNION ALL
         SELECT u.source_cutover_id,
            COALESCE(c.merged_into_customer_id, c.parent_customer_id) AS "coalesce",
            (u.lvl + 1)
           FROM (up u
             JOIN core.customer c ON ((c.customer_id = u.customer_id)))
          WHERE ((COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL) AND (u.lvl < 40))
        ), root AS (
         SELECT DISTINCT ON (up.source_cutover_id) up.source_cutover_id,
            up.customer_id
           FROM up
          ORDER BY up.source_cutover_id, up.lvl DESC
        ), tops AS (
         SELECT DISTINCT root.customer_id AS root
           FROM root
        ), down(root, customer_id, lvl) AS (
         SELECT tops.root,
            tops.root,
            0 AS "?column?"
           FROM tops
        UNION ALL
         SELECT d.root,
            c.customer_id,
            (d.lvl + 1)
           FROM (down d
             JOIN core.customer c ON (((c.merged_into_customer_id = d.customer_id) OR ((c.parent_customer_id = d.customer_id) AND (c.merged_into_customer_id IS NULL)))))
          WHERE (d.lvl < 40)
        ), win AS (
         SELECT DISTINCT ON (r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id) r.customer_id AS root,
            sc.entity,
            sc.legacy_source_system_id AS lg,
            sc.successor_source_system_id AS su,
            sc.cutover_at
           FROM (root r
             JOIN core.source_cutover sc ON ((sc.source_cutover_id = r.source_cutover_id)))
          ORDER BY r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
        ), ids AS (
         SELECT DISTINCT d.root,
            x.source_identity_id
           FROM ((down d
             JOIN core.identity_link x ON (((x.customer_id = d.customer_id) AND (x.link_status = 'confirmed'::text))))
             JOIN LATERAL ( SELECT y.customer_id
                   FROM core.identity_link y
                  WHERE ((y.source_identity_id = x.source_identity_id) AND (y.link_status = 'confirmed'::text))
                  ORDER BY y.valid_to DESC
                 LIMIT 1) last_link ON (true))
          WHERE (last_link.customer_id = d.customer_id)
        )
 SELECT e.entity,
    i.source_identity_id,
    p.legacy_source_system_id,
    p.successor_source_system_id,
    COALESCE(w.cutover_at, p.everyone_cutover_at, 'infinity'::timestamp with time zone) AS cutover_at
   FROM (((( SELECT DISTINCT win.root,
            win.entity
           FROM win) e
     JOIN ids i ON ((i.root = e.root)))
     JOIN core.v_cutover_pair p ON ((p.entity = e.entity)))
     LEFT JOIN win w ON (((w.root = e.root) AND (w.entity = p.entity) AND (w.lg = p.legacy_source_system_id) AND (w.su = p.successor_source_system_id))));

-- Rows where the table disagrees with a fresh computation. Must be empty.
CREATE VIEW core.v_cutover_window_drift AS
 SELECT COALESCE(e.entity, c.entity) AS entity,
    COALESCE(e.source_identity_id, c.source_identity_id) AS source_identity_id,
    COALESCE(e.legacy_source_system_id, c.legacy_source_system_id) AS legacy_source_system_id,
    COALESCE(e.successor_source_system_id, c.successor_source_system_id) AS successor_source_system_id,
    e.cutover_at AS expected_cutover_at,
    c.cutover_at AS stored_cutover_at
   FROM (core.v_cutover_window_expected e
     FULL JOIN core.cutover_identity_window c ON (((c.entity = e.entity) AND (c.source_identity_id = e.source_identity_id) AND (c.legacy_source_system_id = e.legacy_source_system_id) AND (c.successor_source_system_id = e.successor_source_system_id))))
  WHERE (e.cutover_at IS DISTINCT FROM c.cutover_at);

-- One row per deal, offering and unit: what the bundle lines imply, what the offering lines
-- say, and what is counted. bundle_quantity and line_quantity are whole-deal totals (for display);
-- the quantity actually in force on a day comes from core.sold_quantity_as_of. A deal that mentions an
-- offering in different units that cannot be converted gets one row per unit.
-- needs_review = any of the three flags below (won deals only; cleared once a steward records a decision
-- for the deal and offering):
--   review_bundle_lines_differ   on any start date of the deal, or the day after any line ends, the bundle lines
--                                and the offering lines in force that day are both typed above 1 in absolute
--                                value and their converted quantities differ (a 1 typed on one side means
--                                "not stated" and is never flagged)
--   ends_before_start            a line's end date is before its start date (its own, else the deal's close
--                                date, else its creation day): the line is never in force and is left out of
--                                the contract term (shown on core.v_deal_review, not part of needs_review)
--   review_several_bundles       more than one bundle SKU of the deal maps this offering (their quantities
--                                are added provisionally)
--   review_unit_disagreement     the offering's lines are in units that cannot be converted
-- The counted quantity of a row that needs review is provisional. For an unmapped offering (NULL) the
-- raw quantities of all lines are added, bundle or not.
CREATE VIEW core.v_deal_offering AS
 WITH lo AS (
         SELECT l.sold_line_id,
            l.deal_id,
            l.source_identity_id,
            l.sku_id,
            l.is_bundle,
            l.is_ignored,
            l.offering_id,
            l.unit_code,
            l.default_unit_code,
            l.line_quantity,
            l.offering_quantity,
            l.is_mapped,
            l.start_date,
            l.end_date,
            l.start_is_fallback,
            ov.mode AS ov_mode,
            ov.fixed_quantity AS ov_fixed,
                CASE
                    WHEN (ov.mode = 'fixed'::text) THEN l.default_unit_code
                    ELSE l.unit_code
                END AS grp_unit
           FROM (core.v_sold_line_offering l
             LEFT JOIN core.deal_offering_override ov ON (((ov.deal_id = l.deal_id) AND (ov.offering_id = l.offering_id))))
        ), dated AS (
         SELECT p.deal_id,
            p.offering_id,
            p.grp_unit,
            bool_or(((abs(p.tbq) > (1)::numeric) AND (abs(p.tlq) > (1)::numeric) AND (p.bq <> p.lq))) AS differs
           FROM ( SELECT x_1.deal_id,
                    x_1.offering_id,
                    x_1.grp_unit,
                    x_1.chk_date,
                    COALESCE(sum(y.offering_quantity) FILTER (WHERE y.is_bundle), (0)::numeric) AS bq,
                    COALESCE(sum(y.offering_quantity) FILTER (WHERE (NOT y.is_bundle)), (0)::numeric) AS lq,
                    COALESCE(sum(y.line_quantity) FILTER (WHERE y.is_bundle), (0)::numeric) AS tbq,
                    COALESCE(sum(y.line_quantity) FILTER (WHERE (NOT y.is_bundle)), (0)::numeric) AS tlq
                   FROM (( SELECT q.deal_id,
                            q.offering_id,
                            q.grp_unit,
                            q.start_date AS chk_date
                           FROM lo q
                          WHERE ((q.offering_id IS NOT NULL) AND (EXISTS ( SELECT 1
                                   FROM lo z
                                  WHERE ((z.deal_id = q.deal_id) AND (z.offering_id = q.offering_id) AND (z.grp_unit = q.grp_unit) AND (z.is_bundle <> q.is_bundle)))))
                        UNION
                         SELECT q.deal_id,
                            q.offering_id,
                            q.grp_unit,
                            (q.end_date + 1)
                           FROM lo q
                          WHERE ((q.offering_id IS NOT NULL) AND (q.end_date IS NOT NULL) AND (EXISTS ( SELECT 1
                                   FROM lo z
                                  WHERE ((z.deal_id = q.deal_id) AND (z.offering_id = q.offering_id) AND (z.grp_unit = q.grp_unit) AND (z.is_bundle <> q.is_bundle)))))) x_1
                     JOIN lo y ON (((y.deal_id = x_1.deal_id) AND (y.offering_id = x_1.offering_id) AND (y.grp_unit = x_1.grp_unit) AND (y.start_date <= x_1.chk_date) AND ((y.end_date IS NULL) OR (y.end_date >= x_1.chk_date)))))
                  GROUP BY x_1.deal_id, x_1.offering_id, x_1.grp_unit, x_1.chk_date) p
          GROUP BY p.deal_id, p.offering_id, p.grp_unit
        ), g AS (
         SELECT lo.deal_id,
            lo.source_identity_id,
            lo.offering_id,
            lo.grp_unit AS unit_code,
            lo.ov_mode,
            lo.ov_fixed,
            COALESCE(sum(lo.offering_quantity) FILTER (WHERE lo.is_bundle), (0)::numeric) AS bundle_quantity,
            COALESCE(sum(lo.offering_quantity) FILTER (WHERE (NOT lo.is_bundle)), (0)::numeric) AS line_quantity,
            COALESCE(sum(lo.line_quantity) FILTER (WHERE lo.is_bundle), (0)::numeric) AS bundle_typed,
            COALESCE(sum(lo.line_quantity) FILTER (WHERE (NOT lo.is_bundle)), (0)::numeric) AS lines_typed,
            bool_or((lo.end_date < lo.start_date)) AS ends_before_start,
            count(DISTINCT lo.sku_id) FILTER (WHERE lo.is_bundle) AS bundle_sku_count,
            min(lo.start_date) AS first_start_date,
                CASE
                    WHEN bool_or((lo.end_date IS NULL)) THEN NULL::date
                    ELSE max(lo.end_date)
                END AS last_end_date,
            bool_or(lo.start_is_fallback) AS start_date_guessed
           FROM lo
          GROUP BY lo.deal_id, lo.source_identity_id, lo.offering_id, lo.grp_unit, lo.ov_mode, lo.ov_fixed
        )
 SELECT deal_id,
    source_identity_id,
    offering_id,
    unit_code,
    bundle_quantity,
    line_quantity,
    mode,
    counted_quantity,
    review_bundle_lines_differ,
    review_several_bundles,
    review_unit_disagreement,
    first_start_date,
    last_end_date,
    start_date_guessed,
    norm_stage,
    is_won,
    ends_before_start,
    (review_bundle_lines_differ OR review_several_bundles OR review_unit_disagreement) AS needs_review
   FROM ( SELECT g.deal_id,
            g.source_identity_id,
            g.offering_id,
            g.unit_code,
            g.bundle_quantity,
            g.line_quantity,
            COALESCE(g.ov_mode, 'match'::text) AS mode,
                CASE
                    WHEN (g.offering_id IS NULL) THEN (g.bundle_quantity + g.line_quantity)
                    ELSE core.deal_quantity(g.ov_mode, g.bundle_quantity, g.line_quantity, g.ov_fixed, g.bundle_typed, g.lines_typed)
                END AS counted_quantity,
            (st.is_won AND (g.ov_mode IS NULL) AND (g.offering_id IS NOT NULL) AND COALESCE(dt.differs, false)) AS review_bundle_lines_differ,
            (st.is_won AND (g.ov_mode IS NULL) AND (g.offering_id IS NOT NULL) AND (g.bundle_sku_count > 1)) AS review_several_bundles,
            (st.is_won AND (g.ov_mode IS NULL) AND (g.offering_id IS NOT NULL) AND (count(*) OVER (PARTITION BY g.deal_id, g.offering_id) > 1)) AS review_unit_disagreement,
            g.first_start_date,
            g.last_end_date,
            g.start_date_guessed,
            d.norm_stage,
            st.is_won,
            g.ends_before_start
           FROM (((g
             JOIN core.deal d ON ((d.deal_id = g.deal_id)))
             JOIN core.norm_deal_stage st ON ((st.code = d.norm_stage)))
             LEFT JOIN dated dt ON (((dt.deal_id = g.deal_id) AND (dt.offering_id = g.offering_id) AND (dt.grp_unit = g.unit_code))))) x;

-- Won deals to check by eye, one row per reason. A quantity reason leaves the list once a steward records
-- a decision for the deal and offering; no_mapping_in_force and no_start_date leave when the data is fixed.
--   bundle_and_lines_differ         the bundle and the offering lines disagree on some start date
--   several_bundles_cover_offering  more than one bundle SKU of the deal maps the offering
--   unit_disagreement               the offering's lines are in units that cannot be converted
--   no_mapping_in_force             quantity on a SKU with no mapping in force on the line's date
--   no_start_date                   a line has neither a start date nor a deal close date, so its
--                                   creation day was used as the start
--   ends_before_start               a line's end date is before its start date (its own, else the deal's close
--                                   date, else its creation day); it is never in force and is left out of the
--                                   contract term
CREATE VIEW core.v_deal_review AS
 SELECT o.deal_id,
    o.source_identity_id,
    o.offering_id,
    o.unit_code,
    o.bundle_quantity,
    o.line_quantity,
    o.counted_quantity,
    r.reason
   FROM (core.v_deal_offering o
     CROSS JOIN LATERAL ( VALUES ('bundle_and_lines_differ'::text,o.review_bundle_lines_differ), ('several_bundles_cover_offering'::text,o.review_several_bundles), ('unit_disagreement'::text,o.review_unit_disagreement), ('no_mapping_in_force'::text,((o.offering_id IS NULL) AND o.is_won)), ('no_start_date'::text,(o.start_date_guessed AND o.is_won)), ('ends_before_start'::text,(o.ends_before_start AND o.is_won))) r(reason, hit))
  WHERE r.hit;

-- Add-ons and amendments that are won but attached to no live won deal: parent_deal_id is empty, or the parent
-- is deleted in the source or not won. Each counts as a contract of its own until a steward attaches it.
CREATE VIEW core.v_deal_unattached AS
 SELECT d.deal_id,
    d.source_system_id,
    d.source_key,
    d.source_identity_id,
    d.deal_type,
    d.close_date,
    d.source_url
   FROM (core.deal d
     JOIN core.norm_deal_stage st ON (((st.code = d.norm_stage) AND st.is_won)))
  WHERE ((d.deal_type = ANY (ARRAY['expansion'::text, 'amendment'::text])) AND (d.source_deleted_at IS NULL) AND (NOT (EXISTS ( SELECT 1
           FROM (core.deal p
             JOIN core.norm_deal_stage ps ON (((ps.code = p.norm_stage) AND ps.is_won)))
          WHERE ((p.deal_id = d.parent_deal_id) AND (p.source_deleted_at IS NULL))))));

-- Contract status of each account family, from its contracts (core.v_contract):
--   in_term              any contract is in term
--   needs_stage_mapping  otherwise, any contract whose renewal's stage is not mapped yet ('unknown')
--   out_of_compliance    otherwise, any contract past its end with the renewal still open
--   offboard_due         otherwise, any contract past its end with the renewal closed lost
--   lapsed_no_renewal    otherwise: past the end with no renewal record, or only renewed contracts whose
--                        renewal's own lines are not loaded
--   no_contract          the family has no contract
-- A 'renewed' contract is ignored: its renewal is a contract of its own. last_end_date is the latest term end
-- over the family's contracts ('infinity' when one is open-ended); latest_renewal_stage is the renewal stage of
-- the contract that ends last.
CREATE VIEW core.v_family_contract_status AS
 WITH f AS (
         SELECT k.root_customer_id,
            count(*) AS contract_count,
            max(k.term_end) AS last_end_date,
            (array_agg(k.renewal_stage ORDER BY k.term_end DESC, k.deal_id DESC))[1] AS latest_renewal_stage,
            bool_or((k.contract_status = 'in_term'::text)) AS any_in_term,
            bool_or((k.contract_status = 'needs_stage_mapping'::text)) AS any_needs_stage_mapping,
            bool_or((k.contract_status = 'out_of_compliance'::text)) AS any_out_of_compliance,
            bool_or((k.contract_status = 'offboard_due'::text)) AS any_offboard_due
           FROM core.v_contract k
          WHERE (k.root_customer_id IS NOT NULL)
          GROUP BY k.root_customer_id
        )
 SELECT c.customer_id AS root_customer_id,
    c.display_name,
    c.lifecycle_status,
    f.last_end_date,
    f.latest_renewal_stage,
    COALESCE(f.contract_count, (0)::bigint) AS contract_count,
        CASE
            WHEN (f.root_customer_id IS NULL) THEN 'no_contract'::text
            WHEN f.any_in_term THEN 'in_term'::text
            WHEN f.any_needs_stage_mapping THEN 'needs_stage_mapping'::text
            WHEN f.any_out_of_compliance THEN 'out_of_compliance'::text
            WHEN f.any_offboard_due THEN 'offboard_due'::text
            ELSE 'lapsed_no_renewal'::text
        END AS contract_status
   FROM (core.customer c
     LEFT JOIN f ON ((f.root_customer_id = c.customer_id)))
  WHERE ((c.parent_customer_id IS NULL) AND (c.merged_into_customer_id IS NULL));

-- Health findings that count: not deleted in the source and not excluded by a cut-over (date = detected_at).
CREATE VIEW core.v_health_finding_effective AS
 SELECT f.health_finding_id,
    f.source_system_id,
    f.source_key,
    f.source_url,
    f.source_identity_id,
    f.offering_id,
    f.source_product,
    f.finding_type,
    f.source_severity,
    f.norm_severity,
    f.source_status,
    f.norm_status,
    f.detected_at,
    f.resolved_at,
    f.ticket_id,
    f.migrated_from_finding_id,
    f.source_deleted_at,
    f.source_updated_at,
    f.updated_at
   FROM (((core.health_finding f
     LEFT JOIN core.v_cutover_default h_d ON (((h_d.entity = 'health_finding'::text) AND (h_d.source_system_id = f.source_system_id))))
     LEFT JOIN core.cutover_identity_window h_s ON (((h_s.entity = 'health_finding'::text) AND (h_s.source_identity_id = f.source_identity_id) AND (h_s.successor_source_system_id = f.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = h_s.entity) AND (x.source_identity_id = h_s.source_identity_id) AND (x.successor_source_system_id = h_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(h_s.cutover_at, h_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window h_l ON (((h_l.entity = 'health_finding'::text) AND (h_l.source_identity_id = f.source_identity_id) AND (h_l.legacy_source_system_id = f.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = h_l.entity) AND (x.source_identity_id = h_l.source_identity_id) AND (x.legacy_source_system_id = h_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(h_l.cutover_at, h_l.successor_source_system_id)))))))))
  WHERE ((f.source_deleted_at IS NULL) AND (NOT ((f.detected_at < COALESCE(h_s.cutover_at, h_d.shadow_before, '-infinity'::timestamp with time zone)) OR (f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamp with time zone)))));

-- ---- Identity discovery -----------------------------------------------------------------------
-- Undirected edges between identities: a resolved cross-reference, or the same key in two systems
-- that are declared to share keys. A rule flagged key_is_salesforce_id matches on the 18-character form: a
-- 15-character key is converted first (in its original case, which is where its checksum comes from) and the
-- result is lower-cased, so an id stored in any case meets its twin, while two 15-character ids that differ
-- only by case stay apart (their checksums differ). Any other rule matches case-insensitively.
CREATE VIEW core.v_identity_edge AS
 WITH sf_a AS (
         SELECT r.source_system_b AS rule_b,
            i1.source_identity_id,
            lower(
                CASE
                    WHEN (length(i1.source_key) = 15) THEN core.sf_id18(i1.source_key)
                    ELSE i1.source_key
                END) AS key18
           FROM (core.shared_key_rule r
             JOIN core.source_identity i1 ON ((i1.source_system_id = r.source_system_a)))
          WHERE r.key_is_salesforce_id
        ), sf_b AS (
         SELECT i2.source_system_id,
            i2.source_identity_id,
            lower(
                CASE
                    WHEN (length(i2.source_key) = 15) THEN core.sf_id18(i2.source_key)
                    ELSE i2.source_key
                END) AS key18
           FROM core.source_identity i2
          WHERE (i2.source_system_id IN ( SELECT r.source_system_b
                   FROM core.shared_key_rule r
                  WHERE r.key_is_salesforce_id))
        ), shared AS (
         SELECT i1.source_identity_id AS a,
            i2.source_identity_id AS b
           FROM ((core.shared_key_rule r
             JOIN core.source_identity i1 ON ((i1.source_system_id = r.source_system_a)))
             JOIN core.source_identity i2 ON (((i2.source_system_id = r.source_system_b) AND (lower(i2.source_key) = lower(i1.source_key)))))
          WHERE (NOT r.key_is_salesforce_id)
        UNION ALL
         SELECT ka.source_identity_id,
            kb.source_identity_id
           FROM (sf_a ka
             JOIN sf_b kb ON (((kb.source_system_id = ka.rule_b) AND (kb.key18 = ka.key18))))
        )
 SELECT x.source_identity_id AS a,
    x.ref_identity_id AS b,
    x.evidence
   FROM core.identity_xref x
  WHERE (x.ref_identity_id IS NOT NULL)
UNION
 SELECT x.ref_identity_id AS a,
    x.source_identity_id AS b,
    x.evidence
   FROM core.identity_xref x
  WHERE (x.ref_identity_id IS NOT NULL)
UNION
 SELECT shared.a,
    shared.b,
    'shared_key'::text AS evidence
   FROM shared
UNION
 SELECT shared.b AS a,
    shared.a AS b,
    'shared_key'::text AS evidence
   FROM shared;

-- Groups of identities connected through any chain of edges (D points at A, A shares a key with B,
-- A points at C  =>  A, B, C, D are one group), ignoring the edges of hubs. Minimum-label propagation: every
-- identity starts with its own id as its label, and on each pass a label moves along an edge to a neighbour with a
-- larger id, which keeps the smallest label that reached it that pass. After the last pass an identity's smallest
-- label is its group, so component_id is the smallest identity id in the group. The walk stops after 20 passes,
-- so a chain of more than 20 links is split. Only identities that have an edge appear.
CREATE VIEW core.v_identity_component AS
 WITH RECURSIVE edge AS MATERIALIZED (
         SELECT e.a,
            e.b
           FROM core.v_identity_edge e
        ), hub AS MATERIALIZED (
         SELECT edge.a AS id
           FROM edge
          GROUP BY edge.a
         HAVING (count(DISTINCT edge.b) > 25)
        ), e AS MATERIALIZED (
         SELECT edge.a,
            edge.b
           FROM edge
          WHERE ((NOT (edge.a IN ( SELECT hub.id
                   FROM hub))) AND (NOT (edge.b IN ( SELECT hub.id
                   FROM hub))))
        ), lab(source_identity_id, label, lvl) AS (
         SELECT DISTINCT e.a,
            e.a,
            0 AS "?column?"
           FROM e
        UNION
         SELECT x.b,
            x.label,
            x.lvl
           FROM ( SELECT e.b,
                    w.label,
                    (w.lvl + 1) AS lvl,
                    row_number() OVER (PARTITION BY e.b ORDER BY w.label) AS rn
                   FROM (lab w
                     JOIN e ON ((e.a = w.source_identity_id)))
                  WHERE ((w.label < e.b) AND (w.lvl < 20))) x
          WHERE (x.rn = 1)
        )
 SELECT source_identity_id,
    min(label) AS component_id
   FROM lab
  GROUP BY source_identity_id;

-- Every source identity with the customer it currently belongs to (NULL = unmatched).
CREATE VIEW core.v_identity_current AS
 SELECT si.source_identity_id,
    si.source_system_id,
    ss.code AS source_system,
    si.entity_kind,
    si.source_key,
    si.source_name,
    si.source_status,
    si.norm_status,
    (ns.is_live AND (si.source_deleted_at IS NULL)) AS is_live,
    si.source_url,
    si.first_seen_at,
    si.last_seen_at,
    si.source_deleted_at,
    l.customer_id,
    l.match_method,
    l.confidence
   FROM (((core.source_identity si
     JOIN core.source_system ss USING (source_system_id))
     JOIN core.norm_identity_status ns ON ((ns.code = si.norm_status)))
     LEFT JOIN core.identity_link l ON (((l.source_identity_id = si.source_identity_id) AND (l.valid_to IS NULL) AND (l.link_status = 'confirmed'::text))));

-- Identities with more than 25 edges are hubs: one account referenced by thousands of tenants, or a key that
-- many records share. A hub says nothing about which of its neighbours belong together, and chaining through
-- it would join thousands of unrelated identities into one group, so discovery ignores every edge of a hub.
-- This list is for the steward, who links such an identity by hand.
CREATE VIEW core.v_identity_hub AS
 SELECT a AS source_identity_id,
    count(DISTINCT b) AS edge_count
   FROM core.v_identity_edge e
  GROUP BY a
 HAVING (count(DISTINCT b) > 25);

-- What discovery proposes for each group. Membership uses each identity's last customer, so the
-- identities of an offboarded customer (links ended) are not proposed as a new customer:
--   'link'                 exactly one customer already in the group: link the unmatched members to it
--   'new'                  no customer in the group yet: create one customer for the whole group
--   'conflict_same_family' two or more customers, all in one account family: most likely a shared
--                          identity that belongs to the family's top customer, which is suggested
--   'conflict'             customers in different families: possible duplicates to merge, or a wrong reference
CREATE VIEW core.v_link_suggestion AS
 WITH member AS (
         SELECT c.component_id,
            c.source_identity_id,
            lc.customer_id,
            t.root_customer_id
           FROM ((core.v_identity_component c
             LEFT JOIN core.v_identity_last_customer lc USING (source_identity_id))
             LEFT JOIN core.v_customer_tree t ON ((t.customer_id = lc.customer_id)))
        ), grp AS (
         SELECT member.component_id,
            count(DISTINCT member.customer_id) AS customer_count,
            min(member.customer_id) AS only_customer_id,
            array_agg(DISTINCT member.customer_id) FILTER (WHERE (member.customer_id IS NOT NULL)) AS customer_ids,
            count(*) AS member_count,
            count(DISTINCT member.root_customer_id) AS family_count,
            min(member.root_customer_id) AS only_root_id,
            bool_or(((member.customer_id IS NOT NULL) AND (member.root_customer_id IS NULL))) AS has_unplaced
           FROM member
          GROUP BY member.component_id
        )
 SELECT m.component_id,
    m.source_identity_id,
    m.customer_id AS current_customer_id,
        CASE
            WHEN (g.customer_count = 1) THEN g.only_customer_id
            WHEN ((g.customer_count > 1) AND (g.family_count = 1) AND (NOT g.has_unplaced)) THEN g.only_root_id
            ELSE NULL::bigint
        END AS suggested_customer_id,
        CASE
            WHEN (g.customer_count = 0) THEN 'new'::text
            WHEN (g.customer_count = 1) THEN 'link'::text
            WHEN ((g.family_count = 1) AND (NOT g.has_unplaced)) THEN 'conflict_same_family'::text
            ELSE 'conflict'::text
        END AS suggestion,
    g.customer_ids,
    g.member_count
   FROM (member m
     JOIN grp g USING (component_id))
  WHERE ((g.customer_count <> 1) OR (m.customer_id IS NULL));

CREATE VIEW core.v_missing_utc_guard AS
 SELECT (((n.nspname)::text || '.'::text) || (c.relname)::text) AS table_name
   FROM (pg_class c
     JOIN pg_namespace n ON ((n.oid = c.relnamespace)))
  WHERE ((n.nspname = ANY (ARRAY['landing'::name, 'core'::name, 'summary'::name, 'fin'::name])) AND (c.relkind = ANY (ARRAY['r'::"char", 'p'::"char"])) AND (NOT (EXISTS ( SELECT 1
           FROM pg_trigger t
          WHERE ((t.tgrelid = c.oid) AND (t.tgname = 'utc_guard'::name) AND (t.tgenabled <> 'D'::"char") AND (((t.tgtype)::integer & 28) = 28))))));

-- Families that should be offboarded by contract but are not yet marked so in CEM.
CREATE VIEW core.v_offboarding_due AS
 SELECT root_customer_id,
    display_name,
    lifecycle_status,
    last_end_date,
    latest_renewal_stage,
    contract_count,
    contract_status
   FROM core.v_family_contract_status
  WHERE ((contract_status = 'offboard_due'::text) AND (lifecycle_status <> ALL (ARRAY['offboarding'::text, 'offboarded'::text])));

-- ---- Offboarding verification -----------------------------------------------------------------
-- Everything still live for a customer that is offboarding or offboarded. Open tickets are read straight from
-- the ticket table by identity (the same exclusions as core.v_ticket_effective, without its chain totals).
CREATE VIEW core.v_offboarding_gap AS
 WITH off AS (
         SELECT customer.customer_id,
            customer.display_name,
            customer.lifecycle_status,
            customer.offboarded_on
           FROM core.customer
          WHERE ((customer.lifecycle_status = ANY (ARRAY['offboarding'::text, 'offboarded'::text])) AND (customer.merged_into_customer_id IS NULL))
        ), ident AS (
         SELECT o.customer_id,
            si.source_identity_id,
            si.source_system_id,
            si.source_key,
            si.source_status,
            si.source_url,
            (ns.is_live AND (si.source_deleted_at IS NULL)) AS is_live
           FROM (((off o
             JOIN core.v_identity_last_customer lc ON ((lc.customer_id = o.customer_id)))
             JOIN core.source_identity si ON ((si.source_identity_id = lc.source_identity_id)))
             JOIN core.norm_identity_status ns ON ((ns.code = si.norm_status)))
        )
 SELECT o.customer_id,
    o.display_name,
    o.lifecycle_status,
    o.offboarded_on,
    'identity_live'::text AS gap_kind,
    ss.code AS source_system,
    i.source_key AS reference,
    i.source_status AS detail,
    i.source_url
   FROM ((off o
     JOIN ident i USING (customer_id))
     JOIN core.source_system ss USING (source_system_id))
  WHERE i.is_live
UNION ALL
 SELECT o.customer_id,
    o.display_name,
    o.lifecycle_status,
    o.offboarded_on,
    'sold_line_in_term'::text AS gap_kind,
    ss.code AS source_system,
    sl.source_key AS reference,
    ('ends '::text || COALESCE((sl.end_date)::text, 'never'::text)) AS detail,
    sl.source_url
   FROM (((((off o
     JOIN ident i USING (customer_id))
     JOIN core.deal d ON (((d.source_identity_id = i.source_identity_id) AND (d.source_deleted_at IS NULL))))
     JOIN core.norm_deal_stage st ON (((st.code = d.norm_stage) AND st.is_won)))
     JOIN core.sold_line sl ON (((sl.deal_id = d.deal_id) AND (sl.source_deleted_at IS NULL))))
     JOIN core.source_system ss ON ((ss.source_system_id = sl.source_system_id)))
  WHERE ((sl.end_date IS NULL) OR (sl.end_date >= core.utc_today()))
UNION ALL
 SELECT o.customer_id,
    o.display_name,
    o.lifecycle_status,
    o.offboarded_on,
    'ticket_open'::text AS gap_kind,
    ss.code AS source_system,
    COALESCE(t.source_number, t.source_key) AS reference,
    t.source_status AS detail,
    t.source_url
   FROM ((((off o
     JOIN ident i USING (customer_id))
     JOIN core.v_ticket_live t ON (((t.source_identity_id = i.source_identity_id) AND t.is_live)))
     JOIN core.norm_status ns ON (((ns.code = t.norm_status) AND ns.is_open)))
     JOIN core.source_system ss ON ((ss.source_system_id = t.source_system_id)))
  WHERE (NOT (EXISTS ( SELECT 1
           FROM core.v_ticket_live s
          WHERE ((s.chain_root_ticket_id = t.chain_root_ticket_id) AND (s.chain_depth > 0) AND (s.chain_depth > t.chain_depth) AND s.is_live))))
UNION ALL
 SELECT o.customer_id,
    o.display_name,
    o.lifecycle_status,
    o.offboarded_on,
    'automation_rule_active'::text AS gap_kind,
    ss.code AS source_system,
    r.source_key AS reference,
    r.name AS detail,
    r.source_url
   FROM (((off o
     JOIN ident i USING (customer_id))
     JOIN core.automation_rule r ON ((r.source_identity_id = i.source_identity_id)))
     JOIN core.source_system ss ON ((ss.source_system_id = r.source_system_id)))
  WHERE r.is_active
UNION ALL
 SELECT o.customer_id,
    o.display_name,
    o.lifecycle_status,
    o.offboarded_on,
    'child_customer_active'::text AS gap_kind,
    'cem'::text AS source_system,
    (child.public_id)::text AS reference,
    child.lifecycle_status AS detail,
    NULL::text AS source_url
   FROM (off o
     JOIN core.customer child ON ((child.parent_customer_id = o.customer_id)))
  WHERE ((child.lifecycle_status <> ALL (ARRAY['offboarding'::text, 'offboarded'::text])) AND (child.merged_into_customer_id IS NULL));

-- Live identities that were never linked but whose name resembles an offboarded customer.
-- Driven from the (few) offboarded customers into the identity name index.
CREATE VIEW core.v_offboarding_suspect AS
 WITH off AS MATERIALIZED (
         SELECT customer.customer_id,
            customer.display_name
           FROM core.customer
          WHERE ((customer.lifecycle_status = ANY (ARRAY['offboarding'::text, 'offboarded'::text])) AND (customer.merged_into_customer_id IS NULL))
        )
 SELECT o.customer_id,
    o.display_name,
    ss.code AS source_system,
    si.source_key,
    si.source_name,
    si.source_status,
    public.similarity(si.source_name, o.display_name) AS name_similarity
   FROM (((off o
     JOIN core.source_identity si ON (((si.source_name OPERATOR(public.%) o.display_name) AND (si.entity_kind <> 'lead'::text))))
     JOIN core.norm_identity_status ns ON (((ns.code = si.norm_status) AND ns.is_live)))
     JOIN core.source_system ss ON ((ss.source_system_id = si.source_system_id)))
  WHERE ((si.source_deleted_at IS NULL) AND (NOT (EXISTS ( SELECT 1
           FROM core.identity_link l
          WHERE ((l.source_identity_id = si.source_identity_id) AND (l.link_status = 'confirmed'::text))))));

-- How many years of partitions exist, counting only the CONTIGUOUS years from the current UTC year forward,
-- so a hole shows up as a short count; a partitioned table with no partitions shows 0. below_minimum is true when fewer than 2 are left: alert on it.
-- Only tables partitioned by RANGE (one partition per year). landing.shadow_record is partitioned by LIST (job_id) and its
-- partitions are dropped by the purge: it is not a table that needs a next year, so it is not listed.
CREATE VIEW core.v_partition_horizon AS
 WITH part AS (
         SELECT (((pn.nspname)::text || '.'::text) || (p.relname)::text) AS partitioned_table,
            ("right"((c.relname)::text, 4))::integer AS yr
           FROM ((((pg_inherits i
             JOIN pg_class p ON ((p.oid = i.inhparent)))
             JOIN pg_partitioned_table ppt ON ((ppt.partrelid = p.oid)))
             JOIN pg_namespace pn ON ((pn.oid = p.relnamespace)))
             JOIN pg_class c ON ((c.oid = i.inhrelid)))
          WHERE ((pn.nspname = ANY (ARRAY['core'::name, 'landing'::name])) AND (p.relkind = 'p'::"char") AND (ppt.partstrat = 'r'::"char") AND (c.relname ~ '_[0-9]{4}$'::text))
        ), cur AS (
         SELECT (EXTRACT(year FROM core.utc_today()))::integer AS yr
        ), grp AS (
         SELECT (((pn.nspname)::text || '.'::text) || (p.relname)::text) AS partitioned_table,
            count(part.yr) AS partition_count,
            max(part.yr) AS last_year
           FROM (((pg_partitioned_table pt
             JOIN pg_class p ON ((p.oid = pt.partrelid)))
             JOIN pg_namespace pn ON ((pn.oid = p.relnamespace)))
             LEFT JOIN part ON ((part.partitioned_table = (((pn.nspname)::text || '.'::text) || (p.relname)::text))))
          WHERE ((pn.nspname = ANY (ARRAY['core'::name, 'landing'::name])) AND (pt.partstrat = 'r'::"char"))
          GROUP BY pn.nspname, p.relname
        )
 SELECT g.partitioned_table,
    g.partition_count,
    g.last_year,
    (COALESCE(( SELECT min(y.y) AS min
           FROM generate_series(cur.yr, (COALESCE(g.last_year, cur.yr) + 1)) y(y)
          WHERE (NOT (EXISTS ( SELECT 1
                   FROM part q
                  WHERE ((q.partitioned_table = g.partitioned_table) AND (q.yr = y.y)))))), cur.yr) - cur.yr) AS contiguous_years_ahead,
    ((COALESCE(( SELECT min(y.y) AS min
           FROM generate_series(cur.yr, (COALESCE(g.last_year, cur.yr) + 1)) y(y)
          WHERE (NOT (EXISTS ( SELECT 1
                   FROM part q
                  WHERE ((q.partitioned_table = g.partitioned_table) AND (q.yr = y.y)))))), cur.yr) - cur.yr) < 2) AS below_minimum
   FROM (grp g
     CROSS JOIN cur);

-- ---- Deals and quantities ---------------------------------------------------------------------
-- Each SKU with every SKU down its replacement chain (up to 10 steps); lvl 0 is the SKU itself.
CREATE VIEW core.v_sku_chain AS
 WITH RECURSIVE c(sku_id, hop_sku_id, nxt, lvl) AS (
         SELECT s.sku_id,
            s.sku_id,
            s.replaced_by_sku_id,
            0 AS "?column?"
           FROM core.sku s
        UNION ALL
         SELECT c_1.sku_id,
            s.sku_id,
            s.replaced_by_sku_id,
            (c_1.lvl + 1)
           FROM (c c_1
             JOIN core.sku s ON ((s.sku_id = c_1.nxt)))
          WHERE (c_1.lvl < 10)
        )
 SELECT sku_id,
    hop_sku_id,
    lvl
   FROM c;

-- Audit-mode tickets, for visibility only: the source says so, or a cut-over makes them shadows (the
-- successor's tickets dated before its cut-over, or of a customer that has not cut over yet).
CREATE VIEW core.v_ticket_audit_mode AS
 SELECT t.ticket_id,
    t.source_system_id,
    t.source_key,
    t.source_number,
    t.source_identity_id,
    t.migrated_from_ticket_id AS legacy_ticket_id,
    t.opened_at,
    t.source_status,
    t.source_url
   FROM (((core.ticket t
     LEFT JOIN core.v_cutover_default t_d ON (((t_d.entity = 'ticket'::text) AND (t_d.source_system_id = t.source_system_id))))
     LEFT JOIN core.cutover_identity_window t_s ON (((t_s.entity = 'ticket'::text) AND (t_s.source_identity_id = t.source_identity_id) AND (t_s.successor_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_s.entity) AND (x.source_identity_id = t_s.source_identity_id) AND (x.successor_source_system_id = t_s.successor_source_system_id) AND (ROW(x.cutover_at, x.legacy_source_system_id) > ROW(t_s.cutover_at, t_s.legacy_source_system_id)))))))))
     LEFT JOIN core.cutover_identity_window t_l ON (((t_l.entity = 'ticket'::text) AND (t_l.source_identity_id = t.source_identity_id) AND (t_l.legacy_source_system_id = t.source_system_id) AND (NOT (EXISTS ( SELECT 1
           FROM core.cutover_identity_window x
          WHERE ((x.entity = t_l.entity) AND (x.source_identity_id = t_l.source_identity_id) AND (x.legacy_source_system_id = t_l.legacy_source_system_id) AND (ROW(x.cutover_at, x.successor_source_system_id) < ROW(t_l.cutover_at, t_l.successor_source_system_id)))))))))
  WHERE ((t.source_deleted_at IS NULL) AND (t.is_audit_mode OR (t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamp with time zone))));

-- The live ticket that stands for each migration chain: the newest live member, one row per chain root (a chain
-- with no live member has no row). Two branches so a join from a chain root reads an index in each: the later
-- hops through ticket_chain_idx, the root through its primary key. For bulk readers such as the summary job.
-- core.v_ticket_effective and core.v_alert_effective do not join it: they find the head of one chain with an
-- inline index probe of core.v_ticket_live, which was measured far faster for one customer or one day.
CREATE VIEW core.v_ticket_chain_head AS
 SELECT l.chain_root_ticket_id,
    l.ticket_id AS head_ticket_id
   FROM core.v_ticket_live l
  WHERE (l.is_live AND (l.chain_depth > 0) AND (NOT (EXISTS ( SELECT 1
           FROM core.v_ticket_live s
          WHERE ((s.chain_root_ticket_id = l.chain_root_ticket_id) AND (s.chain_depth > 0) AND (s.chain_depth > l.chain_depth) AND s.is_live)))))
UNION ALL
 SELECT l.ticket_id AS chain_root_ticket_id,
    l.ticket_id AS head_ticket_id
   FROM core.v_ticket_live l
  WHERE (l.is_live AND (l.chain_depth = 0) AND (NOT (EXISTS ( SELECT 1
           FROM core.v_ticket_live s
          WHERE ((s.chain_root_ticket_id = l.ticket_id) AND (s.chain_depth > 0) AND s.is_live)))));

-- The tickets that count. A ticket counts when it is live and no later hop of its migration chain is live,
-- however many deleted, audit-mode or excluded hops lie in between. So a migrated ticket is counted once, as
-- its newest live row, and keeps the earliest open time and the total effort of the whole chain. Excluded:
-- audit-mode rows, rows deleted in the source, rows excluded by a cut-over, and every earlier hop that has a
-- live later hop. The chain is stored on the ticket (chain_root_ticket_id, chain_depth), so there is no
-- recursion. The first branch is every ticket with no earlier hop (most of them); the second is the later hops,
-- the only rows that read the rest of their chain. A child filed under any hop of a chain follows that chain's
-- live row (effective_parent_ticket_id: the head of the parent's chain, or the parent itself when no member is
-- live or the parent is in no chain). Only a child whose parent is in a chain looks the head up, by an
-- inline index probe of core.v_ticket_live. is_live is always true here.
CREATE VIEW core.v_ticket_effective AS
 SELECT l.ticket_id,
    l.source_system_id,
    l.source_key,
    l.source_number,
    l.source_url,
    l.source_identity_id,
    l.offering_id,
    l.source_product,
    l.origin,
    l.is_audit_mode,
    l.source_class,
    l.norm_class,
    l.source_status,
    l.norm_status,
    l.source_severity,
    l.norm_severity,
    l.source_priority,
    l.norm_priority,
    l.assignee_id,
    l.team_id,
    l.parent_ticket_id,
    l.migrated_from_ticket_id,
    l.chain_root_ticket_id,
    l.chain_depth,
    l.opened_at,
    l.opened_at_is_estimated,
    l.acknowledged_at,
    l.first_response_at,
    l.resolved_at,
    l.closed_at,
    l.time_worked_seconds,
    l.on_hold_seconds,
    l.reopen_count,
    l.reassignment_count,
    l.source_metrics,
    l.source_deleted_at,
    l.source_updated_at,
    l.created_at,
    l.updated_at,
    l.is_live,
    l.opened_at AS effective_opened_at,
    l.time_worked_seconds AS chain_time_worked_seconds,
    ns.is_open,
    ep.effective_parent_ticket_id,
    (l.parent_ticket_id IS NULL) AS is_top_level
   FROM ((core.v_ticket_live l
     JOIN core.norm_status ns ON ((ns.code = l.norm_status)))
     LEFT JOIN LATERAL ( SELECT
                CASE
                    WHEN ((pt.chain_depth > 0) OR (EXISTS ( SELECT 1
                       FROM core.ticket sx
                      WHERE (sx.migrated_from_ticket_id = pt.ticket_id)))) THEN COALESCE(( SELECT m.ticket_id
                       FROM ( SELECT l2.ticket_id,
                                l2.chain_depth
                               FROM core.v_ticket_live l2
                              WHERE ((l2.chain_root_ticket_id = pt.chain_root_ticket_id) AND (l2.chain_depth > 0) AND l2.is_live)
                            UNION ALL
                             SELECT l2.ticket_id,
                                l2.chain_depth
                               FROM core.v_ticket_live l2
                              WHERE ((l2.ticket_id = pt.chain_root_ticket_id) AND l2.is_live)) m
                      ORDER BY m.chain_depth DESC
                     LIMIT 1), l.parent_ticket_id)
                    ELSE l.parent_ticket_id
                END AS effective_parent_ticket_id
           FROM core.ticket pt
          WHERE ((l.parent_ticket_id IS NOT NULL) AND (pt.ticket_id = l.parent_ticket_id))
         LIMIT 1) ep ON (true))
  WHERE (l.is_live AND (l.chain_depth = 0) AND (NOT (EXISTS ( SELECT 1
           FROM core.v_ticket_live s
          WHERE ((s.chain_root_ticket_id = l.chain_root_ticket_id) AND (s.chain_depth > 0) AND s.is_live)))))
UNION ALL
 SELECT l.ticket_id,
    l.source_system_id,
    l.source_key,
    l.source_number,
    l.source_url,
    l.source_identity_id,
    l.offering_id,
    l.source_product,
    l.origin,
    l.is_audit_mode,
    l.source_class,
    l.norm_class,
    l.source_status,
    l.norm_status,
    l.source_severity,
    l.norm_severity,
    l.source_priority,
    l.norm_priority,
    l.assignee_id,
    l.team_id,
    l.parent_ticket_id,
    l.migrated_from_ticket_id,
    l.chain_root_ticket_id,
    l.chain_depth,
    l.opened_at,
    l.opened_at_is_estimated,
    l.acknowledged_at,
    l.first_response_at,
    l.resolved_at,
    l.closed_at,
    l.time_worked_seconds,
    l.on_hold_seconds,
    l.reopen_count,
    l.reassignment_count,
    l.source_metrics,
    l.source_deleted_at,
    l.source_updated_at,
    l.created_at,
    l.updated_at,
    l.is_live,
    LEAST(ch.first_opened_at, l.opened_at) AS effective_opened_at,
    (COALESCE(l.time_worked_seconds, (0)::bigint) + COALESCE(ch.worked, (0)::bigint)) AS chain_time_worked_seconds,
    ns.is_open,
    ep.effective_parent_ticket_id,
    (l.parent_ticket_id IS NULL) AS is_top_level
   FROM (((core.v_ticket_live l
     JOIN core.norm_status ns ON ((ns.code = l.norm_status)))
     LEFT JOIN LATERAL ( SELECT
                CASE
                    WHEN ((pt.chain_depth > 0) OR (EXISTS ( SELECT 1
                       FROM core.ticket sx
                      WHERE (sx.migrated_from_ticket_id = pt.ticket_id)))) THEN COALESCE(( SELECT m.ticket_id
                       FROM ( SELECT l2.ticket_id,
                                l2.chain_depth
                               FROM core.v_ticket_live l2
                              WHERE ((l2.chain_root_ticket_id = pt.chain_root_ticket_id) AND (l2.chain_depth > 0) AND l2.is_live)
                            UNION ALL
                             SELECT l2.ticket_id,
                                l2.chain_depth
                               FROM core.v_ticket_live l2
                              WHERE ((l2.ticket_id = pt.chain_root_ticket_id) AND l2.is_live)) m
                      ORDER BY m.chain_depth DESC
                     LIMIT 1), l.parent_ticket_id)
                    ELSE l.parent_ticket_id
                END AS effective_parent_ticket_id
           FROM core.ticket pt
          WHERE ((l.parent_ticket_id IS NOT NULL) AND (pt.ticket_id = l.parent_ticket_id))
         LIMIT 1) ep ON (true))
     CROSS JOIN LATERAL ( SELECT min(x.opened_at) AS first_opened_at,
            (sum(COALESCE(x.time_worked_seconds, (0)::bigint)))::bigint AS worked
           FROM ( SELECT r.opened_at,
                    r.time_worked_seconds
                   FROM core.ticket r
                  WHERE (r.ticket_id = l.chain_root_ticket_id)
                UNION ALL
                 SELECT c.opened_at,
                    c.time_worked_seconds
                   FROM core.ticket c
                  WHERE ((c.chain_root_ticket_id = l.chain_root_ticket_id) AND (c.chain_depth > 0) AND (c.chain_depth < l.chain_depth))) x) ch)
  WHERE (l.is_live AND (l.chain_depth > 0) AND (NOT (EXISTS ( SELECT 1
           FROM core.v_ticket_live s
          WHERE ((s.chain_root_ticket_id = l.chain_root_ticket_id) AND (s.chain_depth > 0) AND (s.chain_depth > l.chain_depth) AND s.is_live)))));

-- ---- Operational checks -----------------------------------------------------------------------
-- Data-quality flags the loader does not reject (dirty source data is kept and surfaced).
CREATE VIEW core.v_ticket_quality_issue AS
 SELECT ticket_id,
    source_system_id,
    source_key,
    (resolved_at < opened_at) AS resolved_before_opened,
    (closed_at < opened_at) AS closed_before_opened,
    opened_at_is_estimated,
    (source_identity_id IS NULL) AS no_customer_reference,
    ((source_product IS NOT NULL) AND (offering_id IS NULL)) AS unmapped_product,
    ((norm_status = 'unknown'::text) AND (source_status IS NOT NULL)) AS unmapped_status,
    ((norm_severity = 'unknown'::text) AND (source_severity IS NOT NULL)) AS unmapped_severity,
    ((norm_priority = 'unknown'::text) AND (source_priority IS NOT NULL)) AS unmapped_priority
   FROM core.ticket
  WHERE ((resolved_at < opened_at) OR (closed_at < opened_at) OR opened_at_is_estimated OR (source_identity_id IS NULL) OR ((source_product IS NOT NULL) AND (offering_id IS NULL)) OR ((norm_status = 'unknown'::text) AND (source_status IS NOT NULL)) OR ((norm_severity = 'unknown'::text) AND (source_severity IS NOT NULL)) OR ((norm_priority = 'unknown'::text) AND (source_priority IS NOT NULL)));

-- Service-time results of the tickets that count (see v_ticket_effective); use this, not the raw
-- table, for service-target reporting, so a migrated ticket is not judged twice.
CREATE VIEW core.v_ticket_sla_effective AS
 SELECT r.ticket_id,
    r.sla_policy_id,
    r.elapsed_seconds,
    r.met,
    r.source_reported,
    r.evaluated_at
   FROM (core.ticket_sla_result r
     JOIN core.v_ticket_effective t ON ((t.ticket_id = r.ticket_id)));

CREATE VIEW core.v_unmapped_product AS
 SELECT ss.code AS source_system,
    pm.source_product,
    pm.first_seen_at
   FROM (core.product_map pm
     JOIN core.source_system ss USING (source_system_id))
  WHERE (pm.map_status = 'unmapped'::text);

-- SKUs a steward must map: not ignored, and either no mapping row anywhere on its replacement chain, or
-- sold on a line in force today with no mapping in force today.
CREATE VIEW core.v_unmapped_sku AS
 SELECT s.sku_id,
    ss.code AS source_system,
    s.sku_code,
    s.name,
    s.is_active,
    s.is_bundle,
    s.first_seen_at,
    ( SELECT count(*) AS count
           FROM core.sold_line sl
          WHERE (sl.sku_id = s.sku_id)) AS sold_line_count
   FROM (core.sku s
     JOIN core.source_system ss USING (source_system_id))
  WHERE ((NOT s.is_ignored) AND ((NOT (EXISTS ( SELECT 1
           FROM (core.v_sku_chain c
             JOIN core.sku_offering_map m ON ((m.sku_id = c.hop_sku_id)))
          WHERE (c.sku_id = s.sku_id)))) OR ((EXISTS ( SELECT 1
           FROM (core.sold_line sl
             JOIN core.deal d ON ((d.deal_id = sl.deal_id)))
          WHERE ((sl.sku_id = s.sku_id) AND (sl.source_deleted_at IS NULL) AND (d.source_deleted_at IS NULL) AND ((sl.start_date IS NULL) OR (sl.start_date <= core.utc_today())) AND ((sl.end_date IS NULL) OR (sl.end_date >= core.utc_today()))))) AND (NOT (EXISTS ( SELECT 1
           FROM (core.v_sku_chain c
             JOIN core.sku_offering_map m ON (((m.sku_id = c.hop_sku_id) AND (daterange(m.valid_from, m.valid_to) @> core.utc_today()))))
          WHERE (c.sku_id = s.sku_id)))))));

-- ---- Steward work queues ----------------------------------------------------------------------
CREATE VIEW core.v_unmatched_identity AS
 SELECT source_identity_id,
    source_system_id,
    source_system,
    entity_kind,
    source_key,
    source_name,
    source_status,
    norm_status,
    is_live,
    source_url,
    first_seen_at,
    last_seen_at,
    source_deleted_at,
    customer_id,
    match_method,
    confidence
   FROM core.v_identity_current v
  WHERE ((customer_id IS NULL) AND (entity_kind <> 'lead'::text));


-- ===========================================================================
-- Tables: fin
-- ===========================================================================

CREATE TABLE fin.audit_log (
    audit_id bigint NOT NULL,
    table_name text NOT NULL,
    row_pk text NOT NULL,
    action text NOT NULL,
    actor text NOT NULL,
    db_user text NOT NULL,
    before_row jsonb,
    after_row jsonb,
    at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT audit_log_action_check CHECK ((action = ANY (ARRAY['INSERT'::text, 'UPDATE'::text, 'DELETE'::text])))
);

ALTER TABLE fin.audit_log ALTER COLUMN audit_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME fin.audit_log_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE fin.cost_category (
    code text NOT NULL,
    name text NOT NULL,
    cost_class text NOT NULL,  -- people vs license/infra
    CONSTRAINT cost_category_cost_class_check CHECK ((cost_class = ANY (ARRAY['operational'::text, 'goods'::text])))
);

-- Costs entered by form. CEM is the system of record here, so rows are immutable:
-- a correction is a new row that supersedes the old one. The superseded flag can only be set by the
-- insert of that superseding row, so a cost cannot be hidden without a replacement, and the table
-- cannot be truncated.
CREATE TABLE fin.cost_entry (
    cost_entry_id bigint NOT NULL,
    submission_id uuid NOT NULL,  -- generated by the form; a double submit is rejected
    cost_category text NOT NULL,
    period_start date NOT NULL,
    period_end date NOT NULL,  -- exclusive
    amount numeric(18,2) NOT NULL,
    currency character(3) NOT NULL,
    customer_id bigint,  -- scope: any combination may be NULL
    offering_id integer,
    product_family_id integer,
    team_id integer,
    allocation_method text DEFAULT 'unallocated'::text NOT NULL,
    fte numeric(8,2),  -- headcount behind a labor entry, optional
    note text,
    entered_by text NOT NULL,
    entered_at timestamp with time zone DEFAULT now() NOT NULL,
    supersedes_entry_id bigint,
    is_superseded boolean DEFAULT false NOT NULL,
    CONSTRAINT cost_entry_allocation_method_check CHECK ((allocation_method = ANY (ARRAY['direct'::text, 'by_time_worked'::text, 'by_ticket_count'::text, 'by_quantity'::text, 'unallocated'::text]))),
    CONSTRAINT cost_entry_check CHECK ((period_end > period_start)),
    CONSTRAINT cost_entry_check1 CHECK (((supersedes_entry_id IS NULL) OR (supersedes_entry_id <> cost_entry_id))),
    CONSTRAINT cost_entry_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text)),
    CONSTRAINT cost_entry_fte_check CHECK ((fte >= (0)::numeric))
);

ALTER TABLE fin.cost_entry ALTER COLUMN cost_entry_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME fin.cost_entry_cost_entry_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE fin.fx_rate (
    currency character(3) NOT NULL,
    rate_date date NOT NULL,
    rate_to_usd numeric(18,8) NOT NULL,
    CONSTRAINT fx_rate_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text)),
    CONSTRAINT fx_rate_not_usd CHECK ((currency <> 'USD'::bpchar)),
    CONSTRAINT fx_rate_rate_to_usd_check CHECK ((rate_to_usd > (0)::numeric))
);

COMMENT ON TABLE fin.fx_rate IS 'Exchange rates to the reporting currency, which is USD: one row per currency and date. USD itself has no row (its rate is 1 by definition).';
COMMENT ON COLUMN fin.fx_rate.rate_to_usd IS 'Units of USD for one unit of the currency on rate_date (USD is the reporting currency).';

-- Hourly cost of a team's time. Used only as a KEY for spreading entered labor cost across
-- customers by effort; the entered cost in fin.cost_entry is the authoritative total.
CREATE TABLE fin.labor_rate (
    labor_rate_id integer NOT NULL,
    team_id integer NOT NULL,
    currency character(3) NOT NULL,
    hourly_rate numeric(12,2) NOT NULL,
    valid_from date NOT NULL,
    valid_to date,
    entered_by text NOT NULL,
    entered_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT labor_rate_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT labor_rate_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text)),
    CONSTRAINT labor_rate_hourly_rate_check CHECK ((hourly_rate >= (0)::numeric))
);

ALTER TABLE fin.labor_rate ALTER COLUMN labor_rate_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME fin.labor_rate_labor_rate_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- FIN: money (prices, labor rates, manually entered costs)
-- ===========================================================================
CREATE TABLE fin.sold_line_price (
    sold_line_id bigint NOT NULL,
    currency character(3) NOT NULL,
    unit_price numeric(18,4),
    discount_amount numeric(18,2),
    total_amount numeric(18,2) NOT NULL,
    amount_basis text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sold_line_price_amount_basis_check CHECK ((amount_basis = ANY (ARRAY['term_total'::text, 'annual'::text, 'monthly'::text, 'one_time'::text]))),
    CONSTRAINT sold_line_price_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text))
);


-- ===========================================================================
-- Tables: landing
-- ===========================================================================

-- ===========================================================================
-- LANDING: what each source sent, stored as changes.
-- Record-type entities only (accounts, deals, sold lines, SKUs, tickets, findings, rules). They are
-- the only history of how a record changed, and are kept permanently.
-- High-volume streams (alerts, alert steps, journey events, daily measures) load straight into
-- core and are NOT copied here.
-- ===========================================================================
-- One row per feed: one entity from one source system. The registry says how often a feed should
-- succeed, so feed health can tell "late" from "quiet". Nothing loads for an unregistered feed.
-- A legacy system's feed is retired (retired_at), not deleted.
CREATE TABLE landing.feed (
    feed_id smallint NOT NULL,
    source_system_id smallint NOT NULL,
    entity text NOT NULL,  -- 'account', 'deal', 'ticket', 'alert', ...
    description text NOT NULL,
    lands_in text NOT NULL,  -- 'core' = high-volume stream that skips landing
    expected_interval interval NOT NULL,  -- how often a successful load is expected
    late_after interval NOT NULL,  -- no success for this long = late
    max_run_time interval DEFAULT '01:00:00'::interval NOT NULL,  -- 'running' longer than this = stuck
    max_reject_ratio numeric(5,4) DEFAULT 0.01 NOT NULL,
    zero_rows_is_suspect boolean DEFAULT false NOT NULL,  -- a successful run that received nothing is a warning
    owner_team_id integer,
    is_enabled boolean DEFAULT true NOT NULL,
    paused_until timestamp with time zone,
    retired_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT feed_check CHECK ((late_after >= expected_interval)),
    CONSTRAINT feed_expected_interval_check CHECK ((expected_interval > '00:00:00'::interval)),
    CONSTRAINT feed_lands_in_check CHECK ((lands_in = ANY (ARRAY['landing'::text, 'core'::text]))),
    CONSTRAINT feed_max_reject_ratio_check CHECK (((max_reject_ratio >= (0)::numeric) AND (max_reject_ratio <= (1)::numeric))),
    CONSTRAINT feed_max_run_time_check CHECK ((max_run_time > '00:00:00'::interval))
);

ALTER TABLE landing.feed ALTER COLUMN feed_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.feed_feed_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ---- seen keys (scratch) ------------------------------------------------------------------------
CREATE UNLOGGED TABLE landing.full_compare_seen (
    job_id bigint NOT NULL,  -- no FK: an unlogged table cannot reference a logged one
    source_key text NOT NULL
);

-- ---- state (one row per full_compare job, kept forever with the job) -------------------------
CREATE TABLE landing.full_compare_state (
    job_id bigint NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,  -- keys received at or after this are never swept
    phase text DEFAULT 'paging'::text NOT NULL,
    seen_count bigint DEFAULT 0 NOT NULL,  -- distinct keys in full_compare_seen
    live_count bigint,  -- live current keys at sweep start
    candidate_count bigint,  -- of those, not seen: what the sweep would mark
    deleted_count bigint DEFAULT 0 NOT NULL,
    sweep_after_key text,  -- sweep resumes after this key
    restarts smallint DEFAULT 0 NOT NULL,  -- runs restarted after losing seen keys
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT full_compare_state_candidate_count_check CHECK ((candidate_count >= 0)),
    CONSTRAINT full_compare_state_check CHECK (((phase = 'paging'::text) OR ((live_count IS NOT NULL) AND (candidate_count IS NOT NULL)))),
    CONSTRAINT full_compare_state_check1 CHECK (((candidate_count IS NULL) OR (live_count IS NULL) OR (candidate_count <= live_count))),
    CONSTRAINT full_compare_state_check2 CHECK ((deleted_count <= COALESCE(candidate_count, deleted_count))),
    CONSTRAINT full_compare_state_deleted_count_check CHECK ((deleted_count >= 0)),
    CONSTRAINT full_compare_state_live_count_check CHECK ((live_count >= 0)),
    CONSTRAINT full_compare_state_phase_check CHECK ((phase = ANY (ARRAY['paging'::text, 'sweep'::text, 'done'::text]))),
    CONSTRAINT full_compare_state_restarts_check CHECK ((restarts >= 0)),
    CONSTRAINT full_compare_state_seen_count_check CHECK ((seen_count >= 0))
);

-- ---- checkpoints ------------------------------------------------------------------------------
-- The resume point of a job, written in the same transaction as each page's landing writes, so a crash
-- resumes after the last committed page. The feed's own landing.source_cursor moves only when a
-- delta job succeeds; backfill, shadow and parity jobs never move it.
CREATE TABLE landing.ingest_checkpoint (
    job_id bigint NOT NULL,
    page_token text,  -- opaque next-page token from the source
    watermark text,  -- highest watermark seen so far in this job
    window_cursor timestamp with time zone,  -- backfill: start of the next chunk to load
    pages_done integer DEFAULT 0 NOT NULL,
    rows_done bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ingest_checkpoint_pages_done_check CHECK ((pages_done >= 0)),
    CONSTRAINT ingest_checkpoint_rows_done_check CHECK ((rows_done >= 0))
);

-- ---- jobs -------------------------------------------------------------------------------------
-- One row per unit of ingest work. A job may span several load_batch rows (pause then resume), linked
-- through landing.ingest_job_batch.
--
-- lane groups kinds that must not run at the same time for one feed: scheduled and manual runs are the
-- same delta work (a manual start coalesces into a queued scheduled job), backfill, shadow and parity
-- each have their own lane. At most one active job per feed and lane (ingest_job_active_uq).
-- Workers claim with FOR UPDATE SKIP LOCKED and hold a lease; no advisory locks, because the
-- transaction-mode pooler does not keep session state (shadow_partition_ensure serializes on the
-- job row instead).
CREATE TABLE landing.ingest_job (
    job_id bigint NOT NULL,
    kind text NOT NULL,
    lane text GENERATED ALWAYS AS (
CASE
    WHEN (kind = ANY (ARRAY['scheduled'::text, 'manual'::text])) THEN 'delta'::text
    ELSE kind
END) STORED,
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    control_request text,
    control_requested_by text,
    priority smallint DEFAULT 100 NOT NULL,  -- higher runs first; backfill defaults lower (app)
    requested_by text NOT NULL,  -- person or 'scheduler'
    params jsonb DEFAULT '{}'::jsonb NOT NULL,  -- loader options; parity sides; never content
    start_watermark text,  -- manual override of where to start
    window_from timestamp with time zone,  -- backfill window, inclusive
    window_to timestamp with time zone,  -- backfill window, exclusive
    not_before timestamp with time zone DEFAULT now() NOT NULL,  -- retry backoff and delayed starts
    lease_owner text,  -- worker id holding the job
    lease_until timestamp with time zone,  -- expired lease = reclaimable
    attempts smallint DEFAULT 0 NOT NULL,
    max_attempts smallint DEFAULT 5 NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    shadow_purged_at timestamp with time zone,  -- shadow job whose shadow_record rows were purged
    shadow_purge_started_at timestamp with time zone,
    CONSTRAINT ingest_job_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT ingest_job_check CHECK (((shadow_purged_at IS NULL) OR ((kind = 'shadow'::text) AND (finished_at IS NOT NULL)))),
    CONSTRAINT ingest_job_check1 CHECK (((kind = 'backfill'::text) = ((window_from IS NOT NULL) AND (window_to IS NOT NULL)))),
    CONSTRAINT ingest_job_check2 CHECK (((window_from IS NULL) OR (window_from < window_to))),
    CONSTRAINT ingest_job_check3 CHECK ((((status = 'running'::text) = (lease_owner IS NOT NULL)) AND ((status <> 'running'::text) OR (lease_until IS NOT NULL)))),
    CONSTRAINT ingest_job_check4 CHECK (((status = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) = (finished_at IS NOT NULL))),
    CONSTRAINT ingest_job_check5 CHECK (((control_request IS NULL) OR (status = ANY (ARRAY['queued'::text, 'running'::text])))),
    CONSTRAINT ingest_job_check6 CHECK (((control_request IS NULL) = (control_requested_by IS NULL))),
    CONSTRAINT ingest_job_check7 CHECK (((start_watermark IS NULL) OR (kind = ANY (ARRAY['manual'::text, 'shadow'::text])))),
    CONSTRAINT ingest_job_control_request_check CHECK ((control_request = ANY (ARRAY['pause'::text, 'cancel'::text]))),
    CONSTRAINT ingest_job_control_requested_by_check CHECK (((length(control_requested_by) >= 1) AND (length(control_requested_by) <= 200))),
    CONSTRAINT ingest_job_kind_check CHECK ((kind = ANY (ARRAY['scheduled'::text, 'manual'::text, 'backfill'::text, 'shadow'::text, 'parity'::text]))),
    CONSTRAINT ingest_job_max_attempts_check CHECK ((max_attempts >= 1)),
    CONSTRAINT ingest_job_requested_by_check CHECK (((length(requested_by) >= 1) AND (length(requested_by) <= 200))),
    CONSTRAINT ingest_job_shadow_purge_started_at_check CHECK (((shadow_purge_started_at IS NULL) OR ((kind = 'shadow'::text) AND (finished_at IS NOT NULL)))),
    CONSTRAINT ingest_job_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'running'::text, 'paused'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text])))
);


-- ===========================================================================
-- Comments: landing
-- ===========================================================================

COMMENT ON COLUMN landing.ingest_job.shadow_purge_started_at IS 'Set by landing.shadow_purge_begin when the purge of the job starts. A shadow job whose purge started can no longer be a parity side, even before shadow_purged_at is stamped.';


-- ===========================================================================
-- Tables: landing
-- ===========================================================================

-- Which load_batch rows a job produced. A job paused and resumed has one batch per run segment.
CREATE TABLE landing.ingest_job_batch (
    load_batch_id bigint NOT NULL,
    job_id bigint NOT NULL,
    segment integer NOT NULL,  -- 1 for the first run, 2 after the first resume ...
    CONSTRAINT ingest_job_batch_segment_check CHECK ((segment >= 1))
);

CREATE TABLE landing.ingest_job_control (
    control_id bigint NOT NULL,
    job_id bigint NOT NULL,
    action text NOT NULL,
    outcome text NOT NULL,
    actor text NOT NULL,  -- "<app>/<person>", "cli/<person>" or "scheduler"
    error_code text,  -- for refused: the API error code (e.g. invalid_job_state)
    request_id text,  -- the API request that made the call, when there was one
    at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,  -- not now(): a transaction that began
    changed_fields text[],
    CONSTRAINT ingest_job_control_action_check CHECK ((action = ANY (ARRAY['pause'::text, 'resume'::text, 'cancel'::text, 'merge'::text]))),
    CONSTRAINT ingest_job_control_actor_check CHECK (((length(actor) >= 1) AND (length(actor) <= 200))),
    CONSTRAINT ingest_job_control_check CHECK (((outcome = 'refused'::text) = (error_code IS NOT NULL))),
    CONSTRAINT ingest_job_control_check1 CHECK (((action = 'merge'::text) = (changed_fields IS NOT NULL))),
    CONSTRAINT ingest_job_control_check2 CHECK (((action <> 'merge'::text) OR ((outcome = 'applied'::text) AND ((cardinality(changed_fields) >= 1) AND (cardinality(changed_fields) <= 4)) AND (changed_fields <@ ARRAY['kind'::text, 'priority'::text, 'start_watermark'::text, 'not_before'::text])))),
    CONSTRAINT ingest_job_control_outcome_check CHECK ((outcome = ANY (ARRAY['applied'::text, 'requested'::text, 'honoured'::text, 'noop'::text, 'refused'::text, 'dropped'::text]))),
    CONSTRAINT ingest_job_control_request_id_check CHECK (((request_id IS NULL) OR (length(request_id) <= 128)))
);

ALTER TABLE landing.ingest_job_control ALTER COLUMN control_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.ingest_job_control_control_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

ALTER TABLE landing.ingest_job ALTER COLUMN job_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.ingest_job_job_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- One row per run of a feed, including failed runs and the streams that skip landing.
CREATE TABLE landing.load_batch (
    load_batch_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    entity text NOT NULL,  -- every feed records its runs here, including the streams that skip landing
    load_kind text NOT NULL,
    status text DEFAULT 'running'::text NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    rows_received bigint DEFAULT 0 NOT NULL,
    rows_changed bigint DEFAULT 0 NOT NULL,
    rows_rejected bigint DEFAULT 0 NOT NULL,
    watermark_to text,  -- cursor reached by this batch
    error text,
    CONSTRAINT load_batch_check CHECK (((status = 'running'::text) = (finished_at IS NULL))),
    CONSTRAINT load_batch_check1 CHECK (((finished_at IS NULL) OR (finished_at >= started_at))),
    CONSTRAINT load_batch_load_kind_check CHECK ((load_kind = ANY (ARRAY['delta'::text, 'full_compare'::text, 'backfill'::text]))),
    CONSTRAINT load_batch_status_check CHECK ((status = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text, 'stopped'::text])))
);


-- ===========================================================================
-- Comments: landing
-- ===========================================================================

COMMENT ON COLUMN landing.load_batch.status IS 'running | succeeded | failed | stopped (ended by pause or cancel before the end of its data; neither success nor failure)';


-- ===========================================================================
-- Tables: landing
-- ===========================================================================

ALTER TABLE landing.load_batch ALTER COLUMN load_batch_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.load_batch_load_batch_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- One row per key that did not match. Matched keys are only counted. With a key map, left_key and
-- right_key are each side's own key; a key missing on one side has NULL there.
CREATE TABLE landing.parity_diff (
    parity_diff_id bigint NOT NULL,
    parity_id bigint NOT NULL,
    diff_kind text NOT NULL,
    left_key text,
    right_key text,
    left_hash bytea,
    right_hash bytea,
    CONSTRAINT parity_diff_check CHECK (
CASE diff_kind
    WHEN 'missing_left'::text THEN ((left_key IS NULL) AND (left_hash IS NULL) AND (right_key IS NOT NULL) AND (right_hash IS NOT NULL))
    WHEN 'missing_right'::text THEN ((right_key IS NULL) AND (right_hash IS NULL) AND (left_key IS NOT NULL) AND (left_hash IS NOT NULL))
    ELSE ((left_key IS NOT NULL) AND (right_key IS NOT NULL) AND (left_hash IS NOT NULL) AND (right_hash IS NOT NULL) AND (left_hash <> right_hash))
END),
    CONSTRAINT parity_diff_diff_kind_check CHECK ((diff_kind = ANY (ARRAY['missing_left'::text, 'missing_right'::text, 'hash_differs'::text])))
);

ALTER TABLE landing.parity_diff ALTER COLUMN parity_diff_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.parity_diff_parity_diff_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Scratch for parity through a named key map: each left key with the right key the map gives it.
-- Loaded in batches across transactions, so a run is resumable; then diffed in key-range slices like
-- the identity path. UNLOGGED: it is rebuilt from the left side if lost (crash or failover). The
-- pairs of a run that ended are deleted in key batches (landing.purge_parity_pairs, driven by the
-- worker right after the run and by the daily maintenance), never in one statement. Keys and hashes only.
CREATE UNLOGGED TABLE landing.parity_pair (
    parity_id bigint NOT NULL,  -- no FK: unlogged tables cannot reference logged ones
    left_key text NOT NULL,
    right_key text,  -- NULL = the map has no right key for it
    left_hash bytea NOT NULL
);

-- ---- parity ---------------------------------------------------------------------------------------
-- One comparison of two sides. A side is either a feed's current landing state or a shadow job.
-- Two different feeds (legacy vs new system) are compared through a named key map in the loader code.
CREATE TABLE landing.parity_run (
    parity_id bigint NOT NULL,
    job_id bigint NOT NULL,
    left_source_system_id smallint NOT NULL,
    left_entity text NOT NULL,
    left_shadow_job_id bigint,  -- NULL = current landing state
    right_source_system_id smallint NOT NULL,
    right_entity text NOT NULL,
    right_shadow_job_id bigint,
    compare_mode text NOT NULL,
    key_map text,  -- registered key-map name; NULL = keys compared as-is
    status text DEFAULT 'running'::text NOT NULL,
    matched bigint DEFAULT 0 NOT NULL,
    missing_left bigint DEFAULT 0 NOT NULL,
    missing_right bigint DEFAULT 0 NOT NULL,
    differing bigint DEFAULT 0 NOT NULL,
    error text,
    truncated boolean DEFAULT false NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    CONSTRAINT parity_run_check CHECK (((status = 'running'::text) = (finished_at IS NULL))),
    CONSTRAINT parity_run_check1 CHECK (((left_shadow_job_id IS DISTINCT FROM right_shadow_job_id) OR (left_shadow_job_id IS NULL))),
    CONSTRAINT parity_run_check2 CHECK ((NOT ((left_shadow_job_id IS NULL) AND (right_shadow_job_id IS NULL) AND (left_source_system_id = right_source_system_id) AND (left_entity = right_entity)))),
    CONSTRAINT parity_run_compare_mode_check CHECK ((compare_mode = ANY (ARRAY['payload_hash'::text, 'projection_hash'::text]))),
    CONSTRAINT parity_run_differing_check CHECK ((differing >= 0)),
    CONSTRAINT parity_run_matched_check CHECK ((matched >= 0)),
    CONSTRAINT parity_run_missing_left_check CHECK ((missing_left >= 0)),
    CONSTRAINT parity_run_missing_right_check CHECK ((missing_right >= 0)),
    CONSTRAINT parity_run_status_check CHECK ((status = ANY (ARRAY['running'::text, 'completed'::text, 'failed'::text])))
);

ALTER TABLE landing.parity_run ALTER COLUMN parity_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.parity_run_parity_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ---- parity bookkeeping ------------------------------------------------------------------------
-- One row per committed slice of a parity run. A slice's diffs, its counts and this row commit in one
-- transaction, so a resumed run skips slices that have a row and never re-counts one. The run's totals
-- are the sums over its slices, each counted in that slice's own snapshot (no mixed snapshots).
CREATE TABLE landing.parity_slice (
    parity_id bigint NOT NULL,
    slice_no integer NOT NULL,
    lo_key text,  -- inclusive; NULL = unbounded
    hi_key text,  -- exclusive; NULL = unbounded
    left_count bigint NOT NULL,
    right_count bigint NOT NULL,
    matched bigint NOT NULL,
    missing_left bigint NOT NULL,
    missing_right bigint NOT NULL,
    differing bigint NOT NULL,
    done_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT parity_slice_check CHECK (((lo_key IS NULL) OR (hi_key IS NULL) OR (lo_key < hi_key))),
    CONSTRAINT parity_slice_differing_check CHECK ((differing >= 0)),
    CONSTRAINT parity_slice_left_count_check CHECK ((left_count >= 0)),
    CONSTRAINT parity_slice_matched_check CHECK ((matched >= 0)),
    CONSTRAINT parity_slice_missing_left_check CHECK ((missing_left >= 0)),
    CONSTRAINT parity_slice_missing_right_check CHECK ((missing_right >= 0)),
    CONSTRAINT parity_slice_right_count_check CHECK ((right_count >= 0)),
    CONSTRAINT parity_slice_slice_no_check CHECK ((slice_no >= 0))
);

-- Rows a loader could not place (no partition for their year, failed constraint). Never silent.
CREATE TABLE landing.rejected_row (
    rejected_row_id bigint NOT NULL,
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    source_key text,
    load_batch_id bigint,
    reason text NOT NULL,
    payload jsonb,
    rejected_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone
);

ALTER TABLE landing.rejected_row ALTER COLUMN rejected_row_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.rejected_row_rejected_row_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ---- shadow runs ------------------------------------------------------------------------------
-- A shadow job fetches and hashes a feed but writes nothing to landing or core. This holds what it saw.
-- Keys and hashes only. projection_hash is the hash of the loader's parity projection, when it has one.
--
-- Partitioned LIST (job_id), one partition per shadow job (landing.shadow_record_j<job_id>), so
-- retention is DETACH PARTITION CONCURRENTLY + DROP TABLE instead of a batched DELETE of tens of
-- millions of rows (design doc section 13). There is NO DEFAULT partition (DETACH ... CONCURRENTLY
-- errors while one exists), and NO foreign key to ingest_job: a partition clones the FK, and
-- attaching or dropping a partition with an FK takes SHARE ROW EXCLUSIVE on landing.ingest_job, the
-- hottest table (it would block every heartbeat, claim and page update while it waits). Integrity
-- instead: partitions are created only by landing.shadow_partition_ensure for an existing shadow
-- job, ingest_job rows are never deleted (keep_forever), and a partition holds only its own job_id.
-- A row of a job without a partition fails with SQLSTATE 23514 ("no partition of relation found").
CREATE TABLE landing.shadow_record (
    job_id bigint NOT NULL,  -- no FK: see above
    source_key text NOT NULL,
    payload_hash bytea NOT NULL,
    projection_hash bytea,
    is_deleted boolean DEFAULT false NOT NULL,
    seen_at timestamp with time zone DEFAULT now() NOT NULL
)
PARTITION BY LIST (job_id);

-- Where each feed left off.
CREATE TABLE landing.source_cursor (
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    watermark text NOT NULL,
    last_success_at timestamp with time zone DEFAULT now() NOT NULL
);

-- One row per changed version of a source record. Content fields and customers' personal data are
-- stripped before landing.
CREATE TABLE landing.source_record (
    source_record_id bigint NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    source_key text NOT NULL,
    load_batch_id bigint NOT NULL,
    payload jsonb NOT NULL,
    payload_hash bytea NOT NULL,
    is_deleted boolean DEFAULT false NOT NULL,  -- the source no longer has the record
    source_updated_at timestamp with time zone
)
PARTITION BY RANGE (received_at);

CREATE TABLE landing.source_record_2025 (
    source_record_id bigint CONSTRAINT source_record_source_record_id_not_null NOT NULL,
    received_at timestamp with time zone DEFAULT now() CONSTRAINT source_record_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT source_record_source_system_id_not_null NOT NULL,
    entity text CONSTRAINT source_record_entity_not_null NOT NULL,
    source_key text CONSTRAINT source_record_source_key_not_null NOT NULL,
    load_batch_id bigint CONSTRAINT source_record_load_batch_id_not_null NOT NULL,
    payload jsonb CONSTRAINT source_record_payload_not_null NOT NULL,
    payload_hash bytea CONSTRAINT source_record_payload_hash_not_null NOT NULL,
    is_deleted boolean DEFAULT false CONSTRAINT source_record_is_deleted_not_null NOT NULL,
    source_updated_at timestamp with time zone
);

CREATE TABLE landing.source_record_2026 (
    source_record_id bigint CONSTRAINT source_record_source_record_id_not_null NOT NULL,
    received_at timestamp with time zone DEFAULT now() CONSTRAINT source_record_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT source_record_source_system_id_not_null NOT NULL,
    entity text CONSTRAINT source_record_entity_not_null NOT NULL,
    source_key text CONSTRAINT source_record_source_key_not_null NOT NULL,
    load_batch_id bigint CONSTRAINT source_record_load_batch_id_not_null NOT NULL,
    payload jsonb CONSTRAINT source_record_payload_not_null NOT NULL,
    payload_hash bytea CONSTRAINT source_record_payload_hash_not_null NOT NULL,
    is_deleted boolean DEFAULT false CONSTRAINT source_record_is_deleted_not_null NOT NULL,
    source_updated_at timestamp with time zone
);

CREATE TABLE landing.source_record_2027 (
    source_record_id bigint CONSTRAINT source_record_source_record_id_not_null NOT NULL,
    received_at timestamp with time zone DEFAULT now() CONSTRAINT source_record_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT source_record_source_system_id_not_null NOT NULL,
    entity text CONSTRAINT source_record_entity_not_null NOT NULL,
    source_key text CONSTRAINT source_record_source_key_not_null NOT NULL,
    load_batch_id bigint CONSTRAINT source_record_load_batch_id_not_null NOT NULL,
    payload jsonb CONSTRAINT source_record_payload_not_null NOT NULL,
    payload_hash bytea CONSTRAINT source_record_payload_hash_not_null NOT NULL,
    is_deleted boolean DEFAULT false CONSTRAINT source_record_is_deleted_not_null NOT NULL,
    source_updated_at timestamp with time zone
);

CREATE TABLE landing.source_record_2028 (
    source_record_id bigint CONSTRAINT source_record_source_record_id_not_null NOT NULL,
    received_at timestamp with time zone DEFAULT now() CONSTRAINT source_record_received_at_not_null NOT NULL,
    source_system_id smallint CONSTRAINT source_record_source_system_id_not_null NOT NULL,
    entity text CONSTRAINT source_record_entity_not_null NOT NULL,
    source_key text CONSTRAINT source_record_source_key_not_null NOT NULL,
    load_batch_id bigint CONSTRAINT source_record_load_batch_id_not_null NOT NULL,
    payload jsonb CONSTRAINT source_record_payload_not_null NOT NULL,
    payload_hash bytea CONSTRAINT source_record_payload_hash_not_null NOT NULL,
    is_deleted boolean DEFAULT false CONSTRAINT source_record_is_deleted_not_null NOT NULL,
    source_updated_at timestamp with time zone
);

-- Latest known version of each record: one probe answers "has it changed?" without touching history.
CREATE TABLE landing.source_record_current (
    source_system_id smallint NOT NULL,
    entity text NOT NULL,
    source_key text NOT NULL,
    payload_hash bytea NOT NULL,
    is_deleted boolean DEFAULT false NOT NULL,
    last_received_at timestamp with time zone NOT NULL
);

ALTER TABLE landing.source_record ALTER COLUMN source_record_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME landing.source_record_source_record_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


-- ===========================================================================
-- Tables and views: landing
-- ===========================================================================

-- ---- Feed health --------------------------------------------------------------------------------
-- One row per feed with its last run, last success, 24-hour volumes and a single health status.
-- First match wins: retired, paused, stuck, never_loaded, late, failing, degraded, healthy.
-- Only tens of feeds, so each column is a LATERAL probe of the load_batch indexes.
CREATE VIEW landing.v_feed_health AS
 WITH f AS (
         SELECT fd.feed_id,
            ss.code AS source_system,
            fd.source_system_id,
            fd.entity,
            fd.lands_in,
            fd.expected_interval,
            fd.late_after,
            fd.max_run_time,
            fd.max_reject_ratio,
            fd.zero_rows_is_suspect,
            t.code AS owner_team,
            fd.is_enabled,
            fd.paused_until,
            fd.retired_at,
            lr.status AS last_run_status,
            lr.started_at AS last_run_started_at,
            lr.finished_at AS last_run_finished_at,
            ls.finished_at AS last_success_at,
            ls.rows_received AS last_success_rows_received,
            (now() - ls.finished_at) AS since_last_success,
            lf.finished_at AS last_failure_at,
            lf.error AS last_error,
            COALESCE(cf.n, (0)::bigint) AS consecutive_failures,
            rn.running_since,
            d.rows_received_24h,
            d.rows_rejected_24h,
                CASE
                    WHEN (d.rows_received_24h > 0) THEN round(((d.rows_rejected_24h)::numeric / (d.rows_received_24h)::numeric), 4)
                    ELSE NULL::numeric
                END AS reject_ratio_24h,
            COALESCE(rr.n, (0)::bigint) AS open_rejected_rows,
            sc.watermark AS cursor_watermark
           FROM ((((((((((landing.feed fd
             JOIN core.source_system ss USING (source_system_id))
             LEFT JOIN core.team t ON ((t.team_id = fd.owner_team_id)))
             LEFT JOIN LATERAL ( SELECT b.status,
                    b.started_at,
                    b.finished_at
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity))
                  ORDER BY b.started_at DESC
                 LIMIT 1) lr ON (true))
             LEFT JOIN LATERAL ( SELECT b.started_at,
                    b.finished_at,
                    b.rows_received
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity) AND (b.status = 'succeeded'::text) AND (b.load_kind <> 'backfill'::text))
                  ORDER BY b.finished_at DESC NULLS LAST
                 LIMIT 1) ls ON (true))
             LEFT JOIN LATERAL ( SELECT COALESCE(b.finished_at, b.started_at) AS finished_at,
                    b.error
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity) AND (b.status = 'failed'::text))
                  ORDER BY b.started_at DESC
                 LIMIT 1) lf ON (true))
             LEFT JOIN LATERAL ( SELECT count(*) AS n
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity) AND (b.status = 'failed'::text) AND (b.load_kind <> 'backfill'::text) AND (b.started_at > COALESCE(ls.started_at, '-infinity'::timestamp with time zone)))) cf ON (true))
             LEFT JOIN LATERAL ( SELECT min(b.started_at) AS running_since
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity) AND (b.status = 'running'::text))) rn ON (true))
             LEFT JOIN LATERAL ( SELECT (sum(b.rows_received))::bigint AS rows_received_24h,
                    (sum(b.rows_rejected))::bigint AS rows_rejected_24h
                   FROM landing.load_batch b
                  WHERE ((b.source_system_id = fd.source_system_id) AND (b.entity = fd.entity) AND (b.started_at >= (now() - '24:00:00'::interval)))) d ON (true))
             LEFT JOIN LATERAL ( SELECT count(*) AS n
                   FROM landing.rejected_row r
                  WHERE ((r.source_system_id = fd.source_system_id) AND (r.entity = fd.entity) AND (r.resolved_at IS NULL))) rr ON (true))
             LEFT JOIN landing.source_cursor sc ON (((sc.source_system_id = fd.source_system_id) AND (sc.entity = fd.entity))))
        )
 SELECT feed_id,
    source_system,
    entity,
    lands_in,
    expected_interval,
    late_after,
    owner_team,
    last_run_status,
    last_run_started_at,
    last_run_finished_at,
    last_success_at,
    since_last_success,
    last_failure_at,
    last_error,
    consecutive_failures,
    running_since,
    last_success_rows_received,
    rows_received_24h,
    rows_rejected_24h,
    reject_ratio_24h,
    open_rejected_rows,
    cursor_watermark,
        CASE
            WHEN (retired_at IS NOT NULL) THEN 'retired'::text
            WHEN ((NOT is_enabled) OR (paused_until > now())) THEN 'paused'::text
            WHEN (running_since < (now() - max_run_time)) THEN 'stuck'::text
            WHEN (last_success_at IS NULL) THEN 'never_loaded'::text
            WHEN (since_last_success > late_after) THEN 'late'::text
            WHEN (consecutive_failures > 0) THEN 'failing'::text
            WHEN ((reject_ratio_24h > max_reject_ratio) OR (open_rejected_rows > 0) OR (zero_rows_is_suspect AND (last_success_rows_received = 0))) THEN 'degraded'::text
            ELSE 'healthy'::text
        END AS health,
        CASE
            WHEN (retired_at IS NOT NULL) THEN (('Retired on '::text || to_char((retired_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text)) || ' (UTC).'::text)
            WHEN (NOT is_enabled) THEN 'Feed is switched off.'::text
            WHEN (paused_until > now()) THEN (('Paused until '::text || to_char((paused_until AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD HH24:MI'::text)) || ' UTC.'::text)
            WHEN (running_since < (now() - max_run_time)) THEN (((('A run has been going for '::text || date_trunc('minute'::text, (now() - running_since))) || ', over the limit of '::text) || max_run_time) || '.'::text)
            WHEN (last_success_at IS NULL) THEN 'No run has ever succeeded.'::text
            WHEN (since_last_success > late_after) THEN (((('Last success was '::text || date_trunc('minute'::text, since_last_success)) || ' ago; it is late after '::text) || late_after) || '.'::text)
            WHEN (consecutive_failures > 0) THEN (consecutive_failures || ' failed run(s) since the last success.'::text)
            WHEN (reject_ratio_24h > max_reject_ratio) THEN (((('Rejected '::text || round((reject_ratio_24h * (100)::numeric), 2)) || '% of rows in the last 24 hours; the limit is '::text) || round((max_reject_ratio * (100)::numeric), 2)) || '%.'::text)
            WHEN (open_rejected_rows > 0) THEN (open_rejected_rows || ' rejected row(s) are still unresolved.'::text)
            WHEN (zero_rows_is_suspect AND (last_success_rows_received = 0)) THEN 'The last successful run received no rows.'::text
            ELSE (('Last success '::text || date_trunc('minute'::text, since_last_success)) || ' ago.'::text)
        END AS health_reason
   FROM f;

-- Runs per feed per UTC day for the last 90 days.
CREATE VIEW landing.v_feed_run_daily AS
 SELECT fd.feed_id,
    ss.code AS source_system,
    fd.entity,
    ((b.started_at AT TIME ZONE 'UTC'::text))::date AS run_date,
    count(*) AS runs,
    count(*) FILTER (WHERE (b.status = 'succeeded'::text)) AS succeeded,
    count(*) FILTER (WHERE (b.status = 'failed'::text)) AS failed,
    sum(b.rows_received) AS rows_received,
    sum(b.rows_changed) AS rows_changed,
    sum(b.rows_rejected) AS rows_rejected,
    (round(avg(EXTRACT(epoch FROM (b.finished_at - b.started_at)))))::bigint AS avg_run_seconds,
    (round(max(EXTRACT(epoch FROM (b.finished_at - b.started_at)))))::bigint AS max_run_seconds,
    count(*) FILTER (WHERE (b.status = 'stopped'::text)) AS stopped
   FROM ((landing.load_batch b
     JOIN landing.feed fd ON (((fd.source_system_id = b.source_system_id) AND (fd.entity = b.entity))))
     JOIN core.source_system ss ON ((ss.source_system_id = fd.source_system_id)))
  WHERE (((b.started_at AT TIME ZONE 'UTC'::text))::date >= (core.utc_today() - 90))
  GROUP BY fd.feed_id, ss.code, fd.entity, (((b.started_at AT TIME ZONE 'UTC'::text))::date);

-- ---- status summary ------------------------------------------------------------------------------
CREATE VIEW landing.v_ingest_status AS
 SELECT count(*) FILTER (WHERE (status = 'queued'::text)) AS queued,
    count(*) FILTER (WHERE ((status = 'queued'::text) AND (not_before <= now()))) AS queued_due,
    count(*) FILTER (WHERE (status = 'running'::text)) AS running,
    count(*) FILTER (WHERE (status = 'paused'::text)) AS paused,
    count(*) FILTER (WHERE ((status = 'running'::text) AND (lease_until < now()))) AS expired_leases,
    (now() - min(created_at) FILTER (WHERE ((status = 'queued'::text) AND (not_before <= now())))) AS oldest_due_age
   FROM landing.ingest_job
  WHERE (status = ANY (ARRAY['queued'::text, 'running'::text, 'paused'::text]));

-- Feeds that need attention now, worst first: stuck, then failing, never loaded, late.
CREATE VIEW landing.v_late_feed AS
 SELECT feed_id,
    source_system,
    entity,
    lands_in,
    expected_interval,
    late_after,
    owner_team,
    last_run_status,
    last_run_started_at,
    last_run_finished_at,
    last_success_at,
    since_last_success,
    last_failure_at,
    last_error,
    consecutive_failures,
    running_since,
    last_success_rows_received,
    rows_received_24h,
    rows_rejected_24h,
    reject_ratio_24h,
    open_rejected_rows,
    cursor_watermark,
    health,
    health_reason,
    (since_last_success - late_after) AS overdue_by
   FROM landing.v_feed_health h
  WHERE (health = ANY (ARRAY['late'::text, 'stuck'::text, 'never_loaded'::text, 'failing'::text]))
  ORDER BY
        CASE health
            WHEN 'stuck'::text THEN 1
            WHEN 'failing'::text THEN 2
            WHEN 'never_loaded'::text THEN 3
            ELSE 4
        END, (since_last_success - late_after) DESC NULLS LAST, source_system, entity;


-- ===========================================================================
-- Tables: summary
-- ===========================================================================

CREATE TABLE summary.alert_daily (
    alert_daily_id bigint NOT NULL,
    activity_date date NOT NULL,
    source_system_id smallint NOT NULL,
    source_identity_id bigint,
    offering_id integer,
    norm_severity text NOT NULL,
    received_count integer DEFAULT 0 NOT NULL,
    routed_to_customer_count integer DEFAULT 0 NOT NULL,
    excluded_by_rule_count integer DEFAULT 0 NOT NULL,
    closed_by_automation_count integer DEFAULT 0 NOT NULL,
    handed_to_person_count integer DEFAULT 0 NOT NULL,
    pending_count integer DEFAULT 0 NOT NULL,
    sum_to_disposition_ms bigint DEFAULT 0 NOT NULL,
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL
);

ALTER TABLE summary.alert_daily ALTER COLUMN alert_daily_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME summary.alert_daily_alert_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Per-job and per-rule automation totals.
CREATE TABLE summary.alert_step_daily (
    alert_step_daily_id bigint NOT NULL,
    activity_date date NOT NULL,
    source_system_id smallint NOT NULL,
    step_kind text NOT NULL,
    automation_job_id integer,
    automation_rule_id bigint,
    outcome text NOT NULL,
    step_count bigint DEFAULT 0 NOT NULL,
    sum_duration_ms bigint DEFAULT 0 NOT NULL,
    max_duration_ms bigint DEFAULT 0 NOT NULL,
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_step_daily_step_kind_check CHECK ((step_kind = ANY (ARRAY['enrichment'::text, 'routing'::text, 'evaluation'::text, 'other'::text])))
);

ALTER TABLE summary.alert_step_daily ALTER COLUMN alert_step_daily_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME summary.alert_step_daily_alert_step_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Sold versus observed. 'self' rows are one account's own figures; 'family' rows (top-level accounts
-- only) add up the whole account family, because a contract on any account in a family can cover the
-- others. Overage is judged on the family row and the self rows show where the usage sits.
-- customer_id NULL = quantity on identities not matched to a customer; offering_id NULL = quantity
-- on SKUs not mapped to an offering. A NULL side means "nothing in this unit": no overage is claimed
-- unless both sides are present.
CREATE TABLE summary.customer_offering_daily (
    customer_offering_daily_id bigint NOT NULL,
    snapshot_date date NOT NULL,
    customer_id bigint,
    rollup_level text DEFAULT 'self'::text NOT NULL,
    offering_id integer,
    unit_code text,
    sold_quantity numeric(20,4),
    observed_quantity numeric(20,4),
    overage_quantity numeric(20,4) GENERATED ALWAYS AS (
CASE
    WHEN ((sold_quantity IS NULL) OR (observed_quantity IS NULL)) THEN NULL::numeric
    ELSE GREATEST((observed_quantity - sold_quantity), (0)::numeric)
END) STORED,
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT customer_offering_daily_rollup_level_check CHECK ((rollup_level = ANY (ARRAY['self'::text, 'family'::text])))
);

ALTER TABLE summary.customer_offering_daily ALTER COLUMN customer_offering_daily_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME summary.customer_offering_daily_customer_offering_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- Churn-risk score per customer per day, with the signals that drove it. Point-in-time; never restated.
CREATE TABLE summary.customer_risk_daily (
    snapshot_date date NOT NULL,
    customer_id bigint NOT NULL,
    risk_model_id integer NOT NULL,
    score numeric(5,2) NOT NULL,
    band text NOT NULL,
    drivers jsonb DEFAULT '[]'::jsonb NOT NULL,  -- [{"signal":"open_sev1","value":3,"points":18.5}, ...]
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT customer_risk_daily_band_check CHECK ((band = ANY (ARRAY['low'::text, 'medium'::text, 'high'::text, 'critical'::text]))),
    CONSTRAINT customer_risk_daily_score_check CHECK (((score >= (0)::numeric) AND (score <= (100)::numeric)))
);

-- Which days of which summary are complete. A day with no row here was never built: readers must
-- treat it as missing, not as zero.
CREATE TABLE summary.day_state (
    summary_table text NOT NULL,
    day date NOT NULL,
    status text NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT day_state_status_check CHECK ((status = ANY (ARRAY['building'::text, 'complete'::text])))
);

-- Work for the rollup job, filled by triggers whenever something changes that past rollups depend on.
-- A trigger fires only when a column that matters changes. The same identity (or the same scope) is queued
-- once per transaction, and a ticket change is not queued again while an unprocessed row already covers its
-- day, so a bulk load does not flood the queue. The job reads summary.v_rebuild_pending (one row per scope and
-- target, with the earliest day and the number of rows behind it) and CLAIMS the rows before it rebuilds, by
-- setting processed_at on rebuild_id up to the max_rebuild_id it read; a change that arrives while it works
-- finds no unprocessed row and queues a new one. A failed run clears processed_at on the rows it claimed.
CREATE TABLE summary.rebuild_queue (
    rebuild_id bigint NOT NULL,
    scope text NOT NULL,
    source_identity_id bigint,
    customer_id bigint,
    from_day date,
    reason text NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    processed_at timestamp with time zone,
    queued_xid xid8 DEFAULT pg_current_xact_id() NOT NULL,
    CONSTRAINT rebuild_queue_check CHECK (((scope <> ALL (ARRAY['ticket_day'::text, 'alert_day'::text])) OR (source_identity_id IS NOT NULL))),
    CONSTRAINT rebuild_queue_check1 CHECK (((scope <> ALL (ARRAY['ticket_noid_day'::text, 'alert_noid_day'::text, 'ticket_all_day'::text, 'alert_all_day'::text, 'all_sold'::text])) OR ((source_identity_id IS NULL) AND (customer_id IS NULL)))),
    CONSTRAINT rebuild_queue_scope_check CHECK ((scope = ANY (ARRAY['identity'::text, 'customer'::text, 'ticket_day'::text, 'ticket_noid_day'::text, 'ticket_all_day'::text, 'alert_day'::text, 'alert_noid_day'::text, 'alert_all_day'::text, 'all_sold'::text])))
);

ALTER TABLE summary.rebuild_queue ALTER COLUMN rebuild_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME summary.rebuild_queue_rebuild_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

-- ===========================================================================
-- SUMMARY: daily rollups (UTC days) for the command-center view and BI tools.
-- Ticket and alert rollups are keyed by SOURCE IDENTITY, not customer. The customer is resolved
-- when read, so correcting an identity link corrects every past day with no rebuild.
-- ===========================================================================
CREATE TABLE summary.ticket_daily (
    ticket_daily_id bigint NOT NULL,
    activity_date date NOT NULL,
    source_system_id smallint NOT NULL,
    source_identity_id bigint,  -- NULL = ticket named no customer
    offering_id integer,
    norm_class text NOT NULL,
    norm_severity text NOT NULL,
    opened_count integer DEFAULT 0 NOT NULL,
    top_level_opened_count integer DEFAULT 0 NOT NULL,  -- excludes child tickets
    resolved_count integer DEFAULT 0 NOT NULL,
    closed_count integer DEFAULT 0 NOT NULL,
    open_backlog_count integer DEFAULT 0 NOT NULL,  -- open at end of day: a snapshot, never restated
    reopened_count integer DEFAULT 0 NOT NULL,
    sla_met_count integer DEFAULT 0 NOT NULL,
    sla_missed_count integer DEFAULT 0 NOT NULL,
    sum_ack_seconds bigint DEFAULT 0 NOT NULL,
    sum_first_response_seconds bigint DEFAULT 0 NOT NULL,
    sum_resolve_seconds bigint DEFAULT 0 NOT NULL,
    sum_time_worked_seconds bigint DEFAULT 0 NOT NULL,
    audit_mode_opened_count integer DEFAULT 0 NOT NULL,  -- visibility only; in none of the counts above
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL
);

ALTER TABLE summary.ticket_daily ALTER COLUMN ticket_daily_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME summary.ticket_daily_ticket_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


-- ===========================================================================
-- Tables and views: summary
-- ===========================================================================

CREATE VIEW summary.v_alert_daily_allocated AS
 SELECT d.alert_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_severity,
    cr.resolved_customer_id AS customer_id,
    a.share,
    ((d.received_count)::numeric * a.share) AS received_count,
    ((d.routed_to_customer_count)::numeric * a.share) AS routed_to_customer_count,
    ((d.excluded_by_rule_count)::numeric * a.share) AS excluded_by_rule_count,
    ((d.closed_by_automation_count)::numeric * a.share) AS closed_by_automation_count,
    ((d.handed_to_person_count)::numeric * a.share) AS handed_to_person_count,
    ((d.pending_count)::numeric * a.share) AS pending_count,
    ((d.sum_to_disposition_ms)::numeric * a.share) AS sum_to_disposition_ms
   FROM ((summary.alert_daily d
     JOIN core.identity_allocation a ON (((a.source_identity_id = d.source_identity_id) AND (a.valid_from <= d.activity_date) AND ((a.valid_to IS NULL) OR (a.valid_to > d.activity_date)))))
     JOIN core.v_customer_resolved cr ON ((cr.customer_id = a.customer_id)))
UNION ALL
 SELECT d.alert_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_severity,
    lc.customer_id,
    ((1)::numeric - r.total) AS share,
    ((d.received_count)::numeric * ((1)::numeric - r.total)) AS received_count,
    ((d.routed_to_customer_count)::numeric * ((1)::numeric - r.total)) AS routed_to_customer_count,
    ((d.excluded_by_rule_count)::numeric * ((1)::numeric - r.total)) AS excluded_by_rule_count,
    ((d.closed_by_automation_count)::numeric * ((1)::numeric - r.total)) AS closed_by_automation_count,
    ((d.handed_to_person_count)::numeric * ((1)::numeric - r.total)) AS handed_to_person_count,
    ((d.pending_count)::numeric * ((1)::numeric - r.total)) AS pending_count,
    ((d.sum_to_disposition_ms)::numeric * ((1)::numeric - r.total)) AS sum_to_disposition_ms
   FROM ((summary.alert_daily d
     LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = d.source_identity_id)))
     CROSS JOIN LATERAL ( SELECT COALESCE(sum(a.share), (0)::numeric) AS total
           FROM core.identity_allocation a
          WHERE ((a.source_identity_id = d.source_identity_id) AND (a.valid_from <= d.activity_date) AND ((a.valid_to IS NULL) OR (a.valid_to > d.activity_date)))) r)
  WHERE (((1)::numeric - r.total) > 0.00001);

CREATE VIEW summary.v_alert_daily_customer AS
 SELECT d.alert_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_severity,
    d.received_count,
    d.routed_to_customer_count,
    d.excluded_by_rule_count,
    d.closed_by_automation_count,
    d.handed_to_person_count,
    d.pending_count,
    d.sum_to_disposition_ms,
    d.refreshed_at,
    lc.customer_id
   FROM (summary.alert_daily d
     LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = d.source_identity_id)));

-- Overages for sales follow-up: latest COMPLETE day, judged on the whole account family.
CREATE VIEW summary.v_current_overage AS
 SELECT customer_offering_daily_id,
    snapshot_date,
    customer_id,
    rollup_level,
    offering_id,
    unit_code,
    sold_quantity,
    observed_quantity,
    overage_quantity,
    refreshed_at
   FROM summary.customer_offering_daily d
  WHERE ((overage_quantity > (0)::numeric) AND (rollup_level = 'family'::text) AND (snapshot_date = ( SELECT max(day_state.day) AS max
           FROM summary.day_state
          WHERE ((day_state.summary_table = 'customer_offering_daily'::text) AND (day_state.status = 'complete'::text)))));

-- Days in the last 400 that a summary has not completed. A missing day is not a zero day.
-- A summary that has never been built has no day_state row at all: it is listed once, with day NULL and
-- never_built true.
CREATE VIEW summary.v_missing_day AS
 SELECT s.summary_table,
    (g.day)::date AS day,
    false AS never_built
   FROM (( VALUES ('ticket_daily'::text), ('alert_daily'::text), ('alert_step_daily'::text), ('customer_offering_daily'::text), ('customer_risk_daily'::text)) s(summary_table)
     CROSS JOIN generate_series(((core.utc_today() - 400))::timestamp with time zone, ((core.utc_today() - 1))::timestamp with time zone, '1 day'::interval) g(day))
  WHERE ((NOT (EXISTS ( SELECT 1
           FROM summary.day_state ds
          WHERE ((ds.summary_table = s.summary_table) AND (ds.day = (g.day)::date) AND (ds.status = 'complete'::text))))) AND ((g.day)::date >= ( SELECT min(ds2.day) AS min
           FROM summary.day_state ds2
          WHERE (ds2.summary_table = s.summary_table))))
UNION ALL
 SELECT s.summary_table,
    NULL::date AS day,
    true AS never_built
   FROM ( VALUES ('ticket_daily'::text), ('alert_daily'::text), ('alert_step_daily'::text), ('customer_offering_daily'::text), ('customer_risk_daily'::text)) s(summary_table)
  WHERE (NOT (EXISTS ( SELECT 1
           FROM summary.day_state ds3
          WHERE (ds3.summary_table = s.summary_table))));

-- Read-only monitor: the work still waiting for the rollup job, one row per scope and target (an identity, a
-- customer, the records that name no identity, or everything), with the earliest day to rebuild from (NULL when any of the rows asks for the whole
-- history) and how many queue rows it stands for. It does not claim anything: the job calls
-- summary.claim_rebuild() below, which marks and returns the rows in one statement.
CREATE VIEW summary.v_rebuild_pending AS
 SELECT scope,
        CASE
            WHEN (source_identity_id IS NOT NULL) THEN 'identity'::text
            WHEN (customer_id IS NOT NULL) THEN 'customer'::text
            WHEN (scope = ANY (ARRAY['ticket_noid_day'::text, 'alert_noid_day'::text])) THEN 'no_identity'::text
            ELSE 'all'::text
        END AS target,
    source_identity_id,
    customer_id,
        CASE
            WHEN bool_or((from_day IS NULL)) THEN NULL::date
            ELSE min(from_day)
        END AS from_day,
    count(*) AS queued_rows,
    min(requested_at) AS oldest_requested_at
   FROM ( SELECT q.scope,
            q.source_identity_id,
                CASE
                    WHEN (q.source_identity_id IS NULL) THEN q.customer_id
                    ELSE NULL::bigint
                END AS customer_id,
            q.from_day,
            q.requested_at
           FROM summary.rebuild_queue q
          WHERE (q.processed_at IS NULL)) x
  GROUP BY scope, source_identity_id, customer_id;

-- The daily rows split across customers by core.identity_allocation. Each row is divided by the shares in force
-- on its activity date, one row per allocated customer; whatever share is not allocated (all of it, where the
-- identity has no allocation in force) stays with the identity's resolved customer (customer_id is NULL when
-- the row has none), as in the *_customer views, which stay as they are. Counts are numeric because a share is a
-- fraction; the totals over all customers equal the unallocated totals.
CREATE VIEW summary.v_ticket_daily_allocated AS
 SELECT d.ticket_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_class,
    d.norm_severity,
    cr.resolved_customer_id AS customer_id,
    a.share,
    ((d.opened_count)::numeric * a.share) AS opened_count,
    ((d.top_level_opened_count)::numeric * a.share) AS top_level_opened_count,
    ((d.resolved_count)::numeric * a.share) AS resolved_count,
    ((d.closed_count)::numeric * a.share) AS closed_count,
    ((d.open_backlog_count)::numeric * a.share) AS open_backlog_count,
    ((d.reopened_count)::numeric * a.share) AS reopened_count,
    ((d.sla_met_count)::numeric * a.share) AS sla_met_count,
    ((d.sla_missed_count)::numeric * a.share) AS sla_missed_count,
    ((d.sum_ack_seconds)::numeric * a.share) AS sum_ack_seconds,
    ((d.sum_first_response_seconds)::numeric * a.share) AS sum_first_response_seconds,
    ((d.sum_resolve_seconds)::numeric * a.share) AS sum_resolve_seconds,
    ((d.sum_time_worked_seconds)::numeric * a.share) AS sum_time_worked_seconds,
    ((d.audit_mode_opened_count)::numeric * a.share) AS audit_mode_opened_count
   FROM ((summary.ticket_daily d
     JOIN core.identity_allocation a ON (((a.source_identity_id = d.source_identity_id) AND (a.valid_from <= d.activity_date) AND ((a.valid_to IS NULL) OR (a.valid_to > d.activity_date)))))
     JOIN core.v_customer_resolved cr ON ((cr.customer_id = a.customer_id)))
UNION ALL
 SELECT d.ticket_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_class,
    d.norm_severity,
    lc.customer_id,
    ((1)::numeric - r.total) AS share,
    ((d.opened_count)::numeric * ((1)::numeric - r.total)) AS opened_count,
    ((d.top_level_opened_count)::numeric * ((1)::numeric - r.total)) AS top_level_opened_count,
    ((d.resolved_count)::numeric * ((1)::numeric - r.total)) AS resolved_count,
    ((d.closed_count)::numeric * ((1)::numeric - r.total)) AS closed_count,
    ((d.open_backlog_count)::numeric * ((1)::numeric - r.total)) AS open_backlog_count,
    ((d.reopened_count)::numeric * ((1)::numeric - r.total)) AS reopened_count,
    ((d.sla_met_count)::numeric * ((1)::numeric - r.total)) AS sla_met_count,
    ((d.sla_missed_count)::numeric * ((1)::numeric - r.total)) AS sla_missed_count,
    ((d.sum_ack_seconds)::numeric * ((1)::numeric - r.total)) AS sum_ack_seconds,
    ((d.sum_first_response_seconds)::numeric * ((1)::numeric - r.total)) AS sum_first_response_seconds,
    ((d.sum_resolve_seconds)::numeric * ((1)::numeric - r.total)) AS sum_resolve_seconds,
    ((d.sum_time_worked_seconds)::numeric * ((1)::numeric - r.total)) AS sum_time_worked_seconds,
    ((d.audit_mode_opened_count)::numeric * ((1)::numeric - r.total)) AS audit_mode_opened_count
   FROM ((summary.ticket_daily d
     LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = d.source_identity_id)))
     CROSS JOIN LATERAL ( SELECT COALESCE(sum(a.share), (0)::numeric) AS total
           FROM core.identity_allocation a
          WHERE ((a.source_identity_id = d.source_identity_id) AND (a.valid_from <= d.activity_date) AND ((a.valid_to IS NULL) OR (a.valid_to > d.activity_date)))) r)
  WHERE (((1)::numeric - r.total) > 0.00001);

-- ---- Summaries, resolved to customers ---------------------------------------------------------
CREATE VIEW summary.v_ticket_daily_customer AS
 SELECT d.ticket_daily_id,
    d.activity_date,
    d.source_system_id,
    d.source_identity_id,
    d.offering_id,
    d.norm_class,
    d.norm_severity,
    d.opened_count,
    d.top_level_opened_count,
    d.resolved_count,
    d.closed_count,
    d.open_backlog_count,
    d.reopened_count,
    d.sla_met_count,
    d.sla_missed_count,
    d.sum_ack_seconds,
    d.sum_first_response_seconds,
    d.sum_resolve_seconds,
    d.sum_time_worked_seconds,
    d.audit_mode_opened_count,
    d.refreshed_at,
    lc.customer_id
   FROM (summary.ticket_daily d
     LEFT JOIN core.v_identity_last_customer lc ON ((lc.source_identity_id = d.source_identity_id)));


-- ===========================================================================
-- Partition attachments: core
-- ===========================================================================

ALTER TABLE ONLY core.alert ATTACH PARTITION core.alert_2025 FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert ATTACH PARTITION core.alert_2026 FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert ATTACH PARTITION core.alert_2027 FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2028-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert ATTACH PARTITION core.alert_2028 FOR VALUES FROM ('2028-01-01 00:00:00+00') TO ('2029-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert_step ATTACH PARTITION core.alert_step_2025 FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert_step ATTACH PARTITION core.alert_step_2026 FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert_step ATTACH PARTITION core.alert_step_2027 FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2028-01-01 00:00:00+00');

ALTER TABLE ONLY core.alert_step ATTACH PARTITION core.alert_step_2028 FOR VALUES FROM ('2028-01-01 00:00:00+00') TO ('2029-01-01 00:00:00+00');

ALTER TABLE ONLY core.journey_event ATTACH PARTITION core.journey_event_2025 FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');

ALTER TABLE ONLY core.journey_event ATTACH PARTITION core.journey_event_2026 FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

ALTER TABLE ONLY core.journey_event ATTACH PARTITION core.journey_event_2027 FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2028-01-01 00:00:00+00');

ALTER TABLE ONLY core.journey_event ATTACH PARTITION core.journey_event_2028 FOR VALUES FROM ('2028-01-01 00:00:00+00') TO ('2029-01-01 00:00:00+00');

ALTER TABLE ONLY core.measure_daily ATTACH PARTITION core.measure_daily_2025 FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');

ALTER TABLE ONLY core.measure_daily ATTACH PARTITION core.measure_daily_2026 FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');

ALTER TABLE ONLY core.measure_daily ATTACH PARTITION core.measure_daily_2027 FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');

ALTER TABLE ONLY core.measure_daily ATTACH PARTITION core.measure_daily_2028 FOR VALUES FROM ('2028-01-01') TO ('2029-01-01');


-- ===========================================================================
-- Partition attachments: landing
-- ===========================================================================

ALTER TABLE ONLY landing.source_record ATTACH PARTITION landing.source_record_2025 FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');

ALTER TABLE ONLY landing.source_record ATTACH PARTITION landing.source_record_2026 FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

ALTER TABLE ONLY landing.source_record ATTACH PARTITION landing.source_record_2027 FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2028-01-01 00:00:00+00');

ALTER TABLE ONLY landing.source_record ATTACH PARTITION landing.source_record_2028 FOR VALUES FROM ('2028-01-01 00:00:00+00') TO ('2029-01-01 00:00:00+00');


-- ===========================================================================
-- Primary keys, unique and exclusion constraints: core
-- ===========================================================================

ALTER TABLE ONLY core.alert
    ADD CONSTRAINT alert_pkey PRIMARY KEY (alert_id, received_at);

ALTER TABLE ONLY core.alert_2025
    ADD CONSTRAINT alert_2025_pkey PRIMARY KEY (alert_id, received_at);

ALTER TABLE ONLY core.alert
    ADD CONSTRAINT alert_source_system_id_source_key_received_at_key UNIQUE (source_system_id, source_key, received_at);

ALTER TABLE ONLY core.alert_2025
    ADD CONSTRAINT alert_2025_source_system_id_source_key_received_at_key UNIQUE (source_system_id, source_key, received_at);

ALTER TABLE ONLY core.alert_2026
    ADD CONSTRAINT alert_2026_pkey PRIMARY KEY (alert_id, received_at);

ALTER TABLE ONLY core.alert_2026
    ADD CONSTRAINT alert_2026_source_system_id_source_key_received_at_key UNIQUE (source_system_id, source_key, received_at);

ALTER TABLE ONLY core.alert_2027
    ADD CONSTRAINT alert_2027_pkey PRIMARY KEY (alert_id, received_at);

ALTER TABLE ONLY core.alert_2027
    ADD CONSTRAINT alert_2027_source_system_id_source_key_received_at_key UNIQUE (source_system_id, source_key, received_at);

ALTER TABLE ONLY core.alert_2028
    ADD CONSTRAINT alert_2028_pkey PRIMARY KEY (alert_id, received_at);

ALTER TABLE ONLY core.alert_2028
    ADD CONSTRAINT alert_2028_source_system_id_source_key_received_at_key UNIQUE (source_system_id, source_key, received_at);

ALTER TABLE ONLY core.alert_step
    ADD CONSTRAINT alert_step_alert_id_alert_received_at_step_seq_key UNIQUE (alert_id, alert_received_at, step_seq);

ALTER TABLE ONLY core.alert_step_2025
    ADD CONSTRAINT alert_step_2025_alert_id_alert_received_at_step_seq_key UNIQUE (alert_id, alert_received_at, step_seq);

ALTER TABLE ONLY core.alert_step
    ADD CONSTRAINT alert_step_pkey PRIMARY KEY (alert_step_id, alert_received_at);

ALTER TABLE ONLY core.alert_step_2025
    ADD CONSTRAINT alert_step_2025_pkey PRIMARY KEY (alert_step_id, alert_received_at);

ALTER TABLE ONLY core.alert_step_2026
    ADD CONSTRAINT alert_step_2026_alert_id_alert_received_at_step_seq_key UNIQUE (alert_id, alert_received_at, step_seq);

ALTER TABLE ONLY core.alert_step_2026
    ADD CONSTRAINT alert_step_2026_pkey PRIMARY KEY (alert_step_id, alert_received_at);

ALTER TABLE ONLY core.alert_step_2027
    ADD CONSTRAINT alert_step_2027_alert_id_alert_received_at_step_seq_key UNIQUE (alert_id, alert_received_at, step_seq);

ALTER TABLE ONLY core.alert_step_2027
    ADD CONSTRAINT alert_step_2027_pkey PRIMARY KEY (alert_step_id, alert_received_at);

ALTER TABLE ONLY core.alert_step_2028
    ADD CONSTRAINT alert_step_2028_alert_id_alert_received_at_step_seq_key UNIQUE (alert_id, alert_received_at, step_seq);

ALTER TABLE ONLY core.alert_step_2028
    ADD CONSTRAINT alert_step_2028_pkey PRIMARY KEY (alert_step_id, alert_received_at);

ALTER TABLE ONLY core.assignee
    ADD CONSTRAINT assignee_pkey PRIMARY KEY (assignee_id);

ALTER TABLE ONLY core.assignee
    ADD CONSTRAINT assignee_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.audit_log
    ADD CONSTRAINT audit_log_pkey PRIMARY KEY (audit_id);

ALTER TABLE ONLY core.automation_job
    ADD CONSTRAINT automation_job_pkey PRIMARY KEY (automation_job_id);

ALTER TABLE ONLY core.automation_job
    ADD CONSTRAINT automation_job_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.automation_rule
    ADD CONSTRAINT automation_rule_pkey PRIMARY KEY (automation_rule_id);

ALTER TABLE ONLY core.automation_rule
    ADD CONSTRAINT automation_rule_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_pkey PRIMARY KEY (source_system_id, entity, code_kind, source_value);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_pkey PRIMARY KEY (customer_id);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_public_id_key UNIQUE (public_id);

ALTER TABLE ONLY core.cutover_identity_window
    ADD CONSTRAINT cutover_identity_window_pkey PRIMARY KEY (entity, source_identity_id, legacy_source_system_id, successor_source_system_id);

ALTER TABLE ONLY core.cutover_refresh_request
    ADD CONSTRAINT cutover_refresh_request_queued_xid_customer_id_key UNIQUE NULLS NOT DISTINCT (queued_xid, customer_id);

ALTER TABLE ONLY core.cutover_refresh_xact
    ADD CONSTRAINT cutover_refresh_xact_pkey PRIMARY KEY (queued_xid);

ALTER TABLE ONLY core.deal_offering_override
    ADD CONSTRAINT deal_offering_override_pkey PRIMARY KEY (deal_id, offering_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_pkey PRIMARY KEY (deal_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_pkey PRIMARY KEY (health_finding_id);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.identity_allocation
    ADD CONSTRAINT identity_allocation_pkey PRIMARY KEY (identity_allocation_id);

ALTER TABLE ONLY core.identity_allocation
    ADD CONSTRAINT identity_allocation_source_identity_id_customer_id_dateran_excl EXCLUDE USING gist (source_identity_id WITH =, customer_id WITH =, daterange(valid_from, valid_to) WITH &&);

ALTER TABLE ONLY core.identity_link
    ADD CONSTRAINT identity_link_pkey PRIMARY KEY (identity_link_id);

ALTER TABLE ONLY core.identity_link
    ADD CONSTRAINT identity_link_source_identity_id_tstzrange_excl EXCLUDE USING gist (source_identity_id WITH =, tstzrange(valid_from, valid_to) WITH &&) WHERE ((link_status = 'confirmed'::text));

ALTER TABLE ONLY core.identity_xref
    ADD CONSTRAINT identity_xref_pkey PRIMARY KEY (identity_xref_id);

ALTER TABLE ONLY core.identity_xref
    ADD CONSTRAINT identity_xref_source_identity_id_ref_source_system_id_ref_s_key UNIQUE (source_identity_id, ref_source_system_id, ref_source_key);

ALTER TABLE ONLY core.journey_event
    ADD CONSTRAINT journey_event_pkey PRIMARY KEY (journey_event_id, occurred_at);

ALTER TABLE ONLY core.journey_event_2025
    ADD CONSTRAINT journey_event_2025_pkey PRIMARY KEY (journey_event_id, occurred_at);

ALTER TABLE ONLY core.journey_event
    ADD CONSTRAINT journey_event_source_system_id_source_key_event_type_occurr_key UNIQUE (source_system_id, source_key, event_type, occurred_at);

ALTER TABLE ONLY core.journey_event_2025
    ADD CONSTRAINT journey_event_2025_source_system_id_source_key_event_type_o_key UNIQUE (source_system_id, source_key, event_type, occurred_at);

ALTER TABLE ONLY core.journey_event_2026
    ADD CONSTRAINT journey_event_2026_pkey PRIMARY KEY (journey_event_id, occurred_at);

ALTER TABLE ONLY core.journey_event_2026
    ADD CONSTRAINT journey_event_2026_source_system_id_source_key_event_type_o_key UNIQUE (source_system_id, source_key, event_type, occurred_at);

ALTER TABLE ONLY core.journey_event_2027
    ADD CONSTRAINT journey_event_2027_pkey PRIMARY KEY (journey_event_id, occurred_at);

ALTER TABLE ONLY core.journey_event_2027
    ADD CONSTRAINT journey_event_2027_source_system_id_source_key_event_type_o_key UNIQUE (source_system_id, source_key, event_type, occurred_at);

ALTER TABLE ONLY core.journey_event_2028
    ADD CONSTRAINT journey_event_2028_pkey PRIMARY KEY (journey_event_id, occurred_at);

ALTER TABLE ONLY core.journey_event_2028
    ADD CONSTRAINT journey_event_2028_source_system_id_source_key_event_type_o_key UNIQUE (source_system_id, source_key, event_type, occurred_at);

ALTER TABLE ONLY core.journey_event_type
    ADD CONSTRAINT journey_event_type_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.measure_daily
    ADD CONSTRAINT measure_daily_source_identity_id_measure_id_offering_id_mea_key UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date);

ALTER TABLE ONLY core.measure_daily_2025
    ADD CONSTRAINT measure_daily_2025_source_identity_id_measure_id_offering_i_key UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date);

ALTER TABLE ONLY core.measure_daily_2026
    ADD CONSTRAINT measure_daily_2026_source_identity_id_measure_id_offering_i_key UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date);

ALTER TABLE ONLY core.measure_daily_2027
    ADD CONSTRAINT measure_daily_2027_source_identity_id_measure_id_offering_i_key UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date);

ALTER TABLE ONLY core.measure_daily_2028
    ADD CONSTRAINT measure_daily_2028_source_identity_id_measure_id_offering_i_key UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date);

ALTER TABLE ONLY core.measure_definition
    ADD CONSTRAINT measure_definition_code_key UNIQUE (code);

ALTER TABLE ONLY core.measure_definition
    ADD CONSTRAINT measure_definition_pkey PRIMARY KEY (measure_id);

ALTER TABLE ONLY core.norm_class
    ADD CONSTRAINT norm_class_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.norm_deal_stage
    ADD CONSTRAINT norm_deal_stage_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.norm_identity_status
    ADD CONSTRAINT norm_identity_status_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.norm_priority
    ADD CONSTRAINT norm_priority_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.norm_priority
    ADD CONSTRAINT norm_priority_rank_key UNIQUE (rank);

ALTER TABLE ONLY core.norm_severity
    ADD CONSTRAINT norm_severity_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.norm_severity
    ADD CONSTRAINT norm_severity_rank_key UNIQUE (rank);

ALTER TABLE ONLY core.norm_status
    ADD CONSTRAINT norm_status_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.offering
    ADD CONSTRAINT offering_code_key UNIQUE (code);

ALTER TABLE ONLY core.offering
    ADD CONSTRAINT offering_pkey PRIMARY KEY (offering_id);

ALTER TABLE ONLY core.product_family
    ADD CONSTRAINT product_family_code_key UNIQUE (code);

ALTER TABLE ONLY core.product_family
    ADD CONSTRAINT product_family_pkey PRIMARY KEY (product_family_id);

ALTER TABLE ONLY core.product_map
    ADD CONSTRAINT product_map_pkey PRIMARY KEY (source_system_id, source_product);

ALTER TABLE ONLY core.risk_model
    ADD CONSTRAINT risk_model_code_version_key UNIQUE (code, version);

ALTER TABLE ONLY core.risk_model
    ADD CONSTRAINT risk_model_pkey PRIMARY KEY (risk_model_id);

ALTER TABLE ONLY core.shared_key_rule
    ADD CONSTRAINT shared_key_rule_pkey PRIMARY KEY (source_system_a, source_system_b);

ALTER TABLE ONLY core.sku_offering_map
    ADD CONSTRAINT sku_offering_map_pkey PRIMARY KEY (sku_offering_map_id);

ALTER TABLE ONLY core.sku_offering_map
    ADD CONSTRAINT sku_offering_map_sku_id_offering_id_daterange_excl EXCLUDE USING gist (sku_id WITH =, offering_id WITH =, daterange(valid_from, valid_to) WITH &&);

ALTER TABLE ONLY core.sku
    ADD CONSTRAINT sku_pkey PRIMARY KEY (sku_id);

ALTER TABLE ONLY core.sku
    ADD CONSTRAINT sku_source_system_id_sku_code_key UNIQUE (source_system_id, sku_code);

ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_pkey PRIMARY KEY (sla_policy_id);

ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_source_system_id_metric_norm_priority_norm_sever_key UNIQUE NULLS NOT DISTINCT (source_system_id, metric, norm_priority, norm_severity, norm_class, customer_id, precedence, valid_from);

ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_pkey PRIMARY KEY (sold_line_id);

ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.source_cutover
    ADD CONSTRAINT source_cutover_legacy_source_system_id_successor_source_sys_key UNIQUE NULLS NOT DISTINCT (legacy_source_system_id, successor_source_system_id, entity, customer_id);

ALTER TABLE ONLY core.source_cutover
    ADD CONSTRAINT source_cutover_pkey PRIMARY KEY (source_cutover_id);

ALTER TABLE ONLY core.source_identity
    ADD CONSTRAINT source_identity_pkey PRIMARY KEY (source_identity_id);

ALTER TABLE ONLY core.source_identity
    ADD CONSTRAINT source_identity_source_system_id_entity_kind_source_key_key UNIQUE (source_system_id, entity_kind, source_key);

ALTER TABLE ONLY core.source_domain
    ADD CONSTRAINT source_domain_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.source_system
    ADD CONSTRAINT source_system_code_key UNIQUE (code);

ALTER TABLE ONLY core.source_system
    ADD CONSTRAINT source_system_pkey PRIMARY KEY (source_system_id);

ALTER TABLE ONLY core.team
    ADD CONSTRAINT team_code_key UNIQUE (code);

ALTER TABLE ONLY core.team_function
    ADD CONSTRAINT team_function_pkey PRIMARY KEY (code);

ALTER TABLE ONLY core.team
    ADD CONSTRAINT team_pkey PRIMARY KEY (team_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_pkey PRIMARY KEY (ticket_id);

ALTER TABLE ONLY core.ticket_sla_result
    ADD CONSTRAINT ticket_sla_result_pkey PRIMARY KEY (ticket_id, sla_policy_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_source_system_id_source_key_key UNIQUE (source_system_id, source_key);

ALTER TABLE ONLY core.unit_conversion
    ADD CONSTRAINT unit_conversion_coalesce_from_unit_code_to_unit_code_dater_excl EXCLUDE USING gist (COALESCE(offering_id, 0) WITH =, from_unit_code WITH =, to_unit_code WITH =, daterange(valid_from, valid_to) WITH &&);

ALTER TABLE ONLY core.unit_conversion
    ADD CONSTRAINT unit_conversion_pkey PRIMARY KEY (unit_conversion_id);

ALTER TABLE ONLY core.unit
    ADD CONSTRAINT unit_pkey PRIMARY KEY (unit_code);


-- ===========================================================================
-- Primary keys, unique and exclusion constraints: fin
-- ===========================================================================

ALTER TABLE ONLY fin.audit_log
    ADD CONSTRAINT audit_log_pkey PRIMARY KEY (audit_id);

ALTER TABLE ONLY fin.cost_category
    ADD CONSTRAINT cost_category_pkey PRIMARY KEY (code);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_pkey PRIMARY KEY (cost_entry_id);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_submission_id_key UNIQUE (submission_id);

ALTER TABLE ONLY fin.fx_rate
    ADD CONSTRAINT fx_rate_pkey PRIMARY KEY (currency, rate_date);

ALTER TABLE ONLY fin.labor_rate
    ADD CONSTRAINT labor_rate_pkey PRIMARY KEY (labor_rate_id);

ALTER TABLE ONLY fin.labor_rate
    ADD CONSTRAINT labor_rate_team_id_daterange_excl EXCLUDE USING gist (team_id WITH =, daterange(valid_from, valid_to) WITH &&);

ALTER TABLE ONLY fin.sold_line_price
    ADD CONSTRAINT sold_line_price_pkey PRIMARY KEY (sold_line_id);


-- ===========================================================================
-- Primary keys, unique and exclusion constraints: landing
-- ===========================================================================

ALTER TABLE ONLY landing.feed
    ADD CONSTRAINT feed_pkey PRIMARY KEY (feed_id);

ALTER TABLE ONLY landing.feed
    ADD CONSTRAINT feed_source_system_id_entity_key UNIQUE (source_system_id, entity);

ALTER TABLE ONLY landing.full_compare_seen
    ADD CONSTRAINT full_compare_seen_pkey PRIMARY KEY (job_id, source_key);

ALTER TABLE ONLY landing.full_compare_state
    ADD CONSTRAINT full_compare_state_pkey PRIMARY KEY (job_id);

ALTER TABLE ONLY landing.ingest_checkpoint
    ADD CONSTRAINT ingest_checkpoint_pkey PRIMARY KEY (job_id);

ALTER TABLE ONLY landing.ingest_job_batch
    ADD CONSTRAINT ingest_job_batch_job_id_segment_key UNIQUE (job_id, segment);

ALTER TABLE ONLY landing.ingest_job_batch
    ADD CONSTRAINT ingest_job_batch_pkey PRIMARY KEY (load_batch_id);

ALTER TABLE ONLY landing.ingest_job_control
    ADD CONSTRAINT ingest_job_control_pkey PRIMARY KEY (control_id);

ALTER TABLE ONLY landing.ingest_job
    ADD CONSTRAINT ingest_job_pkey PRIMARY KEY (job_id);

ALTER TABLE ONLY landing.load_batch
    ADD CONSTRAINT load_batch_pkey PRIMARY KEY (load_batch_id);

ALTER TABLE ONLY landing.parity_diff
    ADD CONSTRAINT parity_diff_parity_id_left_key_right_key_key UNIQUE NULLS NOT DISTINCT (parity_id, left_key, right_key);

ALTER TABLE ONLY landing.parity_diff
    ADD CONSTRAINT parity_diff_pkey PRIMARY KEY (parity_diff_id);

ALTER TABLE ONLY landing.parity_pair
    ADD CONSTRAINT parity_pair_pkey PRIMARY KEY (parity_id, left_key);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_job_id_key UNIQUE (job_id);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_pkey PRIMARY KEY (parity_id);

ALTER TABLE ONLY landing.parity_slice
    ADD CONSTRAINT parity_slice_pkey PRIMARY KEY (parity_id, slice_no);

ALTER TABLE ONLY landing.rejected_row
    ADD CONSTRAINT rejected_row_pkey PRIMARY KEY (rejected_row_id);

ALTER TABLE ONLY landing.shadow_record
    ADD CONSTRAINT shadow_record_pkey PRIMARY KEY (job_id, source_key);

ALTER TABLE ONLY landing.source_cursor
    ADD CONSTRAINT source_cursor_pkey PRIMARY KEY (source_system_id, entity);

ALTER TABLE ONLY landing.source_record
    ADD CONSTRAINT source_record_pkey PRIMARY KEY (source_record_id, received_at);

ALTER TABLE ONLY landing.source_record_2025
    ADD CONSTRAINT source_record_2025_pkey PRIMARY KEY (source_record_id, received_at);

ALTER TABLE ONLY landing.source_record_2026
    ADD CONSTRAINT source_record_2026_pkey PRIMARY KEY (source_record_id, received_at);

ALTER TABLE ONLY landing.source_record_2027
    ADD CONSTRAINT source_record_2027_pkey PRIMARY KEY (source_record_id, received_at);

ALTER TABLE ONLY landing.source_record_2028
    ADD CONSTRAINT source_record_2028_pkey PRIMARY KEY (source_record_id, received_at);

ALTER TABLE ONLY landing.source_record_current
    ADD CONSTRAINT source_record_current_pkey PRIMARY KEY (source_system_id, entity, source_key);


-- ===========================================================================
-- Primary keys, unique and exclusion constraints: summary
-- ===========================================================================

ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_activity_date_source_system_id_source_identity__key UNIQUE NULLS NOT DISTINCT (activity_date, source_system_id, source_identity_id, offering_id, norm_severity);

ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_pkey PRIMARY KEY (alert_daily_id);

ALTER TABLE ONLY summary.alert_step_daily
    ADD CONSTRAINT alert_step_daily_activity_date_source_system_id_step_kind_a_key UNIQUE NULLS NOT DISTINCT (activity_date, source_system_id, step_kind, automation_job_id, automation_rule_id, outcome);

ALTER TABLE ONLY summary.alert_step_daily
    ADD CONSTRAINT alert_step_daily_pkey PRIMARY KEY (alert_step_daily_id);

ALTER TABLE ONLY summary.customer_offering_daily
    ADD CONSTRAINT customer_offering_daily_pkey PRIMARY KEY (customer_offering_daily_id);

ALTER TABLE ONLY summary.customer_offering_daily
    ADD CONSTRAINT customer_offering_daily_snapshot_date_customer_id_rollup_le_key UNIQUE NULLS NOT DISTINCT (snapshot_date, customer_id, rollup_level, offering_id, unit_code);

ALTER TABLE ONLY summary.customer_risk_daily
    ADD CONSTRAINT customer_risk_daily_pkey PRIMARY KEY (snapshot_date, customer_id, risk_model_id);

ALTER TABLE ONLY summary.day_state
    ADD CONSTRAINT day_state_pkey PRIMARY KEY (summary_table, day);

ALTER TABLE ONLY summary.rebuild_queue
    ADD CONSTRAINT rebuild_queue_pkey PRIMARY KEY (rebuild_id);

ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_activity_date_source_system_id_source_identity_key UNIQUE NULLS NOT DISTINCT (activity_date, source_system_id, source_identity_id, offering_id, norm_class, norm_severity);

ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_pkey PRIMARY KEY (ticket_daily_id);


-- ===========================================================================
-- Indexes: core
-- ===========================================================================

CREATE INDEX alert_no_ticket_idx ON ONLY core.alert USING btree (disposition_at) WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL));

CREATE INDEX alert_2025_disposition_at_idx ON core.alert_2025 USING btree (disposition_at) WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL));

CREATE INDEX alert_rule_idx ON ONLY core.alert USING btree (disposition_rule_id, received_at) WHERE (disposition_rule_id IS NOT NULL);

CREATE INDEX alert_2025_disposition_rule_id_received_at_idx ON core.alert_2025 USING btree (disposition_rule_id, received_at) WHERE (disposition_rule_id IS NOT NULL);

CREATE INDEX alert_received_brin ON ONLY core.alert USING brin (received_at);

CREATE INDEX alert_2025_received_at_idx ON core.alert_2025 USING brin (received_at);

CREATE INDEX alert_pending_idx ON ONLY core.alert USING btree (received_at) WHERE (disposition = 'pending'::text);

CREATE INDEX alert_2025_received_at_idx1 ON core.alert_2025 USING btree (received_at) WHERE (disposition = 'pending'::text);

CREATE INDEX alert_identity_idx ON ONLY core.alert USING btree (source_identity_id, received_at DESC);

CREATE INDEX alert_2025_source_identity_id_received_at_idx ON core.alert_2025 USING btree (source_identity_id, received_at DESC);

CREATE INDEX alert_ticket_idx ON ONLY core.alert USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX alert_2025_ticket_id_idx ON core.alert_2025 USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX alert_2026_disposition_at_idx ON core.alert_2026 USING btree (disposition_at) WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL));

CREATE INDEX alert_2026_disposition_rule_id_received_at_idx ON core.alert_2026 USING btree (disposition_rule_id, received_at) WHERE (disposition_rule_id IS NOT NULL);

CREATE INDEX alert_2026_received_at_idx ON core.alert_2026 USING brin (received_at);

CREATE INDEX alert_2026_received_at_idx1 ON core.alert_2026 USING btree (received_at) WHERE (disposition = 'pending'::text);

CREATE INDEX alert_2026_source_identity_id_received_at_idx ON core.alert_2026 USING btree (source_identity_id, received_at DESC);

CREATE INDEX alert_2026_ticket_id_idx ON core.alert_2026 USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX alert_2027_disposition_at_idx ON core.alert_2027 USING btree (disposition_at) WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL));

CREATE INDEX alert_2027_disposition_rule_id_received_at_idx ON core.alert_2027 USING btree (disposition_rule_id, received_at) WHERE (disposition_rule_id IS NOT NULL);

CREATE INDEX alert_2027_received_at_idx ON core.alert_2027 USING brin (received_at);

CREATE INDEX alert_2027_received_at_idx1 ON core.alert_2027 USING btree (received_at) WHERE (disposition = 'pending'::text);

CREATE INDEX alert_2027_source_identity_id_received_at_idx ON core.alert_2027 USING btree (source_identity_id, received_at DESC);

CREATE INDEX alert_2027_ticket_id_idx ON core.alert_2027 USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX alert_2028_disposition_at_idx ON core.alert_2028 USING btree (disposition_at) WHERE ((disposition = 'handed_to_person'::text) AND (ticket_id IS NULL));

CREATE INDEX alert_2028_disposition_rule_id_received_at_idx ON core.alert_2028 USING btree (disposition_rule_id, received_at) WHERE (disposition_rule_id IS NOT NULL);

CREATE INDEX alert_2028_received_at_idx ON core.alert_2028 USING brin (received_at);

CREATE INDEX alert_2028_received_at_idx1 ON core.alert_2028 USING btree (received_at) WHERE (disposition = 'pending'::text);

CREATE INDEX alert_2028_source_identity_id_received_at_idx ON core.alert_2028 USING btree (source_identity_id, received_at DESC);

CREATE INDEX alert_2028_ticket_id_idx ON core.alert_2028 USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX alert_step_received_brin ON ONLY core.alert_step USING brin (alert_received_at);

CREATE INDEX alert_step_2025_alert_received_at_idx ON core.alert_step_2025 USING brin (alert_received_at);

CREATE INDEX alert_step_2026_alert_received_at_idx ON core.alert_step_2026 USING brin (alert_received_at);

CREATE INDEX alert_step_2027_alert_received_at_idx ON core.alert_step_2027 USING brin (alert_received_at);

CREATE INDEX alert_step_2028_alert_received_at_idx ON core.alert_step_2028 USING brin (alert_received_at);

CREATE INDEX assignee_team_idx ON core.assignee USING btree (team_id);

CREATE INDEX audit_log_row_idx ON core.audit_log USING btree (table_name, row_pk, at DESC);

CREATE INDEX automation_rule_identity_idx ON core.automation_rule USING btree (source_identity_id) WHERE (source_identity_id IS NOT NULL);

CREATE INDEX automation_rule_migrated_idx ON core.automation_rule USING btree (migrated_from_rule_id) WHERE (migrated_from_rule_id IS NOT NULL);

CREATE INDEX customer_lifecycle_idx ON core.customer USING btree (lifecycle_status);

CREATE INDEX customer_merged_idx ON core.customer USING btree (merged_into_customer_id) WHERE (merged_into_customer_id IS NOT NULL);

CREATE INDEX customer_name_trgm_idx ON core.customer USING gin (display_name public.gin_trgm_ops);

CREATE INDEX customer_override_parent_idx ON core.customer USING btree (override_parent_customer_id) WHERE (override_parent_customer_id IS NOT NULL);

CREATE INDEX customer_parent_idx ON core.customer USING btree (parent_customer_id) WHERE (parent_customer_id IS NOT NULL);

CREATE INDEX customer_source_parent_idx ON core.customer USING btree (source_parent_customer_id) WHERE (source_parent_customer_id IS NOT NULL);

CREATE INDEX cutover_identity_window_identity_idx ON core.cutover_identity_window USING btree (source_identity_id, entity);

CREATE INDEX deal_identity_idx ON core.deal USING btree (source_identity_id, close_date);

CREATE INDEX deal_offering_override_offering_idx ON core.deal_offering_override USING btree (offering_id);

CREATE INDEX deal_parent_idx ON core.deal USING btree (parent_deal_id) WHERE (parent_deal_id IS NOT NULL);

CREATE INDEX deal_renews_idx ON core.deal USING btree (renews_deal_id) WHERE (renews_deal_id IS NOT NULL);

CREATE INDEX health_finding_identity_idx ON core.health_finding USING btree (source_identity_id, detected_at DESC);

CREATE UNIQUE INDEX health_finding_migrated_uq ON core.health_finding USING btree (migrated_from_finding_id) WHERE (migrated_from_finding_id IS NOT NULL);

CREATE INDEX health_finding_offering_idx ON core.health_finding USING btree (offering_id) WHERE (offering_id IS NOT NULL);

CREATE INDEX health_finding_status_idx ON core.health_finding USING btree (norm_status, norm_severity, detected_at);

CREATE INDEX health_finding_ticket_idx ON core.health_finding USING btree (ticket_id) WHERE (ticket_id IS NOT NULL);

CREATE INDEX identity_allocation_customer_idx ON core.identity_allocation USING btree (customer_id);

CREATE INDEX identity_allocation_identity_idx ON core.identity_allocation USING btree (source_identity_id, valid_from);

CREATE INDEX identity_link_customer_idx ON core.identity_link USING btree (customer_id) WHERE (link_status = 'confirmed'::text);

CREATE INDEX identity_link_identity_idx ON core.identity_link USING btree (source_identity_id, valid_to DESC) WHERE (link_status = 'confirmed'::text);

CREATE UNIQUE INDEX identity_link_open_proposal_uq ON core.identity_link USING btree (source_identity_id, customer_id) WHERE ((link_status = 'proposed'::text) AND (valid_to IS NULL));

CREATE INDEX identity_link_queue_idx ON core.identity_link USING btree (confidence DESC, identity_link_id) WHERE (link_status = 'proposed'::text);

CREATE INDEX identity_xref_ref_idx ON core.identity_xref USING btree (ref_identity_id) WHERE (ref_identity_id IS NOT NULL);

CREATE INDEX identity_xref_unresolved_idx ON core.identity_xref USING btree (ref_source_system_id, lower(ref_source_key)) WHERE (ref_identity_id IS NULL);

CREATE INDEX journey_event_type_idx ON ONLY core.journey_event USING btree (event_type, occurred_at);

CREATE INDEX journey_event_2025_event_type_occurred_at_idx ON core.journey_event_2025 USING btree (event_type, occurred_at);

CREATE INDEX journey_event_occurred_brin ON ONLY core.journey_event USING brin (occurred_at);

CREATE INDEX journey_event_2025_occurred_at_idx ON core.journey_event_2025 USING brin (occurred_at);

CREATE INDEX journey_event_identity_idx ON ONLY core.journey_event USING btree (source_identity_id, occurred_at DESC);

CREATE INDEX journey_event_2025_source_identity_id_occurred_at_idx ON core.journey_event_2025 USING btree (source_identity_id, occurred_at DESC);

CREATE INDEX journey_event_2026_event_type_occurred_at_idx ON core.journey_event_2026 USING btree (event_type, occurred_at);

CREATE INDEX journey_event_2026_occurred_at_idx ON core.journey_event_2026 USING brin (occurred_at);

CREATE INDEX journey_event_2026_source_identity_id_occurred_at_idx ON core.journey_event_2026 USING btree (source_identity_id, occurred_at DESC);

CREATE INDEX journey_event_2027_event_type_occurred_at_idx ON core.journey_event_2027 USING btree (event_type, occurred_at);

CREATE INDEX journey_event_2027_occurred_at_idx ON core.journey_event_2027 USING brin (occurred_at);

CREATE INDEX journey_event_2027_source_identity_id_occurred_at_idx ON core.journey_event_2027 USING btree (source_identity_id, occurred_at DESC);

CREATE INDEX journey_event_2028_event_type_occurred_at_idx ON core.journey_event_2028 USING btree (event_type, occurred_at);

CREATE INDEX journey_event_2028_occurred_at_idx ON core.journey_event_2028 USING brin (occurred_at);

CREATE INDEX journey_event_2028_source_identity_id_occurred_at_idx ON core.journey_event_2028 USING btree (source_identity_id, occurred_at DESC);

CREATE INDEX measure_daily_measure_idx ON ONLY core.measure_daily USING btree (measure_id, measure_date);

CREATE INDEX measure_daily_2025_measure_id_measure_date_idx ON core.measure_daily_2025 USING btree (measure_id, measure_date);

CREATE INDEX measure_daily_2026_measure_id_measure_date_idx ON core.measure_daily_2026 USING btree (measure_id, measure_date);

CREATE INDEX measure_daily_2027_measure_id_measure_date_idx ON core.measure_daily_2027 USING btree (measure_id, measure_date);

CREATE INDEX measure_daily_2028_measure_id_measure_date_idx ON core.measure_daily_2028 USING btree (measure_id, measure_date);

CREATE INDEX measure_definition_source_idx ON core.measure_definition USING btree (source_system_id);

CREATE INDEX measure_definition_supersedes_idx ON core.measure_definition USING btree (supersedes_measure_id) WHERE (supersedes_measure_id IS NOT NULL);

CREATE INDEX offering_family_idx ON core.offering USING btree (product_family_id);

CREATE INDEX product_map_offering_idx ON core.product_map USING btree (offering_id) WHERE (offering_id IS NOT NULL);

CREATE INDEX product_map_unmapped_idx ON core.product_map USING btree (first_seen_at) WHERE (map_status = 'unmapped'::text);

CREATE UNIQUE INDEX risk_model_current_uq ON core.risk_model USING btree (code) WHERE is_current;

CREATE INDEX shared_key_rule_b_idx ON core.shared_key_rule USING btree (source_system_b);

CREATE INDEX sku_offering_map_offering_idx ON core.sku_offering_map USING btree (offering_id);

CREATE INDEX sku_replaced_by_idx ON core.sku USING btree (replaced_by_sku_id) WHERE (replaced_by_sku_id IS NOT NULL);

CREATE INDEX sla_policy_customer_idx ON core.sla_policy USING btree (customer_id) WHERE (customer_id IS NOT NULL);

CREATE INDEX sold_line_deal_idx ON core.sold_line USING btree (deal_id);

CREATE INDEX sold_line_sku_idx ON core.sold_line USING btree (sku_id);

CREATE INDEX sold_line_term_idx ON core.sold_line USING btree (end_date, start_date);

CREATE INDEX source_cutover_customer_idx ON core.source_cutover USING btree (customer_id) WHERE (customer_id IS NOT NULL);

CREATE INDEX source_cutover_successor_idx ON core.source_cutover USING btree (successor_source_system_id);

CREATE INDEX source_identity_key_idx ON core.source_identity USING btree (lower(source_key));

CREATE INDEX source_identity_name_trgm_idx ON core.source_identity USING gin (source_name public.gin_trgm_ops) WHERE (entity_kind <> 'lead'::text);

CREATE INDEX source_identity_sfkey_idx ON core.source_identity USING btree (lower(core.sf_id18(source_key)));

CREATE INDEX source_system_successor_idx ON core.source_system USING btree (successor_source_system_id) WHERE (successor_source_system_id IS NOT NULL);

CREATE INDEX ticket_assignee_idx ON core.ticket USING btree (assignee_id, opened_at DESC);

CREATE INDEX ticket_audit_mode_idx ON core.ticket USING btree (opened_at) WHERE is_audit_mode;

-- The later members of a migration chain, found by the root. The root itself has depth 0 and is read by its
-- primary key, so the index holds only the migrated tickets (about one row in ten).
CREATE INDEX ticket_chain_idx ON core.ticket USING btree (chain_root_ticket_id) WHERE (chain_depth > 0);

CREATE INDEX ticket_identity_opened_idx ON core.ticket USING btree (source_identity_id, opened_at DESC, ticket_id DESC);

-- A legacy ticket has at most one successor.
CREATE UNIQUE INDEX ticket_migrated_from_uq ON core.ticket USING btree (migrated_from_ticket_id) WHERE (migrated_from_ticket_id IS NOT NULL);

CREATE INDEX ticket_number_idx ON core.ticket USING btree (lower(source_number));

CREATE INDEX ticket_offering_idx ON core.ticket USING btree (offering_id, opened_at DESC);

CREATE INDEX ticket_opened_idx ON core.ticket USING btree (opened_at);

CREATE INDEX ticket_parent_idx ON core.ticket USING btree (parent_ticket_id) WHERE (parent_ticket_id IS NOT NULL);

CREATE INDEX ticket_resolved_idx ON core.ticket USING btree (resolved_at) WHERE (resolved_at IS NOT NULL);

CREATE INDEX ticket_sla_result_policy_idx ON core.ticket_sla_result USING btree (sla_policy_id, met);

CREATE INDEX ticket_status_idx ON core.ticket USING btree (norm_status, norm_severity, opened_at);

CREATE INDEX ticket_team_idx ON core.ticket USING btree (team_id, opened_at DESC);

CREATE INDEX ticket_updated_idx ON core.ticket USING btree (updated_at);


-- ===========================================================================
-- Indexes: fin
-- ===========================================================================

CREATE INDEX cost_entry_category_idx ON fin.cost_entry USING btree (cost_category, period_start);

CREATE INDEX cost_entry_customer_idx ON fin.cost_entry USING btree (customer_id, period_start) WHERE (customer_id IS NOT NULL);

CREATE INDEX cost_entry_family_idx ON fin.cost_entry USING btree (product_family_id) WHERE (product_family_id IS NOT NULL);

CREATE INDEX cost_entry_offering_idx ON fin.cost_entry USING btree (offering_id) WHERE (offering_id IS NOT NULL);

CREATE INDEX cost_entry_period_idx ON fin.cost_entry USING btree (period_start, period_end) WHERE (NOT is_superseded);

CREATE UNIQUE INDEX cost_entry_supersedes_uq ON fin.cost_entry USING btree (supersedes_entry_id) WHERE (supersedes_entry_id IS NOT NULL);

CREATE INDEX cost_entry_team_idx ON fin.cost_entry USING btree (team_id) WHERE (team_id IS NOT NULL);

CREATE INDEX fin_audit_log_row_idx ON fin.audit_log USING btree (table_name, row_pk, at DESC);


-- ===========================================================================
-- Indexes: landing
-- ===========================================================================

CREATE INDEX feed_owner_team_idx ON landing.feed USING btree (owner_team_id) WHERE (owner_team_id IS NOT NULL);

-- One active job per feed and lane: enforces coalescing and stops the scheduler double-queuing.
CREATE UNIQUE INDEX ingest_job_active_uq ON landing.ingest_job USING btree (source_system_id, entity, lane) WHERE (status = ANY (ARRAY['queued'::text, 'running'::text, 'paused'::text]));

-- Worker claim, any source: queued and due, highest priority first, oldest first (the claim's
-- anchor row: ORDER BY priority DESC, not_before, job_id in cem.ingestion.jobs._CLAIM).
CREATE INDEX ingest_job_claim_idx ON landing.ingest_job USING btree (priority DESC, not_before, job_id) WHERE (status = 'queued'::text);

-- Worker claim of a bundle: queued jobs of one source system.
CREATE INDEX ingest_job_claim_source_idx ON landing.ingest_job USING btree (source_system_id, priority DESC, not_before, job_id) WHERE (status = 'queued'::text);

-- Everything one person did, newest first (audit questions).
CREATE INDEX ingest_job_control_actor_idx ON landing.ingest_job_control USING btree (actor, at DESC);

-- A job's control history in order (API job detail, audits).
CREATE INDEX ingest_job_control_job_idx ON landing.ingest_job_control USING btree (job_id, at, control_id);

-- The API list without a status filter (PG17 has no skip scan, so the indexes above cannot serve
-- it): all jobs, one kind, or one source system, newest first.
CREATE INDEX ingest_job_created_idx ON landing.ingest_job USING btree (created_at DESC, job_id DESC);

-- The retry hold-off probe (cem.ingestion.jobs._FEED_STATES) reads a feed's newest DELTA jobs
-- (lane = 'delta'). ingest_job_feed_idx also holds the backfill, shadow and parity jobs, which are
-- kept forever and can outnumber the delta ones, so a LIMIT 16 over it can walk past many of them.
-- This partial index holds only the delta lane: the probe reads at most RECENT_JOBS entries.
CREATE INDEX ingest_job_feed_delta_idx ON landing.ingest_job USING btree (source_system_id, entity, created_at DESC, job_id DESC) WHERE (lane = 'delta'::text);

-- Job history of a feed, newest first (API list, scheduler "last run" checks). Also serves the feed FK.
CREATE INDEX ingest_job_feed_idx ON landing.ingest_job USING btree (source_system_id, entity, created_at DESC, job_id DESC);

CREATE INDEX ingest_job_kind_idx ON landing.ingest_job USING btree (kind, created_at DESC, job_id DESC);

-- Lease recovery: the running jobs (few), filtered on lease_until. lease_until is not indexed, so a
-- heartbeat that only moves it is a HOT update.
CREATE INDEX ingest_job_lease_idx ON landing.ingest_job USING btree (job_id) WHERE (status = 'running'::text);

-- Shadow jobs whose hashes are still held, oldest finished first (shadow purge).
CREATE INDEX ingest_job_shadow_purge_idx ON landing.ingest_job USING btree (finished_at, job_id) WHERE ((kind = 'shadow'::text) AND (finished_at IS NOT NULL) AND (shadow_purged_at IS NULL));

CREATE INDEX ingest_job_source_idx ON landing.ingest_job USING btree (source_system_id, created_at DESC, job_id DESC);

-- All jobs newest first with a status filter (API list, status summary). Not partial: the API list
-- filters on any status, terminal ones included.
CREATE INDEX ingest_job_status_idx ON landing.ingest_job USING btree (status, created_at DESC, job_id DESC);

CREATE INDEX load_batch_failed_idx ON landing.load_batch USING btree (source_system_id, entity, started_at DESC) WHERE (status = 'failed'::text);

CREATE INDEX load_batch_last_success_idx ON landing.load_batch USING btree (source_system_id, entity, finished_at DESC NULLS LAST) WHERE ((status = 'succeeded'::text) AND (load_kind <> 'backfill'::text));

CREATE INDEX load_batch_running_idx ON landing.load_batch USING btree (source_system_id, entity, started_at DESC) WHERE (status = 'running'::text);

CREATE INDEX load_batch_source_idx ON landing.load_batch USING btree (source_system_id, entity, started_at DESC);

CREATE INDEX load_batch_success_idx ON landing.load_batch USING btree (source_system_id, entity, finished_at DESC NULLS LAST) WHERE (status = 'succeeded'::text);

-- Diffs of one run, paged by id, optionally filtered by kind.
CREATE INDEX parity_diff_page_idx ON landing.parity_diff USING btree (parity_id, diff_kind, parity_diff_id);

-- A key map must be one-to-one: two left keys mapped to one right key are refused here. Also serves
-- the compare slices, which are right-key ranges (a range scan of this index per slice).
CREATE UNIQUE INDEX parity_pair_right_uq ON landing.parity_pair USING btree (parity_id, right_key) WHERE (right_key IS NOT NULL);

-- Left keys the map has no right key for (all missing_right), sliced in left-key ranges.
CREATE INDEX parity_pair_unmapped_idx ON landing.parity_pair USING btree (parity_id, left_key) WHERE (right_key IS NULL);

-- Parity history between two feeds, newest first. Also serves the left feed FK.
CREATE INDEX parity_run_feeds_idx ON landing.parity_run USING btree (left_source_system_id, left_entity, right_source_system_id, right_entity, started_at DESC);

CREATE INDEX parity_run_left_shadow_idx ON landing.parity_run USING btree (left_shadow_job_id) WHERE (left_shadow_job_id IS NOT NULL);

CREATE INDEX parity_run_right_feed_idx ON landing.parity_run USING btree (right_source_system_id, right_entity);

CREATE INDEX parity_run_right_shadow_idx ON landing.parity_run USING btree (right_shadow_job_id) WHERE (right_shadow_job_id IS NOT NULL);

CREATE INDEX rejected_row_batch_idx ON landing.rejected_row USING btree (load_batch_id) WHERE (load_batch_id IS NOT NULL);

CREATE INDEX rejected_row_open_idx ON landing.rejected_row USING btree (source_system_id, entity, rejected_at) WHERE (resolved_at IS NULL);

-- At most one open row per key and reason. The code relies on the index (its upsert names these
-- columns and this predicate), and its prefilter (which rows are already open) is limited to the page's own keys.
CREATE UNIQUE INDEX rejected_row_open_key_idx ON landing.rejected_row USING btree (source_system_id, entity, source_key, md5(reason)) WHERE ((resolved_at IS NULL) AND (source_key ~ '[^\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]'::text) AND (octet_length(source_key) <= 2048));


-- ===========================================================================
-- Comments: landing
-- ===========================================================================

COMMENT ON INDEX landing.rejected_row_open_key_idx IS 'One open rejected row per source key and reason (md5 of the reason: reasons are unbounded)';


-- ===========================================================================
-- Indexes: landing
-- ===========================================================================

CREATE INDEX source_record_batch_idx ON ONLY landing.source_record USING btree (load_batch_id);

CREATE INDEX source_record_2025_load_batch_id_idx ON landing.source_record_2025 USING btree (load_batch_id);

CREATE INDEX source_record_received_brin ON ONLY landing.source_record USING brin (received_at);

CREATE INDEX source_record_2025_received_at_idx ON landing.source_record_2025 USING brin (received_at);

CREATE INDEX source_record_key_idx ON ONLY landing.source_record USING btree (source_system_id, entity, source_key, received_at DESC);

CREATE INDEX source_record_2025_source_system_id_entity_source_key_recei_idx ON landing.source_record_2025 USING btree (source_system_id, entity, source_key, received_at DESC);

CREATE INDEX source_record_2026_load_batch_id_idx ON landing.source_record_2026 USING btree (load_batch_id);

CREATE INDEX source_record_2026_received_at_idx ON landing.source_record_2026 USING brin (received_at);

CREATE INDEX source_record_2026_source_system_id_entity_source_key_recei_idx ON landing.source_record_2026 USING btree (source_system_id, entity, source_key, received_at DESC);

CREATE INDEX source_record_2027_load_batch_id_idx ON landing.source_record_2027 USING btree (load_batch_id);

CREATE INDEX source_record_2027_received_at_idx ON landing.source_record_2027 USING brin (received_at);

CREATE INDEX source_record_2027_source_system_id_entity_source_key_recei_idx ON landing.source_record_2027 USING btree (source_system_id, entity, source_key, received_at DESC);

CREATE INDEX source_record_2028_load_batch_id_idx ON landing.source_record_2028 USING btree (load_batch_id);

CREATE INDEX source_record_2028_received_at_idx ON landing.source_record_2028 USING brin (received_at);

CREATE INDEX source_record_2028_source_system_id_entity_source_key_recei_idx ON landing.source_record_2028 USING btree (source_system_id, entity, source_key, received_at DESC);


-- ===========================================================================
-- Indexes: summary
-- ===========================================================================

CREATE INDEX alert_daily_identity_idx ON summary.alert_daily USING btree (source_identity_id, activity_date);

CREATE INDEX alert_step_daily_job_idx ON summary.alert_step_daily USING btree (automation_job_id, activity_date) WHERE (automation_job_id IS NOT NULL);

CREATE INDEX alert_step_daily_rule_idx ON summary.alert_step_daily USING btree (automation_rule_id, activity_date) WHERE (automation_rule_id IS NOT NULL);

CREATE INDEX customer_offering_daily_customer_idx ON summary.customer_offering_daily USING btree (customer_id, snapshot_date);

CREATE INDEX customer_offering_daily_overage_idx ON summary.customer_offering_daily USING btree (snapshot_date, rollup_level, overage_quantity DESC) WHERE (overage_quantity > (0)::numeric);

CREATE INDEX customer_risk_daily_customer_idx ON summary.customer_risk_daily USING btree (customer_id, snapshot_date);

CREATE INDEX customer_risk_daily_rank_idx ON summary.customer_risk_daily USING btree (snapshot_date, risk_model_id, score DESC);

CREATE INDEX rebuild_queue_customer_idx ON summary.rebuild_queue USING btree (customer_id, queued_xid) WHERE ((processed_at IS NULL) AND (customer_id IS NOT NULL));

CREATE INDEX rebuild_queue_done_idx ON summary.rebuild_queue USING btree (processed_at) WHERE (processed_at IS NOT NULL);

CREATE INDEX rebuild_queue_identity_idx ON summary.rebuild_queue USING btree (source_identity_id, queued_xid) WHERE ((processed_at IS NULL) AND (source_identity_id IS NOT NULL));

CREATE INDEX rebuild_queue_open_idx ON summary.rebuild_queue USING btree (requested_at) WHERE (processed_at IS NULL);

CREATE INDEX rebuild_queue_scope_day_idx ON summary.rebuild_queue USING btree (scope, queued_xid, from_day) WHERE (processed_at IS NULL);

CREATE INDEX ticket_daily_identity_idx ON summary.ticket_daily USING btree (source_identity_id, activity_date);


-- ===========================================================================
-- Index partition attachments: core
-- ===========================================================================

ALTER INDEX core.alert_no_ticket_idx ATTACH PARTITION core.alert_2025_disposition_at_idx;

ALTER INDEX core.alert_rule_idx ATTACH PARTITION core.alert_2025_disposition_rule_id_received_at_idx;

ALTER INDEX core.alert_pkey ATTACH PARTITION core.alert_2025_pkey;

ALTER INDEX core.alert_received_brin ATTACH PARTITION core.alert_2025_received_at_idx;

ALTER INDEX core.alert_pending_idx ATTACH PARTITION core.alert_2025_received_at_idx1;

ALTER INDEX core.alert_identity_idx ATTACH PARTITION core.alert_2025_source_identity_id_received_at_idx;

ALTER INDEX core.alert_source_system_id_source_key_received_at_key ATTACH PARTITION core.alert_2025_source_system_id_source_key_received_at_key;

ALTER INDEX core.alert_ticket_idx ATTACH PARTITION core.alert_2025_ticket_id_idx;

ALTER INDEX core.alert_no_ticket_idx ATTACH PARTITION core.alert_2026_disposition_at_idx;

ALTER INDEX core.alert_rule_idx ATTACH PARTITION core.alert_2026_disposition_rule_id_received_at_idx;

ALTER INDEX core.alert_pkey ATTACH PARTITION core.alert_2026_pkey;

ALTER INDEX core.alert_received_brin ATTACH PARTITION core.alert_2026_received_at_idx;

ALTER INDEX core.alert_pending_idx ATTACH PARTITION core.alert_2026_received_at_idx1;

ALTER INDEX core.alert_identity_idx ATTACH PARTITION core.alert_2026_source_identity_id_received_at_idx;

ALTER INDEX core.alert_source_system_id_source_key_received_at_key ATTACH PARTITION core.alert_2026_source_system_id_source_key_received_at_key;

ALTER INDEX core.alert_ticket_idx ATTACH PARTITION core.alert_2026_ticket_id_idx;

ALTER INDEX core.alert_no_ticket_idx ATTACH PARTITION core.alert_2027_disposition_at_idx;

ALTER INDEX core.alert_rule_idx ATTACH PARTITION core.alert_2027_disposition_rule_id_received_at_idx;

ALTER INDEX core.alert_pkey ATTACH PARTITION core.alert_2027_pkey;

ALTER INDEX core.alert_received_brin ATTACH PARTITION core.alert_2027_received_at_idx;

ALTER INDEX core.alert_pending_idx ATTACH PARTITION core.alert_2027_received_at_idx1;

ALTER INDEX core.alert_identity_idx ATTACH PARTITION core.alert_2027_source_identity_id_received_at_idx;

ALTER INDEX core.alert_source_system_id_source_key_received_at_key ATTACH PARTITION core.alert_2027_source_system_id_source_key_received_at_key;

ALTER INDEX core.alert_ticket_idx ATTACH PARTITION core.alert_2027_ticket_id_idx;

ALTER INDEX core.alert_no_ticket_idx ATTACH PARTITION core.alert_2028_disposition_at_idx;

ALTER INDEX core.alert_rule_idx ATTACH PARTITION core.alert_2028_disposition_rule_id_received_at_idx;

ALTER INDEX core.alert_pkey ATTACH PARTITION core.alert_2028_pkey;

ALTER INDEX core.alert_received_brin ATTACH PARTITION core.alert_2028_received_at_idx;

ALTER INDEX core.alert_pending_idx ATTACH PARTITION core.alert_2028_received_at_idx1;

ALTER INDEX core.alert_identity_idx ATTACH PARTITION core.alert_2028_source_identity_id_received_at_idx;

ALTER INDEX core.alert_source_system_id_source_key_received_at_key ATTACH PARTITION core.alert_2028_source_system_id_source_key_received_at_key;

ALTER INDEX core.alert_ticket_idx ATTACH PARTITION core.alert_2028_ticket_id_idx;

ALTER INDEX core.alert_step_alert_id_alert_received_at_step_seq_key ATTACH PARTITION core.alert_step_2025_alert_id_alert_received_at_step_seq_key;

ALTER INDEX core.alert_step_received_brin ATTACH PARTITION core.alert_step_2025_alert_received_at_idx;

ALTER INDEX core.alert_step_pkey ATTACH PARTITION core.alert_step_2025_pkey;

ALTER INDEX core.alert_step_alert_id_alert_received_at_step_seq_key ATTACH PARTITION core.alert_step_2026_alert_id_alert_received_at_step_seq_key;

ALTER INDEX core.alert_step_received_brin ATTACH PARTITION core.alert_step_2026_alert_received_at_idx;

ALTER INDEX core.alert_step_pkey ATTACH PARTITION core.alert_step_2026_pkey;

ALTER INDEX core.alert_step_alert_id_alert_received_at_step_seq_key ATTACH PARTITION core.alert_step_2027_alert_id_alert_received_at_step_seq_key;

ALTER INDEX core.alert_step_received_brin ATTACH PARTITION core.alert_step_2027_alert_received_at_idx;

ALTER INDEX core.alert_step_pkey ATTACH PARTITION core.alert_step_2027_pkey;

ALTER INDEX core.alert_step_alert_id_alert_received_at_step_seq_key ATTACH PARTITION core.alert_step_2028_alert_id_alert_received_at_step_seq_key;

ALTER INDEX core.alert_step_received_brin ATTACH PARTITION core.alert_step_2028_alert_received_at_idx;

ALTER INDEX core.alert_step_pkey ATTACH PARTITION core.alert_step_2028_pkey;

ALTER INDEX core.journey_event_type_idx ATTACH PARTITION core.journey_event_2025_event_type_occurred_at_idx;

ALTER INDEX core.journey_event_occurred_brin ATTACH PARTITION core.journey_event_2025_occurred_at_idx;

ALTER INDEX core.journey_event_pkey ATTACH PARTITION core.journey_event_2025_pkey;

ALTER INDEX core.journey_event_identity_idx ATTACH PARTITION core.journey_event_2025_source_identity_id_occurred_at_idx;

ALTER INDEX core.journey_event_source_system_id_source_key_event_type_occurr_key ATTACH PARTITION core.journey_event_2025_source_system_id_source_key_event_type_o_key;

ALTER INDEX core.journey_event_type_idx ATTACH PARTITION core.journey_event_2026_event_type_occurred_at_idx;

ALTER INDEX core.journey_event_occurred_brin ATTACH PARTITION core.journey_event_2026_occurred_at_idx;

ALTER INDEX core.journey_event_pkey ATTACH PARTITION core.journey_event_2026_pkey;

ALTER INDEX core.journey_event_identity_idx ATTACH PARTITION core.journey_event_2026_source_identity_id_occurred_at_idx;

ALTER INDEX core.journey_event_source_system_id_source_key_event_type_occurr_key ATTACH PARTITION core.journey_event_2026_source_system_id_source_key_event_type_o_key;

ALTER INDEX core.journey_event_type_idx ATTACH PARTITION core.journey_event_2027_event_type_occurred_at_idx;

ALTER INDEX core.journey_event_occurred_brin ATTACH PARTITION core.journey_event_2027_occurred_at_idx;

ALTER INDEX core.journey_event_pkey ATTACH PARTITION core.journey_event_2027_pkey;

ALTER INDEX core.journey_event_identity_idx ATTACH PARTITION core.journey_event_2027_source_identity_id_occurred_at_idx;

ALTER INDEX core.journey_event_source_system_id_source_key_event_type_occurr_key ATTACH PARTITION core.journey_event_2027_source_system_id_source_key_event_type_o_key;

ALTER INDEX core.journey_event_type_idx ATTACH PARTITION core.journey_event_2028_event_type_occurred_at_idx;

ALTER INDEX core.journey_event_occurred_brin ATTACH PARTITION core.journey_event_2028_occurred_at_idx;

ALTER INDEX core.journey_event_pkey ATTACH PARTITION core.journey_event_2028_pkey;

ALTER INDEX core.journey_event_identity_idx ATTACH PARTITION core.journey_event_2028_source_identity_id_occurred_at_idx;

ALTER INDEX core.journey_event_source_system_id_source_key_event_type_occurr_key ATTACH PARTITION core.journey_event_2028_source_system_id_source_key_event_type_o_key;

ALTER INDEX core.measure_daily_measure_idx ATTACH PARTITION core.measure_daily_2025_measure_id_measure_date_idx;

ALTER INDEX core.measure_daily_source_identity_id_measure_id_offering_id_mea_key ATTACH PARTITION core.measure_daily_2025_source_identity_id_measure_id_offering_i_key;

ALTER INDEX core.measure_daily_measure_idx ATTACH PARTITION core.measure_daily_2026_measure_id_measure_date_idx;

ALTER INDEX core.measure_daily_source_identity_id_measure_id_offering_id_mea_key ATTACH PARTITION core.measure_daily_2026_source_identity_id_measure_id_offering_i_key;

ALTER INDEX core.measure_daily_measure_idx ATTACH PARTITION core.measure_daily_2027_measure_id_measure_date_idx;

ALTER INDEX core.measure_daily_source_identity_id_measure_id_offering_id_mea_key ATTACH PARTITION core.measure_daily_2027_source_identity_id_measure_id_offering_i_key;

ALTER INDEX core.measure_daily_measure_idx ATTACH PARTITION core.measure_daily_2028_measure_id_measure_date_idx;

ALTER INDEX core.measure_daily_source_identity_id_measure_id_offering_id_mea_key ATTACH PARTITION core.measure_daily_2028_source_identity_id_measure_id_offering_i_key;


-- ===========================================================================
-- Index partition attachments: landing
-- ===========================================================================

ALTER INDEX landing.source_record_batch_idx ATTACH PARTITION landing.source_record_2025_load_batch_id_idx;

ALTER INDEX landing.source_record_pkey ATTACH PARTITION landing.source_record_2025_pkey;

ALTER INDEX landing.source_record_received_brin ATTACH PARTITION landing.source_record_2025_received_at_idx;

ALTER INDEX landing.source_record_key_idx ATTACH PARTITION landing.source_record_2025_source_system_id_entity_source_key_recei_idx;

ALTER INDEX landing.source_record_batch_idx ATTACH PARTITION landing.source_record_2026_load_batch_id_idx;

ALTER INDEX landing.source_record_pkey ATTACH PARTITION landing.source_record_2026_pkey;

ALTER INDEX landing.source_record_received_brin ATTACH PARTITION landing.source_record_2026_received_at_idx;

ALTER INDEX landing.source_record_key_idx ATTACH PARTITION landing.source_record_2026_source_system_id_entity_source_key_recei_idx;

ALTER INDEX landing.source_record_batch_idx ATTACH PARTITION landing.source_record_2027_load_batch_id_idx;

ALTER INDEX landing.source_record_pkey ATTACH PARTITION landing.source_record_2027_pkey;

ALTER INDEX landing.source_record_received_brin ATTACH PARTITION landing.source_record_2027_received_at_idx;

ALTER INDEX landing.source_record_key_idx ATTACH PARTITION landing.source_record_2027_source_system_id_entity_source_key_recei_idx;

ALTER INDEX landing.source_record_batch_idx ATTACH PARTITION landing.source_record_2028_load_batch_id_idx;

ALTER INDEX landing.source_record_pkey ATTACH PARTITION landing.source_record_2028_pkey;

ALTER INDEX landing.source_record_received_brin ATTACH PARTITION landing.source_record_2028_received_at_idx;

ALTER INDEX landing.source_record_key_idx ATTACH PARTITION landing.source_record_2028_source_system_id_entity_source_key_recei_idx;

-- ---------------------------------------------------------------------------
-- Seed rows: the lookup tables (before the triggers, so no audit or guard fires on them). Only rows that fit any
-- installation: CEM is a framework. The rows that describe one organisation (its units, cost categories,
-- team functions) are the example seed pack, seeds/example/, applied by `cem db seed example`.
-- ---------------------------------------------------------------------------

INSERT INTO core.journey_event_type (code, stage, name, is_future, sort_order) VALUES
	('marketing_touch', 'awareness', 'Marketing touch (campaign, landing page, event)', true, 10),
	('lead_created', 'awareness', 'Lead created', true, 20),
	('opportunity_opened', 'evaluation', 'Opportunity opened', false, 30),
	('opportunity_stage', 'evaluation', 'Opportunity changed stage', false, 40),
	('purchase', 'purchase', 'First purchase closed', false, 50),
	('onboarding_started', 'onboarding', 'Onboarding started', false, 60),
	('onboarding_completed', 'onboarding', 'Onboarding completed', false, 70),
	('renewal', 'renewal', 'Renewal closed won', false, 80),
	('renewal_lost', 'at_risk', 'Renewal closed lost', false, 85),
	('expansion', 'expansion', 'Upsell or added offering', false, 90),
	('contraction', 'contraction', 'Reduced quantity or dropped offering', false, 100),
	('term_ended', 'at_risk', 'Product end date passed', false, 105),
	('escalation', 'at_risk', 'Executive or account escalation', false, 110),
	('offboarding_started', 'offboarding', 'Offboarding started', false, 120),
	('offboarded', 'offboarding', 'Offboarding completed', false, 130);

INSERT INTO core.norm_class (code, description) VALUES
	('incident', 'Something is broken or under threat'),
	('security_alert', 'Ticket raised from the alert platform'),
	('problem', 'Root-cause investigation, often a parent of incidents'),
	('change', 'Planned change'),
	('request', 'Service or information request'),
	('task', 'Work item under a parent ticket'),
	('other', 'Not yet classified');

INSERT INTO core.norm_deal_stage (code, is_open, is_won, sort_order) VALUES
	('open', true, false, 10),
	('won', false, true, 20),
	('lost', false, false, 30),
	('unknown', true, false, 99);

INSERT INTO core.norm_identity_status (code, is_live, sort_order) VALUES
	('active', true, 10),
	('suspended', true, 20),
	('inactive', false, 30),
	('deleted', false, 40),
	('unknown', true, 99);

INSERT INTO core.norm_priority (code, rank) VALUES
	('p1', 1),
	('p2', 2),
	('p3', 3),
	('p4', 4),
	('p5', 5),
	('unknown', 9);

INSERT INTO core.norm_severity (code, rank) VALUES
	('critical', 1),
	('high', 2),
	('medium', 3),
	('low', 4),
	('info', 5),
	('unknown', 9);

INSERT INTO core.norm_status (code, is_open, sort_order) VALUES
	('new', true, 10),
	('in_progress', true, 20),
	('pending', true, 30),
	('resolved', false, 40),
	('closed', false, 50),
	('cancelled', false, 60),
	('unknown', true, 99);

INSERT INTO core.source_domain (code, name) VALUES
	('alerting', 'Alert platforms'),
	('cem', 'CEM itself (rows CEM writes)'),
	('crm', 'Customer relationship management: accounts, deals, sold lines'),
	('finance', 'Finance and billing systems'),
	('health', 'Customer health findings'),
	('marketing', 'Marketing and lead systems'),
	('telemetry', 'Product telemetry and usage measures'),
	('ticketing', 'Ticketing and service-management systems');

INSERT INTO core.team_function (code, name) VALUES
	('other', 'Other or not yet classified');

INSERT INTO core.unit (unit_code, description) VALUES
	('each', 'Counted item with no finer unit');


-- ===========================================================================
-- Triggers: core
-- ===========================================================================

CREATE TRIGGER alert_id_immutable BEFORE UPDATE ON core.alert FOR EACH ROW WHEN ((new.alert_id IS DISTINCT FROM old.alert_id)) EXECUTE FUNCTION core.refuse_alert_id_change();

CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert_2025 REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert_2026 REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert_2027 REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert_2028 REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert_2025 REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert_2026 REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert_2027 REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert_2028 REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert_2025 REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert_2026 REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert_2027 REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert_2028 REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

CREATE TRIGGER alert_updated BEFORE UPDATE ON core.alert FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER assignee_audit_del AFTER DELETE ON core.assignee FOR EACH ROW EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

-- Audited where a steward decides (team_id: on insert when it is set, and when it changes) and on delete; a loader
-- refreshing names, or inserting an assignee with no team, does not write audit rows.
CREATE TRIGGER assignee_audit_ins AFTER INSERT ON core.assignee FOR EACH ROW WHEN ((new.team_id IS NOT NULL)) EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE TRIGGER assignee_audit_upd AFTER UPDATE ON core.assignee FOR EACH ROW WHEN ((new.team_id IS DISTINCT FROM old.team_id)) EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE TRIGGER assignee_updated BEFORE UPDATE ON core.assignee FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON core.audit_log FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER automation_job_updated BEFORE UPDATE ON core.automation_job FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER automation_rule_cycle_upd BEFORE UPDATE ON core.automation_rule FOR EACH ROW WHEN ((new.migrated_from_rule_id IS DISTINCT FROM old.migrated_from_rule_id)) EXECUTE FUNCTION core.reject_cycle('automation_rule_id', 'migrated_from_rule_id');

CREATE TRIGGER automation_rule_updated BEFORE UPDATE ON core.automation_rule FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER code_map_audit AFTER INSERT OR DELETE OR UPDATE ON core.code_map FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_id', 'entity', 'code_kind', 'source_value');

CREATE TRIGGER code_map_updated BEFORE UPDATE ON core.code_map FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- BEFORE triggers fire in name order: "a_hierarchy" runs first so later ones see the parent in effect.
CREATE TRIGGER customer_a_hierarchy BEFORE INSERT OR UPDATE ON core.customer FOR EACH ROW EXECUTE FUNCTION core.customer_hierarchy_guard();

CREATE TRIGGER customer_audit AFTER INSERT OR DELETE OR UPDATE ON core.customer FOR EACH ROW EXECUTE FUNCTION core.audit_row('customer_id');

CREATE TRIGGER customer_cutover_windows_upd AFTER UPDATE ON core.customer REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_customer_update();

CREATE TRIGGER customer_merge_cycle BEFORE UPDATE ON core.customer FOR EACH ROW WHEN ((new.merged_into_customer_id IS DISTINCT FROM old.merged_into_customer_id)) EXECUTE FUNCTION core.reject_cycle('customer_id', 'merged_into_customer_id');

CREATE TRIGGER customer_merge_guard BEFORE UPDATE ON core.customer FOR EACH ROW EXECUTE FUNCTION core.merge_guard();

CREATE TRIGGER customer_rebuild AFTER UPDATE ON core.customer FOR EACH ROW WHEN (((new.parent_customer_id IS DISTINCT FROM old.parent_customer_id) OR (new.merged_into_customer_id IS DISTINCT FROM old.merged_into_customer_id))) EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER customer_updated BEFORE UPDATE ON core.customer FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE CONSTRAINT TRIGGER cutover_refresh_at_commit AFTER INSERT ON core.cutover_refresh_xact DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_at_commit();

CREATE TRIGGER cutover_refresh_request_arm AFTER INSERT ON core.cutover_refresh_request REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_request_arm();

CREATE TRIGGER cutover_refresh_request_force_xid BEFORE INSERT ON core.cutover_refresh_request FOR EACH ROW WHEN ((new.queued_xid IS DISTINCT FROM pg_current_xact_id())) EXECUTE FUNCTION core.cutover_refresh_request_force_xid();

CREATE TRIGGER cutover_refresh_request_no_update BEFORE UPDATE ON core.cutover_refresh_request FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();

CREATE TRIGGER cutover_refresh_xact_force_xid BEFORE INSERT ON core.cutover_refresh_xact FOR EACH ROW WHEN ((new.queued_xid IS DISTINCT FROM pg_current_xact_id())) EXECUTE FUNCTION core.cutover_refresh_request_force_xid();

CREATE TRIGGER cutover_refresh_xact_no_update BEFORE UPDATE ON core.cutover_refresh_xact FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();

CREATE TRIGGER deal_cycle_upd BEFORE UPDATE ON core.deal FOR EACH ROW WHEN ((new.renews_deal_id IS DISTINCT FROM old.renews_deal_id)) EXECUTE FUNCTION core.reject_cycle('deal_id', 'renews_deal_id');

CREATE TRIGGER deal_offering_override_audit AFTER INSERT OR DELETE OR UPDATE ON core.deal_offering_override FOR EACH ROW EXECUTE FUNCTION core.audit_row('deal_id', 'offering_id');

CREATE TRIGGER deal_offering_override_rebuild AFTER INSERT OR DELETE OR UPDATE ON core.deal_offering_override FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER deal_parent_cycle_upd BEFORE UPDATE ON core.deal FOR EACH ROW WHEN ((new.parent_deal_id IS DISTINCT FROM old.parent_deal_id)) EXECUTE FUNCTION core.reject_cycle('deal_id', 'parent_deal_id');

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER deal_rebuild_upd AFTER UPDATE ON core.deal
  FOR EACH ROW WHEN ((NEW.norm_stage, NEW.source_identity_id, NEW.source_deleted_at, NEW.close_date)
                     IS DISTINCT FROM
                     (OLD.norm_stage, OLD.source_identity_id, OLD.source_deleted_at, OLD.close_date))
  EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER deal_updated BEFORE UPDATE ON core.deal FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER health_finding_cycle_upd BEFORE UPDATE ON core.health_finding FOR EACH ROW WHEN ((new.migrated_from_finding_id IS DISTINCT FROM old.migrated_from_finding_id)) EXECUTE FUNCTION core.reject_cycle('health_finding_id', 'migrated_from_finding_id');

CREATE TRIGGER health_finding_updated BEFORE UPDATE ON core.health_finding FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER identity_allocation_audit AFTER INSERT OR DELETE OR UPDATE ON core.identity_allocation FOR EACH ROW EXECUTE FUNCTION core.audit_row('identity_allocation_id');

CREATE TRIGGER identity_allocation_rebuild AFTER INSERT OR DELETE OR UPDATE ON core.identity_allocation FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

CREATE CONSTRAINT TRIGGER identity_allocation_share_sum AFTER INSERT OR UPDATE ON core.identity_allocation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.identity_allocation_share_check();

CREATE TRIGGER identity_link_audit AFTER INSERT OR DELETE OR UPDATE ON core.identity_link FOR EACH ROW EXECUTE FUNCTION core.audit_row('identity_link_id');

CREATE TRIGGER identity_link_cutover_windows_ins AFTER INSERT ON core.identity_link REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_insert();

CREATE TRIGGER identity_link_cutover_windows_upd AFTER UPDATE ON core.identity_link REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_update();

CREATE TRIGGER identity_link_history_guard BEFORE DELETE OR UPDATE ON core.identity_link FOR EACH ROW EXECUTE FUNCTION core.identity_link_history_guard();

CREATE TRIGGER identity_link_merge_guard BEFORE INSERT OR UPDATE ON core.identity_link FOR EACH ROW EXECUTE FUNCTION core.merge_guard();

CREATE TRIGGER identity_link_no_truncate BEFORE TRUNCATE ON core.identity_link FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER identity_link_rebuild_ins AFTER INSERT ON core.identity_link FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER identity_link_rebuild_upd AFTER UPDATE ON core.identity_link
  FOR EACH ROW WHEN ((NEW.customer_id, NEW.link_status, NEW.valid_from, NEW.valid_to)
                     IS DISTINCT FROM
                     (OLD.customer_id, OLD.link_status, OLD.valid_from, OLD.valid_to))
  EXECUTE FUNCTION core.queue_rebuild();

-- A steward's manual evidence is audited; loader-found references refresh last_seen_at on every pull and are not.
-- An UPDATE is audited when the row is manual before or after it, so demoting a manual row to field_reference (a loader
-- upsert) leaves its manual state in the log; a WHEN on an INSERT trigger cannot name OLD, hence two triggers.
CREATE TRIGGER identity_xref_audit AFTER INSERT ON core.identity_xref FOR EACH ROW WHEN ((new.evidence = 'manual'::text)) EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE TRIGGER identity_xref_audit_del AFTER DELETE ON core.identity_xref FOR EACH ROW WHEN ((old.evidence = 'manual'::text)) EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE TRIGGER identity_xref_audit_upd AFTER UPDATE ON core.identity_xref FOR EACH ROW WHEN (((new.evidence = 'manual'::text) OR (old.evidence = 'manual'::text))) EXECUTE FUNCTION core.audit_row('identity_xref_id');

CREATE TRIGGER measure_definition_audit AFTER INSERT OR DELETE OR UPDATE ON core.measure_definition FOR EACH ROW EXECUTE FUNCTION core.audit_row('measure_id');

CREATE TRIGGER measure_definition_cycle_upd BEFORE UPDATE ON core.measure_definition FOR EACH ROW WHEN ((new.supersedes_measure_id IS DISTINCT FROM old.supersedes_measure_id)) EXECUTE FUNCTION core.reject_cycle('measure_id', 'supersedes_measure_id');

CREATE TRIGGER measure_definition_rebuild_ins AFTER INSERT ON core.measure_definition FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER measure_definition_rebuild_upd AFTER UPDATE ON core.measure_definition
  FOR EACH ROW WHEN ((NEW.unit_code, NEW.rollup, NEW.is_overage_basis, NEW.supersedes_measure_id, NEW.valid_from,
                      NEW.valid_to, NEW.is_active)
                     IS DISTINCT FROM
                     (OLD.unit_code, OLD.rollup, OLD.is_overage_basis, OLD.supersedes_measure_id, OLD.valid_from,
                      OLD.valid_to, OLD.is_active))
  EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER measure_definition_updated BEFORE UPDATE ON core.measure_definition FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER offering_updated BEFORE UPDATE ON core.offering FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER product_family_updated BEFORE UPDATE ON core.product_family FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER product_map_audit AFTER INSERT OR DELETE OR UPDATE ON core.product_map FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_id', 'source_product');

CREATE TRIGGER product_map_updated BEFORE UPDATE ON core.product_map FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER shared_key_rule_audit AFTER INSERT OR DELETE OR UPDATE ON core.shared_key_rule FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_a', 'source_system_b');

CREATE TRIGGER source_domain_audit AFTER INSERT OR DELETE OR UPDATE ON core.source_domain FOR EACH ROW EXECUTE FUNCTION core.audit_row('code');

CREATE TRIGGER sku_audit_del AFTER DELETE ON core.sku FOR EACH ROW EXECUTE FUNCTION core.audit_row('sku_id');

-- Audited where a steward decides (is_ignored, replaced_by_sku_id: on insert when either is set, and when either
-- changes) and on delete; loader refreshes and plain inserts are not.
CREATE TRIGGER sku_audit_ins AFTER INSERT ON core.sku FOR EACH ROW WHEN ((new.is_ignored OR (new.replaced_by_sku_id IS NOT NULL))) EXECUTE FUNCTION core.audit_row('sku_id');

CREATE TRIGGER sku_audit_upd AFTER UPDATE ON core.sku FOR EACH ROW WHEN (((new.is_ignored IS DISTINCT FROM old.is_ignored) OR (new.replaced_by_sku_id IS DISTINCT FROM old.replaced_by_sku_id))) EXECUTE FUNCTION core.audit_row('sku_id');

CREATE TRIGGER sku_cycle_upd BEFORE UPDATE ON core.sku FOR EACH ROW WHEN ((new.replaced_by_sku_id IS DISTINCT FROM old.replaced_by_sku_id)) EXECUTE FUNCTION core.reject_cycle('sku_id', 'replaced_by_sku_id');

CREATE TRIGGER sku_offering_map_audit AFTER INSERT OR DELETE OR UPDATE ON core.sku_offering_map FOR EACH ROW EXECUTE FUNCTION core.audit_row('sku_offering_map_id');

CREATE TRIGGER sku_offering_map_rebuild AFTER INSERT OR DELETE OR UPDATE ON core.sku_offering_map FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER sku_offering_map_updated BEFORE UPDATE ON core.sku_offering_map FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER sku_rebuild_upd AFTER UPDATE ON core.sku
  FOR EACH ROW WHEN ((NEW.is_ignored, NEW.is_bundle, NEW.replaced_by_sku_id)
                     IS DISTINCT FROM (OLD.is_ignored, OLD.is_bundle, OLD.replaced_by_sku_id))
  EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER sku_updated BEFORE UPDATE ON core.sku FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER sla_policy_audit AFTER INSERT OR DELETE OR UPDATE ON core.sla_policy FOR EACH ROW EXECUTE FUNCTION core.audit_row('sla_policy_id');

CREATE TRIGGER sla_policy_updated BEFORE UPDATE ON core.sla_policy FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER sold_line_rebuild_del AFTER DELETE ON core.sold_line FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER sold_line_rebuild_ins AFTER INSERT ON core.sold_line FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER sold_line_rebuild_upd AFTER UPDATE ON core.sold_line
  FOR EACH ROW WHEN ((NEW.deal_id, NEW.sku_id, NEW.quantity, NEW.unit_code, NEW.start_date, NEW.end_date,
                      NEW.source_deleted_at)
                     IS DISTINCT FROM
                     (OLD.deal_id, OLD.sku_id, OLD.quantity, OLD.unit_code, OLD.start_date, OLD.end_date,
                      OLD.source_deleted_at))
  EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER sold_line_updated BEFORE UPDATE ON core.sold_line FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER source_cutover_audit AFTER INSERT OR DELETE OR UPDATE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_cutover_id');

CREATE TRIGGER source_cutover_edit_lock BEFORE INSERT OR DELETE OR UPDATE ON core.source_cutover FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_edit_lock();

CREATE TRIGGER source_cutover_id_immutable BEFORE UPDATE ON core.source_cutover FOR EACH ROW WHEN ((new.source_cutover_id IS DISTINCT FROM old.source_cutover_id)) EXECUTE FUNCTION core.refuse_cutover_id_change();

-- A TRUNCATE would leave the stored windows stale, queue nothing and write no audit row: delete rows instead.
CREATE TRIGGER source_cutover_no_truncate BEFORE TRUNCATE ON core.source_cutover FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER source_cutover_rebuild_del AFTER DELETE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER source_cutover_rebuild_ins AFTER INSERT ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER source_cutover_rebuild_upd AFTER UPDATE ON core.source_cutover
  FOR EACH ROW WHEN ((NEW.legacy_source_system_id, NEW.successor_source_system_id, NEW.entity, NEW.customer_id,
                      NEW.cutover_at)
                     IS DISTINCT FROM
                     (OLD.legacy_source_system_id, OLD.successor_source_system_id, OLD.entity, OLD.customer_id,
                      OLD.cutover_at))
  EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER source_cutover_updated BEFORE UPDATE ON core.source_cutover FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER source_cutover_windows_del AFTER DELETE ON core.source_cutover REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_del();

CREATE TRIGGER source_cutover_windows_ins AFTER INSERT ON core.source_cutover REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_ins();

CREATE TRIGGER source_cutover_windows_upd AFTER UPDATE ON core.source_cutover REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_upd();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER source_identity_updated BEFORE UPDATE ON core.source_identity
  FOR EACH ROW
  WHEN ((OLD.source_name, OLD.source_status, OLD.norm_status, OLD.source_parent_key, OLD.source_url,
         OLD.attributes, OLD.source_deleted_at, OLD.source_updated_at)
        IS DISTINCT FROM
        (NEW.source_name, NEW.source_status, NEW.norm_status, NEW.source_parent_key, NEW.source_url,
         NEW.attributes, NEW.source_deleted_at, NEW.source_updated_at))
  EXECUTE FUNCTION core.touch_updated_at();

CREATE TRIGGER source_system_cycle_upd BEFORE UPDATE ON core.source_system FOR EACH ROW WHEN ((new.successor_source_system_id IS DISTINCT FROM old.successor_source_system_id)) EXECUTE FUNCTION core.reject_cycle('source_system_id', 'successor_source_system_id');

CREATE TRIGGER source_system_updated BEFORE UPDATE ON core.source_system FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER team_function_audit AFTER INSERT OR DELETE OR UPDATE ON core.team_function FOR EACH ROW EXECUTE FUNCTION core.audit_row('code');

CREATE TRIGGER team_updated BEFORE UPDATE ON core.team FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER ticket_chain_propagate AFTER UPDATE ON core.ticket FOR EACH ROW WHEN (((new.chain_root_ticket_id IS DISTINCT FROM old.chain_root_ticket_id) OR (new.chain_depth IS DISTINCT FROM old.chain_depth))) EXECUTE FUNCTION core.ticket_propagate_chain();

CREATE TRIGGER ticket_chain_set_ins BEFORE INSERT ON core.ticket FOR EACH ROW EXECUTE FUNCTION core.ticket_set_chain();

CREATE TRIGGER ticket_chain_set_upd BEFORE UPDATE ON core.ticket FOR EACH ROW WHEN ((new.migrated_from_ticket_id IS DISTINCT FROM old.migrated_from_ticket_id)) EXECUTE FUNCTION core.ticket_set_chain();

CREATE TRIGGER ticket_id_immutable BEFORE UPDATE ON core.ticket FOR EACH ROW WHEN ((new.ticket_id IS DISTINCT FROM old.ticket_id)) EXECUTE FUNCTION core.refuse_ticket_id_change();

CREATE TRIGGER ticket_migrated_cycle_upd BEFORE UPDATE ON core.ticket FOR EACH ROW WHEN ((new.migrated_from_ticket_id IS DISTINCT FROM old.migrated_from_ticket_id)) EXECUTE FUNCTION core.reject_cycle('ticket_id', 'migrated_from_ticket_id');

CREATE TRIGGER ticket_parent_cycle_upd BEFORE UPDATE ON core.ticket FOR EACH ROW WHEN ((new.parent_ticket_id IS DISTINCT FROM old.parent_ticket_id)) EXECUTE FUNCTION core.reject_cycle('ticket_id', 'parent_ticket_id');

CREATE TRIGGER ticket_rebuild_del AFTER DELETE ON core.ticket REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

CREATE TRIGGER ticket_rebuild_ins AFTER INSERT ON core.ticket REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

CREATE TRIGGER ticket_rebuild_upd AFTER UPDATE ON core.ticket REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

CREATE TRIGGER ticket_sla_result_rebuild_del AFTER DELETE ON core.ticket_sla_result REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

CREATE TRIGGER ticket_sla_result_rebuild_ins AFTER INSERT ON core.ticket_sla_result REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

CREATE TRIGGER ticket_sla_result_rebuild_upd AFTER UPDATE ON core.ticket_sla_result REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();

CREATE TRIGGER ticket_updated BEFORE UPDATE ON core.ticket FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER unit_conversion_audit AFTER INSERT OR DELETE OR UPDATE ON core.unit_conversion FOR EACH ROW EXECUTE FUNCTION core.audit_row('unit_conversion_id');

CREATE TRIGGER unit_conversion_rebuild AFTER INSERT OR DELETE OR UPDATE ON core.unit_conversion FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_step FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_step_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_step_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_step_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.alert_step_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.assignee FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.audit_log FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.automation_job FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.automation_rule FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.code_map FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.customer FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

-- ---- UTC guard on the three new tables (every other table has it) ----
CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.cutover_identity_window FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.cutover_refresh_request FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.cutover_refresh_xact FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.deal FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.deal_offering_override FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.health_finding FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.identity_allocation FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.identity_link FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.identity_xref FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.journey_event_type FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_daily_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_daily_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_daily_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_daily_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.measure_definition FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_class FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_deal_stage FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_identity_status FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_priority FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_severity FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.norm_status FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.offering FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.product_family FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.product_map FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.risk_model FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.shared_key_rule FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.sku FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.sku_offering_map FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.sla_policy FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.sold_line FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.source_cutover FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.source_identity FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.source_domain FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.source_system FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.team FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.team_function FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.ticket FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.ticket_sla_result FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.unit FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON core.unit_conversion FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();


-- ===========================================================================
-- Triggers: fin
-- ===========================================================================

CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON fin.audit_log FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER cost_entry_audit AFTER INSERT OR UPDATE ON fin.cost_entry FOR EACH ROW EXECUTE FUNCTION core.audit_row('cost_entry_id');

CREATE TRIGGER cost_entry_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.cost_entry FOR EACH ROW EXECUTE FUNCTION fin.cost_entry_guard();

CREATE TRIGGER cost_entry_mark_superseded AFTER INSERT ON fin.cost_entry FOR EACH ROW WHEN ((new.supersedes_entry_id IS NOT NULL)) EXECUTE FUNCTION fin.cost_entry_mark_superseded();

CREATE TRIGGER cost_entry_no_truncate BEFORE TRUNCATE ON fin.cost_entry FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER fx_rate_audit AFTER INSERT OR DELETE OR UPDATE ON fin.fx_rate FOR EACH ROW EXECUTE FUNCTION core.audit_row('currency', 'rate_date');

CREATE TRIGGER labor_rate_audit AFTER INSERT OR DELETE OR UPDATE ON fin.labor_rate FOR EACH ROW EXECUTE FUNCTION core.audit_row('labor_rate_id');

CREATE TRIGGER sold_line_price_audit AFTER INSERT OR DELETE OR UPDATE ON fin.sold_line_price FOR EACH ROW EXECUTE FUNCTION core.audit_row('sold_line_id');

CREATE TRIGGER sold_line_price_updated BEFORE UPDATE ON fin.sold_line_price FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.audit_log FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.cost_category FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.cost_entry FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.fx_rate FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.labor_rate FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON fin.sold_line_price FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();


-- ===========================================================================
-- Triggers: landing
-- ===========================================================================

CREATE TRIGGER append_only BEFORE UPDATE ON landing.ingest_job_control FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_update();

CREATE TRIGGER feed_audit AFTER INSERT OR DELETE OR UPDATE ON landing.feed FOR EACH ROW EXECUTE FUNCTION core.audit_row('feed_id');

CREATE TRIGGER feed_updated BEFORE UPDATE ON landing.feed FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER full_compare_state_updated_at BEFORE UPDATE ON landing.full_compare_state FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER ingest_checkpoint_updated_at BEFORE UPDATE ON landing.ingest_checkpoint FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TRIGGER ingest_job_refuse_attempt_edit BEFORE UPDATE OF attempts, last_error ON landing.ingest_job FOR EACH ROW WHEN (((old.status = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) AND ((new.attempts IS DISTINCT FROM old.attempts) OR (new.last_error IS DISTINCT FROM old.last_error)))) EXECUTE FUNCTION landing.ingest_job_refuse_attempt_edit();

CREATE TRIGGER ingest_job_refuse_reopen BEFORE UPDATE OF status ON landing.ingest_job FOR EACH ROW EXECUTE FUNCTION landing.ingest_job_refuse_reopen();

-- The WHEN clause keeps the function out of every update that is not a claim-less success.
CREATE TRIGGER ingest_job_refuse_unearned_success BEFORE UPDATE OF status ON landing.ingest_job FOR EACH ROW WHEN (((new.status = 'succeeded'::text) AND (old.status <> 'running'::text))) EXECUTE FUNCTION landing.ingest_job_refuse_unearned_success();

CREATE TRIGGER ingest_job_updated_at BEFORE UPDATE ON landing.ingest_job FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- The state row is part of the job's history, which is kept forever (owner, 2026-11-28).
CREATE TRIGGER keep_forever BEFORE DELETE ON landing.full_compare_state FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.ingest_job FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.ingest_job_batch FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.ingest_job_control FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.parity_diff FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.parity_run FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER keep_forever BEFORE DELETE ON landing.parity_slice FOR EACH STATEMENT EXECUTE FUNCTION landing.refuse_delete();

CREATE TRIGGER no_truncate BEFORE TRUNCATE ON landing.source_record_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER no_truncate BEFORE TRUNCATE ON landing.source_record_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER no_truncate BEFORE TRUNCATE ON landing.source_record_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER no_truncate BEFORE TRUNCATE ON landing.source_record_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- A parity run that reached a terminal status keeps it, its finish time and its error.
CREATE TRIGGER parity_refuse_closed_edit BEFORE UPDATE OF status, finished_at, error ON landing.parity_run FOR EACH ROW WHEN (((old.status = ANY (ARRAY['completed'::text, 'failed'::text])) AND ((new.status IS DISTINCT FROM old.status) OR (new.finished_at IS DISTINCT FROM old.finished_at) OR (new.error IS DISTINCT FROM old.error)))) EXECUTE FUNCTION landing.parity_refuse_closed_edit();

CREATE TRIGGER parity_close_with_job AFTER UPDATE OF status ON landing.ingest_job FOR EACH ROW WHEN (((new.kind = 'parity'::text) AND (new.status = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) AND (old.status IS DISTINCT FROM new.status))) EXECUTE FUNCTION landing.parity_close_with_job();

CREATE TRIGGER parity_refuse_purged_shadow BEFORE INSERT ON landing.parity_run FOR EACH ROW EXECUTE FUNCTION landing.parity_refuse_purged_shadow();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.full_compare_state FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.ingest_job FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.ingest_job_batch FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.ingest_job_control FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.parity_diff FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.parity_run FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER refuse_truncate BEFORE TRUNCATE ON landing.parity_slice FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- The change history is never truncated (parent here; each partition gets its own trigger from
-- core.ensure_year_partitions, and the bootstrap block at the end of this file covers the existing ones).
CREATE TRIGGER source_record_no_truncate BEFORE TRUNCATE ON landing.source_record FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.feed FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.full_compare_seen FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.full_compare_state FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.ingest_checkpoint FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.ingest_job FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.ingest_job_batch FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.ingest_job_control FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.load_batch FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.parity_diff FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.parity_pair FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.parity_run FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.parity_slice FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.rejected_row FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.shadow_record FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_cursor FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record_2025 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record_2026 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record_2027 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record_2028 FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON landing.source_record_current FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();


-- ===========================================================================
-- Triggers: summary
-- ===========================================================================

-- WHEN: the function runs only for a row that was given another id or a processed time. The triggers' own rows carry
-- the defaults and skip it, which keeps a bulk queue insert from paying a function call per row.
CREATE TRIGGER rebuild_queue_force_xid BEFORE INSERT ON summary.rebuild_queue FOR EACH ROW WHEN (((new.queued_xid IS DISTINCT FROM pg_current_xact_id()) OR (new.processed_at IS NOT NULL))) EXECUTE FUNCTION summary.rebuild_queue_force_xid();

-- Row-wise IS DISTINCT FROM, as written in the draft (the parsed condition is the draft's).
CREATE TRIGGER rebuild_queue_refuse_update BEFORE UPDATE ON summary.rebuild_queue
  FOR EACH ROW WHEN ((NEW.rebuild_id, NEW.scope, NEW.source_identity_id, NEW.customer_id, NEW.from_day, NEW.reason,
                      NEW.requested_at, NEW.queued_xid)
                     IS DISTINCT FROM
                     (OLD.rebuild_id, OLD.scope, OLD.source_identity_id, OLD.customer_id, OLD.from_day, OLD.reason,
                      OLD.requested_at, OLD.queued_xid)
                     OR (OLD.processed_at IS NOT NULL AND NEW.processed_at IS DISTINCT FROM OLD.processed_at))
  EXECUTE FUNCTION summary.rebuild_queue_refuse_update();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.alert_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.alert_step_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.customer_offering_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.customer_risk_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.day_state FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.rebuild_queue FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();

CREATE TRIGGER utc_guard BEFORE INSERT OR DELETE OR UPDATE ON summary.ticket_daily FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session();


-- ===========================================================================
-- Foreign keys: core
-- ===========================================================================

ALTER TABLE core.alert
    ADD CONSTRAINT alert_disposition_rule_id_fkey FOREIGN KEY (disposition_rule_id) REFERENCES core.automation_rule(automation_rule_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.alert
    ADD CONSTRAINT alert_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.alert
    ADD CONSTRAINT alert_norm_status_fkey FOREIGN KEY (norm_status) REFERENCES core.norm_status(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.alert
    ADD CONSTRAINT alert_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE core.alert
    ADD CONSTRAINT alert_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE core.alert
    ADD CONSTRAINT alert_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE core.alert_step
    ADD CONSTRAINT alert_step_alert_id_alert_received_at_fkey FOREIGN KEY (alert_id, alert_received_at) REFERENCES core.alert(alert_id, received_at);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.alert_step
    ADD CONSTRAINT alert_step_automation_job_id_fkey FOREIGN KEY (automation_job_id) REFERENCES core.automation_job(automation_job_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.alert_step
    ADD CONSTRAINT alert_step_automation_rule_id_fkey FOREIGN KEY (automation_rule_id) REFERENCES core.automation_rule(automation_rule_id);

ALTER TABLE core.alert
    ADD CONSTRAINT alert_ticket_id_fkey FOREIGN KEY (ticket_id) REFERENCES core.ticket(ticket_id);

ALTER TABLE ONLY core.assignee
    ADD CONSTRAINT assignee_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.assignee
    ADD CONSTRAINT assignee_team_id_fkey FOREIGN KEY (team_id) REFERENCES core.team(team_id);

ALTER TABLE ONLY core.automation_job
    ADD CONSTRAINT automation_job_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.automation_rule
    ADD CONSTRAINT automation_rule_migrated_from_rule_id_fkey FOREIGN KEY (migrated_from_rule_id) REFERENCES core.automation_rule(automation_rule_id);

ALTER TABLE ONLY core.automation_rule
    ADD CONSTRAINT automation_rule_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.automation_rule
    ADD CONSTRAINT automation_rule_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_class_fkey FOREIGN KEY (norm_class) REFERENCES core.norm_class(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_deal_stage_fkey FOREIGN KEY (norm_deal_stage) REFERENCES core.norm_deal_stage(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_identity_status_fkey FOREIGN KEY (norm_identity_status) REFERENCES core.norm_identity_status(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_priority_fkey FOREIGN KEY (norm_priority) REFERENCES core.norm_priority(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_norm_status_fkey FOREIGN KEY (norm_status) REFERENCES core.norm_status(code);

ALTER TABLE ONLY core.code_map
    ADD CONSTRAINT code_map_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_merged_into_customer_id_fkey FOREIGN KEY (merged_into_customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_override_parent_customer_id_fkey FOREIGN KEY (override_parent_customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_parent_customer_id_fkey FOREIGN KEY (parent_customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.customer
    ADD CONSTRAINT customer_source_parent_customer_id_fkey FOREIGN KEY (source_parent_customer_id) REFERENCES core.customer(customer_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.cutover_identity_window
    ADD CONSTRAINT cutover_identity_window_legacy_source_system_id_fkey FOREIGN KEY (legacy_source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.cutover_identity_window
    ADD CONSTRAINT cutover_identity_window_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.cutover_identity_window
    ADD CONSTRAINT cutover_identity_window_successor_source_system_id_fkey FOREIGN KEY (successor_source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_norm_stage_fkey FOREIGN KEY (norm_stage) REFERENCES core.norm_deal_stage(code);

ALTER TABLE ONLY core.deal_offering_override
    ADD CONSTRAINT deal_offering_override_deal_id_fkey FOREIGN KEY (deal_id) REFERENCES core.deal(deal_id);

ALTER TABLE ONLY core.deal_offering_override
    ADD CONSTRAINT deal_offering_override_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_parent_deal_id_fkey FOREIGN KEY (parent_deal_id) REFERENCES core.deal(deal_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_renews_deal_id_fkey FOREIGN KEY (renews_deal_id) REFERENCES core.deal(deal_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.deal
    ADD CONSTRAINT deal_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_migrated_from_finding_id_fkey FOREIGN KEY (migrated_from_finding_id) REFERENCES core.health_finding(health_finding_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_norm_status_fkey FOREIGN KEY (norm_status) REFERENCES core.norm_status(code);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.health_finding
    ADD CONSTRAINT health_finding_ticket_id_fkey FOREIGN KEY (ticket_id) REFERENCES core.ticket(ticket_id);

ALTER TABLE ONLY core.identity_allocation
    ADD CONSTRAINT identity_allocation_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.identity_allocation
    ADD CONSTRAINT identity_allocation_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.identity_link
    ADD CONSTRAINT identity_link_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.identity_link
    ADD CONSTRAINT identity_link_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.identity_xref
    ADD CONSTRAINT identity_xref_ref_identity_id_fkey FOREIGN KEY (ref_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.identity_xref
    ADD CONSTRAINT identity_xref_ref_source_system_id_fkey FOREIGN KEY (ref_source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.identity_xref
    ADD CONSTRAINT identity_xref_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE core.journey_event
    ADD CONSTRAINT journey_event_event_type_fkey FOREIGN KEY (event_type) REFERENCES core.journey_event_type(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.journey_event
    ADD CONSTRAINT journey_event_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE core.journey_event
    ADD CONSTRAINT journey_event_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE core.journey_event
    ADD CONSTRAINT journey_event_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE core.measure_daily
    ADD CONSTRAINT measure_daily_measure_id_fkey FOREIGN KEY (measure_id) REFERENCES core.measure_definition(measure_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE core.measure_daily
    ADD CONSTRAINT measure_daily_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE core.measure_daily
    ADD CONSTRAINT measure_daily_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.measure_definition
    ADD CONSTRAINT measure_definition_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.measure_definition
    ADD CONSTRAINT measure_definition_supersedes_measure_id_fkey FOREIGN KEY (supersedes_measure_id) REFERENCES core.measure_definition(measure_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.measure_definition
    ADD CONSTRAINT measure_definition_unit_code_fkey FOREIGN KEY (unit_code) REFERENCES core.unit(unit_code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.offering
    ADD CONSTRAINT offering_default_unit_code_fkey FOREIGN KEY (default_unit_code) REFERENCES core.unit(unit_code);

ALTER TABLE ONLY core.offering
    ADD CONSTRAINT offering_product_family_id_fkey FOREIGN KEY (product_family_id) REFERENCES core.product_family(product_family_id);

ALTER TABLE ONLY core.product_map
    ADD CONSTRAINT product_map_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY core.product_map
    ADD CONSTRAINT product_map_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.shared_key_rule
    ADD CONSTRAINT shared_key_rule_source_system_a_fkey FOREIGN KEY (source_system_a) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.shared_key_rule
    ADD CONSTRAINT shared_key_rule_source_system_b_fkey FOREIGN KEY (source_system_b) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.sku_offering_map
    ADD CONSTRAINT sku_offering_map_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY core.sku_offering_map
    ADD CONSTRAINT sku_offering_map_sku_id_fkey FOREIGN KEY (sku_id) REFERENCES core.sku(sku_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.sku_offering_map
    ADD CONSTRAINT sku_offering_map_unit_code_fkey FOREIGN KEY (unit_code) REFERENCES core.unit(unit_code);

ALTER TABLE ONLY core.sku
    ADD CONSTRAINT sku_replaced_by_sku_id_fkey FOREIGN KEY (replaced_by_sku_id) REFERENCES core.sku(sku_id);

ALTER TABLE ONLY core.sku
    ADD CONSTRAINT sku_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_norm_class_fkey FOREIGN KEY (norm_class) REFERENCES core.norm_class(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_norm_priority_fkey FOREIGN KEY (norm_priority) REFERENCES core.norm_priority(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

ALTER TABLE ONLY core.sla_policy
    ADD CONSTRAINT sla_policy_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_deal_id_fkey FOREIGN KEY (deal_id) REFERENCES core.deal(deal_id);

ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_sku_id_fkey FOREIGN KEY (sku_id) REFERENCES core.sku(sku_id);

ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.sold_line
    ADD CONSTRAINT sold_line_unit_code_fkey FOREIGN KEY (unit_code) REFERENCES core.unit(unit_code);

ALTER TABLE ONLY core.source_cutover
    ADD CONSTRAINT source_cutover_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY core.source_cutover
    ADD CONSTRAINT source_cutover_legacy_source_system_id_fkey FOREIGN KEY (legacy_source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.source_cutover
    ADD CONSTRAINT source_cutover_successor_source_system_id_fkey FOREIGN KEY (successor_source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.source_identity
    ADD CONSTRAINT source_identity_norm_status_fkey FOREIGN KEY (norm_status) REFERENCES core.norm_identity_status(code);

ALTER TABLE ONLY core.source_identity
    ADD CONSTRAINT source_identity_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore a lookup table with a handful of rows that no code deletes (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.source_system
    ADD CONSTRAINT source_system_domain_fkey FOREIGN KEY (domain) REFERENCES core.source_domain(code);

ALTER TABLE ONLY core.source_system
    ADD CONSTRAINT source_system_successor_source_system_id_fkey FOREIGN KEY (successor_source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_assignee_id_fkey FOREIGN KEY (assignee_id) REFERENCES core.assignee(assignee_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_migrated_from_ticket_id_fkey FOREIGN KEY (migrated_from_ticket_id) REFERENCES core.ticket(ticket_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_norm_class_fkey FOREIGN KEY (norm_class) REFERENCES core.norm_class(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_norm_priority_fkey FOREIGN KEY (norm_priority) REFERENCES core.norm_priority(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_norm_status_fkey FOREIGN KEY (norm_status) REFERENCES core.norm_status(code);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_parent_ticket_id_fkey FOREIGN KEY (parent_ticket_id) REFERENCES core.ticket(ticket_id);

ALTER TABLE ONLY core.ticket_sla_result
    ADD CONSTRAINT ticket_sla_result_sla_policy_id_fkey FOREIGN KEY (sla_policy_id) REFERENCES core.sla_policy(sla_policy_id);

ALTER TABLE ONLY core.ticket_sla_result
    ADD CONSTRAINT ticket_sla_result_ticket_id_fkey FOREIGN KEY (ticket_id) REFERENCES core.ticket(ticket_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

-- ddl-lint: ignore a lookup table with a handful of rows that no code deletes (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.team
    ADD CONSTRAINT team_function_fkey FOREIGN KEY (function) REFERENCES core.team_function(code);

ALTER TABLE ONLY core.ticket
    ADD CONSTRAINT ticket_team_id_fkey FOREIGN KEY (team_id) REFERENCES core.team(team_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.unit_conversion
    ADD CONSTRAINT unit_conversion_from_unit_code_fkey FOREIGN KEY (from_unit_code) REFERENCES core.unit(unit_code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.unit_conversion
    ADD CONSTRAINT unit_conversion_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY core.unit_conversion
    ADD CONSTRAINT unit_conversion_to_unit_code_fkey FOREIGN KEY (to_unit_code) REFERENCES core.unit(unit_code);


-- ===========================================================================
-- Foreign keys: fin
-- ===========================================================================

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_cost_category_fkey FOREIGN KEY (cost_category) REFERENCES fin.cost_category(code);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_product_family_id_fkey FOREIGN KEY (product_family_id) REFERENCES core.product_family(product_family_id);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_supersedes_entry_id_fkey FOREIGN KEY (supersedes_entry_id) REFERENCES fin.cost_entry(cost_entry_id);

ALTER TABLE ONLY fin.cost_entry
    ADD CONSTRAINT cost_entry_team_id_fkey FOREIGN KEY (team_id) REFERENCES core.team(team_id);

ALTER TABLE ONLY fin.labor_rate
    ADD CONSTRAINT labor_rate_team_id_fkey FOREIGN KEY (team_id) REFERENCES core.team(team_id);

ALTER TABLE ONLY fin.sold_line_price
    ADD CONSTRAINT sold_line_price_sold_line_id_fkey FOREIGN KEY (sold_line_id) REFERENCES core.sold_line(sold_line_id);


-- ===========================================================================
-- Foreign keys: landing
-- ===========================================================================

ALTER TABLE ONLY landing.feed
    ADD CONSTRAINT feed_owner_team_id_fkey FOREIGN KEY (owner_team_id) REFERENCES core.team(team_id);

ALTER TABLE ONLY landing.feed
    ADD CONSTRAINT feed_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY landing.full_compare_state
    ADD CONSTRAINT full_compare_state_job_id_fkey FOREIGN KEY (job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.ingest_checkpoint
    ADD CONSTRAINT ingest_checkpoint_job_id_fkey FOREIGN KEY (job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.ingest_job_batch
    ADD CONSTRAINT ingest_job_batch_job_id_fkey FOREIGN KEY (job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.ingest_job_batch
    ADD CONSTRAINT ingest_job_batch_load_batch_id_fkey FOREIGN KEY (load_batch_id) REFERENCES landing.load_batch(load_batch_id);

ALTER TABLE ONLY landing.ingest_job_control
    ADD CONSTRAINT ingest_job_control_job_id_fkey FOREIGN KEY (job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.ingest_job
    ADD CONSTRAINT ingest_job_source_system_id_entity_fkey FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed(source_system_id, entity);

ALTER TABLE ONLY landing.load_batch
    ADD CONSTRAINT load_batch_source_system_id_entity_fkey FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed(source_system_id, entity);

ALTER TABLE ONLY landing.load_batch
    ADD CONSTRAINT load_batch_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY landing.parity_diff
    ADD CONSTRAINT parity_diff_parity_id_fkey FOREIGN KEY (parity_id) REFERENCES landing.parity_run(parity_id);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_job_id_fkey FOREIGN KEY (job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_left_shadow_job_id_fkey FOREIGN KEY (left_shadow_job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_left_source_system_id_left_entity_fkey FOREIGN KEY (left_source_system_id, left_entity) REFERENCES landing.feed(source_system_id, entity);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_right_shadow_job_id_fkey FOREIGN KEY (right_shadow_job_id) REFERENCES landing.ingest_job(job_id);

ALTER TABLE ONLY landing.parity_run
    ADD CONSTRAINT parity_run_right_source_system_id_right_entity_fkey FOREIGN KEY (right_source_system_id, right_entity) REFERENCES landing.feed(source_system_id, entity);

ALTER TABLE ONLY landing.parity_slice
    ADD CONSTRAINT parity_slice_parity_id_fkey FOREIGN KEY (parity_id) REFERENCES landing.parity_run(parity_id);

ALTER TABLE ONLY landing.rejected_row
    ADD CONSTRAINT rejected_row_load_batch_id_fkey FOREIGN KEY (load_batch_id) REFERENCES landing.load_batch(load_batch_id);

ALTER TABLE ONLY landing.rejected_row
    ADD CONSTRAINT rejected_row_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY landing.source_cursor
    ADD CONSTRAINT source_cursor_source_system_id_entity_fkey FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed(source_system_id, entity);

ALTER TABLE ONLY landing.source_cursor
    ADD CONSTRAINT source_cursor_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY landing.source_record_current
    ADD CONSTRAINT source_record_current_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE landing.source_record
    ADD CONSTRAINT source_record_load_batch_id_fkey FOREIGN KEY (load_batch_id) REFERENCES landing.load_batch(load_batch_id);

ALTER TABLE landing.source_record
    ADD CONSTRAINT source_record_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);


-- ===========================================================================
-- Foreign keys: summary
-- ===========================================================================

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.alert_daily
    ADD CONSTRAINT alert_daily_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY summary.alert_step_daily
    ADD CONSTRAINT alert_step_daily_automation_job_id_fkey FOREIGN KEY (automation_job_id) REFERENCES core.automation_job(automation_job_id);

ALTER TABLE ONLY summary.alert_step_daily
    ADD CONSTRAINT alert_step_daily_automation_rule_id_fkey FOREIGN KEY (automation_rule_id) REFERENCES core.automation_rule(automation_rule_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.alert_step_daily
    ADD CONSTRAINT alert_step_daily_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);

ALTER TABLE ONLY summary.customer_offering_daily
    ADD CONSTRAINT customer_offering_daily_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.customer_offering_daily
    ADD CONSTRAINT customer_offering_daily_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.customer_offering_daily
    ADD CONSTRAINT customer_offering_daily_unit_code_fkey FOREIGN KEY (unit_code) REFERENCES core.unit(unit_code);

ALTER TABLE ONLY summary.customer_risk_daily
    ADD CONSTRAINT customer_risk_daily_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.customer_risk_daily
    ADD CONSTRAINT customer_risk_daily_risk_model_id_fkey FOREIGN KEY (risk_model_id) REFERENCES core.risk_model(risk_model_id);

ALTER TABLE ONLY summary.rebuild_queue
    ADD CONSTRAINT rebuild_queue_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES core.customer(customer_id);

ALTER TABLE ONLY summary.rebuild_queue
    ADD CONSTRAINT rebuild_queue_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_norm_class_fkey FOREIGN KEY (norm_class) REFERENCES core.norm_class(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_norm_severity_fkey FOREIGN KEY (norm_severity) REFERENCES core.norm_severity(code);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_offering_id_fkey FOREIGN KEY (offering_id) REFERENCES core.offering(offering_id);

ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_source_identity_id_fkey FOREIGN KEY (source_identity_id) REFERENCES core.source_identity(source_identity_id);

-- ddl-lint: ignore the parent is a small reference or catalog table that is never deleted from (restrictive foreign key), so no delete scans the child
ALTER TABLE ONLY summary.ticket_daily
    ADD CONSTRAINT ticket_daily_source_system_id_fkey FOREIGN KEY (source_system_id) REFERENCES core.source_system(source_system_id);
