-- CEM (Customer Enterprise Management) hub schema -- DRAFT target state, revision 10
-- Target: Azure Database for PostgreSQL flexible server, PostgreSQL 17+.
-- Layers: landing (as-received changes) -> core (normalized) -> summary (rollups); fin (money).
-- Philosophy: metadata + correlation + link back to the source. No ticket/alert/finding content,
-- and no personal data of customers' staff.
-- Access control (roles, grants, network) is set up by infrastructure outside this file. Money tables
-- sit in their own schema so they can be restricted in one step. Nothing here is SECURITY DEFINER.
-- Every plpgsql function pins its own search_path (pg_catalog, pg_temp) and names everything else with its schema,
-- so a function planted in a schema on a caller's path cannot take the place of a built-in. The SQL functions the planner
-- inlines (core.deal_quantity, utc_today, sf_id18, lookup_by_any_id, sold_line_offering_as_of, sold_quantity_as_of) carry
-- no SET clause (it would stop the inlining), so their bodies use no operator or call that needs an implicit cast: typed
-- literals (0::numeric, 'UTC'::text) or OPERATOR(pg_catalog.x), which holds WHEN pg_catalog is searched first (the
-- default) and, for core.deal_quantity, whatever the path (every operator in it is schema-qualified).
-- Everything is UTC: every instant is timestamptz, every "day" is a UTC day, and a guard trigger on
-- every table and every partition refuses an insert, update or delete from a session whose time zone
-- is not UTC or whose DateStyle is not exactly ISO, MDY (so a timestamp sent without an offset can never be read as
-- local time). Local-time display, saved views, tokens and user accounts belong to the web app's own
-- database, not this one.
-- Everything is retained: no partition is ever dropped by this schema.
-- Cut-over windows are refreshed once per transaction, at commit, for the account families the transaction touched; summary
-- rollups are rebuilt from an identity-targeted rebuild queue that every change to a ticket, alert or service-target result
-- feeds. Every advisory lock in this file is transaction-scoped (pg_advisory_xact_lock[_shared]); none outlives its
-- transaction, so all are safe behind PgBouncer in transaction mode.

BEGIN;

-- Both extensions live in schema public (where a fresh database puts them); the schema is stated so that anything
-- here that must name an extension function or operator qualifies it public.x / OPERATOR(public.x). No function in this
-- file uses one: pg_trgm and btree_gist appear only as index operator classes.
CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;     -- name-similarity suggestions for the identity work queue
CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public;  -- no-overlap constraints on dated links, mappings and rates

CREATE SCHEMA landing;
CREATE SCHEMA core;
CREATE SCHEMA summary;
CREATE SCHEMA fin;

-- ---------------------------------------------------------------------------
-- Shared helpers
-- ---------------------------------------------------------------------------
-- Today as a UTC day, whatever the session's time zone. Unpinned and inlined on purpose (see core.deal_quantity):
-- every call in the body matches pg_catalog signatures exactly, with no implicit cast (the zone is typed text).
CREATE FUNCTION core.utc_today() RETURNS date
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT (now() AT TIME ZONE 'UTC'::text)::date
$$;

-- Refuses a write from a session that is not in UTC, or whose DateStyle is not exactly ISO, MDY. Attached to every
-- table and partition at the end of this file, and to each partition ensure_year_partitions creates.
-- A zone counts as UTC only if it is on the alias list below AND its offset right now is zero. A zone
-- that merely has offset 0 today (Europe/London in winter) is refused.
CREATE FUNCTION core.require_utc_session() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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

-- Refuses TRUNCATE. Attached to the audit logs, the cost table, the identity links, the cut-over rows and the landing
-- change history (parent and every partition), which are never emptied.
CREATE FUNCTION core.refuse_truncate() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION '%.% is never truncated', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END $$;

CREATE FUNCTION core.touch_updated_at() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;

-- Bumps updated_at only when something actually changed, so a re-pull of unchanged rows
-- does not mark them "changed today".
CREATE FUNCTION core.set_updated_at() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF NEW IS DISTINCT FROM OLD THEN
    NEW.updated_at := now();
  END IF;
  RETURN NEW;
END $$;

-- Rejects a loop in a single-column self-reference (ticket parent, migration chain, merge chain, ...).
-- Args: 0 = primary key column, 1 = self-referencing column.
-- Attach on UPDATE only, WHEN (NEW.col IS DISTINCT FROM OLD.col), so rows that do not touch the reference
-- never pay for it. There is no INSERT trigger: keys are GENERATED ALWAYS, so no existing row can point at a
-- row that is still being inserted, and a row pointing at itself is refused by a CHECK on each table.
CREATE FUNCTION core.reject_cycle() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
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
END $$;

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
CREATE FUNCTION core.ensure_year_partitions(p_parent regclass, p_from_year int, p_years int)
RETURNS int
LANGUAGE plpgsql
SET lock_timeout = '5s'
SET search_path = pg_catalog, pg_temp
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

-- Autovacuum never analyzes a partitioned parent (only its partitions), so the planner has no statistics for
-- queries that go through the parent. Schedule this nightly. Returns the number of parents analyzed.
CREATE FUNCTION core.analyze_partitioned_parents() RETURNS int
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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

-- Salesforce 15-character ids are case-sensitive; the 18-character form is not. Loaders store the
-- 18-character form; this converts a 15-character id typed into a lookup.
-- No SET search_path, deliberately: the function is an index expression (source_identity_sfkey_idx) and a
-- clause would stop the planner folding it into the calling query. It is safe unpinned because nothing in the body
-- needs an implicit cast: every operator has int4 or text on both sides, every call (length, ascii, substr,
-- generate_series, string_agg) takes exactly the types it is given, and the literals are typed. A planted
-- operator or function in another schema therefore never beats the pg_catalog one (tests/schema/round6_guards.sql).
CREATE FUNCTION core.sf_id18(p text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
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

-- ---------------------------------------------------------------------------
-- Audit of curated (human-decided) data. Money tables audit into fin.
-- ---------------------------------------------------------------------------
CREATE TABLE core.audit_log (
  audit_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  table_name  text NOT NULL,
  row_pk      text NOT NULL,
  action      text NOT NULL CHECK (action IN ('INSERT','UPDATE','DELETE')),
  actor       text NOT NULL,          -- the signed-in person, supplied by the app: set_config('cem.actor', ..., true)
  db_user     text NOT NULL,          -- the database login that made the change
  before_row  jsonb,
  after_row   jsonb,
  at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_log_row_idx ON core.audit_log (table_name, row_pk, at DESC);

CREATE TABLE fin.audit_log (LIKE core.audit_log INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE fin.audit_log ALTER COLUMN audit_id ADD GENERATED ALWAYS AS IDENTITY;
ALTER TABLE fin.audit_log ADD PRIMARY KEY (audit_id);
CREATE INDEX fin_audit_log_row_idx ON fin.audit_log (table_name, row_pk, at DESC);
CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON core.audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();
CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON fin.audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- Trigger args = the primary key column(s); a literal '--omit' ends them and every argument after it is a column
-- left out of the before/after JSON. Rows of fin tables are written to fin.audit_log.
CREATE FUNCTION core.audit_row() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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

-- ===========================================================================
-- CORE: source systems and normalization
-- ===========================================================================
-- What kind of system a source system is (crm, ticketing, ...). A lookup table, not a CHECK: an adopter adds the
-- kinds of system it has (billing, hr, ...). The rows are the families of data CEM itself models.
CREATE TABLE core.source_domain (
  code text PRIMARY KEY,
  name text NOT NULL
);
INSERT INTO core.source_domain (code, name) VALUES
  ('alerting', 'Alert platforms'),
  ('cem', 'CEM itself (rows CEM writes)'),
  ('crm', 'Customer relationship management: accounts, deals, sold lines'),
  ('finance', 'Finance and billing systems'),
  ('health', 'Customer health findings'),
  ('marketing', 'Marketing and lead systems'),
  ('telemetry', 'Product telemetry and usage measures'),
  ('ticketing', 'Ticketing and service-management systems');
CREATE TRIGGER source_domain_audit AFTER INSERT OR UPDATE OR DELETE ON core.source_domain
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('code');

CREATE TABLE core.source_system (
  source_system_id           smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code                       text NOT NULL UNIQUE,          -- 'salesforce', 'servicenow', 'tix_legacy', 'tix_new', ...
  name                       text NOT NULL,
  domain                     text NOT NULL REFERENCES core.source_domain,
  lifecycle                  text NOT NULL DEFAULT 'active' CHECK (lifecycle IN
                               ('planned','active','migrating_out','retired')),
  successor_source_system_id smallint REFERENCES core.source_system,
  record_url_template        text CHECK (record_url_template IS NULL OR record_url_template ~* '^https?://'),   -- e.g. https://x.service-now.com/incident.do?sys_id={key}
  created_at                 timestamptz NOT NULL DEFAULT now(),
  updated_at                 timestamptz NOT NULL DEFAULT now(),
  -- how the keys of this system are compared by core.lookup_by_any_id: 'plain' = case-insensitively; 'sf_id' =
  -- Salesforce ids, in their 18-character form, lower-cased. (Last column: the migration appends it.)
  key_format                 text NOT NULL DEFAULT 'plain' CHECK (key_format IN ('plain', 'sf_id')),
  CHECK (successor_source_system_id IS NULL OR successor_source_system_id <> source_system_id)
);
CREATE INDEX source_system_successor_idx ON core.source_system (successor_source_system_id)
  WHERE successor_source_system_id IS NOT NULL;
CREATE TRIGGER source_system_updated BEFORE UPDATE ON core.source_system
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER source_system_cycle_upd BEFORE UPDATE ON core.source_system
  FOR EACH ROW WHEN (NEW.successor_source_system_id IS DISTINCT FROM OLD.successor_source_system_id)
  EXECUTE FUNCTION core.reject_cycle('source_system_id', 'successor_source_system_id');

-- Two systems that use the same customer ID. Declared per pair, because a short numeric id that
-- happens to exist in two unrelated systems must not be treated as a match.
-- Keys are compared case-insensitively, except for a rule whose keys are Salesforce account ids
-- (key_is_salesforce_id): those are compared in their 18-character form, lower-cased (the 18-character form
-- is case-insensitive by construction), so a 15-character id meets its 18-character twin in any case, while two
-- 15-character ids that differ only by case stay different.
CREATE TABLE core.shared_key_rule (
  source_system_a      smallint NOT NULL REFERENCES core.source_system,
  source_system_b      smallint NOT NULL REFERENCES core.source_system,
  note                 text,
  key_is_salesforce_id boolean NOT NULL DEFAULT false,
  PRIMARY KEY (source_system_a, source_system_b),
  CHECK (source_system_a < source_system_b)
);
CREATE INDEX shared_key_rule_b_idx ON core.shared_key_rule (source_system_b);
CREATE TRIGGER shared_key_rule_audit AFTER INSERT OR UPDATE OR DELETE ON core.shared_key_rule
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_a', 'source_system_b');

-- Normalized vocabularies (small, CEM-owned; rows are never deleted)
CREATE TABLE core.norm_status (             -- work items: tickets, alerts, health findings
  code       text PRIMARY KEY,
  is_open    boolean NOT NULL,
  sort_order smallint NOT NULL
);
INSERT INTO core.norm_status VALUES
  ('new', true, 10), ('in_progress', true, 20), ('pending', true, 30),
  ('resolved', false, 40), ('closed', false, 50), ('cancelled', false, 60), ('unknown', true, 99);

CREATE TABLE core.norm_identity_status (    -- how a source system holds a customer
  code       text PRIMARY KEY,
  is_live    boolean NOT NULL,              -- true = still provisioned; an offboarding gap
  sort_order smallint NOT NULL
);
INSERT INTO core.norm_identity_status VALUES
  ('active', true, 10), ('suspended', true, 20), ('inactive', false, 30), ('deleted', false, 40),
  ('unknown', true, 99);                    -- unknown counts as live until someone maps it

CREATE TABLE core.norm_deal_stage (
  code       text PRIMARY KEY,
  is_open    boolean NOT NULL,
  is_won     boolean NOT NULL,
  sort_order smallint NOT NULL,
  CHECK (NOT (is_open AND is_won))
);
INSERT INTO core.norm_deal_stage VALUES
  ('open', true, false, 10), ('won', false, true, 20), ('lost', false, false, 30), ('unknown', true, false, 99);

CREATE TABLE core.norm_severity (
  code text PRIMARY KEY,
  rank smallint NOT NULL UNIQUE           -- 1 = most severe
);
INSERT INTO core.norm_severity VALUES
  ('critical', 1), ('high', 2), ('medium', 3), ('low', 4), ('info', 5), ('unknown', 9);

CREATE TABLE core.norm_priority (
  code text PRIMARY KEY,
  rank smallint NOT NULL UNIQUE           -- 1 = most urgent
);
INSERT INTO core.norm_priority VALUES ('p1', 1), ('p2', 2), ('p3', 3), ('p4', 4), ('p5', 5), ('unknown', 9);

CREATE TABLE core.norm_class (
  code        text PRIMARY KEY,
  description text NOT NULL
);
INSERT INTO core.norm_class VALUES
  ('incident', 'Something is broken or under threat'),
  ('security_alert', 'Ticket raised from the alert platform'),
  ('problem', 'Root-cause investigation, often a parent of incidents'),
  ('change', 'Planned change'),
  ('request', 'Service or information request'),
  ('task', 'Work item under a parent ticket'),
  ('other', 'Not yet classified');

-- Per-source translation of status / stage / severity / priority / class. Adding a source = adding rows.
CREATE TABLE core.code_map (
  source_system_id     smallint NOT NULL REFERENCES core.source_system,
  entity               text NOT NULL CHECK (entity IN ('ticket','alert','health_finding','identity','deal')),
  code_kind            text NOT NULL CHECK (code_kind IN ('status','severity','priority','class')),
  source_value         text NOT NULL,
  norm_status          text REFERENCES core.norm_status,
  norm_identity_status text REFERENCES core.norm_identity_status,
  norm_deal_stage      text REFERENCES core.norm_deal_stage,
  norm_severity        text REFERENCES core.norm_severity,
  norm_priority        text REFERENCES core.norm_priority,
  norm_class           text REFERENCES core.norm_class,
  note                 text,
  updated_at           timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source_system_id, entity, code_kind, source_value),
  CHECK (num_nonnulls(norm_status, norm_identity_status, norm_deal_stage,
                      norm_severity, norm_priority, norm_class) = 1),
  CHECK (CASE
           WHEN code_kind = 'severity' THEN norm_severity IS NOT NULL
           WHEN code_kind = 'priority' THEN norm_priority IS NOT NULL
           WHEN code_kind = 'class'    THEN norm_class IS NOT NULL
           WHEN entity = 'identity'    THEN norm_identity_status IS NOT NULL
           WHEN entity = 'deal'        THEN norm_deal_stage IS NOT NULL
           ELSE norm_status IS NOT NULL
         END)
);
CREATE TRIGGER code_map_updated BEFORE UPDATE ON core.code_map
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER code_map_audit AFTER INSERT OR UPDATE OR DELETE ON core.code_map
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_id', 'entity', 'code_kind', 'source_value');

-- ===========================================================================
-- CORE: identity spine
-- ===========================================================================
-- The neutral customer record. The hierarchy follows Salesforce (source_parent_customer_id, kept by
-- the loader) unless a steward overrides it; parent_customer_id is the parent in effect and is set
-- by trigger, never written directly. An override made by a steward stays until a steward removes it;
-- an override made by core.merge_customer() (parent_override_origin = 'merge') is dropped the next time
-- Salesforce changes source_parent_customer_id, so Salesforce leads again.
CREATE TABLE core.customer (
  customer_id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  public_id                   uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
  display_name                text NOT NULL,
  lifecycle_status            text NOT NULL DEFAULT 'active' CHECK (lifecycle_status IN
                                ('prospect','onboarding','active','offboarding','offboarded')),
  source_parent_customer_id   bigint REFERENCES core.customer,   -- what Salesforce says
  parent_is_overridden        boolean NOT NULL DEFAULT false,
  override_parent_customer_id bigint REFERENCES core.customer,   -- what a steward says (NULL = top level)
  parent_override_origin      text,                              -- who made the override: 'steward' (default) or 'merge' (written by core.merge_customer); NULL = no override
  parent_customer_id          bigint REFERENCES core.customer,   -- in effect; trigger-maintained
  merged_into_customer_id     bigint REFERENCES core.customer,   -- set only by core.merge_customer()
  onboarded_on                date,
  offboarded_on               date,
  version                     integer NOT NULL DEFAULT 1,        -- optimistic lock for steward edits
  created_at                  timestamptz NOT NULL DEFAULT now(),
  updated_at                  timestamptz NOT NULL DEFAULT now(),
  CHECK (parent_customer_id IS NULL OR parent_customer_id <> customer_id),
  CHECK (source_parent_customer_id IS NULL OR source_parent_customer_id <> customer_id),
  CHECK (override_parent_customer_id IS NULL OR override_parent_customer_id <> customer_id),
  CHECK (parent_is_overridden OR override_parent_customer_id IS NULL),
  CHECK (parent_override_origin IN ('steward','merge')),
  CHECK (parent_is_overridden = (parent_override_origin IS NOT NULL)),
  CHECK (merged_into_customer_id IS NULL OR merged_into_customer_id <> customer_id),
  CHECK (lifecycle_status <> 'offboarded' OR offboarded_on IS NOT NULL)
);
CREATE INDEX customer_parent_idx ON core.customer (parent_customer_id) WHERE parent_customer_id IS NOT NULL;
CREATE INDEX customer_source_parent_idx ON core.customer (source_parent_customer_id)
  WHERE source_parent_customer_id IS NOT NULL;
CREATE INDEX customer_override_parent_idx ON core.customer (override_parent_customer_id)
  WHERE override_parent_customer_id IS NOT NULL;
CREATE INDEX customer_merged_idx ON core.customer (merged_into_customer_id) WHERE merged_into_customer_id IS NOT NULL;
CREATE INDEX customer_name_trgm_idx ON core.customer USING gin (display_name gin_trgm_ops);
CREATE INDEX customer_lifecycle_idx ON core.customer (lifecycle_status);

-- Keeps the override bookkeeping (who made the override; a merge override gives way when Salesforce
-- moves the parent), sets the parent in effect, then rejects loops, a merged-away parent, and more than
-- 10 levels (counting both the ancestors of the new parent and the subtree being moved).
CREATE FUNCTION core.customer_hierarchy_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
-- BEFORE triggers fire in name order: "a_hierarchy" runs first so later ones see the parent in effect.
CREATE TRIGGER customer_a_hierarchy BEFORE INSERT OR UPDATE ON core.customer
  FOR EACH ROW EXECUTE FUNCTION core.customer_hierarchy_guard();
CREATE TRIGGER customer_updated BEFORE UPDATE ON core.customer
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER customer_audit AFTER INSERT OR UPDATE OR DELETE ON core.customer
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('customer_id');
CREATE TRIGGER customer_merge_cycle BEFORE UPDATE ON core.customer
  FOR EACH ROW WHEN (NEW.merged_into_customer_id IS DISTINCT FROM OLD.merged_into_customer_id)
  EXECUTE FUNCTION core.reject_cycle('customer_id', 'merged_into_customer_id');

-- One row per record that represents a customer (or, later, a lead) in any source system.
-- Salesforce keys are stored in their 18-character form.
CREATE TABLE core.source_identity (
  source_identity_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id   smallint NOT NULL REFERENCES core.source_system,
  entity_kind        text NOT NULL DEFAULT 'account' CHECK (entity_kind IN
                       ('account','organization','tenant','site','lead')),   -- 'lead' is future state
  source_key         text NOT NULL,                 -- the ID exactly as the source writes it
  source_name        text,                          -- company name, never a person's
  source_status      text,                          -- verbatim
  norm_status        text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_identity_status,
  source_parent_key  text,                          -- the source's own idea of the parent, verbatim
  source_url         text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  attributes         jsonb NOT NULL DEFAULT '{}',   -- rarely-filtered extras only
  first_seen_at      timestamptz NOT NULL DEFAULT now(),
  last_seen_at       timestamptz NOT NULL DEFAULT now(),   -- bumped on every pull; does not move updated_at
  source_deleted_at  timestamptz,                   -- when the source stopped returning this record
  source_updated_at  timestamptz,
  updated_at         timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, entity_kind, source_key)
);
CREATE INDEX source_identity_key_idx ON core.source_identity (lower(source_key));
-- Salesforce keys compare in 18-character lower-case form (a stored 15-character key is converted): core.lookup_by_any_id.
CREATE INDEX source_identity_sfkey_idx ON core.source_identity (lower(core.sf_id18(source_key)));
CREATE INDEX source_identity_name_trgm_idx ON core.source_identity USING gin (source_name gin_trgm_ops)
  WHERE entity_kind <> 'lead';
CREATE TRIGGER source_identity_updated BEFORE UPDATE ON core.source_identity
  FOR EACH ROW
  WHEN ((OLD.source_name, OLD.source_status, OLD.norm_status, OLD.source_parent_key, OLD.source_url,
         OLD.attributes, OLD.source_deleted_at, OLD.source_updated_at)
        IS DISTINCT FROM
        (NEW.source_name, NEW.source_status, NEW.norm_status, NEW.source_parent_key, NEW.source_url,
         NEW.attributes, NEW.source_deleted_at, NEW.source_updated_at))
  EXECUTE FUNCTION core.touch_updated_at();

-- Evidence that one system's record points at another system's record ("this ServiceNow company
-- carries Salesforce account id X"). Used to discover links transitively; never a link by itself.
CREATE TABLE core.identity_xref (
  identity_xref_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_identity_id   bigint NOT NULL REFERENCES core.source_identity,   -- the record carrying the reference
  ref_source_system_id smallint NOT NULL REFERENCES core.source_system,
  ref_source_key       text NOT NULL,
  ref_identity_id      bigint REFERENCES core.source_identity,           -- filled once that record is known
  evidence             text NOT NULL DEFAULT 'field_reference' CHECK (evidence IN ('field_reference','manual')),
  first_seen_at        timestamptz NOT NULL DEFAULT now(),
  last_seen_at         timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_identity_id, ref_source_system_id, ref_source_key),
  CHECK (ref_identity_id IS NULL OR ref_identity_id <> source_identity_id)
);
CREATE INDEX identity_xref_ref_idx ON core.identity_xref (ref_identity_id) WHERE ref_identity_id IS NOT NULL;
CREATE INDEX identity_xref_unresolved_idx ON core.identity_xref (ref_source_system_id, lower(ref_source_key))
  WHERE ref_identity_id IS NULL;
-- A steward's manual evidence is audited; loader-found references refresh last_seen_at on every pull and are not.
-- An UPDATE is audited when the row is manual before or after it, so demoting a manual row to field_reference (a loader
-- upsert) leaves its manual state in the log; a WHEN on an INSERT trigger cannot name OLD, hence two triggers.
CREATE TRIGGER identity_xref_audit AFTER INSERT ON core.identity_xref
  FOR EACH ROW WHEN (NEW.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');
CREATE TRIGGER identity_xref_audit_upd AFTER UPDATE ON core.identity_xref
  FOR EACH ROW WHEN (NEW.evidence = 'manual' OR OLD.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');
CREATE TRIGGER identity_xref_audit_del AFTER DELETE ON core.identity_xref
  FOR EACH ROW WHEN (OLD.evidence = 'manual')
  EXECUTE FUNCTION core.audit_row('identity_xref_id');

-- Dated link from a source identity to the CEM customer. A confirmed link is never repointed, deleted or
-- re-dated: it is ended and a new one is created, so "who owned this identity on date D" always has one
-- answer. While a link is only proposed, its start may still be corrected.
-- An identity shared by several accounts (one tenant serving a parent and its children) is linked
-- to their common ancestor by default; core.identity_allocation splits one identity across customers when
-- the source cannot tell the accounts apart.
CREATE TABLE core.identity_link (
  identity_link_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_identity_id bigint NOT NULL REFERENCES core.source_identity,
  customer_id        bigint NOT NULL REFERENCES core.customer,
  match_method       text NOT NULL CHECK (match_method IN
                       ('shared_key','reference','name_suggested','manual','merge')),
  confidence         numeric(4,3) NOT NULL CHECK (confidence BETWEEN 0 AND 1),
  link_status        text NOT NULL DEFAULT 'proposed' CHECK (link_status IN ('proposed','confirmed','rejected')),
  valid_from         timestamptz NOT NULL DEFAULT now(),
  valid_to           timestamptz,
  decided_by         text,
  decided_at         timestamptz,
  note               text,
  created_at         timestamptz NOT NULL DEFAULT now(),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  CHECK (link_status = 'proposed' OR decided_by IS NOT NULL),
  -- one customer per identity at any moment, across the whole history
  EXCLUDE USING gist (source_identity_id WITH =, tstzrange(valid_from, valid_to) WITH &&)
    WHERE (link_status = 'confirmed')
);
CREATE INDEX identity_link_identity_idx ON core.identity_link (source_identity_id, valid_to DESC NULLS FIRST)
  WHERE link_status = 'confirmed';
CREATE INDEX identity_link_customer_idx ON core.identity_link (customer_id) WHERE link_status = 'confirmed';
-- A retried loader batch cannot propose the same customer twice for one identity.
CREATE UNIQUE INDEX identity_link_open_proposal_uq ON core.identity_link (source_identity_id, customer_id)
  WHERE link_status = 'proposed' AND valid_to IS NULL;
CREATE INDEX identity_link_queue_idx ON core.identity_link (confidence DESC, identity_link_id)
  WHERE link_status = 'proposed';
CREATE TRIGGER identity_link_audit AFTER INSERT OR UPDATE OR DELETE ON core.identity_link
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('identity_link_id');
CREATE TRIGGER identity_link_no_truncate BEFORE TRUNCATE ON core.identity_link
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- Guards: a link cannot be repointed; a merged-away customer holds no current links; a customer can only be
-- marked merged once nothing current points at it any more (no open link, no customer with it as the parent in
-- effect; a survivor's own Salesforce parent may still name it, its override having taken over), which is the
-- state core.merge_customer() leaves before it marks. No session setting authorizes any of this.
CREATE FUNCTION core.merge_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER identity_link_merge_guard BEFORE INSERT OR UPDATE ON core.identity_link
  FOR EACH ROW EXECUTE FUNCTION core.merge_guard();

-- Link history is append-only: a link is never deleted, and once it has ended its end never moves. Its
-- start may change only while the link is still a proposal (including in the very update that confirms it);
-- once confirmed, the start is frozen. Status moves one way: proposed -> confirmed or rejected. A confirmed
-- link stays confirmed (it is ended by valid_to) and a rejected one is final, so history cannot be re-opened
-- by stepping a link back to proposed, re-dating it and confirming it again, nor hidden by rejecting it. Past
-- quantities and rollups are resolved through these dates, so rewriting them rewrites history; a proposal has
-- not been used yet, so correcting its start is safe.
CREATE FUNCTION core.identity_link_history_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER identity_link_history_guard BEFORE UPDATE OR DELETE ON core.identity_link
  FOR EACH ROW EXECUTE FUNCTION core.identity_link_history_guard();
CREATE TRIGGER customer_merge_guard BEFORE UPDATE ON core.customer
  FOR EACH ROW EXECUTE FUNCTION core.merge_guard();

-- The only way to merge a duplicate customer into a survivor. One transaction:
-- lifts the survivor out from under the duplicate if needed (the lift is a 'merge' override, which
-- gives way to Salesforce the next time its parent changes; it is skipped when the duplicate itself sits
-- under the survivor, where there is nothing to lift), moves the duplicate's children and current links to
-- the survivor, then marks the duplicate merged last: the guard on that mark accepts it only once no current
-- link and no child still points at the duplicate. A link that has not started yet is ended one microsecond
-- after its start (the end must be later than the start). Ended links and every other reference to the
-- duplicate (costs, service targets, past summaries) are resolved to the survivor when read, through
-- core.v_customer_resolved.
CREATE FUNCTION core.merge_customer(p_from bigint, p_into bigint, p_actor text)
RETURNS void
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
  identity_allocation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_identity_id     bigint NOT NULL REFERENCES core.source_identity,
  customer_id            bigint NOT NULL REFERENCES core.customer,
  share                  numeric(7,6) NOT NULL CHECK (share > 0 AND share <= 1),
  valid_from             date NOT NULL,
  valid_to               date,                          -- exclusive; NULL = open
  note                   text,
  decided_by             text NOT NULL,
  created_at             timestamptz NOT NULL DEFAULT now(),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  EXCLUDE USING gist (source_identity_id WITH =, customer_id WITH =, daterange(valid_from, valid_to) WITH &&)
);
CREATE INDEX identity_allocation_identity_idx ON core.identity_allocation (source_identity_id, valid_from);
CREATE INDEX identity_allocation_customer_idx ON core.identity_allocation (customer_id);
CREATE TRIGGER identity_allocation_audit AFTER INSERT OR UPDATE OR DELETE ON core.identity_allocation
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('identity_allocation_id');

-- Checked at commit: on every day an allocation of this identity starts within this row's dates (and on this
-- row's own start), the shares in force add up to at most 1.
CREATE FUNCTION core.identity_allocation_share_check() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '5s'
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
CREATE CONSTRAINT TRIGGER identity_allocation_share_sum AFTER INSERT OR UPDATE ON core.identity_allocation
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.identity_allocation_share_check();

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
-- Applied by core.v_ticket_live (and so v_ticket_effective), v_ticket_audit_mode, v_alert_effective,
-- v_health_finding_effective and v_after_cutover_record, through the maintained table
-- core.cutover_identity_window. A measure has no effective view: the summary job must apply this table
-- to measure_daily, using the source system of the measure's definition and the measure date.
CREATE TABLE core.source_cutover (
  source_cutover_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  legacy_source_system_id    smallint NOT NULL REFERENCES core.source_system,
  successor_source_system_id smallint NOT NULL REFERENCES core.source_system,
  entity                     text NOT NULL CHECK (entity IN ('ticket','alert','health_finding','measure')),
  customer_id                bigint REFERENCES core.customer,     -- NULL = everyone
  cutover_at                 timestamptz NOT NULL,
  note                       text,
  decided_by                 text NOT NULL,
  created_at                 timestamptz NOT NULL DEFAULT now(),
  updated_at                 timestamptz NOT NULL DEFAULT now(),
  CHECK (legacy_source_system_id <> successor_source_system_id),
  UNIQUE NULLS NOT DISTINCT (legacy_source_system_id, successor_source_system_id, entity, customer_id)
);
CREATE INDEX source_cutover_successor_idx ON core.source_cutover (successor_source_system_id);
CREATE INDEX source_cutover_customer_idx ON core.source_cutover (customer_id) WHERE customer_id IS NOT NULL;
CREATE TRIGGER source_cutover_updated BEFORE UPDATE ON core.source_cutover
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER source_cutover_audit AFTER INSERT OR UPDATE OR DELETE ON core.source_cutover
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_cutover_id');
-- The id is GENERATED ALWAYS, which still allows UPDATE ... SET source_cutover_id = DEFAULT (a new id from the sequence). The
-- cut-over statement triggers match the rows of the old and the new transition table on the id, so a row whose id moved
-- matched nothing there: no isolation refusal and no refresh request (and an id-only change can change which
-- row of a pair wins, the lowest id). Like core.ticket and core.alert, the id never changes; the trigger fires before
-- core.source_cutover_updated (names sort). It is an ordinary row trigger (not ENABLE ALWAYS), so, like every trigger of this
-- file, it does not fire in a session with session_replication_role = replica (a privileged setting).
CREATE FUNCTION core.refuse_cutover_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.source_cutover.source_cutover_id cannot be changed (source_cutover % -> %)', OLD.source_cutover_id, NEW.source_cutover_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER source_cutover_id_immutable BEFORE UPDATE ON core.source_cutover
  FOR EACH ROW WHEN (NEW.source_cutover_id IS DISTINCT FROM OLD.source_cutover_id)
  EXECUTE FUNCTION core.refuse_cutover_id_change();
-- A TRUNCATE would leave the stored windows stale, queue nothing and write no audit row: delete rows instead.
CREATE TRIGGER source_cutover_no_truncate BEFORE TRUNCATE ON core.source_cutover
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- ===========================================================================
-- CORE: people and teams (our own staff only; also the basis for labor cost)
-- ===========================================================================
-- The kind of work a team does (support, soc, ...). A lookup table, not a CHECK: the functions of a team are the
-- adopter's. Only 'other' (the default) is seeded here; seeds/example/ holds a sample list.
CREATE TABLE core.team_function (
  code text PRIMARY KEY,
  name text NOT NULL
);
INSERT INTO core.team_function (code, name) VALUES ('other', 'Other or not yet classified');
CREATE TRIGGER team_function_audit AFTER INSERT OR UPDATE OR DELETE ON core.team_function
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('code');

CREATE TABLE core.team (
  team_id    integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code       text NOT NULL UNIQUE,
  name       text NOT NULL,
  tier       smallint CHECK (tier BETWEEN 0 AND 5),      -- support tier, where it applies
  function   text NOT NULL DEFAULT 'other' REFERENCES core.team_function,
  is_active  boolean NOT NULL DEFAULT true,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER team_updated BEFORE UPDATE ON core.team
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- Company staff and groups that tickets are assigned to. Never a customer's person.
CREATE TABLE core.assignee (
  assignee_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  source_key       text NOT NULL,                  -- the source's user or group id
  username         text,
  display_name     text,
  email            text,
  kind             text NOT NULL DEFAULT 'person' CHECK (kind IN ('person','group','automation')),
  team_id          integer REFERENCES core.team,   -- steward-curated; loaders do not overwrite it
  updated_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key)
);
CREATE INDEX assignee_team_idx ON core.assignee (team_id);
CREATE TRIGGER assignee_updated BEFORE UPDATE ON core.assignee
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
-- Audited where a steward decides (team_id: on insert when it is set, and when it changes) and on delete; a loader
-- refreshing names, or inserting an assignee with no team, does not write audit rows. The e-mail address and the
-- display name and the user name are staff PII and are left out of the audit row.
CREATE TRIGGER assignee_audit_ins AFTER INSERT ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS NOT NULL)
  EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE TRIGGER assignee_audit_upd AFTER UPDATE ON core.assignee
  FOR EACH ROW WHEN (NEW.team_id IS DISTINCT FROM OLD.team_id)
  EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

CREATE TRIGGER assignee_audit_del AFTER DELETE ON core.assignee
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('assignee_id', '--omit', 'email', 'display_name', 'username');

-- ===========================================================================
-- CORE: catalog (family = business unit -> offering -> SKU)
-- ===========================================================================
CREATE TABLE core.unit (
  unit_code   text PRIMARY KEY,
  description text NOT NULL
);
-- Only the unit that fits any installation is seeded; seeds/example/ holds the endpoint family of units.
INSERT INTO core.unit VALUES ('each', 'Counted item with no finer unit');

CREATE TABLE core.product_family (
  product_family_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code              text NOT NULL UNIQUE,
  name              text NOT NULL,                 -- the family is the business unit
  is_active         boolean NOT NULL DEFAULT true,
  updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER product_family_updated BEFORE UPDATE ON core.product_family
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

CREATE TABLE core.offering (
  offering_id       integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  product_family_id integer NOT NULL REFERENCES core.product_family,
  code              text NOT NULL UNIQUE,
  name              text NOT NULL,
  default_unit_code text NOT NULL DEFAULT 'each' REFERENCES core.unit,
  is_active         boolean NOT NULL DEFAULT true,
  updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX offering_family_idx ON core.offering (product_family_id);
CREATE TRIGGER offering_updated BEFORE UPDATE ON core.offering
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- A conversion lets sold and observed quantities be compared when their units differ.
CREATE TABLE core.unit_conversion (
  unit_conversion_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  offering_id        integer REFERENCES core.offering,      -- NULL = applies to every offering
  from_unit_code     text NOT NULL REFERENCES core.unit,
  to_unit_code       text NOT NULL REFERENCES core.unit,
  factor             numeric(18,6) NOT NULL CHECK (factor > 0),
  valid_from         date NOT NULL DEFAULT DATE '1900-01-01',
  valid_to           date,
  CHECK (from_unit_code <> to_unit_code),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  EXCLUDE USING gist ((COALESCE(offering_id, 0)) WITH =, from_unit_code WITH =, to_unit_code WITH =,
                      daterange(valid_from, valid_to) WITH &&)
);
CREATE TRIGGER unit_conversion_audit AFTER INSERT OR UPDATE OR DELETE ON core.unit_conversion
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('unit_conversion_id');

-- Every SKU ever seen in a source, active or not. Never deleted. A SKU with no mapping rows is
-- "unmapped" unless a steward marks it ignored (is_ignored and replaced_by_sku_id are steward-owned;
-- loaders do not overwrite them).
CREATE TABLE core.sku (
  sku_id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id   smallint NOT NULL REFERENCES core.source_system,
  sku_code           text NOT NULL,
  name               text,
  source_status      text,
  is_active          boolean NOT NULL DEFAULT true,
  is_bundle          boolean NOT NULL DEFAULT false,
  is_ignored         boolean NOT NULL DEFAULT false,         -- not a countable product (fees, services, ...)
  replaced_by_sku_id bigint REFERENCES core.sku,             -- SKU migration chain
  first_seen_at      timestamptz NOT NULL DEFAULT now(),
  source_updated_at  timestamptz,
  updated_at         timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, sku_code),
  CHECK (replaced_by_sku_id IS NULL OR replaced_by_sku_id <> sku_id)
);
CREATE INDEX sku_replaced_by_idx ON core.sku (replaced_by_sku_id) WHERE replaced_by_sku_id IS NOT NULL;
CREATE TRIGGER sku_updated BEFORE UPDATE ON core.sku
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
-- Audited where a steward decides (is_ignored, replaced_by_sku_id: on insert when either is set, and when either
-- changes) and on delete; loader refreshes and plain inserts are not.
CREATE TRIGGER sku_audit_ins AFTER INSERT ON core.sku
  FOR EACH ROW WHEN (NEW.is_ignored OR NEW.replaced_by_sku_id IS NOT NULL)
  EXECUTE FUNCTION core.audit_row('sku_id');
CREATE TRIGGER sku_audit_upd AFTER UPDATE ON core.sku
  FOR EACH ROW WHEN ((NEW.is_ignored, NEW.replaced_by_sku_id) IS DISTINCT FROM (OLD.is_ignored, OLD.replaced_by_sku_id))
  EXECUTE FUNCTION core.audit_row('sku_id');
CREATE TRIGGER sku_audit_del AFTER DELETE ON core.sku
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sku_id');
CREATE TRIGGER sku_cycle_upd BEFORE UPDATE ON core.sku
  FOR EACH ROW WHEN (NEW.replaced_by_sku_id IS DISTINCT FROM OLD.replaced_by_sku_id)
  EXECUTE FUNCTION core.reject_cycle('sku_id', 'replaced_by_sku_id');

-- What a SKU delivers. Plain SKU = one row; bundle = several rows, possibly across families.
-- A line whose SKU has no row in force on the line's date uses the rows of the SKU that replaced it, and
-- so on down the replacement chain (core.v_sku_chain, up to 10 steps): the first SKU with a row in force wins.
CREATE TABLE core.sku_offering_map (
  sku_offering_map_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  sku_id              bigint NOT NULL REFERENCES core.sku,
  offering_id         integer NOT NULL REFERENCES core.offering,
  quantity_rule       text NOT NULL CHECK (quantity_rule IN
                        ('inherit',             -- offering quantity = line quantity
                         'ratio',               -- offering quantity = line quantity x quantity_ratio
                         'included_not_counted' -- delivered, but never a counted quantity
                        )),
  quantity_ratio      numeric(12,4) CHECK (quantity_ratio > 0),
  unit_code           text REFERENCES core.unit,
  valid_from          date NOT NULL DEFAULT DATE '1900-01-01',
  valid_to            date,
  decided_by          text NOT NULL,
  note                text,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  CHECK ((quantity_rule = 'ratio') = (quantity_ratio IS NOT NULL)),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  EXCLUDE USING gist (sku_id WITH =, offering_id WITH =, daterange(valid_from, valid_to) WITH &&)
);
CREATE INDEX sku_offering_map_offering_idx ON core.sku_offering_map (offering_id);
CREATE TRIGGER sku_offering_map_updated BEFORE UPDATE ON core.sku_offering_map
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER sku_offering_map_audit AFTER INSERT OR UPDATE OR DELETE ON core.sku_offering_map
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sku_offering_map_id');

-- Translates the product text on a ticket, alert or finding to an offering. Unmapped values queue up.
CREATE TABLE core.product_map (
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  source_product   text NOT NULL,
  offering_id      integer REFERENCES core.offering,
  map_status       text NOT NULL DEFAULT 'unmapped' CHECK (map_status IN ('unmapped','mapped','ignored')),
  decided_by       text,
  first_seen_at    timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source_system_id, source_product),
  CHECK ((map_status = 'mapped') = (offering_id IS NOT NULL))
);
CREATE INDEX product_map_offering_idx ON core.product_map (offering_id) WHERE offering_id IS NOT NULL;
CREATE INDEX product_map_unmapped_idx ON core.product_map (first_seen_at) WHERE map_status = 'unmapped';
CREATE TRIGGER product_map_updated BEFORE UPDATE ON core.product_map
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER product_map_audit AFTER INSERT OR UPDATE OR DELETE ON core.product_map
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('source_system_id', 'source_product');

-- ===========================================================================
-- CORE: deals (Salesforce opportunities) and what they sold
-- ===========================================================================
-- One row per opportunity. Its type and stage drive the contract status (core.v_contract): past the product
-- end date with a renewal still open = out of compliance; past it with the renewal closed lost = due for
-- offboarding. renews_deal_id links a renewal (auto-generated by the source) to the deal it renews;
-- parent_deal_id links an add-on ('expansion') or an 'amendment' to the deal it attaches to, so their
-- lines extend that contract's term instead of forming a contract of their own.
CREATE TABLE core.deal (
  deal_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id   smallint NOT NULL REFERENCES core.source_system,
  source_key         text NOT NULL,                -- opportunity id
  source_identity_id bigint NOT NULL REFERENCES core.source_identity,   -- the account on the opportunity
  deal_type          text NOT NULL DEFAULT 'other' CHECK (deal_type IN
                       ('new','renewal','expansion','amendment','other')),
  source_stage       text,
  norm_stage         text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_deal_stage,
  close_date         date,
  renews_deal_id     bigint REFERENCES core.deal,  -- the deal this one renews, where the source links them
  parent_deal_id     bigint REFERENCES core.deal,  -- the deal an add-on or amendment attaches to
  source_url         text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_deleted_at  timestamptz,
  source_updated_at  timestamptz,
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key),
  CHECK (renews_deal_id IS NULL OR renews_deal_id <> deal_id),
  CHECK (parent_deal_id IS NULL OR parent_deal_id <> deal_id)
);
CREATE INDEX deal_identity_idx ON core.deal (source_identity_id, close_date);
CREATE INDEX deal_renews_idx ON core.deal (renews_deal_id) WHERE renews_deal_id IS NOT NULL;
CREATE INDEX deal_parent_idx ON core.deal (parent_deal_id) WHERE parent_deal_id IS NOT NULL;
CREATE TRIGGER deal_updated BEFORE UPDATE ON core.deal
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER deal_cycle_upd BEFORE UPDATE ON core.deal
  FOR EACH ROW WHEN (NEW.renews_deal_id IS DISTINCT FROM OLD.renews_deal_id)
  EXECUTE FUNCTION core.reject_cycle('deal_id', 'renews_deal_id');
CREATE TRIGGER deal_parent_cycle_upd BEFORE UPDATE ON core.deal
  FOR EACH ROW WHEN (NEW.parent_deal_id IS DISTINCT FROM OLD.parent_deal_id)
  EXECUTE FUNCTION core.reject_cycle('deal_id', 'parent_deal_id');

-- One row per product line on a deal: SKU, quantity, product start and end date.
-- A bundle SKU and the offerings inside it may both appear as lines of the same deal, with the
-- quantity on either or on both; core.v_deal_offering resolves that per deal. A line with no start date
-- starts on its deal's close date, or failing that on the day the line was created.
CREATE TABLE core.sold_line (
  sold_line_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  deal_id           bigint NOT NULL REFERENCES core.deal,
  source_system_id  smallint NOT NULL REFERENCES core.source_system,
  source_key        text NOT NULL,                 -- opportunity line id
  sku_id            bigint NOT NULL REFERENCES core.sku,
  quantity          numeric(18,4) NOT NULL,        -- may be negative on an amendment deal
  unit_code         text REFERENCES core.unit,     -- only when the source line states it
  start_date        date,                          -- product start
  end_date          date,                          -- product end, inclusive
  source_status     text,
  source_url        text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_deleted_at timestamptz,
  source_updated_at timestamptz,
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key),
  CHECK (end_date IS NULL OR start_date IS NULL OR end_date >= start_date)
);
CREATE INDEX sold_line_deal_idx ON core.sold_line (deal_id);
CREATE INDEX sold_line_sku_idx ON core.sold_line (sku_id);
CREATE INDEX sold_line_term_idx ON core.sold_line (end_date, start_date);
CREATE TRIGGER sold_line_updated BEFORE UPDATE ON core.sold_line
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- How the bundle line and the offering lines of ONE deal combine for ONE offering.
-- Default (no row) is 'match': the two are expected to agree. A quantity only on the bundle applies
-- to each offering in it; a quantity only on the offering lines is used as is; equal on both is that
-- quantity. A quantity of exactly 1 (or -1) typed on one side, against more than 1 in absolute value typed on
-- the other (the typed figures, before any ratio or unit conversion), means "not stated" (someone typed 1 instead of a discount): the other side is used and nothing is
-- flagged. If both sides are typed above 1 in absolute value and they differ, that is treated as a data-entry
-- error: the deal goes to the review list and the larger is counted PROVISIONALLY (so no overage is claimed
-- on the strength of a typo) until Salesforce is corrected or a steward records which side is right.
-- The same holds when several bundle SKUs of one deal cover the same offering (their quantities are added
-- provisionally) and when the lines of one offering are in units that cannot be converted: the deal goes
-- to the review list until a steward decides.
CREATE TABLE core.deal_offering_override (
  deal_id        bigint NOT NULL REFERENCES core.deal,
  offering_id    integer NOT NULL REFERENCES core.offering,
  mode           text NOT NULL CHECK (mode IN
                   ('bundle_only',  -- the bundle line is right
                    'lines_only',   -- the offering lines are right
                    'sum',          -- both are right: the offering lines are extra, on top of the bundle
                    'fixed',        -- the steward states the number: fixed_quantity, in the offering's default unit
                    'ignore')),     -- contributes no quantity
  fixed_quantity numeric(18,4),     -- required when mode = 'fixed', NULL otherwise; counted while any line of the offering is in force
  decided_by     text NOT NULL,
  note           text,
  decided_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (deal_id, offering_id),
  CHECK ((mode = 'fixed') = (fixed_quantity IS NOT NULL))
);
CREATE INDEX deal_offering_override_offering_idx ON core.deal_offering_override (offering_id);
CREATE TRIGGER deal_offering_override_audit AFTER INSERT OR UPDATE OR DELETE ON core.deal_offering_override
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('deal_id', 'offering_id');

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
CREATE FUNCTION core.deal_quantity(p_mode text, p_bundle numeric, p_lines numeric, p_fixed numeric DEFAULT NULL,
                                   p_bundle_typed numeric DEFAULT NULL, p_lines_typed numeric DEFAULT NULL)
RETURNS numeric
LANGUAGE sql IMMUTABLE AS $$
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

-- ===========================================================================
-- CORE: tickets (legacy and new systems side by side)
-- ===========================================================================
CREATE TABLE core.ticket (
  ticket_id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id        smallint NOT NULL REFERENCES core.source_system,
  source_key              text NOT NULL,           -- the source's immutable id
  source_number           text,                    -- the number people quote, e.g. INC0012345
  source_url              text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_identity_id      bigint REFERENCES core.source_identity,   -- customer as that system knows it
  offering_id             integer REFERENCES core.offering,          -- resolved through core.product_map
  source_product          text,                    -- verbatim, kept even when offering_id resolves
  origin                  text NOT NULL DEFAULT 'other' CHECK (origin IN
                            ('alert','customer','internal','health_finding','other')),
  -- Audit mode: the new ticketing system showing a ticket while the legacy system still does the work.
  -- Stored for visibility only: excluded from counts, service targets and customer metrics.
  is_audit_mode           boolean NOT NULL DEFAULT false,
  source_class            text,
  norm_class              text NOT NULL DEFAULT 'other' REFERENCES core.norm_class,
  source_status           text,
  norm_status             text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_status,
  source_severity         text,
  norm_severity           text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_severity,
  source_priority         text,
  norm_priority           text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_priority,
  assignee_id             bigint REFERENCES core.assignee,
  team_id                 integer REFERENCES core.team,
  parent_ticket_id        bigint REFERENCES core.ticket,   -- may cross source systems
  migrated_from_ticket_id bigint REFERENCES core.ticket,   -- the same work item in the legacy system
  chain_root_ticket_id    bigint NOT NULL,                 -- the oldest ticket of this migration chain; its own id when it has none before it. Trigger-set
  chain_depth             smallint NOT NULL DEFAULT 0,     -- 0 at the root, +1 for each later hop. Trigger-set
  opened_at               timestamptz NOT NULL,            -- if the source has none: first-seen time, flagged below
  opened_at_is_estimated  boolean NOT NULL DEFAULT false,
  acknowledged_at         timestamptz,
  first_response_at       timestamptz,
  resolved_at             timestamptz,
  closed_at               timestamptz,
  time_worked_seconds     bigint CHECK (time_worked_seconds >= 0),   -- effort, where the source records it
  on_hold_seconds         bigint CHECK (on_hold_seconds >= 0),       -- paused time, where the source records it
  reopen_count            integer NOT NULL DEFAULT 0 CHECK (reopen_count >= 0),
  reassignment_count      integer NOT NULL DEFAULT 0 CHECK (reassignment_count >= 0),
  source_metrics          jsonb NOT NULL DEFAULT '{}',     -- that system's own success measures, verbatim
  source_deleted_at       timestamptz,
  source_updated_at       timestamptz,
  created_at              timestamptz NOT NULL DEFAULT now(),
  updated_at              timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key),
  CHECK (parent_ticket_id IS NULL OR parent_ticket_id <> ticket_id),
  CHECK (migrated_from_ticket_id IS NULL OR migrated_from_ticket_id <> ticket_id),
  CHECK (chain_depth BETWEEN 0 AND 20),                    -- chains longer than 20 hops are refused
  CHECK ((chain_depth = 0) = (migrated_from_ticket_id IS NULL))
);
-- A legacy ticket has at most one successor.
CREATE UNIQUE INDEX ticket_migrated_from_uq ON core.ticket (migrated_from_ticket_id)
  WHERE migrated_from_ticket_id IS NOT NULL;
CREATE INDEX ticket_identity_opened_idx ON core.ticket (source_identity_id, opened_at DESC, ticket_id DESC);
CREATE INDEX ticket_status_idx ON core.ticket (norm_status, norm_severity, opened_at);
CREATE INDEX ticket_opened_idx ON core.ticket (opened_at);
CREATE INDEX ticket_resolved_idx ON core.ticket (resolved_at) WHERE resolved_at IS NOT NULL;
CREATE INDEX ticket_updated_idx ON core.ticket (updated_at);
CREATE INDEX ticket_parent_idx ON core.ticket (parent_ticket_id) WHERE parent_ticket_id IS NOT NULL;
CREATE INDEX ticket_number_idx ON core.ticket (lower(source_number));
CREATE INDEX ticket_assignee_idx ON core.ticket (assignee_id, opened_at DESC);
CREATE INDEX ticket_team_idx ON core.ticket (team_id, opened_at DESC);
CREATE INDEX ticket_offering_idx ON core.ticket (offering_id, opened_at DESC);
CREATE INDEX ticket_audit_mode_idx ON core.ticket (opened_at) WHERE is_audit_mode;
-- The later members of a migration chain, found by the root. The root itself has depth 0 and is read by its
-- primary key, so the index holds only the migrated tickets (about one row in ten).
CREATE INDEX ticket_chain_idx ON core.ticket (chain_root_ticket_id) WHERE chain_depth > 0;
-- One identity's chained tickets in opened order (the customer ticket page; migration b0003).
CREATE INDEX ticket_chain_identity_idx ON core.ticket (source_identity_id, opened_at DESC, ticket_id DESC) WHERE chain_depth > 0;
CREATE TRIGGER ticket_updated BEFORE UPDATE ON core.ticket
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
-- Keeps chain_root_ticket_id and chain_depth: taken from the legacy ticket on insert and whenever
-- migrated_from_ticket_id changes. The BEFORE triggers sort first by name, so the chain is set before the loop
-- checks run. When a ticket's own root or depth changes, the AFTER trigger passes it down to its later hops
-- (rare: only a re-linked chain). A chain deeper than 20 hops fails the CHECK on chain_depth.
CREATE FUNCTION core.ticket_set_chain() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
-- Passes a changed root and depth down to the later hops. It writes only rows whose root or depth differ, so the
-- trigger that fires for each updated descendant finds every row already correct and writes nothing: re-pointing a
-- ticket with 4 later hops costs 5 row updates. No session state is involved.
CREATE FUNCTION core.ticket_propagate_chain() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER ticket_chain_set_ins BEFORE INSERT ON core.ticket
  FOR EACH ROW EXECUTE FUNCTION core.ticket_set_chain();
CREATE TRIGGER ticket_chain_set_upd BEFORE UPDATE ON core.ticket
  FOR EACH ROW WHEN (NEW.migrated_from_ticket_id IS DISTINCT FROM OLD.migrated_from_ticket_id)
  EXECUTE FUNCTION core.ticket_set_chain();
CREATE TRIGGER ticket_chain_propagate AFTER UPDATE ON core.ticket
  FOR EACH ROW WHEN ((NEW.chain_root_ticket_id, NEW.chain_depth) IS DISTINCT FROM (OLD.chain_root_ticket_id, OLD.chain_depth))
  EXECUTE FUNCTION core.ticket_propagate_chain();
CREATE TRIGGER ticket_parent_cycle_upd BEFORE UPDATE ON core.ticket
  FOR EACH ROW WHEN (NEW.parent_ticket_id IS DISTINCT FROM OLD.parent_ticket_id)
  EXECUTE FUNCTION core.reject_cycle('ticket_id', 'parent_ticket_id');
CREATE TRIGGER ticket_migrated_cycle_upd BEFORE UPDATE ON core.ticket
  FOR EACH ROW WHEN (NEW.migrated_from_ticket_id IS DISTINCT FROM OLD.migrated_from_ticket_id)
  EXECUTE FUNCTION core.reject_cycle('ticket_id', 'migrated_from_ticket_id');

-- Service-time targets. Each ticketing system has its own targets; the measurements are the same
-- four everywhere. When several rows match a ticket the highest precedence wins, and the lowest
-- sla_policy_id breaks a tie. CEM evaluates wall-clock targets; a business-hours target is recorded
-- from the source's own verdict (ticket_sla_result.source_reported).
CREATE TABLE core.sla_policy (
  sla_policy_id       integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id    smallint NOT NULL REFERENCES core.source_system,
  name                text NOT NULL,
  metric              text NOT NULL CHECK (metric IN
                        ('time_to_acknowledge','time_to_first_response','time_to_resolve','time_to_close')),
  norm_priority       text REFERENCES core.norm_priority,   -- NULL = any
  norm_severity       text REFERENCES core.norm_severity,   -- NULL = any
  norm_class          text REFERENCES core.norm_class,      -- NULL = any
  customer_id         bigint REFERENCES core.customer,      -- NULL = every customer
  precedence          smallint NOT NULL DEFAULT 0,
  target_seconds      integer NOT NULL CHECK (target_seconds > 0),
  business_hours_only boolean NOT NULL DEFAULT false,
  valid_from          date NOT NULL DEFAULT DATE '1900-01-01',
  valid_to            date,
  updated_at          timestamptz NOT NULL DEFAULT now(),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  UNIQUE NULLS NOT DISTINCT
    (source_system_id, metric, norm_priority, norm_severity, norm_class, customer_id, precedence, valid_from)
);
CREATE INDEX sla_policy_customer_idx ON core.sla_policy (customer_id) WHERE customer_id IS NOT NULL;
CREATE TRIGGER sla_policy_updated BEFORE UPDATE ON core.sla_policy
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER sla_policy_audit AFTER INSERT OR UPDATE OR DELETE ON core.sla_policy
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sla_policy_id');

CREATE TABLE core.ticket_sla_result (
  ticket_id       bigint NOT NULL REFERENCES core.ticket,
  sla_policy_id   integer NOT NULL REFERENCES core.sla_policy,
  elapsed_seconds integer CHECK (elapsed_seconds >= 0),    -- NULL while the clock is still running
  met             boolean,                                 -- NULL while still running and not yet breached
  source_reported boolean NOT NULL DEFAULT false,          -- true = the source's own verdict, not CEM's
  evaluated_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (ticket_id, sla_policy_id)
);
CREATE INDEX ticket_sla_result_policy_idx ON core.ticket_sla_result (sla_policy_id, met);

-- ===========================================================================
-- CORE: automation platform (alerts, the steps they pass through, the rules that judge them)
-- CEM is not an observability platform: it records that a step ran, whether it completed, and how
-- long it took. Nothing about what the step saw.
-- ===========================================================================
CREATE TABLE core.automation_job (
  automation_job_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id  smallint NOT NULL REFERENCES core.source_system,
  source_key        text NOT NULL,
  name              text NOT NULL,
  step_kind         text NOT NULL CHECK (step_kind IN ('enrichment','routing','evaluation','other')),
  is_active         boolean NOT NULL DEFAULT true,
  updated_at        timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key)
);
CREATE TRIGGER automation_job_updated BEFORE UPDATE ON core.automation_job
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- Rule metadata only; the rule logic stays in the platform.
CREATE TABLE core.automation_rule (
  automation_rule_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id      smallint NOT NULL REFERENCES core.source_system,
  source_key            text NOT NULL,
  source_version        text,
  name                  text NOT NULL,
  rule_kind             text NOT NULL CHECK (rule_kind IN ('threshold','pattern','exclusion')),
  scope                 text NOT NULL CHECK (scope IN ('global','customer')),
  source_identity_id    bigint REFERENCES core.source_identity,   -- the customer, for customer-scoped rules
  migrated_from_rule_id bigint REFERENCES core.automation_rule,   -- the same rule on the old platform
  is_active             boolean NOT NULL DEFAULT true,
  source_url            text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_updated_at     timestamptz,
  updated_at            timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key),
  CHECK ((scope = 'customer') = (source_identity_id IS NOT NULL)),
  CHECK (migrated_from_rule_id IS NULL OR migrated_from_rule_id <> automation_rule_id)
);
CREATE INDEX automation_rule_identity_idx ON core.automation_rule (source_identity_id)
  WHERE source_identity_id IS NOT NULL;
CREATE INDEX automation_rule_migrated_idx ON core.automation_rule (migrated_from_rule_id)
  WHERE migrated_from_rule_id IS NOT NULL;
CREATE TRIGGER automation_rule_updated BEFORE UPDATE ON core.automation_rule
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER automation_rule_cycle_upd BEFORE UPDATE ON core.automation_rule
  FOR EACH ROW WHEN (NEW.migrated_from_rule_id IS DISTINCT FROM OLD.migrated_from_rule_id)
  EXECUTE FUNCTION core.reject_cycle('automation_rule_id', 'migrated_from_rule_id');

-- Alert metadata. Partitioned by year, kept permanently, no default partition.
-- received_at is part of the alert's identity: every loader event for an alert must carry the
-- alert's original received time. Deliberately few indexes: highest-volume table.
CREATE TABLE core.alert (
  alert_id            bigint GENERATED ALWAYS AS IDENTITY,
  received_at         timestamptz NOT NULL,
  source_system_id    smallint NOT NULL REFERENCES core.source_system,
  source_key          text NOT NULL,
  source_url          text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_identity_id  bigint REFERENCES core.source_identity,
  offering_id         integer REFERENCES core.offering,
  source_product      text,
  alert_type          text,                          -- category label only, never the alert body
  source_severity     text,
  norm_severity       text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_severity,
  source_status       text,
  norm_status         text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_status,
  disposition         text NOT NULL DEFAULT 'pending' CHECK (disposition IN
                        ('pending','routed_to_customer','excluded_by_rule','closed_by_automation','handed_to_person')),
  disposition_at      timestamptz,
  disposition_rule_id bigint REFERENCES core.automation_rule,   -- the rule that decided it, if one did
  ticket_id           bigint REFERENCES core.ticket,            -- many alerts can fold into one ticket
  closed_at           timestamptz,
  source_metrics      jsonb NOT NULL DEFAULT '{}',
  source_updated_at   timestamptz,
  updated_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (alert_id, received_at),
  UNIQUE (source_system_id, source_key, received_at),
  -- a ticket may exist for any decided outcome (platforms open and auto-close tickets for audit)
  CHECK (ticket_id IS NULL OR disposition NOT IN ('pending','excluded_by_rule')),
  CHECK ((disposition = 'pending') = (disposition_at IS NULL))
) PARTITION BY RANGE (received_at);
CREATE INDEX alert_identity_idx ON core.alert (source_identity_id, received_at DESC);
CREATE INDEX alert_received_brin ON core.alert USING brin (received_at);   -- time-range scans of the daily rollups
CREATE INDEX alert_ticket_idx ON core.alert (ticket_id) WHERE ticket_id IS NOT NULL;
CREATE INDEX alert_rule_idx ON core.alert (disposition_rule_id, received_at) WHERE disposition_rule_id IS NOT NULL;
CREATE INDEX alert_pending_idx ON core.alert (received_at) WHERE disposition = 'pending';
CREATE INDEX alert_no_ticket_idx ON core.alert (disposition_at)
  WHERE disposition = 'handed_to_person' AND ticket_id IS NULL;
CREATE TRIGGER alert_updated BEFORE UPDATE ON core.alert
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();

-- The variable path an alert takes before it is closed or reaches a person. Partitioned by year like its alert.
CREATE TABLE core.alert_step (
  alert_step_id      bigint GENERATED ALWAYS AS IDENTITY,
  alert_id           bigint NOT NULL,
  alert_received_at  timestamptz NOT NULL,          -- same partition key as the alert
  step_seq           smallint NOT NULL,
  step_kind          text NOT NULL CHECK (step_kind IN ('enrichment','routing','evaluation','other')),
  automation_job_id  integer REFERENCES core.automation_job,
  automation_rule_id bigint REFERENCES core.automation_rule,
  outcome            text NOT NULL CHECK (outcome IN
                       ('succeeded','failed','timed_out','skipped','matched','not_matched')),
  started_at         timestamptz NOT NULL,
  ended_at           timestamptz,
  PRIMARY KEY (alert_step_id, alert_received_at),
  UNIQUE (alert_id, alert_received_at, step_seq),
  FOREIGN KEY (alert_id, alert_received_at) REFERENCES core.alert (alert_id, received_at),
  -- enrichment and routing: did the job complete. evaluation: did the rule match.
  CHECK ((step_kind = 'evaluation') OR outcome NOT IN ('matched','not_matched')),
  CHECK ((step_kind <> 'evaluation') OR outcome <> 'succeeded'),
  CHECK (ended_at IS NULL OR ended_at >= started_at)
) PARTITION BY RANGE (alert_received_at);
CREATE INDEX alert_step_received_brin ON core.alert_step USING brin (alert_received_at);   -- time-range scans of the daily rollups

-- ===========================================================================
-- CORE: health, usage and telemetry
-- ===========================================================================
-- A measure is a row, not a column: moving from endpoints to identities, replacing the health
-- database, or adding product telemetry means inserting a definition. When a source is replaced, the
-- new measure supersedes the old and the validity dates say which one counts on a given day.
CREATE TABLE core.measure_definition (
  measure_id            integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code                  text NOT NULL UNIQUE,
  name                  text NOT NULL,
  measure_kind          text NOT NULL CHECK (measure_kind IN
                          ('quantity','adoption','usage','maturity','telemetry','score')),
  source_system_id      smallint NOT NULL REFERENCES core.source_system,
  unit_code             text REFERENCES core.unit,
  rollup                text NOT NULL DEFAULT 'last' CHECK (rollup IN ('last','sum','avg','max')),
  is_overage_basis      boolean NOT NULL DEFAULT false,   -- compare against sold quantity
  higher_is_better      boolean,
  supersedes_measure_id integer REFERENCES core.measure_definition,
  valid_from            date NOT NULL DEFAULT DATE '1900-01-01',
  valid_to              date,
  is_active             boolean NOT NULL DEFAULT true,
  updated_at            timestamptz NOT NULL DEFAULT now(),
  CHECK (NOT is_overage_basis OR (measure_kind = 'quantity' AND unit_code IS NOT NULL)),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  CHECK (supersedes_measure_id IS NULL OR supersedes_measure_id <> measure_id)
);
CREATE INDEX measure_definition_source_idx ON core.measure_definition (source_system_id);
CREATE INDEX measure_definition_supersedes_idx ON core.measure_definition (supersedes_measure_id)
  WHERE supersedes_measure_id IS NOT NULL;
CREATE TRIGGER measure_definition_audit AFTER INSERT OR UPDATE OR DELETE ON core.measure_definition
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('measure_id');
CREATE TRIGGER measure_definition_updated BEFORE UPDATE ON core.measure_definition
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER measure_definition_cycle_upd BEFORE UPDATE ON core.measure_definition
  FOR EACH ROW WHEN (NEW.supersedes_measure_id IS DISTINCT FROM OLD.supersedes_measure_id)
  EXECUTE FUNCTION core.reject_cycle('measure_id', 'supersedes_measure_id');

-- One value per measure, customer identity, offering and reporting day (a daily snapshot).
CREATE TABLE core.measure_daily (
  measure_date       date NOT NULL,
  measure_id         integer NOT NULL REFERENCES core.measure_definition,
  source_identity_id bigint NOT NULL REFERENCES core.source_identity,
  offering_id        integer REFERENCES core.offering,      -- NULL = customer-wide measure
  value              numeric(20,4) NOT NULL,
  loaded_at          timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT (source_identity_id, measure_id, offering_id, measure_date)
) PARTITION BY RANGE (measure_date);
CREATE INDEX measure_daily_measure_idx ON core.measure_daily (measure_id, measure_date);

-- Health findings: metadata and a link back to the source, like tickets.
CREATE TABLE core.health_finding (
  health_finding_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id         smallint NOT NULL REFERENCES core.source_system,
  source_key               text NOT NULL,
  source_url               text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  source_identity_id       bigint REFERENCES core.source_identity,
  offering_id              integer REFERENCES core.offering,
  source_product           text,
  finding_type             text NOT NULL,
  source_severity          text,
  norm_severity            text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_severity,
  source_status            text,
  norm_status              text NOT NULL DEFAULT 'unknown' REFERENCES core.norm_status,
  detected_at              timestamptz NOT NULL,
  resolved_at              timestamptz,
  ticket_id                bigint REFERENCES core.ticket,          -- the ticket handling it, if any
  migrated_from_finding_id bigint REFERENCES core.health_finding,  -- the same finding in the old health source
  source_deleted_at        timestamptz,
  source_updated_at        timestamptz,
  updated_at               timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, source_key),
  CHECK (migrated_from_finding_id IS NULL OR migrated_from_finding_id <> health_finding_id)
);
CREATE INDEX health_finding_identity_idx ON core.health_finding (source_identity_id, detected_at DESC);
CREATE INDEX health_finding_ticket_idx ON core.health_finding (ticket_id) WHERE ticket_id IS NOT NULL;
CREATE INDEX health_finding_status_idx ON core.health_finding (norm_status, norm_severity, detected_at);
CREATE INDEX health_finding_offering_idx ON core.health_finding (offering_id) WHERE offering_id IS NOT NULL;
CREATE UNIQUE INDEX health_finding_migrated_uq ON core.health_finding (migrated_from_finding_id)
  WHERE migrated_from_finding_id IS NOT NULL;
CREATE TRIGGER health_finding_updated BEFORE UPDATE ON core.health_finding
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER health_finding_cycle_upd BEFORE UPDATE ON core.health_finding
  FOR EACH ROW WHEN (NEW.migrated_from_finding_id IS DISTINCT FROM OLD.migrated_from_finding_id)
  EXECUTE FUNCTION core.reject_cycle('health_finding_id', 'migrated_from_finding_id');

-- ===========================================================================
-- CORE: customer journey and churn risk
-- Today the journey runs from purchase to offboarding. Marketing and lead events are future state:
-- the types exist so that adding a marketing source later needs no schema change.
-- ===========================================================================
CREATE TABLE core.journey_event_type (
  code       text PRIMARY KEY,
  stage      text NOT NULL CHECK (stage IN
               ('awareness','evaluation','purchase','onboarding','adoption','renewal','expansion',
                'contraction','at_risk','offboarding')),
  name       text NOT NULL,
  is_future  boolean NOT NULL DEFAULT false,
  sort_order smallint NOT NULL
);
INSERT INTO core.journey_event_type VALUES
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

CREATE TABLE core.journey_event (
  journey_event_id   bigint GENERATED ALWAYS AS IDENTITY,
  occurred_at        timestamptz NOT NULL,
  event_type         text NOT NULL REFERENCES core.journey_event_type,
  source_system_id   smallint NOT NULL REFERENCES core.source_system,
  source_key         text NOT NULL,
  source_identity_id bigint NOT NULL REFERENCES core.source_identity,
  offering_id        integer REFERENCES core.offering,
  channel            text,                          -- campaign, landing page or channel label
  source_url         text CHECK (source_url IS NULL OR source_url ~* '^https?://'),
  attributes         jsonb NOT NULL DEFAULT '{}',
  loaded_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (journey_event_id, occurred_at),
  UNIQUE (source_system_id, source_key, event_type, occurred_at)
) PARTITION BY RANGE (occurred_at);
CREATE INDEX journey_event_identity_idx ON core.journey_event (source_identity_id, occurred_at DESC);
CREATE INDEX journey_event_type_idx ON core.journey_event (event_type, occurred_at);
CREATE INDEX journey_event_occurred_brin ON core.journey_event USING brin (occurred_at);   -- time-range scans of the rollups

-- A scoring method and its version. The method itself is defined outside the schema.
CREATE TABLE core.risk_model (
  risk_model_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code          text NOT NULL,
  version       integer NOT NULL CHECK (version > 0),
  description   text NOT NULL,
  is_current    boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (code, version)
);
CREATE UNIQUE INDEX risk_model_current_uq ON core.risk_model (code) WHERE is_current;

-- ===========================================================================
-- FIN: money (prices, labor rates, manually entered costs)
-- ===========================================================================
CREATE TABLE fin.sold_line_price (
  sold_line_id    bigint PRIMARY KEY REFERENCES core.sold_line,
  currency        char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  unit_price      numeric(18,4),
  discount_amount numeric(18,2),
  total_amount    numeric(18,2) NOT NULL,
  amount_basis    text NOT NULL CHECK (amount_basis IN ('term_total','annual','monthly','one_time')),
  updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER sold_line_price_updated BEFORE UPDATE ON fin.sold_line_price
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER sold_line_price_audit AFTER INSERT OR UPDATE OR DELETE ON fin.sold_line_price
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('sold_line_id');

CREATE TABLE fin.fx_rate (
  currency          char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  rate_date         date NOT NULL,
  rate_to_usd       numeric(18,8) NOT NULL CHECK (rate_to_usd > 0),
  PRIMARY KEY (currency, rate_date),
  CONSTRAINT fx_rate_not_usd CHECK (currency <> 'USD')   -- the reporting currency is USD: its rate is 1, no row
);
COMMENT ON TABLE fin.fx_rate IS 'Exchange rates to the reporting currency, which is USD: one row per currency and date. USD itself has no row (its rate is 1 by definition).';
COMMENT ON COLUMN fin.fx_rate.rate_to_usd IS 'Units of USD for one unit of the currency on rate_date (USD is the reporting currency).';
CREATE TRIGGER fx_rate_audit AFTER INSERT OR UPDATE OR DELETE ON fin.fx_rate
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('currency', 'rate_date');

CREATE TABLE fin.cost_category (
  code       text PRIMARY KEY,
  name       text NOT NULL,
  cost_class text NOT NULL CHECK (cost_class IN ('operational','goods'))   -- people vs license/infra
);
-- No rows are seeded: the cost categories are the adopter's (seeds/example/ holds a sample list).

-- Hourly cost of a team's time. Used only as a KEY for spreading entered labor cost across
-- customers by effort; the entered cost in fin.cost_entry is the authoritative total.
CREATE TABLE fin.labor_rate (
  labor_rate_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  team_id       integer NOT NULL REFERENCES core.team,
  currency      char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  hourly_rate   numeric(12,2) NOT NULL CHECK (hourly_rate >= 0),
  valid_from    date NOT NULL,
  valid_to      date,
  entered_by    text NOT NULL,
  entered_at    timestamptz NOT NULL DEFAULT now(),
  CHECK (valid_to IS NULL OR valid_to > valid_from),
  EXCLUDE USING gist (team_id WITH =, daterange(valid_from, valid_to) WITH &&)
);
CREATE TRIGGER labor_rate_audit AFTER INSERT OR UPDATE OR DELETE ON fin.labor_rate
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('labor_rate_id');

-- Costs entered by form. CEM is the system of record here, so rows are immutable:
-- a correction is a new row that supersedes the old one. The superseded flag can only be set by the
-- insert of that superseding row, so a cost cannot be hidden without a replacement, and the table
-- cannot be truncated.
CREATE TABLE fin.cost_entry (
  cost_entry_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  submission_id       uuid NOT NULL UNIQUE,        -- generated by the form; a double submit is rejected
  cost_category       text NOT NULL REFERENCES fin.cost_category,
  period_start        date NOT NULL,
  period_end          date NOT NULL,                -- exclusive
  amount              numeric(18,2) NOT NULL,
  currency            char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  customer_id         bigint REFERENCES core.customer,          -- scope: any combination may be NULL
  offering_id         integer REFERENCES core.offering,
  product_family_id   integer REFERENCES core.product_family,
  team_id             integer REFERENCES core.team,
  allocation_method   text NOT NULL DEFAULT 'unallocated' CHECK (allocation_method IN
                        ('direct','by_time_worked','by_ticket_count','by_quantity','unallocated')),
  fte                 numeric(8,2) CHECK (fte >= 0),             -- headcount behind a labor entry, optional
  note                text,
  entered_by          text NOT NULL,
  entered_at          timestamptz NOT NULL DEFAULT now(),
  supersedes_entry_id bigint REFERENCES fin.cost_entry,
  is_superseded       boolean NOT NULL DEFAULT false,
  CHECK (period_end > period_start),
  CHECK (supersedes_entry_id IS NULL OR supersedes_entry_id <> cost_entry_id)
);
CREATE UNIQUE INDEX cost_entry_supersedes_uq ON fin.cost_entry (supersedes_entry_id)
  WHERE supersedes_entry_id IS NOT NULL;
CREATE INDEX cost_entry_period_idx ON fin.cost_entry (period_start, period_end) WHERE NOT is_superseded;
CREATE INDEX cost_entry_customer_idx ON fin.cost_entry (customer_id, period_start) WHERE customer_id IS NOT NULL;
CREATE INDEX cost_entry_offering_idx ON fin.cost_entry (offering_id) WHERE offering_id IS NOT NULL;
CREATE INDEX cost_entry_family_idx ON fin.cost_entry (product_family_id) WHERE product_family_id IS NOT NULL;
CREATE INDEX cost_entry_team_idx ON fin.cost_entry (team_id) WHERE team_id IS NOT NULL;
CREATE INDEX cost_entry_category_idx ON fin.cost_entry (cost_category, period_start);

CREATE FUNCTION fin.cost_entry_guard() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER cost_entry_guard BEFORE INSERT OR UPDATE OR DELETE ON fin.cost_entry
  FOR EACH ROW EXECUTE FUNCTION fin.cost_entry_guard();
-- Marks the row a new entry supersedes. Runs after the insert, so the superseding row exists when the guard
-- above checks the flag change.
CREATE FUNCTION fin.cost_entry_mark_superseded() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  UPDATE fin.cost_entry SET is_superseded = true
  WHERE cost_entry_id = NEW.supersedes_entry_id AND NOT is_superseded;
  RETURN NULL;
END $$;
CREATE TRIGGER cost_entry_mark_superseded AFTER INSERT ON fin.cost_entry
  FOR EACH ROW WHEN (NEW.supersedes_entry_id IS NOT NULL)
  EXECUTE FUNCTION fin.cost_entry_mark_superseded();
CREATE TRIGGER cost_entry_audit AFTER INSERT OR UPDATE ON fin.cost_entry
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('cost_entry_id');
CREATE TRIGGER cost_entry_no_truncate BEFORE TRUNCATE ON fin.cost_entry
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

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
  feed_id               smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id      smallint NOT NULL REFERENCES core.source_system,
  entity                text NOT NULL,                  -- 'account', 'deal', 'ticket', 'alert', ...
  description           text NOT NULL,
  lands_in              text NOT NULL CHECK (lands_in IN ('landing','core')),  -- 'core' = high-volume stream that skips landing
  expected_interval     interval NOT NULL CHECK (expected_interval > interval '0'),  -- how often a successful load is expected
  late_after            interval NOT NULL,              -- no success for this long = late
  max_run_time          interval NOT NULL DEFAULT '1 hour' CHECK (max_run_time > interval '0'),  -- 'running' longer than this = stuck
  max_reject_ratio      numeric(5,4) NOT NULL DEFAULT 0.01 CHECK (max_reject_ratio BETWEEN 0 AND 1),
  zero_rows_is_suspect  boolean NOT NULL DEFAULT false, -- a successful run that received nothing is a warning
  owner_team_id         integer REFERENCES core.team,
  is_enabled            boolean NOT NULL DEFAULT true,
  paused_until          timestamptz,
  retired_at            timestamptz,
  created_at            timestamptz NOT NULL DEFAULT now(),
  updated_at            timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_system_id, entity),
  CHECK (late_after >= expected_interval)
);
CREATE INDEX feed_owner_team_idx ON landing.feed (owner_team_id) WHERE owner_team_id IS NOT NULL;
CREATE TRIGGER feed_updated BEFORE UPDATE ON landing.feed
  FOR EACH ROW EXECUTE FUNCTION core.set_updated_at();
CREATE TRIGGER feed_audit AFTER INSERT OR UPDATE OR DELETE ON landing.feed
  FOR EACH ROW EXECUTE FUNCTION core.audit_row('feed_id');

-- One row per run of a feed, including failed runs and the streams that skip landing.
CREATE TABLE landing.load_batch (
  load_batch_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  entity           text NOT NULL,                   -- every feed records its runs here, including the streams that skip landing
  load_kind        text NOT NULL CHECK (load_kind IN ('delta','full_compare','backfill')),
  status           text NOT NULL DEFAULT 'running'
                   CONSTRAINT load_batch_status_check CHECK (status IN ('running','succeeded','failed','stopped')),
  started_at       timestamptz NOT NULL DEFAULT now(),
  finished_at      timestamptz,                     -- NULL exactly while running
  rows_received    bigint NOT NULL DEFAULT 0,
  rows_changed     bigint NOT NULL DEFAULT 0,
  rows_rejected    bigint NOT NULL DEFAULT 0,
  watermark_to     text,                            -- cursor reached by this batch
  error            text,
  CHECK ((status = 'running') = (finished_at IS NULL)),
  CHECK (finished_at IS NULL OR finished_at >= started_at),
  FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed (source_system_id, entity)
);
COMMENT ON COLUMN landing.load_batch.status IS
  'running | succeeded | failed | stopped (ended by pause or cancel before the end of its data; neither success nor failure)';
CREATE INDEX load_batch_source_idx ON landing.load_batch (source_system_id, entity, started_at DESC);
CREATE INDEX load_batch_success_idx ON landing.load_batch (source_system_id, entity, finished_at DESC NULLS LAST)
  WHERE status = 'succeeded';

-- Where each feed left off.
CREATE TABLE landing.source_cursor (
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  entity           text NOT NULL,
  watermark        text NOT NULL,
  last_success_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source_system_id, entity),
  FOREIGN KEY (source_system_id, entity) REFERENCES landing.feed (source_system_id, entity)
);

-- Latest known version of each record: one probe answers "has it changed?" without touching history.
CREATE TABLE landing.source_record_current (
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  entity           text NOT NULL,
  source_key       text NOT NULL,
  payload_hash     bytea NOT NULL,
  is_deleted       boolean NOT NULL DEFAULT false,
  last_received_at timestamptz NOT NULL,
  PRIMARY KEY (source_system_id, entity, source_key)
);

-- One row per changed version of a source record. Content fields and customers' personal data are
-- stripped before landing.
CREATE TABLE landing.source_record (
  source_record_id  bigint GENERATED ALWAYS AS IDENTITY,
  received_at       timestamptz NOT NULL DEFAULT now(),
  source_system_id  smallint NOT NULL REFERENCES core.source_system,
  entity            text NOT NULL,
  source_key        text NOT NULL,
  load_batch_id     bigint NOT NULL REFERENCES landing.load_batch,
  payload           jsonb NOT NULL,
  payload_hash      bytea NOT NULL,
  is_deleted        boolean NOT NULL DEFAULT false, -- the source no longer has the record
  source_updated_at timestamptz,
  PRIMARY KEY (source_record_id, received_at)
) PARTITION BY RANGE (received_at);
CREATE INDEX source_record_key_idx ON landing.source_record
  (source_system_id, entity, source_key, received_at DESC);
CREATE INDEX source_record_batch_idx ON landing.source_record (load_batch_id);
CREATE INDEX source_record_received_brin ON landing.source_record USING brin (received_at);   -- time-range scans

-- The change history is never truncated (parent here; each partition gets its own trigger from
-- core.ensure_year_partitions, and the bootstrap block at the end of this file covers the existing ones).
CREATE TRIGGER source_record_no_truncate BEFORE TRUNCATE ON landing.source_record
  FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate();

-- Rows a loader could not place (no partition for their year, failed constraint). Never silent.
CREATE TABLE landing.rejected_row (
  rejected_row_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source_system_id smallint NOT NULL REFERENCES core.source_system,
  entity           text NOT NULL,
  source_key       text,
  load_batch_id    bigint REFERENCES landing.load_batch,
  reason           text NOT NULL,
  payload          jsonb,
  rejected_at      timestamptz NOT NULL DEFAULT now(),
  resolved_at      timestamptz
);
CREATE INDEX rejected_row_open_idx ON landing.rejected_row (source_system_id, entity, rejected_at)
  WHERE resolved_at IS NULL;
CREATE INDEX rejected_row_batch_idx ON landing.rejected_row (load_batch_id) WHERE load_batch_id IS NOT NULL;

-- ===========================================================================
-- SUMMARY: daily rollups (UTC days) for the command-center view and BI tools.
-- Ticket and alert rollups are keyed by SOURCE IDENTITY, not customer. The customer is resolved
-- when read, so correcting an identity link corrects every past day with no rebuild.
-- ===========================================================================
CREATE TABLE summary.ticket_daily (
  ticket_daily_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  activity_date              date NOT NULL,
  source_system_id           smallint NOT NULL REFERENCES core.source_system,
  source_identity_id         bigint REFERENCES core.source_identity,   -- NULL = ticket named no customer
  offering_id                integer REFERENCES core.offering,
  norm_class                 text NOT NULL REFERENCES core.norm_class,
  norm_severity              text NOT NULL REFERENCES core.norm_severity,
  opened_count               integer NOT NULL DEFAULT 0,
  top_level_opened_count     integer NOT NULL DEFAULT 0,   -- excludes child tickets
  resolved_count             integer NOT NULL DEFAULT 0,
  closed_count               integer NOT NULL DEFAULT 0,
  open_backlog_count         integer NOT NULL DEFAULT 0,   -- open at end of day: a snapshot, never restated
  reopened_count             integer NOT NULL DEFAULT 0,
  sla_met_count              integer NOT NULL DEFAULT 0,
  sla_missed_count           integer NOT NULL DEFAULT 0,
  sum_ack_seconds            bigint NOT NULL DEFAULT 0,
  sum_first_response_seconds bigint NOT NULL DEFAULT 0,
  sum_resolve_seconds        bigint NOT NULL DEFAULT 0,
  sum_time_worked_seconds    bigint NOT NULL DEFAULT 0,
  audit_mode_opened_count    integer NOT NULL DEFAULT 0,   -- visibility only; in none of the counts above
  refreshed_at               timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT
    (activity_date, source_system_id, source_identity_id, offering_id, norm_class, norm_severity)
);
CREATE INDEX ticket_daily_identity_idx ON summary.ticket_daily (source_identity_id, activity_date);

CREATE TABLE summary.alert_daily (
  alert_daily_id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  activity_date              date NOT NULL,
  source_system_id           smallint NOT NULL REFERENCES core.source_system,
  source_identity_id         bigint REFERENCES core.source_identity,
  offering_id                integer REFERENCES core.offering,
  norm_severity              text NOT NULL REFERENCES core.norm_severity,
  received_count             integer NOT NULL DEFAULT 0,
  routed_to_customer_count   integer NOT NULL DEFAULT 0,
  excluded_by_rule_count     integer NOT NULL DEFAULT 0,
  closed_by_automation_count integer NOT NULL DEFAULT 0,
  handed_to_person_count     integer NOT NULL DEFAULT 0,
  pending_count              integer NOT NULL DEFAULT 0,
  sum_to_disposition_ms      bigint NOT NULL DEFAULT 0,
  refreshed_at               timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT (activity_date, source_system_id, source_identity_id, offering_id, norm_severity)
);
CREATE INDEX alert_daily_identity_idx ON summary.alert_daily (source_identity_id, activity_date);

-- Per-job and per-rule automation totals.
CREATE TABLE summary.alert_step_daily (
  alert_step_daily_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  activity_date       date NOT NULL,
  source_system_id    smallint NOT NULL REFERENCES core.source_system,
  step_kind           text NOT NULL CHECK (step_kind IN ('enrichment','routing','evaluation','other')),
  automation_job_id   integer REFERENCES core.automation_job,
  automation_rule_id  bigint REFERENCES core.automation_rule,
  outcome             text NOT NULL,
  step_count          bigint NOT NULL DEFAULT 0,
  sum_duration_ms     bigint NOT NULL DEFAULT 0,
  max_duration_ms     bigint NOT NULL DEFAULT 0,
  refreshed_at        timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT
    (activity_date, source_system_id, step_kind, automation_job_id, automation_rule_id, outcome)
);
CREATE INDEX alert_step_daily_job_idx ON summary.alert_step_daily (automation_job_id, activity_date)
  WHERE automation_job_id IS NOT NULL;
CREATE INDEX alert_step_daily_rule_idx ON summary.alert_step_daily (automation_rule_id, activity_date)
  WHERE automation_rule_id IS NOT NULL;

-- Sold versus observed. 'self' rows are one account's own figures; 'family' rows (top-level accounts
-- only) add up the whole account family, because a contract on any account in a family can cover the
-- others. Overage is judged on the family row and the self rows show where the usage sits.
-- customer_id NULL = quantity on identities not matched to a customer; offering_id NULL = quantity
-- on SKUs not mapped to an offering. A NULL side means "nothing in this unit": no overage is claimed
-- unless both sides are present.
CREATE TABLE summary.customer_offering_daily (
  customer_offering_daily_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  snapshot_date     date NOT NULL,
  customer_id       bigint REFERENCES core.customer,
  rollup_level      text NOT NULL DEFAULT 'self' CHECK (rollup_level IN ('self','family')),
  offering_id       integer REFERENCES core.offering,
  unit_code         text REFERENCES core.unit,
  sold_quantity     numeric(20,4),
  observed_quantity numeric(20,4),
  overage_quantity  numeric(20,4) GENERATED ALWAYS AS
                      (CASE WHEN sold_quantity IS NULL OR observed_quantity IS NULL THEN NULL
                            ELSE GREATEST(observed_quantity - sold_quantity, 0) END) STORED,
  refreshed_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT (snapshot_date, customer_id, rollup_level, offering_id, unit_code)
);
CREATE INDEX customer_offering_daily_customer_idx ON summary.customer_offering_daily (customer_id, snapshot_date);
CREATE INDEX customer_offering_daily_overage_idx ON summary.customer_offering_daily
  (snapshot_date, rollup_level, overage_quantity DESC) WHERE overage_quantity > 0;

-- Churn-risk score per customer per day, with the signals that drove it. Point-in-time; never restated.
CREATE TABLE summary.customer_risk_daily (
  snapshot_date date NOT NULL,
  customer_id   bigint NOT NULL REFERENCES core.customer,
  risk_model_id integer NOT NULL REFERENCES core.risk_model,
  score         numeric(5,2) NOT NULL CHECK (score BETWEEN 0 AND 100),
  band          text NOT NULL CHECK (band IN ('low','medium','high','critical')),
  drivers       jsonb NOT NULL DEFAULT '[]',       -- [{"signal":"open_sev1","value":3,"points":18.5}, ...]
  refreshed_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (snapshot_date, customer_id, risk_model_id)
);
CREATE INDEX customer_risk_daily_rank_idx ON summary.customer_risk_daily (snapshot_date, risk_model_id, score DESC);
CREATE INDEX customer_risk_daily_customer_idx ON summary.customer_risk_daily (customer_id, snapshot_date);

-- Which days of which summary are complete. A day with no row here was never built: readers must
-- treat it as missing, not as zero.
CREATE TABLE summary.day_state (
  summary_table text NOT NULL,
  day           date NOT NULL,
  status        text NOT NULL CHECK (status IN ('building','complete')),
  completed_at  timestamptz,
  PRIMARY KEY (summary_table, day)
);

-- Work for the rollup job, filled by triggers whenever something changes that past rollups depend on.
-- A trigger skips nothing it cannot prove irrelevant: every insert, delete and update of a ticket or alert queues
-- the identities it touches, unless an update changed nothing but housekeeping columns (core.queue_ticket_rebuild
-- and core.queue_alert_rebuild state those lists). A trigger never looks at another transaction's rows: it
-- skips a row only when the same transaction already queued the same scope and target (queued_xid =
-- pg_current_xact_id(), and for a day-based scope an earlier or equal from_day), so a bulk load does not flood the
-- queue and no change is ever lost to a row that belongs to someone else. The job calls summary.claim_rebuild():
-- ONE statement that marks every unprocessed row processed and returns them coalesced to one row per scope and
-- target (the earliest from_day, the number of rows behind it). A row a writer has not yet committed is not
-- claimed; it stays unprocessed and is claimed by the next call, together with the data change it belongs to. Run
-- the claim and the rebuild in one transaction so a failed run rolls the claim back; a job that commits the claim
-- first must re-queue what it was handed when it fails. summary.v_rebuild_pending is a read-only monitor of what
-- is still waiting and must not be used to claim. summary.purge_rebuild_queue() deletes processed rows after 30 days.
--
-- What the job rebuilds for each scope:
--   ticket_day / alert_day            rebuild that source identity's rows of ticket_daily / alert_daily from from_day
--   ticket_noid_day / alert_noid_day  the same for the rows whose source_identity_id is NULL (records that name no customer)
--   ticket_all_day / alert_all_day    rebuild every identity from from_day (a cut-over for everyone moved)
CREATE TABLE summary.rebuild_queue (
  rebuild_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  scope              text NOT NULL CHECK (scope IN
                       ('identity',    -- sold-vs-observed for one identity's customer: its link, deals or sold lines changed
                        'customer',    -- a customer moved in the hierarchy or was merged: rebuild it and both family totals
                        'ticket_day',  -- a ticket of source_identity_id was inserted, changed or deleted, or a service-time
                                       -- result of one changed: rebuild that identity's ticket_daily from from_day
                        'ticket_noid_day',   -- the same for a ticket that names no identity (ticket_daily rows with NULL identity)
                        'ticket_all_day',    -- an everyone cut-over for tickets changed: rebuild every identity from from_day
                        'alert_day',   -- an alert of source_identity_id was inserted, changed or deleted: rebuild that
                                       -- identity's alert_daily from from_day
                        'alert_noid_day',    -- the same for an alert that names no identity
                        'alert_all_day',     -- an everyone cut-over for alerts changed: rebuild every identity from from_day
                        'all_sold')),  -- a SKU, mapping, unit conversion, measure definition, deal override or measure
                                       -- cut-over changed: rebuild sold-vs-observed
  source_identity_id bigint REFERENCES core.source_identity,
  customer_id        bigint REFERENCES core.customer,
  from_day           date,
  reason             text NOT NULL,
  requested_at       timestamptz NOT NULL DEFAULT now(),    -- for the monitor (oldest waiting); never a key
  queued_xid         xid8 NOT NULL DEFAULT pg_current_xact_id(),   -- the writer's transaction: the de-duplication key
  processed_at       timestamptz,
  -- the target of each scope: a day scope for one identity names it; every other ticket or alert scope and all_sold name none
  CHECK (scope NOT IN ('ticket_day', 'alert_day') OR source_identity_id IS NOT NULL),
  CHECK (scope NOT IN ('ticket_noid_day', 'alert_noid_day', 'ticket_all_day', 'alert_all_day', 'all_sold')
         OR (source_identity_id IS NULL AND customer_id IS NULL))
);
CREATE INDEX rebuild_queue_open_idx ON summary.rebuild_queue (requested_at) WHERE processed_at IS NULL;
-- The triggers' same-transaction probe (scope, queued_xid = pg_current_xact_id(), from_day <= day) and the identity
-- and customer probes; partial on the unprocessed rows, which is all any probe and the monitor read. The key is the
-- transaction id, not now(): two transactions can share a transaction start time, one transaction cannot share an id.
CREATE INDEX rebuild_queue_scope_day_idx ON summary.rebuild_queue (scope, queued_xid, from_day)
  WHERE processed_at IS NULL;
CREATE INDEX rebuild_queue_identity_idx ON summary.rebuild_queue (source_identity_id, queued_xid)
  WHERE processed_at IS NULL AND source_identity_id IS NOT NULL;
CREATE INDEX rebuild_queue_customer_idx ON summary.rebuild_queue (customer_id, queued_xid)
  WHERE processed_at IS NULL AND customer_id IS NOT NULL;
-- For summary.purge_rebuild_queue(): the processed rows, oldest first.
CREATE INDEX rebuild_queue_done_idx ON summary.rebuild_queue (processed_at) WHERE processed_at IS NOT NULL;

-- A writer cannot choose its de-duplication key: queued_xid is always the writer's own transaction and a new row is
-- always unprocessed. Without this a writer could plant rows carrying the ids of transactions yet to come, and
-- those transactions would skip queuing because they believed they had already queued.
CREATE FUNCTION summary.rebuild_queue_force_xid() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  NEW.processed_at := NULL;
  RETURN NEW;
END $$;
-- WHEN: the function runs only for a row that was given another id or a processed time. The triggers' own rows carry
-- the defaults and skip it, which keeps a bulk queue insert from paying a function call per row.
CREATE TRIGGER rebuild_queue_force_xid BEFORE INSERT ON summary.rebuild_queue
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id() OR NEW.processed_at IS NOT NULL)
  EXECUTE FUNCTION summary.rebuild_queue_force_xid();

-- A queue row is immutable once written, except that the job marks it processed (processed_at NULL -> not NULL, which
-- is all summary.claim_rebuild() does). Without this a writer could insert a row and then UPDATE its queued_xid to
-- the id of a transaction yet to come (directly or through INSERT ... ON CONFLICT (rebuild_id) DO UPDATE), and that
-- transaction would believe it had already queued and skip its own rows. WHEN: the function runs only for an update
-- that changes a column other than processed_at, or that changes a processed time already set (un-processing a row, or
-- re-dating it), so the claim itself pays no function call per row.
CREATE FUNCTION summary.rebuild_queue_refuse_update() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'summary.rebuild_queue rows cannot be changed (only marked processed): rebuild_id %', OLD.rebuild_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER rebuild_queue_refuse_update BEFORE UPDATE ON summary.rebuild_queue
  FOR EACH ROW WHEN ((NEW.rebuild_id, NEW.scope, NEW.source_identity_id, NEW.customer_id, NEW.from_day, NEW.reason,
                      NEW.requested_at, NEW.queued_xid)
                     IS DISTINCT FROM
                     (OLD.rebuild_id, OLD.scope, OLD.source_identity_id, OLD.customer_id, OLD.from_day, OLD.reason,
                      OLD.requested_at, OLD.queued_xid)
                     OR (OLD.processed_at IS NOT NULL AND NEW.processed_at IS DISTINCT FROM OLD.processed_at))
  EXECUTE FUNCTION summary.rebuild_queue_refuse_update();

-- Deletes rows the job processed more than p_keep ago. Schedule it daily; returns the number of rows deleted.
-- Unprocessed rows are never deleted.
CREATE FUNCTION summary.purge_rebuild_queue(p_keep interval DEFAULT interval '30 days') RETURNS bigint
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE v_n bigint;
BEGIN
  DELETE FROM summary.rebuild_queue q
  WHERE q.processed_at IS NOT NULL AND q.processed_at < pg_catalog.now() - p_keep;
  GET DIAGNOSTICS v_n = ROW_COUNT;
  RETURN v_n;
END $$;

-- The earliest open time in a ticket's whole migration chain (every hop, earlier and later). A change to any
-- hop can alter the days from the start of the chain onward. Takes the chain root; the root row is read by
-- its primary key and the later hops through ticket_chain_idx.
CREATE FUNCTION core.ticket_chain_start(p_chain_root bigint) RETURNS timestamptz
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT min(o) FROM (
    SELECT t.opened_at AS o FROM core.ticket t WHERE t.ticket_id = p_chain_root
    UNION ALL
    SELECT t.opened_at FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
  ) x
$$;

-- Every source identity named by a member of a migration chain (NULL once when a member names none). A change to
-- any member can move the chain's counted row from one identity's rollup to another's, so each of them is queued.
CREATE FUNCTION core.ticket_chain_identities(p_chain_root bigint) RETURNS SETOF bigint
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT t.source_identity_id FROM core.ticket t WHERE t.ticket_id = p_chain_root
  UNION
  SELECT t.source_identity_id FROM core.ticket t WHERE t.chain_root_ticket_id = p_chain_root AND t.chain_depth > 0
$$;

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
SET search_path = pg_catalog, pg_temp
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
SET search_path = pg_catalog, pg_temp
AS $$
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
$$;

-- The same column list as a select list (a column with no equality operator as text), for EXCEPT: the rows of one
-- transition table with no identical row in the other.
CREATE FUNCTION core.row_cols_sql(p_table regclass, p_skip text[]) RETURNS text
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT string_agg(format('%I%s', a.attname, CASE WHEN a.atttypid IN (SELECT c.opcintype FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod
                                                 WHERE c.opcdefault AND m.amname IN ('btree', 'hash') AND c.opcnamespace = 'pg_catalog'::regnamespace)
                           OR core.type_has_equality(a.atttypid) THEN '' ELSE '::text' END),
                    ', ' ORDER BY a.attnum)
  FROM pg_attribute a
  WHERE a.attrelid = p_table AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> ALL (p_skip)
$$;

-- Queues one day-scope row per target for the triggers on tickets and alerts. p_kind is 'ticket' or 'alert'; the
-- arrays are parallel: the source identity (NULL = a record that names none, which gets the _noid_day scope) and
-- the earliest day to rebuild for it. A target is skipped only when THIS transaction already queued it from the
-- same or an earlier day and the row is still unprocessed.
CREATE FUNCTION core.queue_identity_days(p_kind text, p_ids bigint[], p_days date[], p_reason text) RETURNS void
LANGUAGE sql
SET search_path = pg_catalog, pg_temp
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
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER identity_link_rebuild_ins AFTER INSERT ON core.identity_link
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER identity_link_rebuild_upd AFTER UPDATE ON core.identity_link
  FOR EACH ROW WHEN ((NEW.customer_id, NEW.link_status, NEW.valid_from, NEW.valid_to)
                     IS DISTINCT FROM
                     (OLD.customer_id, OLD.link_status, OLD.valid_from, OLD.valid_to))
  EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER identity_allocation_rebuild AFTER INSERT OR UPDATE OR DELETE ON core.identity_allocation
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER source_cutover_rebuild_ins AFTER INSERT ON core.source_cutover
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER source_cutover_rebuild_del AFTER DELETE ON core.source_cutover
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER source_cutover_rebuild_upd AFTER UPDATE ON core.source_cutover
  FOR EACH ROW WHEN ((NEW.legacy_source_system_id, NEW.successor_source_system_id, NEW.entity, NEW.customer_id,
                      NEW.cutover_at)
                     IS DISTINCT FROM
                     (OLD.legacy_source_system_id, OLD.successor_source_system_id, OLD.entity, OLD.customer_id,
                      OLD.cutover_at))
  EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER customer_rebuild AFTER UPDATE ON core.customer
  FOR EACH ROW WHEN (NEW.parent_customer_id IS DISTINCT FROM OLD.parent_customer_id
                     OR NEW.merged_into_customer_id IS DISTINCT FROM OLD.merged_into_customer_id)
  EXECUTE FUNCTION core.queue_rebuild();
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
-- closed day, whichever is earliest, with no chain start, but only when the ticket's counted state is the same
-- before and after: (is_open of norm_status OR resolved_at OR closed_at) old = new. A ticket counts in the open
-- backlog on the days before its first end time only while it is counted, so a status-only change that flips the
-- counted state changes every day since it opened and queues from the first day like any other (migration b0003).
CREATE FUNCTION core.queue_ticket_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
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
             (SELECT s.is_open FROM core.norm_status s WHERE s.code = o.norm_status) AS o_open,
             (SELECT s.is_open FROM core.norm_status s WHERE s.code = n.norm_status) AS n_open,
             (%2$s) AS status_only,        -- nothing changed but status, resolved and closed (and housekeeping)
             n.chain_depth > 0 OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = n.ticket_id) AS nchained
      FROM new_rows n
      JOIN old_rows o ON o.ticket_id = n.ticket_id
      WHERE %1$s
    ), r AS (
      SELECT j.*,
             CASE WHEN j.status_only AND (j.o_open OR j.o_res IS NOT NULL OR j.o_clo IS NOT NULL)
                                       = (j.n_open OR j.n_res IS NOT NULL OR j.n_clo IS NOT NULL)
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
END $$;
-- The key of a ticket and of an alert never changes. An UPDATE that does change it (SET ticket_id = DEFAULT draws a new
-- identity value) would make the old and the new key two rows to the rebuild triggers, which join old and new rows on
-- the key, so it would queue nothing. A row trigger on the parent: for core.alert it is cloned to every partition,
-- existing and created later (a row trigger, unlike the statement triggers below, is inherited), so a write addressed
-- to a partition and a partition-moving update are covered with nothing to attach in core.ensure_year_partitions.
CREATE FUNCTION core.refuse_ticket_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.ticket.ticket_id cannot be changed (ticket % -> %)', OLD.ticket_id, NEW.ticket_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE FUNCTION core.refuse_alert_id_change() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'core.alert.alert_id cannot be changed (alert % -> %)', OLD.alert_id, NEW.alert_id
    USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER ticket_id_immutable BEFORE UPDATE ON core.ticket
  FOR EACH ROW WHEN (NEW.ticket_id IS DISTINCT FROM OLD.ticket_id)
  EXECUTE FUNCTION core.refuse_ticket_id_change();
CREATE TRIGGER alert_id_immutable BEFORE UPDATE ON core.alert
  FOR EACH ROW WHEN (NEW.alert_id IS DISTINCT FROM OLD.alert_id)
  EXECUTE FUNCTION core.refuse_alert_id_change();
CREATE TRIGGER ticket_rebuild_ins AFTER INSERT ON core.ticket
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();
CREATE TRIGGER ticket_rebuild_upd AFTER UPDATE ON core.ticket
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();
CREATE TRIGGER ticket_rebuild_del AFTER DELETE ON core.ticket
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_rebuild();

-- Service-time results feed sla_met_count and sla_missed_count. A result that is inserted or deleted queues its
-- ticket's identities from the ticket's first day (the earliest of its opened, resolved and closed days and, in a
-- migration chain, the chain's start); so does an update that changes any column but evaluated_at (a re-evaluation
-- that changes nothing else is silent). Columns are compared from the catalog, so a new column queues by default.
CREATE FUNCTION core.queue_ticket_sla_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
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
END $$;
CREATE TRIGGER ticket_sla_result_rebuild_ins AFTER INSERT ON core.ticket_sla_result
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();
CREATE TRIGGER ticket_sla_result_rebuild_upd AFTER UPDATE ON core.ticket_sla_result
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();
CREATE TRIGGER ticket_sla_result_rebuild_del AFTER DELETE ON core.ticket_sla_result
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_ticket_sla_rebuild();
CREATE TRIGGER deal_rebuild_upd AFTER UPDATE ON core.deal
  FOR EACH ROW WHEN ((NEW.norm_stage, NEW.source_identity_id, NEW.source_deleted_at, NEW.close_date)
                     IS DISTINCT FROM
                     (OLD.norm_stage, OLD.source_identity_id, OLD.source_deleted_at, OLD.close_date))
  EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER sold_line_rebuild_ins AFTER INSERT ON core.sold_line
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER sold_line_rebuild_upd AFTER UPDATE ON core.sold_line
  FOR EACH ROW WHEN ((NEW.deal_id, NEW.sku_id, NEW.quantity, NEW.unit_code, NEW.start_date, NEW.end_date,
                      NEW.source_deleted_at)
                     IS DISTINCT FROM
                     (OLD.deal_id, OLD.sku_id, OLD.quantity, OLD.unit_code, OLD.start_date, OLD.end_date,
                      OLD.source_deleted_at))
  EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER sold_line_rebuild_del AFTER DELETE ON core.sold_line
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER sku_rebuild_upd AFTER UPDATE ON core.sku
  FOR EACH ROW WHEN ((NEW.is_ignored, NEW.is_bundle, NEW.replaced_by_sku_id)
                     IS DISTINCT FROM (OLD.is_ignored, OLD.is_bundle, OLD.replaced_by_sku_id))
  EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER sku_offering_map_rebuild AFTER INSERT OR UPDATE OR DELETE ON core.sku_offering_map
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER deal_offering_override_rebuild AFTER INSERT OR UPDATE OR DELETE ON core.deal_offering_override
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER unit_conversion_rebuild AFTER INSERT OR UPDATE OR DELETE ON core.unit_conversion
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER measure_definition_rebuild_ins AFTER INSERT ON core.measure_definition
  FOR EACH ROW EXECUTE FUNCTION core.queue_rebuild();
CREATE TRIGGER measure_definition_rebuild_upd AFTER UPDATE ON core.measure_definition
  FOR EACH ROW WHEN ((NEW.unit_code, NEW.rollup, NEW.is_overage_basis, NEW.supersedes_measure_id, NEW.valid_from,
                      NEW.valid_to, NEW.is_active)
                     IS DISTINCT FROM
                     (OLD.unit_code, OLD.rollup, OLD.is_overage_basis, OLD.supersedes_measure_id, OLD.valid_from,
                      OLD.valid_to, OLD.is_active))
  EXECUTE FUNCTION core.queue_rebuild();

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
SET search_path = pg_catalog, pg_temp
AS $$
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
END $$;
CREATE TRIGGER alert_rebuild_ins AFTER INSERT ON core.alert
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();
CREATE TRIGGER alert_rebuild_upd AFTER UPDATE ON core.alert
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();
CREATE TRIGGER alert_rebuild_del AFTER DELETE ON core.alert
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild();

-- Yearly partitions from 2025 (18 months of backfill before go-live) through the current UTC year plus 2.
-- A daily scheduled job, run as the owner, calls core.ensure_year_partitions(table, current year, 3), one
-- statement per table.
SELECT core.ensure_year_partitions(
         t::regclass, 2025, extract(year FROM core.utc_today())::int + 2 - 2025 + 1)
FROM unnest(ARRAY[
  'core.alert','core.alert_step','core.measure_daily','core.journey_event','landing.source_record'
]) AS t;

-- ===========================================================================
-- VIEWS AND FUNCTIONS: the questions the hub exists to answer
-- ===========================================================================
-- A merged-away customer resolves to its final survivor.
CREATE VIEW core.v_customer_resolved AS
WITH RECURSIVE r AS (
  SELECT customer_id, customer_id AS resolved_customer_id, merged_into_customer_id AS nxt, 0 AS lvl
  FROM core.customer
  UNION ALL
  SELECT r.customer_id, c.customer_id, c.merged_into_customer_id, r.lvl + 1
  FROM r JOIN core.customer c ON c.customer_id = r.nxt
  WHERE r.lvl < 50
)
SELECT customer_id, resolved_customer_id FROM r WHERE nxt IS NULL;

-- Every source identity with the customer it currently belongs to (NULL = unmatched).
CREATE VIEW core.v_identity_current AS
SELECT si.source_identity_id, si.source_system_id, ss.code AS source_system, si.entity_kind,
       si.source_key, si.source_name, si.source_status, si.norm_status,
       (ns.is_live AND si.source_deleted_at IS NULL) AS is_live, si.source_url,
       si.first_seen_at, si.last_seen_at, si.source_deleted_at,
       l.customer_id, l.match_method, l.confidence
FROM core.source_identity si
JOIN core.source_system ss USING (source_system_id)
JOIN core.norm_identity_status ns ON ns.code = si.norm_status
LEFT JOIN core.identity_link l
       ON l.source_identity_id = si.source_identity_id
      AND l.valid_to IS NULL AND l.link_status = 'confirmed';

-- The customer each identity belongs to now, or last belonged to if its link was ended, resolved
-- through merges. Reports and offboarding checks use this, so ending a link (as offboarding does)
-- neither hides a still-live identity nor moves past activity into the "unmatched" bucket.
CREATE VIEW core.v_identity_last_customer AS
SELECT x.source_identity_id, cr.resolved_customer_id AS customer_id, x.is_current
FROM (
  SELECT DISTINCT ON (l.source_identity_id)
         l.source_identity_id, l.customer_id, (l.valid_to IS NULL) AS is_current
  FROM core.identity_link l
  WHERE l.link_status = 'confirmed'
  ORDER BY l.source_identity_id, l.valid_to DESC NULLS FIRST
) x
JOIN core.v_customer_resolved cr ON cr.customer_id = x.customer_id;

-- Hierarchy flattened: each customer with its top-level ancestor (its account family) and its path.
CREATE VIEW core.v_customer_tree AS
WITH RECURSIVE t AS (
  SELECT customer_id, customer_id AS root_customer_id, 0 AS depth, ARRAY[customer_id] AS path
  FROM core.customer WHERE parent_customer_id IS NULL AND merged_into_customer_id IS NULL
  UNION ALL
  SELECT c.customer_id, t.root_customer_id, t.depth + 1, t.path || c.customer_id
  FROM core.customer c JOIN t ON c.parent_customer_id = t.customer_id
  WHERE t.depth < 20 AND c.merged_into_customer_id IS NULL
)
SELECT customer_id, root_customer_id, depth, path FROM t;

-- ---- Identity discovery -----------------------------------------------------------------------
-- Undirected edges between identities: a resolved cross-reference, or the same key in two systems
-- that are declared to share keys. A rule flagged key_is_salesforce_id matches on the 18-character form: a
-- 15-character key is converted first (in its original case, which is where its checksum comes from) and the
-- result is lower-cased, so an id stored in any case meets its twin, while two 15-character ids that differ
-- only by case stay apart (their checksums differ). Any other rule matches case-insensitively.
CREATE VIEW core.v_identity_edge AS
WITH sf_a AS (        -- the identities on each side of a Salesforce-id rule, keys in 18-character form, lower-cased
  SELECT r.source_system_b AS rule_b, i1.source_identity_id,
         lower(CASE WHEN length(i1.source_key) = 15 THEN core.sf_id18(i1.source_key) ELSE i1.source_key END) AS key18
  FROM core.shared_key_rule r JOIN core.source_identity i1 ON i1.source_system_id = r.source_system_a
  WHERE r.key_is_salesforce_id
),
sf_b AS (
  SELECT i2.source_system_id, i2.source_identity_id,
         lower(CASE WHEN length(i2.source_key) = 15 THEN core.sf_id18(i2.source_key) ELSE i2.source_key END) AS key18
  FROM core.source_identity i2
  WHERE i2.source_system_id IN (SELECT r.source_system_b FROM core.shared_key_rule r WHERE r.key_is_salesforce_id)
),
shared AS (
  SELECT i1.source_identity_id AS a, i2.source_identity_id AS b
  FROM core.shared_key_rule r
  JOIN core.source_identity i1 ON i1.source_system_id = r.source_system_a
  JOIN core.source_identity i2 ON i2.source_system_id = r.source_system_b
                              AND lower(i2.source_key) = lower(i1.source_key)
  WHERE NOT r.key_is_salesforce_id
  UNION ALL
  SELECT ka.source_identity_id, kb.source_identity_id
  FROM sf_a ka JOIN sf_b kb ON kb.source_system_id = ka.rule_b AND kb.key18 = ka.key18
)
SELECT x.source_identity_id AS a, x.ref_identity_id AS b, x.evidence
FROM core.identity_xref x WHERE x.ref_identity_id IS NOT NULL
UNION
SELECT x.ref_identity_id, x.source_identity_id, x.evidence
FROM core.identity_xref x WHERE x.ref_identity_id IS NOT NULL
UNION
SELECT a, b, 'shared_key' FROM shared
UNION
SELECT b, a, 'shared_key' FROM shared;

-- Identities with more than 25 edges are hubs: one account referenced by thousands of tenants, or a key that
-- many records share. A hub says nothing about which of its neighbours belong together, and chaining through
-- it would join thousands of unrelated identities into one group, so discovery ignores every edge of a hub.
-- This list is for the steward, who links such an identity by hand.
CREATE VIEW core.v_identity_hub AS
SELECT e.a AS source_identity_id, count(DISTINCT e.b) AS edge_count
FROM core.v_identity_edge e
GROUP BY e.a
HAVING count(DISTINCT e.b) > 25;

-- Groups of identities connected through any chain of edges (D points at A, A shares a key with B,
-- A points at C  =>  A, B, C, D are one group), ignoring the edges of hubs. Minimum-label propagation: every
-- identity starts with its own id as its label, and on each pass a label moves along an edge to a neighbour with a
-- larger id, which keeps the smallest label that reached it that pass. After the last pass an identity's smallest
-- label is its group, so component_id is the smallest identity id in the group. The walk stops after 20 passes,
-- so a chain of more than 20 links is split. Only identities that have an edge appear.
CREATE VIEW core.v_identity_component AS
WITH RECURSIVE edge AS MATERIALIZED (
  SELECT e.a, e.b FROM core.v_identity_edge e
),
hub AS MATERIALIZED (
  SELECT a AS id FROM edge GROUP BY a HAVING count(DISTINCT b) > 25
),
e AS MATERIALIZED (
  SELECT edge.a, edge.b FROM edge
  WHERE edge.a NOT IN (SELECT id FROM hub) AND edge.b NOT IN (SELECT id FROM hub)
),
lab(source_identity_id, label, lvl) AS (
  SELECT DISTINCT e.a, e.a, 0 FROM e
  UNION
  SELECT x.b, x.label, x.lvl
  FROM (SELECT e.b, w.label, w.lvl + 1 AS lvl,
               row_number() OVER (PARTITION BY e.b ORDER BY w.label) AS rn
        FROM lab w JOIN e ON e.a = w.source_identity_id
        WHERE w.label < e.b AND w.lvl < 20) x
  WHERE x.rn = 1
)
SELECT source_identity_id, min(label) AS component_id
FROM lab GROUP BY source_identity_id;

-- What discovery proposes for each group. Membership uses each identity's last customer, so the
-- identities of an offboarded customer (links ended) are not proposed as a new customer:
--   'link'                 exactly one customer already in the group: link the unmatched members to it
--   'new'                  no customer in the group yet: create one customer for the whole group
--   'conflict_same_family' two or more customers, all in one account family: most likely a shared
--                          identity that belongs to the family's top customer, which is suggested
--   'conflict'             customers in different families: possible duplicates to merge, or a wrong reference
CREATE VIEW core.v_link_suggestion AS
WITH member AS (
  SELECT c.component_id, c.source_identity_id, lc.customer_id, t.root_customer_id
  FROM core.v_identity_component c
  LEFT JOIN core.v_identity_last_customer lc USING (source_identity_id)
  LEFT JOIN core.v_customer_tree t ON t.customer_id = lc.customer_id
),
grp AS (
  SELECT component_id,
         count(DISTINCT customer_id) AS customer_count,
         min(customer_id) AS only_customer_id,
         array_agg(DISTINCT customer_id) FILTER (WHERE customer_id IS NOT NULL) AS customer_ids,
         count(*) AS member_count,
         count(DISTINCT root_customer_id) AS family_count,
         min(root_customer_id) AS only_root_id,
         bool_or(customer_id IS NOT NULL AND root_customer_id IS NULL) AS has_unplaced
  FROM member GROUP BY component_id
)
SELECT m.component_id, m.source_identity_id, m.customer_id AS current_customer_id,
       CASE WHEN g.customer_count = 1 THEN g.only_customer_id
            WHEN g.customer_count > 1 AND g.family_count = 1 AND NOT g.has_unplaced THEN g.only_root_id END
         AS suggested_customer_id,
       CASE WHEN g.customer_count = 0 THEN 'new'
            WHEN g.customer_count = 1 THEN 'link'
            WHEN g.family_count = 1 AND NOT g.has_unplaced THEN 'conflict_same_family'
            ELSE 'conflict' END AS suggestion,
       g.customer_ids, g.member_count
FROM member m JOIN grp g USING (component_id)
WHERE g.customer_count <> 1 OR m.customer_id IS NULL;

-- Look up by ANY id from ANY system: returns every identity of the customer that id belongs to.
-- If the id's link was ended (an offboarded customer), the last customer is used and flagged.
-- Ids of a system whose core.source_system.key_format is 'sf_id' (Salesforce ids) match as lower(core.sf_id18(id)) on both sides, stored
-- 15-character keys included: a 15-character id finds its 18-character twin in any case, and two 15-character
-- ids that differ only by case stay apart (the checksum differs). Served by source_identity_sfkey_idx.
-- Keys in every other system ('plain') match case-insensitively.
-- No SET search_path here, by measurement: with the clause, 300 lookups took 5.3 s instead of 1.5 s (the planner no longer
-- sees the key as a constant of the calling query). It applies no polymorphic built-in to a row and names every object
-- with its schema, so a planted function has nothing to take over.
CREATE FUNCTION core.lookup_by_any_id(p_key text)
RETURNS TABLE (customer_id bigint, customer_name text, lifecycle_status text,
               source_system text, entity_kind text, source_key text, source_name text,
               source_status text, norm_status text, is_live boolean, link_is_current boolean,
               source_url text, matched_input boolean)
LANGUAGE sql STABLE AS $$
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
  entity                     text NOT NULL CHECK (entity IN ('ticket','alert','health_finding','measure')),
  source_identity_id         bigint NOT NULL REFERENCES core.source_identity,
  legacy_source_system_id    smallint NOT NULL REFERENCES core.source_system,
  successor_source_system_id smallint NOT NULL REFERENCES core.source_system,
  cutover_at                 timestamptz NOT NULL,       -- 'infinity' = this pair has not cut over for the identity
  PRIMARY KEY (entity, source_identity_id, legacy_source_system_id, successor_source_system_id)
);
CREATE INDEX cutover_identity_window_identity_idx ON core.cutover_identity_window (source_identity_id, entity);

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
  queued_xid  xid8 NOT NULL DEFAULT pg_current_xact_id(),
  customer_id bigint,                 -- NULL = the full marker: recompute everything
  UNIQUE NULLS NOT DISTINCT (queued_xid, customer_id)
);
CREATE FUNCTION core.cutover_refresh_request_force_xid() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  NEW.queued_xid := pg_catalog.pg_current_xact_id();
  RETURN NEW;
END $$;
CREATE TRIGGER cutover_refresh_request_force_xid BEFORE INSERT ON core.cutover_refresh_request
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id())
  EXECUTE FUNCTION core.cutover_refresh_request_force_xid();
CREATE FUNCTION core.cutover_refresh_request_no_update() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'rows of %.% are never updated', TG_TABLE_SCHEMA, TG_TABLE_NAME
    USING ERRCODE = 'restrict_violation';
END $$;
CREATE TRIGGER cutover_refresh_request_no_update BEFORE UPDATE ON core.cutover_refresh_request
  FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();
-- One row per transaction that has request rows waiting: the carrier of the commit-time constraint trigger. The key is
-- the writer's own transaction (forced like the request rows) and the row is never updated.
CREATE TABLE core.cutover_refresh_xact (
  queued_xid xid8 PRIMARY KEY DEFAULT pg_current_xact_id()
);
CREATE TRIGGER cutover_refresh_xact_force_xid BEFORE INSERT ON core.cutover_refresh_xact
  FOR EACH ROW WHEN (NEW.queued_xid IS DISTINCT FROM pg_current_xact_id())
  EXECUTE FUNCTION core.cutover_refresh_request_force_xid();
CREATE TRIGGER cutover_refresh_xact_no_update BEFORE UPDATE ON core.cutover_refresh_xact
  FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_request_no_update();
-- Arms the commit-time refresh: after any insert into the request table, makes sure this transaction has its one row
-- here (a second statement of the same transaction finds it and does nothing, so the constraint trigger below fires
-- once, however many customers were recorded). A statement that wrote no request row (the transition table is empty:
-- a rename, a proposal, an INSERT ... ON CONFLICT DO NOTHING that found its row) arms nothing: no row here, no deferred
-- trigger, no extra heap and index write and WAL per ordinary write transaction.
CREATE FUNCTION core.cutover_refresh_request_arm() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  INSERT INTO core.cutover_refresh_xact (queued_xid)
  SELECT pg_catalog.pg_current_xact_id() WHERE EXISTS (SELECT 1 FROM new_rows)
  ON CONFLICT DO NOTHING;
  RETURN NULL;
END $$;
CREATE TRIGGER cutover_refresh_request_arm AFTER INSERT ON core.cutover_refresh_request
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_request_arm();

-- Every system pair that has any cut-over row, with the row for everyone (NULL = none).
CREATE VIEW core.v_cutover_pair AS
SELECT c.entity, c.legacy_source_system_id, c.successor_source_system_id,
       max(c.cutover_at) FILTER (WHERE c.customer_id IS NULL) AS everyone_cutover_at
FROM core.source_cutover c
GROUP BY c.entity, c.legacy_source_system_id, c.successor_source_system_id;

-- The window that applies to a record that no customer row covers (and to a record with no customer reference):
-- for each system on either side of a pair, the dates outside which its records do not count. Records of the system
-- dated before shadow_before are shadows (the system is a successor and the record predates the cut-over, or the
-- customer has not cut over); records dated at or after stop_from are not counted (the system is a legacy system
-- and the customer has cut over). A system on neither side has no row, so its records are never excluded. A pair
-- with no rows at all gives no row (case 1 in core.source_cutover).
CREATE VIEW core.v_cutover_default AS
SELECT r.entity, r.system_id AS source_system_id, max(r.shadow_before) AS shadow_before, min(r.stop_from) AS stop_from
FROM (
  SELECT p.entity, p.successor_source_system_id AS system_id,
         COALESCE(p.everyone_cutover_at, 'infinity'::timestamptz) AS shadow_before, 'infinity'::timestamptz AS stop_from
  FROM core.v_cutover_pair p
  UNION ALL
  SELECT p.entity, p.legacy_source_system_id, '-infinity'::timestamptz,
         COALESCE(p.everyone_cutover_at, 'infinity'::timestamptz)
  FROM core.v_cutover_pair p
) r
GROUP BY r.entity, r.system_id;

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
  SELECT source_cutover_id, customer_id, 0 FROM core.source_cutover WHERE customer_id IS NOT NULL
  UNION ALL
  SELECT u.source_cutover_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id), u.lvl + 1
  FROM up u JOIN core.customer c ON c.customer_id = u.customer_id
  WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL AND u.lvl < 40
),
root AS (
  SELECT DISTINCT ON (source_cutover_id) source_cutover_id, customer_id
  FROM up ORDER BY source_cutover_id, lvl DESC
),
tops AS (SELECT DISTINCT customer_id AS root FROM root),
down(root, customer_id, lvl) AS (
  SELECT root, root, 0 FROM tops
  UNION ALL
  SELECT d.root, c.customer_id, d.lvl + 1
  FROM down d
  JOIN core.customer c ON c.merged_into_customer_id = d.customer_id
                       OR (c.parent_customer_id = d.customer_id AND c.merged_into_customer_id IS NULL)
  WHERE d.lvl < 40
),
win AS (        -- the winning cut-over row of each family top, entity and pair (lowest id wins)
  SELECT DISTINCT ON (r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id)
         r.customer_id AS root, sc.entity, sc.legacy_source_system_id AS lg, sc.successor_source_system_id AS su,
         sc.cutover_at
  FROM root r
  JOIN core.source_cutover sc ON sc.source_cutover_id = r.source_cutover_id
  ORDER BY r.customer_id, sc.entity, sc.legacy_source_system_id, sc.successor_source_system_id, sc.source_cutover_id
),
ids AS (        -- the identities of each family: their last confirmed link is to a customer of it
  SELECT DISTINCT d.root, x.source_identity_id
  FROM down d
  JOIN core.identity_link x ON x.customer_id = d.customer_id AND x.link_status = 'confirmed'
  JOIN LATERAL (SELECT y.customer_id FROM core.identity_link y        -- the identity's last confirmed link
                WHERE y.source_identity_id = x.source_identity_id AND y.link_status = 'confirmed'
                ORDER BY y.valid_to DESC NULLS FIRST LIMIT 1) last_link ON true
  WHERE last_link.customer_id = d.customer_id
)
SELECT e.entity, i.source_identity_id, p.legacy_source_system_id, p.successor_source_system_id,
       COALESCE(w.cutover_at, p.everyone_cutover_at, 'infinity'::timestamptz) AS cutover_at
FROM (SELECT DISTINCT root, entity FROM win) e
JOIN ids i ON i.root = e.root
JOIN core.v_cutover_pair p ON p.entity = e.entity
LEFT JOIN win w ON w.root = e.root AND w.entity = p.entity
               AND w.lg = p.legacy_source_system_id AND w.su = p.successor_source_system_id;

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
SET search_path = pg_catalog, pg_temp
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
-- Every customer of the families with these roots: the root, everything below it, and customers merged into any of
-- them (the same walk as `down` in core.v_cutover_window_expected).
CREATE FUNCTION core.cutover_family_customers(p_roots bigint[]) RETURNS TABLE (root bigint, customer_id bigint)
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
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
SET search_path = pg_catalog, pg_temp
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

-- The full recompute, for the nightly safety net and for a person: takes the global lock exclusive (class
-- 1128615218 'CEM2', key 0), so it waits for every scoped refresh in flight and holds every later one off until
-- this transaction ends, waited for at most 5 s.
CREATE FUNCTION core.refresh_cutover_windows() RETURNS integer
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '5s'
AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(1128615218, 0);
  RETURN core.cutover_refresh_apply(NULL);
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
SET search_path = pg_catalog, pg_temp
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

-- Rows where the table disagrees with a fresh computation. Must be empty.
CREATE VIEW core.v_cutover_window_drift AS
SELECT COALESCE(e.entity, c.entity) AS entity, COALESCE(e.source_identity_id, c.source_identity_id) AS source_identity_id,
       COALESCE(e.legacy_source_system_id, c.legacy_source_system_id) AS legacy_source_system_id,
       COALESCE(e.successor_source_system_id, c.successor_source_system_id) AS successor_source_system_id,
       e.cutover_at AS expected_cutover_at, c.cutover_at AS stored_cutover_at
FROM core.v_cutover_window_expected e
FULL JOIN core.cutover_identity_window c
       ON c.entity = e.entity AND c.source_identity_id = e.source_identity_id
      AND c.legacy_source_system_id = e.legacy_source_system_id
      AND c.successor_source_system_id = e.successor_source_system_id
WHERE e.cutover_at IS DISTINCT FROM c.cutover_at;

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
SET search_path = pg_catalog, pg_temp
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
CREATE TRIGGER source_cutover_edit_lock BEFORE INSERT OR UPDATE OR DELETE ON core.source_cutover
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_edit_lock();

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
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
CREATE FUNCTION core.cutover_refresh_after_cutover_ins() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
CREATE FUNCTION core.cutover_refresh_after_cutover_del() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
CREATE FUNCTION core.cutover_refresh_after_cutover_upd() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM core.cutover_refresh_request_add(
    (SELECT array_agg(n.customer_id) FROM new_rows n WHERE n.link_status = 'confirmed'), false);
  RETURN NULL;
END $$;
CREATE FUNCTION core.cutover_refresh_after_link_update() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
CREATE FUNCTION core.cutover_refresh_after_customer_update() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
CREATE TRIGGER source_cutover_windows_ins AFTER INSERT ON core.source_cutover
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_ins();
CREATE TRIGGER source_cutover_windows_upd AFTER UPDATE ON core.source_cutover
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_upd();
CREATE TRIGGER source_cutover_windows_del AFTER DELETE ON core.source_cutover
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_cutover_del();
CREATE TRIGGER identity_link_cutover_windows_ins AFTER INSERT ON core.identity_link
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_insert();
CREATE TRIGGER identity_link_cutover_windows_upd AFTER UPDATE ON core.identity_link
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_link_update();
CREATE TRIGGER customer_cutover_windows_upd AFTER UPDATE ON core.customer
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION core.cutover_refresh_after_customer_update();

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
SET search_path = pg_catalog, pg_temp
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
CREATE CONSTRAINT TRIGGER cutover_refresh_at_commit AFTER INSERT ON core.cutover_refresh_xact
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.cutover_refresh_at_commit();

-- The same windows for a person to read: one row per system and covered identity, plus the default row of each
-- system (identity NULL), for every entity.
CREATE VIEW core.v_cutover_window AS
SELECT d.entity, d.source_system_id, NULL::bigint AS source_identity_id, d.shadow_before, d.stop_from
FROM core.v_cutover_default d
UNION ALL
SELECT r.entity, r.system_id, r.source_identity_id, max(r.shadow_before), min(r.stop_from)
FROM (
  SELECT w.entity, w.source_identity_id, w.successor_source_system_id AS system_id,
         w.cutover_at AS shadow_before, 'infinity'::timestamptz AS stop_from
  FROM core.cutover_identity_window w
  UNION ALL
  SELECT w.entity, w.source_identity_id, w.legacy_source_system_id, '-infinity'::timestamptz, w.cutover_at
  FROM core.cutover_identity_window w
) r
GROUP BY r.entity, r.source_identity_id, r.system_id;

-- Records dated after a cut-over on the legacy system: not counted anywhere, listed here so someone can look
-- at what is still being written to the old system. A record_id is the ticket, alert or finding id.
CREATE VIEW core.v_after_cutover_record AS
SELECT 'ticket'::text AS entity, t.ticket_id AS record_id, t.source_system_id, t.source_key,
       t.source_identity_id, t.opened_at AS record_at,
       COALESCE(t_l.cutover_at, t_d.stop_from) AS cutover_at
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id))
WHERE t.source_deleted_at IS NULL AND t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamptz)
UNION ALL
SELECT 'alert', a.alert_id, a.source_system_id, a.source_key, a.source_identity_id, a.received_at,
       COALESCE(a_l.cutover_at, a_d.stop_from)
FROM core.alert a
LEFT JOIN core.v_cutover_default a_d ON a_d.entity = 'alert' AND a_d.source_system_id = a.source_system_id
LEFT JOIN core.cutover_identity_window a_s ON a_s.entity = 'alert' AND a_s.source_identity_id = a.source_identity_id
                                  AND a_s.successor_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_s.entity AND x.source_identity_id = a_s.source_identity_id
                                                    AND x.successor_source_system_id = a_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (a_s.cutover_at, a_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window a_l ON a_l.entity = 'alert' AND a_l.source_identity_id = a.source_identity_id
                                  AND a_l.legacy_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_l.entity AND x.source_identity_id = a_l.source_identity_id
                                                    AND x.legacy_source_system_id = a_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (a_l.cutover_at, a_l.successor_source_system_id))
WHERE a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamptz)
UNION ALL
SELECT 'health_finding', f.health_finding_id, f.source_system_id, f.source_key, f.source_identity_id, f.detected_at,
       COALESCE(h_l.cutover_at, h_d.stop_from)
FROM core.health_finding f
LEFT JOIN core.v_cutover_default h_d ON h_d.entity = 'health_finding' AND h_d.source_system_id = f.source_system_id
LEFT JOIN core.cutover_identity_window h_s ON h_s.entity = 'health_finding' AND h_s.source_identity_id = f.source_identity_id
                                  AND h_s.successor_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_s.entity AND x.source_identity_id = h_s.source_identity_id
                                                    AND x.successor_source_system_id = h_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (h_s.cutover_at, h_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window h_l ON h_l.entity = 'health_finding' AND h_l.source_identity_id = f.source_identity_id
                                  AND h_l.legacy_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_l.entity AND x.source_identity_id = h_l.source_identity_id
                                                    AND x.legacy_source_system_id = h_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (h_l.cutover_at, h_l.successor_source_system_id))
WHERE f.source_deleted_at IS NULL AND f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamptz);

-- Health findings that count: not deleted in the source and not excluded by a cut-over (date = detected_at).
CREATE VIEW core.v_health_finding_effective AS
SELECT f.*
FROM core.health_finding f
LEFT JOIN core.v_cutover_default h_d ON h_d.entity = 'health_finding' AND h_d.source_system_id = f.source_system_id
LEFT JOIN core.cutover_identity_window h_s ON h_s.entity = 'health_finding' AND h_s.source_identity_id = f.source_identity_id
                                  AND h_s.successor_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_s.entity AND x.source_identity_id = h_s.source_identity_id
                                                    AND x.successor_source_system_id = h_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (h_s.cutover_at, h_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window h_l ON h_l.entity = 'health_finding' AND h_l.source_identity_id = f.source_identity_id
                                  AND h_l.legacy_source_system_id = f.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = h_l.entity AND x.source_identity_id = h_l.source_identity_id
                                                    AND x.legacy_source_system_id = h_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (h_l.cutover_at, h_l.successor_source_system_id))
WHERE f.source_deleted_at IS NULL
  AND NOT (f.detected_at < COALESCE(h_s.cutover_at, h_d.shadow_before, '-infinity'::timestamptz)
           OR f.detected_at >= COALESCE(h_l.cutover_at, h_d.stop_from, 'infinity'::timestamptz));

-- ---- Tickets ----------------------------------------------------------------------------------
-- Every ticket with is_live: not deleted in the source, not in audit mode, and not excluded by a cut-over
-- (core.source_cutover: the successor's tickets before its cut-over date, the legacy system's tickets from it on).
-- The cut-over dates come from core.cutover_identity_window by a plain join, never computed per ticket.
CREATE VIEW core.v_ticket_live AS
SELECT t.*,
       (t.source_deleted_at IS NULL AND NOT t.is_audit_mode
        AND NOT (t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamptz)
                 OR t.opened_at >= COALESCE(t_l.cutover_at, t_d.stop_from, 'infinity'::timestamptz))) AS is_live
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id));

-- The live ticket that stands for each migration chain: the newest live member, one row per chain root (a chain
-- with no live member has no row). Two branches so a join from a chain root reads an index in each: the later
-- hops through ticket_chain_idx, the root through its primary key. For bulk readers such as the summary job.
-- core.v_ticket_effective and core.v_alert_effective do not join it: they find the head of one chain with an
-- inline index probe of core.v_ticket_live, which was measured far faster for one customer or one day.
CREATE VIEW core.v_ticket_chain_head AS
SELECT l.chain_root_ticket_id, l.ticket_id AS head_ticket_id
FROM core.v_ticket_live l
WHERE l.is_live AND l.chain_depth > 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id
                    AND s.chain_depth > 0 AND s.chain_depth > l.chain_depth AND s.is_live)
UNION ALL
SELECT l.ticket_id, l.ticket_id
FROM core.v_ticket_live l
WHERE l.is_live AND l.chain_depth = 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.ticket_id AND s.chain_depth > 0 AND s.is_live);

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
SELECT l.*,
       l.opened_at AS effective_opened_at,
       l.time_worked_seconds AS chain_time_worked_seconds,
       ns.is_open,
       ep.effective_parent_ticket_id,
       (l.parent_ticket_id IS NULL) AS is_top_level
FROM core.v_ticket_live l
JOIN core.norm_status ns ON ns.code = l.norm_status
LEFT JOIN LATERAL (
  SELECT CASE WHEN pt.chain_depth > 0
                OR EXISTS (SELECT 1 FROM core.ticket sx WHERE sx.migrated_from_ticket_id = pt.ticket_id)
              THEN COALESCE((SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = pt.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = pt.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1), l.parent_ticket_id)
              ELSE l.parent_ticket_id END AS effective_parent_ticket_id
  FROM core.ticket pt
  WHERE l.parent_ticket_id IS NOT NULL AND pt.ticket_id = l.parent_ticket_id
  LIMIT 1       -- one probe per child: a query for one customer reads only that customer's rows
) ep ON true
WHERE l.is_live AND l.chain_depth = 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id AND s.chain_depth > 0 AND s.is_live)
UNION ALL
SELECT l.*,
       LEAST(ch.first_opened_at, l.opened_at),
       COALESCE(l.time_worked_seconds, 0) + COALESCE(ch.worked, 0),
       ns.is_open,
       ep.effective_parent_ticket_id,
       (l.parent_ticket_id IS NULL)
FROM core.v_ticket_live l
JOIN core.norm_status ns ON ns.code = l.norm_status
LEFT JOIN LATERAL (
  SELECT CASE WHEN pt.chain_depth > 0
                OR EXISTS (SELECT 1 FROM core.ticket sx WHERE sx.migrated_from_ticket_id = pt.ticket_id)
              THEN COALESCE((SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = pt.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = pt.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1), l.parent_ticket_id)
              ELSE l.parent_ticket_id END AS effective_parent_ticket_id
  FROM core.ticket pt
  WHERE l.parent_ticket_id IS NOT NULL AND pt.ticket_id = l.parent_ticket_id
  LIMIT 1       -- one probe per child: a query for one customer reads only that customer's rows
) ep ON true
CROSS JOIN LATERAL (
  SELECT min(x.opened_at) AS first_opened_at, sum(COALESCE(x.time_worked_seconds, 0))::bigint AS worked
  FROM (SELECT r.opened_at, r.time_worked_seconds FROM core.ticket r WHERE r.ticket_id = l.chain_root_ticket_id
        UNION ALL
        SELECT c.opened_at, c.time_worked_seconds FROM core.ticket c
        WHERE c.chain_root_ticket_id = l.chain_root_ticket_id AND c.chain_depth > 0 AND c.chain_depth < l.chain_depth) x
) ch
WHERE l.is_live AND l.chain_depth > 0
  AND NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = l.chain_root_ticket_id
                    AND s.chain_depth > 0 AND s.chain_depth > l.chain_depth AND s.is_live);

-- Service-time results of the tickets that count (see v_ticket_effective); use this, not the raw
-- table, for service-target reporting, so a migrated ticket is not judged twice.
CREATE VIEW core.v_ticket_sla_effective AS
SELECT r.*
FROM core.ticket_sla_result r
JOIN core.v_ticket_effective t ON t.ticket_id = r.ticket_id;

-- Audit-mode tickets, for visibility only: the source says so, or a cut-over makes them shadows (the
-- successor's tickets dated before its cut-over, or of a customer that has not cut over yet).
CREATE VIEW core.v_ticket_audit_mode AS
SELECT t.ticket_id, t.source_system_id, t.source_key, t.source_number, t.source_identity_id,
       t.migrated_from_ticket_id AS legacy_ticket_id, t.opened_at, t.source_status, t.source_url
FROM core.ticket t
LEFT JOIN core.v_cutover_default t_d ON t_d.entity = 'ticket' AND t_d.source_system_id = t.source_system_id
LEFT JOIN core.cutover_identity_window t_s ON t_s.entity = 'ticket' AND t_s.source_identity_id = t.source_identity_id
                                  AND t_s.successor_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_s.entity AND x.source_identity_id = t_s.source_identity_id
                                                    AND x.successor_source_system_id = t_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (t_s.cutover_at, t_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window t_l ON t_l.entity = 'ticket' AND t_l.source_identity_id = t.source_identity_id
                                  AND t_l.legacy_source_system_id = t.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = t_l.entity AND x.source_identity_id = t_l.source_identity_id
                                                    AND x.legacy_source_system_id = t_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (t_l.cutover_at, t_l.successor_source_system_id))
WHERE t.source_deleted_at IS NULL
  AND (t.is_audit_mode OR t.opened_at < COALESCE(t_s.cutover_at, t_d.shadow_before, '-infinity'::timestamptz));

-- Alerts that count: not excluded by a cut-over (date = received_at). effective_ticket_id is the ticket that
-- stands for the alert's linked ticket in core.v_ticket_effective: the newest live member of that ticket's
-- migration chain (found by an inline index probe), so an alert linked to a legacy ticket follows it to its successor.
-- NULL when the alert has no ticket or no member of the chain is live. Always filter by received_at: the table
-- is partitioned by time.
CREATE VIEW core.v_alert_effective AS
SELECT a.*,
       ah.head_ticket_id AS effective_ticket_id
FROM core.alert a
LEFT JOIN core.v_cutover_default a_d ON a_d.entity = 'alert' AND a_d.source_system_id = a.source_system_id
LEFT JOIN core.cutover_identity_window a_s ON a_s.entity = 'alert' AND a_s.source_identity_id = a.source_identity_id
                                  AND a_s.successor_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_s.entity AND x.source_identity_id = a_s.source_identity_id
                                                    AND x.successor_source_system_id = a_s.successor_source_system_id
                                                    AND (x.cutover_at, x.legacy_source_system_id)
                                                        > (a_s.cutover_at, a_s.legacy_source_system_id))
LEFT JOIN core.cutover_identity_window a_l ON a_l.entity = 'alert' AND a_l.source_identity_id = a.source_identity_id
                                  AND a_l.legacy_source_system_id = a.source_system_id
                                  AND NOT EXISTS (SELECT 1 FROM core.cutover_identity_window x
                                                  WHERE x.entity = a_l.entity AND x.source_identity_id = a_l.source_identity_id
                                                    AND x.legacy_source_system_id = a_l.legacy_source_system_id
                                                    AND (x.cutover_at, x.successor_source_system_id)
                                                        < (a_l.cutover_at, a_l.successor_source_system_id))
LEFT JOIN LATERAL (
  SELECT (SELECT m.ticket_id FROM (
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.chain_root_ticket_id = ap.chain_root_ticket_id AND l2.chain_depth > 0 AND l2.is_live
             UNION ALL
             SELECT l2.ticket_id, l2.chain_depth FROM core.v_ticket_live l2
             WHERE l2.ticket_id = ap.chain_root_ticket_id AND l2.is_live) m
          ORDER BY m.chain_depth DESC LIMIT 1) AS head_ticket_id
  FROM core.ticket ap
  WHERE a.ticket_id IS NOT NULL AND ap.ticket_id = a.ticket_id
  LIMIT 1
) ah ON true
WHERE NOT (a.received_at < COALESCE(a_s.cutover_at, a_d.shadow_before, '-infinity'::timestamptz)
           OR a.received_at >= COALESCE(a_l.cutover_at, a_d.stop_from, 'infinity'::timestamptz));

-- ---- Deals and quantities ---------------------------------------------------------------------
-- Each SKU with every SKU down its replacement chain (up to 10 steps); lvl 0 is the SKU itself.
CREATE VIEW core.v_sku_chain AS
WITH RECURSIVE c(sku_id, hop_sku_id, nxt, lvl) AS (
  SELECT s.sku_id, s.sku_id, s.replaced_by_sku_id, 0 FROM core.sku s
  UNION ALL
  SELECT c.sku_id, s.sku_id, s.replaced_by_sku_id, c.lvl + 1
  FROM c JOIN core.sku s ON s.sku_id = c.nxt
  WHERE c.lvl < 10
)
SELECT sku_id, hop_sku_id, lvl FROM c;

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
CREATE FUNCTION core.sold_line_offering_as_of(p_day date)
RETURNS TABLE (sold_line_id bigint, deal_id bigint, source_identity_id bigint, sku_id bigint, is_bundle boolean,
               is_ignored boolean, offering_id integer, unit_code text, default_unit_code text, line_quantity numeric,
               offering_quantity numeric, is_mapped boolean, start_date date, end_date date, start_is_fallback boolean)
LANGUAGE sql STABLE PARALLEL SAFE AS $$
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

CREATE VIEW core.v_sold_line_offering AS
SELECT * FROM core.sold_line_offering_as_of(NULL);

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
  SELECT l.*, ov.mode AS ov_mode, ov.fixed_quantity AS ov_fixed,
         CASE WHEN ov.mode = 'fixed' THEN l.default_unit_code ELSE l.unit_code END AS grp_unit
  FROM core.v_sold_line_offering l
  LEFT JOIN core.deal_offering_override ov ON ov.deal_id = l.deal_id AND ov.offering_id = l.offering_id
),
dated AS (      -- bundle lines against offering lines on each distinct start date and the day after each end date
  SELECT p.deal_id, p.offering_id, p.grp_unit,
         bool_or(abs(p.tbq) > 1 AND abs(p.tlq) > 1 AND p.bq <> p.lq) AS differs   -- typed > 1 on both sides
  FROM (
    SELECT x.deal_id, x.offering_id, x.grp_unit, x.chk_date,
           COALESCE(sum(y.offering_quantity) FILTER (WHERE y.is_bundle), 0)     AS bq,
           COALESCE(sum(y.offering_quantity) FILTER (WHERE NOT y.is_bundle), 0) AS lq,
           COALESCE(sum(y.line_quantity) FILTER (WHERE y.is_bundle), 0)         AS tbq,
           COALESCE(sum(y.line_quantity) FILTER (WHERE NOT y.is_bundle), 0)     AS tlq
    FROM (SELECT q.deal_id, q.offering_id, q.grp_unit, q.start_date AS chk_date          -- only where the deal has both kinds
          FROM lo q WHERE q.offering_id IS NOT NULL AND EXISTS (SELECT 1 FROM lo z WHERE z.deal_id = q.deal_id
                  AND z.offering_id = q.offering_id AND z.grp_unit = q.grp_unit AND z.is_bundle <> q.is_bundle)
          UNION
          SELECT q.deal_id, q.offering_id, q.grp_unit, q.end_date + 1
          FROM lo q WHERE q.offering_id IS NOT NULL AND q.end_date IS NOT NULL AND EXISTS (SELECT 1 FROM lo z WHERE z.deal_id = q.deal_id
                  AND z.offering_id = q.offering_id AND z.grp_unit = q.grp_unit AND z.is_bundle <> q.is_bundle)) x
    JOIN lo y ON y.deal_id = x.deal_id AND y.offering_id = x.offering_id AND y.grp_unit = x.grp_unit
             AND y.start_date <= x.chk_date AND (y.end_date IS NULL OR y.end_date >= x.chk_date)
    GROUP BY x.deal_id, x.offering_id, x.grp_unit, x.chk_date
  ) p
  GROUP BY p.deal_id, p.offering_id, p.grp_unit
),
g AS (
  SELECT lo.deal_id, lo.source_identity_id, lo.offering_id, lo.grp_unit AS unit_code,
         lo.ov_mode, lo.ov_fixed,
         COALESCE(sum(lo.offering_quantity) FILTER (WHERE lo.is_bundle), 0)     AS bundle_quantity,
         COALESCE(sum(lo.offering_quantity) FILTER (WHERE NOT lo.is_bundle), 0) AS line_quantity,
         COALESCE(sum(lo.line_quantity) FILTER (WHERE lo.is_bundle), 0)         AS bundle_typed,
         COALESCE(sum(lo.line_quantity) FILTER (WHERE NOT lo.is_bundle), 0)     AS lines_typed,
         bool_or(lo.end_date < lo.start_date) AS ends_before_start,
         count(DISTINCT lo.sku_id) FILTER (WHERE lo.is_bundle) AS bundle_sku_count,
         min(lo.start_date) AS first_start_date,
         CASE WHEN bool_or(lo.end_date IS NULL) THEN NULL ELSE max(lo.end_date) END AS last_end_date,
         bool_or(lo.start_is_fallback) AS start_date_guessed
  FROM lo
  GROUP BY lo.deal_id, lo.source_identity_id, lo.offering_id, lo.grp_unit, lo.ov_mode, lo.ov_fixed
)
SELECT x.*, (x.review_bundle_lines_differ OR x.review_several_bundles OR x.review_unit_disagreement) AS needs_review
FROM (
SELECT g.deal_id, g.source_identity_id, g.offering_id, g.unit_code,
       g.bundle_quantity, g.line_quantity, COALESCE(g.ov_mode, 'match') AS mode,
       CASE WHEN g.offering_id IS NULL THEN g.bundle_quantity + g.line_quantity
            ELSE core.deal_quantity(g.ov_mode, g.bundle_quantity, g.line_quantity, g.ov_fixed,
                                    g.bundle_typed, g.lines_typed) END AS counted_quantity,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL AND COALESCE(dt.differs, false))
         AS review_bundle_lines_differ,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL AND g.bundle_sku_count > 1)
         AS review_several_bundles,
       (st.is_won AND g.ov_mode IS NULL AND g.offering_id IS NOT NULL
        AND count(*) OVER (PARTITION BY g.deal_id, g.offering_id) > 1)
         AS review_unit_disagreement,
       g.first_start_date, g.last_end_date, g.start_date_guessed,
       d.norm_stage, st.is_won, g.ends_before_start
FROM g
JOIN core.deal d ON d.deal_id = g.deal_id
JOIN core.norm_deal_stage st ON st.code = d.norm_stage
LEFT JOIN dated dt ON dt.deal_id = g.deal_id AND dt.offering_id = g.offering_id AND dt.grp_unit = g.unit_code
) x;

-- Sold quantity in force on a given day, per account, offering and unit. Only won deals count.
-- Within a deal the bundle/lines rule applies to the lines in force that day; across deals the
-- quantities add up (so a negative amendment deal nets off, and a mid-term add-on adds from its
-- own start date). offering_id NULL = quantity on unmapped SKUs, all lines added (bundle or not).
-- A 'fixed' override states the deal's quantity for the offering in its default unit.
CREATE FUNCTION core.sold_quantity_as_of(p_day date)
RETURNS TABLE (customer_id bigint, source_identity_id bigint, offering_id integer, unit_code text,
               sold_quantity numeric)
LANGUAGE sql STABLE AS $$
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
  SELECT d.deal_id, d.source_identity_id, d.deal_type
  FROM core.deal d JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
  WHERE d.source_deleted_at IS NULL
    AND NOT EXISTS (SELECT 1 FROM core.deal p
                    JOIN core.norm_deal_stage ps ON ps.code = p.norm_stage AND ps.is_won
                    WHERE p.deal_id = d.parent_deal_id AND p.source_deleted_at IS NULL)
),
member(base_deal_id, deal_id, lvl) AS (
  SELECT deal_id, deal_id, 0 FROM base
  UNION ALL
  SELECT m.base_deal_id, d.deal_id, m.lvl + 1
  FROM member m
  JOIN core.deal d ON d.parent_deal_id = m.deal_id
  JOIN core.norm_deal_stage ds ON ds.code = d.norm_stage AND ds.is_won   -- only won deals are attached
  WHERE m.lvl < 10 AND d.source_deleted_at IS NULL
),
term AS MATERIALIZED (
  SELECT m.base_deal_id, min(lo.start_date) AS term_start,
         CASE WHEN bool_or(lo.end_date IS NULL) THEN 'infinity'::date ELSE max(lo.end_date) END AS term_end
  FROM member m
  JOIN core.deal d ON d.deal_id = m.deal_id
  JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
  JOIN core.v_sold_line_offering lo ON lo.deal_id = m.deal_id
  WHERE lo.is_mapped AND lo.line_quantity > 0
    AND (lo.end_date IS NULL OR lo.end_date >= lo.start_date)      -- a line that ends before it starts is never in force
  GROUP BY m.base_deal_id
),
c AS MATERIALIZED (
  SELECT b.deal_id, b.source_identity_id, b.deal_type, t.root_customer_id, tm.term_start, tm.term_end
  FROM base b
  JOIN term tm ON tm.base_deal_id = b.deal_id
  LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = b.source_identity_id
  LEFT JOIN core.v_customer_tree t ON t.customer_id = lc.customer_id
),
linked AS MATERIALIZED (
  SELECT DISTINCT ON (r.renews_deal_id) r.renews_deal_id AS base_deal_id, r.deal_id, r.norm_stage
  FROM core.deal r
  WHERE r.renews_deal_id IS NOT NULL AND r.source_deleted_at IS NULL
  ORDER BY r.renews_deal_id, COALESCE(r.close_date, (r.created_at AT TIME ZONE 'UTC')::date) DESC,
           r.created_at DESC, r.deal_id DESC
),
fam_renewal AS MATERIALIZED (
  SELECT r.deal_id, r.norm_stage, r.close_date, r.created_at, t.root_customer_id
  FROM core.deal r
  JOIN core.v_identity_last_customer lc ON lc.source_identity_id = r.source_identity_id
  JOIN core.v_customer_tree t ON t.customer_id = lc.customer_id
  WHERE r.deal_type = 'renewal' AND r.source_deleted_at IS NULL
),
fallback AS MATERIALIZED (
  SELECT DISTINCT ON (c.deal_id) c.deal_id AS base_deal_id, f.deal_id, f.norm_stage
  FROM c
  JOIN fam_renewal f ON f.root_customer_id = c.root_customer_id AND f.deal_id <> c.deal_id
                    AND (f.close_date > c.term_end OR (f.created_at AT TIME ZONE 'UTC')::date > c.term_end)
  WHERE c.term_end < core.utc_today()
    AND NOT EXISTS (SELECT 1 FROM linked ln WHERE ln.base_deal_id = c.deal_id)
  ORDER BY c.deal_id, COALESCE(f.close_date, (f.created_at AT TIME ZONE 'UTC')::date) DESC, f.created_at DESC, f.deal_id DESC
)
SELECT c.deal_id, c.source_identity_id, c.root_customer_id, c.deal_type, c.term_start, c.term_end,
       COALESCE(ln.deal_id, fb.deal_id) AS renewal_deal_id,
       COALESCE(ln.norm_stage, fb.norm_stage) AS renewal_stage,
       (ln.deal_id IS NULL AND fb.deal_id IS NOT NULL) AS renewal_is_fallback,
       (c.deal_type IN ('expansion', 'amendment')) AS is_unattached_addon,
       CASE WHEN c.term_end >= core.utc_today() THEN 'in_term'
            WHEN COALESCE(ln.norm_stage, fb.norm_stage) = 'unknown' THEN 'needs_stage_mapping'
            WHEN COALESCE(ln.deal_id, fb.deal_id) IS NULL THEN 'lapsed_no_renewal'
            WHEN rs.is_open THEN 'out_of_compliance'
            WHEN rs.code = 'lost' THEN 'offboard_due'
            WHEN rs.is_won THEN 'renewed'
            ELSE 'lapsed_no_renewal' END AS contract_status
FROM c
LEFT JOIN linked ln ON ln.base_deal_id = c.deal_id
LEFT JOIN fallback fb ON fb.base_deal_id = c.deal_id
LEFT JOIN core.norm_deal_stage rs ON rs.code = COALESCE(ln.norm_stage, fb.norm_stage);

-- Add-ons and amendments that are won but attached to no live won deal: parent_deal_id is empty, or the parent
-- is deleted in the source or not won. Each counts as a contract of its own until a steward attaches it.
CREATE VIEW core.v_deal_unattached AS
SELECT d.deal_id, d.source_system_id, d.source_key, d.source_identity_id, d.deal_type, d.close_date, d.source_url
FROM core.deal d
JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
WHERE d.deal_type IN ('expansion', 'amendment') AND d.source_deleted_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM core.deal p
                  JOIN core.norm_deal_stage ps ON ps.code = p.norm_stage AND ps.is_won
                  WHERE p.deal_id = d.parent_deal_id AND p.source_deleted_at IS NULL);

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
         bool_or(k.contract_status = 'in_term') AS any_in_term,
         bool_or(k.contract_status = 'needs_stage_mapping') AS any_needs_stage_mapping,
         bool_or(k.contract_status = 'out_of_compliance') AS any_out_of_compliance,
         bool_or(k.contract_status = 'offboard_due') AS any_offboard_due
  FROM core.v_contract k
  WHERE k.root_customer_id IS NOT NULL
  GROUP BY k.root_customer_id
)
SELECT c.customer_id AS root_customer_id, c.display_name, c.lifecycle_status,
       f.last_end_date, f.latest_renewal_stage, COALESCE(f.contract_count, 0) AS contract_count,
       CASE WHEN f.root_customer_id IS NULL THEN 'no_contract'
            WHEN f.any_in_term THEN 'in_term'
            WHEN f.any_needs_stage_mapping THEN 'needs_stage_mapping'
            WHEN f.any_out_of_compliance THEN 'out_of_compliance'
            WHEN f.any_offboard_due THEN 'offboard_due'
            ELSE 'lapsed_no_renewal' END AS contract_status
FROM core.customer c
LEFT JOIN f ON f.root_customer_id = c.customer_id
WHERE c.parent_customer_id IS NULL AND c.merged_into_customer_id IS NULL;

-- Families that should be offboarded by contract but are not yet marked so in CEM.
CREATE VIEW core.v_offboarding_due AS
SELECT * FROM core.v_family_contract_status
WHERE contract_status = 'offboard_due' AND lifecycle_status NOT IN ('offboarding','offboarded');

-- ---- Offboarding verification -----------------------------------------------------------------
-- Everything still live for a customer that is offboarding or offboarded. Open tickets are read straight from
-- the ticket table by identity (the same exclusions as core.v_ticket_effective, without its chain totals).
CREATE VIEW core.v_offboarding_gap AS
WITH off AS (
  SELECT customer_id, display_name, lifecycle_status, offboarded_on
  FROM core.customer
  WHERE lifecycle_status IN ('offboarding','offboarded') AND merged_into_customer_id IS NULL
),
ident AS (
  SELECT o.customer_id, si.source_identity_id, si.source_system_id, si.source_key, si.source_status,
         si.source_url, (ns.is_live AND si.source_deleted_at IS NULL) AS is_live
  FROM off o
  JOIN core.v_identity_last_customer lc ON lc.customer_id = o.customer_id
  JOIN core.source_identity si ON si.source_identity_id = lc.source_identity_id
  JOIN core.norm_identity_status ns ON ns.code = si.norm_status
)
SELECT o.customer_id, o.display_name, o.lifecycle_status, o.offboarded_on,
       'identity_live'::text AS gap_kind, ss.code AS source_system, i.source_key AS reference,
       i.source_status AS detail, i.source_url
FROM off o JOIN ident i USING (customer_id) JOIN core.source_system ss USING (source_system_id)
WHERE i.is_live
UNION ALL
SELECT o.customer_id, o.display_name, o.lifecycle_status, o.offboarded_on,
       'sold_line_in_term', ss.code, sl.source_key, 'ends ' || COALESCE(sl.end_date::text, 'never'), sl.source_url
FROM off o JOIN ident i USING (customer_id)
JOIN core.deal d ON d.source_identity_id = i.source_identity_id AND d.source_deleted_at IS NULL
JOIN core.norm_deal_stage st ON st.code = d.norm_stage AND st.is_won
JOIN core.sold_line sl ON sl.deal_id = d.deal_id AND sl.source_deleted_at IS NULL
JOIN core.source_system ss ON ss.source_system_id = sl.source_system_id
WHERE sl.end_date IS NULL OR sl.end_date >= core.utc_today()
UNION ALL
SELECT o.customer_id, o.display_name, o.lifecycle_status, o.offboarded_on,
       'ticket_open', ss.code, COALESCE(t.source_number, t.source_key), t.source_status, t.source_url
FROM off o JOIN ident i USING (customer_id)
JOIN core.v_ticket_live t ON t.source_identity_id = i.source_identity_id AND t.is_live
JOIN core.norm_status ns ON ns.code = t.norm_status AND ns.is_open
JOIN core.source_system ss ON ss.source_system_id = t.source_system_id
WHERE NOT EXISTS (SELECT 1 FROM core.v_ticket_live s
                  WHERE s.chain_root_ticket_id = t.chain_root_ticket_id
                    AND s.chain_depth > 0 AND s.chain_depth > t.chain_depth AND s.is_live)
UNION ALL
SELECT o.customer_id, o.display_name, o.lifecycle_status, o.offboarded_on,
       'automation_rule_active', ss.code, r.source_key, r.name, r.source_url
FROM off o JOIN ident i USING (customer_id)
JOIN core.automation_rule r ON r.source_identity_id = i.source_identity_id
JOIN core.source_system ss ON ss.source_system_id = r.source_system_id
WHERE r.is_active
UNION ALL
SELECT o.customer_id, o.display_name, o.lifecycle_status, o.offboarded_on,
       'child_customer_active', 'cem', child.public_id::text, child.lifecycle_status, NULL
FROM off o JOIN core.customer child ON child.parent_customer_id = o.customer_id
WHERE child.lifecycle_status NOT IN ('offboarding','offboarded') AND child.merged_into_customer_id IS NULL;

-- Live identities that were never linked but whose name resembles an offboarded customer.
-- Driven from the (few) offboarded customers into the identity name index.
CREATE VIEW core.v_offboarding_suspect AS
WITH off AS MATERIALIZED (
  SELECT customer_id, display_name FROM core.customer
  WHERE lifecycle_status IN ('offboarding','offboarded') AND merged_into_customer_id IS NULL
)
SELECT o.customer_id, o.display_name, ss.code AS source_system, si.source_key, si.source_name,
       si.source_status, similarity(si.source_name, o.display_name) AS name_similarity
FROM off o
JOIN core.source_identity si ON si.source_name % o.display_name AND si.entity_kind <> 'lead'
JOIN core.norm_identity_status ns ON ns.code = si.norm_status AND ns.is_live
JOIN core.source_system ss ON ss.source_system_id = si.source_system_id
WHERE si.source_deleted_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM core.identity_link l
                  WHERE l.source_identity_id = si.source_identity_id AND l.link_status = 'confirmed');

-- ---- Steward work queues ----------------------------------------------------------------------
CREATE VIEW core.v_unmatched_identity AS
SELECT v.* FROM core.v_identity_current v WHERE v.customer_id IS NULL AND v.entity_kind <> 'lead';

-- SKUs a steward must map: not ignored, and either no mapping row anywhere on its replacement chain, or
-- sold on a line in force today with no mapping in force today.
CREATE VIEW core.v_unmapped_sku AS
SELECT s.sku_id, ss.code AS source_system, s.sku_code, s.name, s.is_active, s.is_bundle, s.first_seen_at,
       (SELECT count(*) FROM core.sold_line sl WHERE sl.sku_id = s.sku_id) AS sold_line_count
FROM core.sku s JOIN core.source_system ss USING (source_system_id)
WHERE NOT s.is_ignored
  AND (NOT EXISTS (SELECT 1 FROM core.v_sku_chain c
                   JOIN core.sku_offering_map m ON m.sku_id = c.hop_sku_id
                   WHERE c.sku_id = s.sku_id)
       OR (EXISTS (SELECT 1 FROM core.sold_line sl
                   JOIN core.deal d ON d.deal_id = sl.deal_id
                   WHERE sl.sku_id = s.sku_id AND sl.source_deleted_at IS NULL AND d.source_deleted_at IS NULL
                     AND (sl.start_date IS NULL OR sl.start_date <= core.utc_today())
                     AND (sl.end_date IS NULL OR sl.end_date >= core.utc_today()))
           AND NOT EXISTS (SELECT 1 FROM core.v_sku_chain c
                           JOIN core.sku_offering_map m ON m.sku_id = c.hop_sku_id
                                                       AND daterange(m.valid_from, m.valid_to) @> core.utc_today()
                           WHERE c.sku_id = s.sku_id)));

CREATE VIEW core.v_unmapped_product AS
SELECT ss.code AS source_system, pm.source_product, pm.first_seen_at
FROM core.product_map pm JOIN core.source_system ss USING (source_system_id)
WHERE pm.map_status = 'unmapped';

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
SELECT o.deal_id, o.source_identity_id, o.offering_id, o.unit_code, o.bundle_quantity, o.line_quantity,
       o.counted_quantity, r.reason
FROM core.v_deal_offering o
CROSS JOIN LATERAL (VALUES
  ('bundle_and_lines_differ'::text,        o.review_bundle_lines_differ),
  ('several_bundles_cover_offering',       o.review_several_bundles),
  ('unit_disagreement',                    o.review_unit_disagreement),
  ('no_mapping_in_force',                  o.offering_id IS NULL AND o.is_won),
  ('no_start_date',                        o.start_date_guessed AND o.is_won),
  ('ends_before_start',                    o.ends_before_start AND o.is_won)
) AS r(reason, hit)
WHERE r.hit;

-- Identities whose allocation needs a look: the shares in force today do not add up to 1, or an allocated
-- customer is not the identity's linked customer or one of its descendants. Identities with no allocation in
-- force today are not listed.
CREATE VIEW core.v_allocation_issue AS
WITH today AS (
  SELECT a.source_identity_id, sum(a.share) AS share_total
  FROM core.identity_allocation a
  WHERE a.valid_from <= core.utc_today() AND (a.valid_to IS NULL OR a.valid_to > core.utc_today())
  GROUP BY a.source_identity_id
)
SELECT t.source_identity_id, 'shares_not_one'::text AS issue, t.share_total, NULL::bigint AS customer_id
FROM today t
WHERE abs(1 - t.share_total) > 0.00001   -- a total within 0.00001 of 1, the bound included, counts as 1 (three thirds: 0.999999)
UNION ALL
SELECT a.source_identity_id, 'customer_outside_linked_family', NULL::numeric, a.customer_id
FROM core.identity_allocation a
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = a.source_identity_id
LEFT JOIN core.v_customer_tree t ON t.customer_id = cr.resolved_customer_id
WHERE a.valid_from <= core.utc_today() AND (a.valid_to IS NULL OR a.valid_to > core.utc_today())
  AND (lc.customer_id IS NULL OR t.customer_id IS NULL OR NOT (lc.customer_id = ANY (t.path)));

-- ---- Summaries, resolved to customers ---------------------------------------------------------
CREATE VIEW summary.v_ticket_daily_customer AS
SELECT d.*, lc.customer_id
FROM summary.ticket_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id;

CREATE VIEW summary.v_alert_daily_customer AS
SELECT d.*, lc.customer_id
FROM summary.alert_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id;

-- The daily rows split across customers by core.identity_allocation. Each row is divided by the shares in force
-- on its activity date, one row per allocated customer; whatever share is not allocated (all of it, where the
-- identity has no allocation in force) stays with the identity's resolved customer (customer_id is NULL when
-- the row has none), as in the *_customer views, which stay as they are. Counts are numeric because a share is a
-- fraction; the totals over all customers equal the unallocated totals.
CREATE VIEW summary.v_ticket_daily_allocated AS
SELECT d.ticket_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_class, d.norm_severity,
       cr.resolved_customer_id AS customer_id, a.share,
       d.opened_count * a.share AS opened_count,
       d.top_level_opened_count * a.share AS top_level_opened_count,
       d.resolved_count * a.share AS resolved_count,
       d.closed_count * a.share AS closed_count,
       d.open_backlog_count * a.share AS open_backlog_count,
       d.reopened_count * a.share AS reopened_count,
       d.sla_met_count * a.share AS sla_met_count,
       d.sla_missed_count * a.share AS sla_missed_count,
       d.sum_ack_seconds * a.share AS sum_ack_seconds,
       d.sum_first_response_seconds * a.share AS sum_first_response_seconds,
       d.sum_resolve_seconds * a.share AS sum_resolve_seconds,
       d.sum_time_worked_seconds * a.share AS sum_time_worked_seconds,
       d.audit_mode_opened_count * a.share AS audit_mode_opened_count
FROM summary.ticket_daily d
JOIN core.identity_allocation a ON a.source_identity_id = d.source_identity_id
                               AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
UNION ALL
SELECT d.ticket_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_class, d.norm_severity,
       lc.customer_id, 1 - r.total AS share,
       d.opened_count * (1 - r.total) AS opened_count,
       d.top_level_opened_count * (1 - r.total) AS top_level_opened_count,
       d.resolved_count * (1 - r.total) AS resolved_count,
       d.closed_count * (1 - r.total) AS closed_count,
       d.open_backlog_count * (1 - r.total) AS open_backlog_count,
       d.reopened_count * (1 - r.total) AS reopened_count,
       d.sla_met_count * (1 - r.total) AS sla_met_count,
       d.sla_missed_count * (1 - r.total) AS sla_missed_count,
       d.sum_ack_seconds * (1 - r.total) AS sum_ack_seconds,
       d.sum_first_response_seconds * (1 - r.total) AS sum_first_response_seconds,
       d.sum_resolve_seconds * (1 - r.total) AS sum_resolve_seconds,
       d.sum_time_worked_seconds * (1 - r.total) AS sum_time_worked_seconds,
       d.audit_mode_opened_count * (1 - r.total) AS audit_mode_opened_count
FROM summary.ticket_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id
CROSS JOIN LATERAL (SELECT COALESCE(sum(a.share), 0) AS total FROM core.identity_allocation a
                    WHERE a.source_identity_id = d.source_identity_id
                      AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)) r
WHERE 1 - r.total > 0.00001;   -- a remainder of 0.00001 or less is rounding, not a share

CREATE VIEW summary.v_alert_daily_allocated AS
SELECT d.alert_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_severity,
       cr.resolved_customer_id AS customer_id, a.share,
       d.received_count * a.share AS received_count,
       d.routed_to_customer_count * a.share AS routed_to_customer_count,
       d.excluded_by_rule_count * a.share AS excluded_by_rule_count,
       d.closed_by_automation_count * a.share AS closed_by_automation_count,
       d.handed_to_person_count * a.share AS handed_to_person_count,
       d.pending_count * a.share AS pending_count,
       d.sum_to_disposition_ms * a.share AS sum_to_disposition_ms
FROM summary.alert_daily d
JOIN core.identity_allocation a ON a.source_identity_id = d.source_identity_id
                               AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)
JOIN core.v_customer_resolved cr ON cr.customer_id = a.customer_id   -- an allocation naming a merged-away customer follows the merge
UNION ALL
SELECT d.alert_daily_id, d.activity_date, d.source_system_id, d.source_identity_id, d.offering_id, d.norm_severity,
       lc.customer_id, 1 - r.total AS share,
       d.received_count * (1 - r.total) AS received_count,
       d.routed_to_customer_count * (1 - r.total) AS routed_to_customer_count,
       d.excluded_by_rule_count * (1 - r.total) AS excluded_by_rule_count,
       d.closed_by_automation_count * (1 - r.total) AS closed_by_automation_count,
       d.handed_to_person_count * (1 - r.total) AS handed_to_person_count,
       d.pending_count * (1 - r.total) AS pending_count,
       d.sum_to_disposition_ms * (1 - r.total) AS sum_to_disposition_ms
FROM summary.alert_daily d
LEFT JOIN core.v_identity_last_customer lc ON lc.source_identity_id = d.source_identity_id
CROSS JOIN LATERAL (SELECT COALESCE(sum(a.share), 0) AS total FROM core.identity_allocation a
                    WHERE a.source_identity_id = d.source_identity_id
                      AND a.valid_from <= d.activity_date AND (a.valid_to IS NULL OR a.valid_to > d.activity_date)) r
WHERE 1 - r.total > 0.00001;   -- a remainder of 0.00001 or less is rounding, not a share

-- Read-only monitor: the work still waiting for the rollup job, one row per scope and target (an identity, a
-- customer, the records that name no identity, or everything), with the earliest day to rebuild from (NULL when any of the rows asks for the whole
-- history) and how many queue rows it stands for. It does not claim anything: the job calls
-- summary.claim_rebuild() below, which marks and returns the rows in one statement.
CREATE VIEW summary.v_rebuild_pending AS
SELECT x.scope,
       CASE WHEN x.source_identity_id IS NOT NULL THEN 'identity'
            WHEN x.customer_id IS NOT NULL THEN 'customer'
            WHEN x.scope IN ('ticket_noid_day', 'alert_noid_day') THEN 'no_identity' ELSE 'all' END AS target,
       x.source_identity_id, x.customer_id,
       CASE WHEN bool_or(x.from_day IS NULL) THEN NULL ELSE min(x.from_day) END AS from_day,
       count(*) AS queued_rows,
       min(x.requested_at) AS oldest_requested_at
FROM (SELECT q.scope, q.source_identity_id,
             CASE WHEN q.source_identity_id IS NULL THEN q.customer_id END AS customer_id,
             q.from_day, q.requested_at
      FROM summary.rebuild_queue q
      WHERE q.processed_at IS NULL) x
GROUP BY x.scope, x.source_identity_id, x.customer_id;

-- The job's claim. ONE statement marks every unprocessed row processed and returns what it marked, coalesced
-- to one row per scope and target (customer_id is set only for the 'customer' scope; an identity is one target
-- whatever customer its link named, and the ticket_day and alert_day scopes carry the identity to rebuild) with the earliest from_day (NULL when any row asks for the whole history)
-- and the number of rows behind it. Only rows already committed are seen, so a writer's row that commits later
-- is claimed by the next call, and a writer never has to look at the queue. The job rebuilds from what this
-- returns, in the same transaction.
-- Supersession: a ticket_all_day (alert_all_day) row rebuilds every identity from its from_day, so it covers every
-- ticket_day and ticket_noid_day (alert_day, alert_noid_day) row of the same entity whose from_day is on or after its
-- own; the job may drop those rows from what it rebuilds. A row for an earlier from_day is not covered.
CREATE FUNCTION summary.claim_rebuild()
RETURNS TABLE (scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
LANGUAGE sql
SET search_path = pg_catalog, pg_temp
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

-- Claims the unprocessed rows of the named scopes only, oldest first, skipping a row that another claim holds
-- (FOR UPDATE SKIP LOCKED: it is claimed by whoever holds it, or by the next call). Same coalescing as
-- summary.claim_rebuild(): one row per scope and target, the earliest from_day (NULL when any row asks for the
-- whole history), and the number of queue rows behind it. The scope list is the one of rebuild_queue_scope_check;
-- a scope added there must be added here (the integration test compares the two).
-- Interplay with claim_rebuild(): a scoped claimer holds its rows until its transaction ends (the job rebuilds in
-- the same transaction), so during a long rebuild a concurrent zero-argument claim_rebuild() WAITS on those rows
-- (it has no SKIP LOCKED) until the scoped claimer commits, then skips them as processed. It never claims a row
-- twice. Use one style of claim per deployment, or accept that wait. SECURITY INVOKER like the
-- original: the caller needs SELECT and UPDATE (processed_at) on summary.rebuild_queue (group job_claim).
CREATE FUNCTION summary.claim_rebuild(p_scopes text[])
RETURNS TABLE (scope text, source_identity_id bigint, customer_id bigint, from_day date, queued_rows bigint)
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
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

-- Overages for sales follow-up: latest COMPLETE day, judged on the whole account family.
CREATE VIEW summary.v_current_overage AS
SELECT d.*
FROM summary.customer_offering_daily d
WHERE d.overage_quantity > 0
  AND d.rollup_level = 'family'
  AND d.snapshot_date = (SELECT max(day) FROM summary.day_state
                         WHERE summary_table = 'customer_offering_daily' AND status = 'complete');

-- Days in the last 400 that a summary has not completed. A missing day is not a zero day.
-- A summary that has never been built has no day_state row at all: it is listed once, with day NULL and
-- never_built true.
CREATE VIEW summary.v_missing_day AS
SELECT s.summary_table, g.day::date AS day, false AS never_built
FROM (VALUES ('ticket_daily'), ('alert_daily'), ('alert_step_daily'),
             ('customer_offering_daily'), ('customer_risk_daily')) AS s(summary_table)
CROSS JOIN generate_series(core.utc_today() - 400, core.utc_today() - 1, interval '1 day') AS g(day)
WHERE NOT EXISTS (SELECT 1 FROM summary.day_state ds
                  WHERE ds.summary_table = s.summary_table AND ds.day = g.day::date AND ds.status = 'complete')
  AND g.day::date >= (SELECT min(day) FROM summary.day_state ds2 WHERE ds2.summary_table = s.summary_table)
UNION ALL
SELECT s.summary_table, NULL::date, true
FROM (VALUES ('ticket_daily'), ('alert_daily'), ('alert_step_daily'),
             ('customer_offering_daily'), ('customer_risk_daily')) AS s(summary_table)
WHERE NOT EXISTS (SELECT 1 FROM summary.day_state ds3 WHERE ds3.summary_table = s.summary_table);

-- ---- Operational checks -----------------------------------------------------------------------
-- Data-quality flags the loader does not reject (dirty source data is kept and surfaced).
CREATE VIEW core.v_ticket_quality_issue AS
SELECT ticket_id, source_system_id, source_key,
       (resolved_at < opened_at)                         AS resolved_before_opened,
       (closed_at < opened_at)                           AS closed_before_opened,
       opened_at_is_estimated,
       (source_identity_id IS NULL)                      AS no_customer_reference,
       (source_product IS NOT NULL AND offering_id IS NULL)        AS unmapped_product,
       (norm_status = 'unknown' AND source_status IS NOT NULL)     AS unmapped_status,
       (norm_severity = 'unknown' AND source_severity IS NOT NULL) AS unmapped_severity,
       (norm_priority = 'unknown' AND source_priority IS NOT NULL) AS unmapped_priority
FROM core.ticket
WHERE resolved_at < opened_at OR closed_at < opened_at OR opened_at_is_estimated
   OR source_identity_id IS NULL
   OR (source_product IS NOT NULL AND offering_id IS NULL)
   OR (norm_status = 'unknown' AND source_status IS NOT NULL)
   OR (norm_severity = 'unknown' AND source_severity IS NOT NULL)
   OR (norm_priority = 'unknown' AND source_priority IS NOT NULL);

-- Alerts handed to a person more than an hour ago that still have no ticket link.
CREATE VIEW core.v_alert_missing_ticket AS
SELECT alert_id, received_at, source_system_id, source_key, disposition_at
FROM core.alert
WHERE disposition = 'handed_to_person' AND ticket_id IS NULL
  AND disposition_at < now() - interval '1 hour';

-- How many years of partitions exist, counting only the CONTIGUOUS years from the current UTC year forward,
-- so a hole shows up as a short count; a partitioned table with no partitions shows 0. below_minimum is true when fewer than 2 are left: alert on it.
CREATE VIEW core.v_partition_horizon AS
WITH part AS (
  SELECT pn.nspname || '.' || p.relname AS partitioned_table, right(c.relname, 4)::int AS yr
  FROM pg_inherits i
  JOIN pg_class p ON p.oid = i.inhparent
  JOIN pg_namespace pn ON pn.oid = p.relnamespace
  JOIN pg_class c ON c.oid = i.inhrelid
  WHERE pn.nspname IN ('core', 'landing') AND p.relkind = 'p' AND c.relname ~ '_[0-9]{4}$'
),
cur AS (SELECT extract(year FROM core.utc_today())::int AS yr),
grp AS (
  SELECT pn.nspname || '.' || p.relname AS partitioned_table,
         count(part.yr) AS partition_count, max(part.yr) AS last_year
  FROM pg_partitioned_table pt
  JOIN pg_class p ON p.oid = pt.partrelid
  JOIN pg_namespace pn ON pn.oid = p.relnamespace
  LEFT JOIN part ON part.partitioned_table = pn.nspname || '.' || p.relname
  WHERE pn.nspname IN ('core', 'landing')
  GROUP BY pn.nspname, p.relname
)
SELECT g.partitioned_table, g.partition_count, g.last_year,
       COALESCE((SELECT min(y) FROM generate_series(cur.yr, COALESCE(g.last_year, cur.yr) + 1) AS y
                 WHERE NOT EXISTS (SELECT 1 FROM part q WHERE q.partitioned_table = g.partitioned_table AND q.yr = y)),
                cur.yr) - cur.yr AS contiguous_years_ahead,
       (COALESCE((SELECT min(y) FROM generate_series(cur.yr, COALESCE(g.last_year, cur.yr) + 1) AS y
                  WHERE NOT EXISTS (SELECT 1 FROM part q WHERE q.partitioned_table = g.partitioned_table AND q.yr = y)),
                 cur.yr) - cur.yr) < 2 AS below_minimum
FROM grp g CROSS JOIN cur;

-- ---- Feed health --------------------------------------------------------------------------------
-- One row per feed with its last run, last success, 24-hour volumes and a single health status.
-- First match wins: retired, paused, stuck, never_loaded, late, failing, degraded, healthy.
-- Only tens of feeds, so each column is a LATERAL probe of the load_batch indexes.
CREATE VIEW landing.v_feed_health AS
WITH f AS (
  SELECT fd.feed_id, ss.code AS source_system, fd.source_system_id, fd.entity, fd.lands_in,
         fd.expected_interval, fd.late_after, fd.max_run_time, fd.max_reject_ratio, fd.zero_rows_is_suspect,
         t.code AS owner_team, fd.is_enabled, fd.paused_until, fd.retired_at,
         lr.status AS last_run_status, lr.started_at AS last_run_started_at, lr.finished_at AS last_run_finished_at,
         ls.finished_at AS last_success_at, ls.rows_received AS last_success_rows_received,
         now() - ls.finished_at AS since_last_success,
         lf.finished_at AS last_failure_at, lf.error AS last_error,
         COALESCE(cf.n, 0) AS consecutive_failures,
         rn.running_since,
         d.rows_received_24h, d.rows_rejected_24h,
         CASE WHEN d.rows_received_24h > 0 THEN round(d.rows_rejected_24h::numeric / d.rows_received_24h, 4) END AS reject_ratio_24h,
         COALESCE(rr.n, 0) AS open_rejected_rows,
         sc.watermark AS cursor_watermark
  FROM landing.feed fd
  JOIN core.source_system ss USING (source_system_id)
  LEFT JOIN core.team t ON t.team_id = fd.owner_team_id
  LEFT JOIN LATERAL (SELECT b.status, b.started_at, b.finished_at FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity
                     ORDER BY b.started_at DESC LIMIT 1) lr ON true
  LEFT JOIN LATERAL (SELECT b.started_at, b.finished_at, b.rows_received FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'succeeded'
                       AND b.load_kind <> 'backfill'      -- a backfill does not make a feed current
                     ORDER BY b.finished_at DESC NULLS LAST LIMIT 1) ls ON true
  LEFT JOIN LATERAL (SELECT COALESCE(b.finished_at, b.started_at) AS finished_at, b.error FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'failed'
                     ORDER BY b.started_at DESC LIMIT 1) lf ON true
  LEFT JOIN LATERAL (SELECT count(*) AS n FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'failed'
                       AND b.load_kind <> 'backfill'      -- a backfill neither resets nor adds to the failure count
                       AND (ls.started_at IS NULL OR b.started_at > ls.started_at)) cf ON true
  LEFT JOIN LATERAL (SELECT min(b.started_at) AS running_since FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity AND b.status = 'running') rn ON true
  LEFT JOIN LATERAL (SELECT sum(b.rows_received)::bigint AS rows_received_24h, sum(b.rows_rejected)::bigint AS rows_rejected_24h
                     FROM landing.load_batch b
                     WHERE b.source_system_id = fd.source_system_id AND b.entity = fd.entity
                       AND b.started_at >= now() - interval '24 hours') d ON true
  LEFT JOIN LATERAL (SELECT count(*) AS n FROM landing.rejected_row r
                     WHERE r.source_system_id = fd.source_system_id AND r.entity = fd.entity
                       AND r.resolved_at IS NULL) rr ON true
  LEFT JOIN landing.source_cursor sc ON sc.source_system_id = fd.source_system_id AND sc.entity = fd.entity
)
SELECT feed_id, source_system, entity, lands_in, expected_interval, late_after, owner_team,
       last_run_status, last_run_started_at, last_run_finished_at,
       last_success_at, since_last_success, last_failure_at, last_error, consecutive_failures,
       running_since, last_success_rows_received, rows_received_24h, rows_rejected_24h, reject_ratio_24h,
       open_rejected_rows, cursor_watermark,
       CASE
         WHEN retired_at IS NOT NULL THEN 'retired'
         WHEN NOT is_enabled OR paused_until > now() THEN 'paused'
         WHEN running_since < now() - max_run_time THEN 'stuck'
         WHEN last_success_at IS NULL THEN 'never_loaded'
         WHEN since_last_success > late_after THEN 'late'
         WHEN consecutive_failures > 0 THEN 'failing'
         WHEN reject_ratio_24h > max_reject_ratio OR open_rejected_rows > 0
              OR (zero_rows_is_suspect AND last_success_rows_received = 0) THEN 'degraded'
         ELSE 'healthy'
       END AS health,
       CASE
         WHEN retired_at IS NOT NULL THEN 'Retired on ' || to_char(retired_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') || ' (UTC).'
         WHEN NOT is_enabled THEN 'Feed is switched off.'
         WHEN paused_until > now() THEN 'Paused until ' || to_char(paused_until AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC.'
         WHEN running_since < now() - max_run_time THEN 'A run has been going for ' || date_trunc('minute', now() - running_since)
                                                         || ', over the limit of ' || max_run_time || '.'
         WHEN last_success_at IS NULL THEN 'No run has ever succeeded.'
         WHEN since_last_success > late_after THEN 'Last success was ' || date_trunc('minute', since_last_success)
                                                    || ' ago; it is late after ' || late_after || '.'
         WHEN consecutive_failures > 0 THEN consecutive_failures || ' failed run(s) since the last success.'
         WHEN reject_ratio_24h > max_reject_ratio THEN 'Rejected ' || round(reject_ratio_24h * 100, 2)
                                                        || '% of rows in the last 24 hours; the limit is ' || round(max_reject_ratio * 100, 2) || '%.'
         WHEN open_rejected_rows > 0 THEN open_rejected_rows || ' rejected row(s) are still unresolved.'
         WHEN zero_rows_is_suspect AND last_success_rows_received = 0 THEN 'The last successful run received no rows.'
         ELSE 'Last success ' || date_trunc('minute', since_last_success) || ' ago.'
       END AS health_reason
FROM f;

-- Feeds that need attention now, worst first: stuck, then failing, never loaded, late.
CREATE VIEW landing.v_late_feed AS
SELECT h.*, h.since_last_success - h.late_after AS overdue_by
FROM landing.v_feed_health h
WHERE h.health IN ('late', 'stuck', 'never_loaded', 'failing')
ORDER BY CASE h.health WHEN 'stuck' THEN 1 WHEN 'failing' THEN 2 WHEN 'never_loaded' THEN 3 ELSE 4 END,
         (h.since_last_success - h.late_after) DESC NULLS LAST, h.source_system, h.entity;

-- Runs per feed per UTC day for the last 90 days.
CREATE VIEW landing.v_feed_run_daily AS
SELECT fd.feed_id, ss.code AS source_system, fd.entity,
       (b.started_at AT TIME ZONE 'UTC')::date AS run_date,
       count(*)                                  AS runs,
       count(*) FILTER (WHERE b.status = 'succeeded') AS succeeded,
       count(*) FILTER (WHERE b.status = 'failed')    AS failed,
       sum(b.rows_received)                      AS rows_received,
       sum(b.rows_changed)                       AS rows_changed,
       sum(b.rows_rejected)                      AS rows_rejected,
       round(avg(EXTRACT(EPOCH FROM (b.finished_at - b.started_at))))::bigint AS avg_run_seconds,
       round(max(EXTRACT(EPOCH FROM (b.finished_at - b.started_at))))::bigint AS max_run_seconds,
       count(*) FILTER (WHERE b.status = 'stopped')   AS stopped
FROM landing.load_batch b
JOIN landing.feed fd ON fd.source_system_id = b.source_system_id AND fd.entity = b.entity
JOIN core.source_system ss ON ss.source_system_id = fd.source_system_id
WHERE (b.started_at AT TIME ZONE 'UTC')::date >= core.utc_today() - 90
GROUP BY fd.feed_id, ss.code, fd.entity, (b.started_at AT TIME ZONE 'UTC')::date;

-- ---- UTC guard on every table and partition ---------------------------------------------------
-- One statement-level trigger per table and per partition (a statement trigger on a partitioned parent
-- does not reach its partitions). Partitions created later get theirs from ensure_year_partitions. A
-- table added later needs the same trigger; core.v_missing_utc_guard lists any table or partition that
-- lacks it, or whose guard does not cover insert, update and delete.
DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('landing', 'core', 'summary', 'fin')
      AND c.relkind IN ('r', 'p')
  LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER utc_guard BEFORE INSERT OR UPDATE OR DELETE ON %I.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.require_utc_session()', r.nspname, r.relname);
  END LOOP;
END $$;

-- No-truncate trigger on the partitions that exist now (the parent's trigger does not fire when a partition
-- is truncated directly).
DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.inhparent = 'landing.source_record'::regclass
  LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER no_truncate BEFORE TRUNCATE ON %I.%I '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.refuse_truncate()', r.nspname, r.relname);
  END LOOP;
END $$;

-- The alert rebuild triggers on the alert partitions that exist now (the parent's statement triggers do not fire for a
-- write addressed to a partition).
DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.inhparent = 'core.alert'::regclass
  LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_ins AFTER INSERT ON %I.%I '
                   'REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                   r.nspname, r.relname);
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_upd AFTER UPDATE ON %I.%I '
                   'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows '
                   'FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()', r.nspname, r.relname);
    EXECUTE format('CREATE OR REPLACE TRIGGER alert_rebuild_del AFTER DELETE ON %I.%I '
                   'REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION core.queue_alert_rebuild()',
                   r.nspname, r.relname);
  END LOOP;
END $$;

CREATE VIEW core.v_missing_utc_guard AS
SELECT n.nspname || '.' || c.relname AS table_name
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN ('landing', 'core', 'summary', 'fin')
  AND c.relkind IN ('r', 'p')
  AND NOT EXISTS (SELECT 1 FROM pg_trigger t
                  WHERE t.tgrelid = c.oid AND t.tgname = 'utc_guard'
                    AND t.tgenabled <> 'D' AND (t.tgtype & 28) = 28);

COMMIT;
