# PostgreSQL Patterns (copy-ready)

## Naming

- Tables: plural `snake_case` (`invoice_line_items`). Columns: `snake_case`, FK = `<singular>_id`.
- Booleans `is_*`/`has_*`; instants `*_at` (timestamptz); dates `*_on` or `*_date`.
- Constraints/indexes named explicitly: `<table>_<cols>_{pkey,key,fkey,chk,idx}` — so migrations can reference them.
- Migration files: `YYYYMMDDHHMMSS_description.sql` (+ `.down.sql` if your tool separates them).

## Roles (one-time setup)

Run once per database as a superuser, before any block below (also in a throwaway test container). Passwords via `\password`, never in a migration file.

```sql
CREATE ROLE audit_owner NOLOGIN;            -- owns audit_log, its partitions + sequence, audit(); never granted to a login role
CREATE ROLE schema_owner NOLOGIN;           -- owns app tables and their trigger functions
CREATE ROLE runner LOGIN;                   -- migrations and the partition job; first statement: SET ROLE schema_owner
GRANT schema_owner TO runner WITH INHERIT FALSE;   -- PG16+ only: PG14/15 reject the syntax and abort the script
-- PG14/15: delete the line above and use instead, in THIS order:  ALTER ROLE runner NOINHERIT;  GRANT schema_owner TO runner;
--   (order-sensitive: on PG16+ a GRANT copies the member's rolinherit at grant time, so NOINHERIT after the GRANT is silently ignored)
CREATE ROLE app_role LOGIN NOBYPASSRLS;     -- the application: RLS-bound, owns nothing
CREATE ROLE maint_role LOGIN BYPASSRLS;     -- signup + admin jobs only; table grants live with each table
CREATE ROLE backfill_role LOGIN BYPASSRLS;  -- CALLs backfill procedures; NOT a member of schema_owner
GRANT CREATE ON SCHEMA public TO schema_owner, audit_owner;   -- PUBLIC lacks it on PG15+
CREATE EXTENSION IF NOT EXISTS citext;      -- extensions as superuser (or GRANT CREATE ON DATABASE … TO schema_owner)
CREATE EXTENSION IF NOT EXISTS btree_gist;
```

**Version:** use the `WITH INHERIT FALSE` line on PG16+, the two-statement `NOINHERIT` variant on PG14/15 (`ALTER ROLE … NOINHERIT` must come before the `GRANT`; the reverse order leaves `runner` inheriting on PG16+) (swap the commented line in before piping this block into `psql -v ON_ERROR_STOP=1` against your production major version).

**Managed Postgres (Azure Flexible Server, RDS, Cloud SQL, …):** there is no true superuser. The provider's admin role (`azure_pg_admin`, `rds_superuser`, `cloudsqlsuperuser`) stands in wherever this section says "superuser" — the Roles block, audit Part 1 ("runs once as a superuser") and the `audit_owner` break-glass role. Check on the provider before relying on any of it: (1) whether the admin role may grant `BYPASSRLS` (on PG14/15 only a superuser can grant `BYPASSRLS`; on PG16+ a `CREATEROLE` admin can only if it holds it itself, and what the admin roles hold varies by provider) — if not, give `maint_role` and `backfill_role` explicit RLS policies instead of `BYPASSRLS`; (2) extensions (`citext`, `btree_gist`) may need allow-listing in a server parameter (Azure uses `azure.extensions`) before `CREATE EXTENSION` works; (3) `GRANT CREATE ON SCHEMA public` and ownership behave as above only if the admin role can do them. Run the Verify step against the provider's own engine (or a container) and state which one you used.

What each role can still do (checked on PG17) — state the residual risk in the deliverable:
- `runner`: `WITH INHERIT FALSE` only stops *implicit* use; after `SET ROLE schema_owner` it can do anything to app tables — DROP/DISABLE TRIGGER, `DISABLE`/`NO FORCE ROW LEVEL SECURITY`, TRUNCATE. **Anyone who can SET ROLE to schema_owner can disable RLS on app tables.** It cannot DELETE, TRUNCATE, DROP or ALTER `audit_log` or its partitions. So the audit trail is tamper-evident against the app role, **not against the schema owner**: schema_owner can drop the audit triggers on its own tables (and fire `audit()` from triggers it creates, writing rows of its choosing). Watch for trigger drops (event trigger or schema diff in CI).
- `backfill_role`: BYPASSRLS — reads and updates every tenant's rows in the columns it is granted; no DDL, nothing on `audit_log`. Revoke its grants after each backfill.
- `maint_role`: BYPASSRLS lets it read every tenant in any table it has SELECT on — grant only what signup/admin need.
- `app_role`: RLS-bound, but the tenant GUC is caller-settable (RLS notes below).
- `audit_owner`: superuser / break-glass only — it can do anything to `audit_log`.

## Multi-tenant table + RLS

Every migration runs as `runner` and starts with `SET ROLE schema_owner`, so everything it creates — partitions and functions included — is owned by `schema_owner` (`ALTER TABLE … OWNER TO` does not recurse into partitions). An owner can disable RLS and drop triggers, so the app never owns tables.

```sql
SET ROLE schema_owner;                       -- first line of every migration; the OWNER TO lines below are then no-ops
CREATE EXTENSION IF NOT EXISTS citext;

CREATE TABLE tenants (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name       text NOT NULL,
  time_zone  text NOT NULL,                  -- IANA name; see Time
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE customers (
  tenant_id  bigint NOT NULL REFERENCES tenants(id),
  id         bigint GENERATED ALWAYS AS IDENTITY,
  email      citext,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, id)
);

CREATE TABLE invoices (
  tenant_id   bigint NOT NULL,
  id          bigint GENERATED ALWAYS AS IDENTITY,
  customer_id bigint NOT NULL,
  status      text NOT NULL DEFAULT 'draft' CHECK (status IN ('draft','open','paid','void')),
  total       numeric(20,4) NOT NULL,
  currency    char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, id),
  FOREIGN KEY (tenant_id, customer_id) REFERENCES customers (tenant_id, id)  -- cross-tenant refs impossible
);
CREATE INDEX invoices_tenant_customer_idx ON invoices (tenant_id, customer_id);

-- every tenant table gets ENABLE + FORCE + a policy; tenants is keyed by id
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;
CREATE POLICY tenants_self ON tenants
  USING (id = current_setting('app.tenant_id')::bigint);   -- no WITH CHECK/INSERT grant: signup runs as maint_role
ALTER TABLE customers ENABLE ROW LEVEL SECURITY;
ALTER TABLE customers FORCE ROW LEVEL SECURITY;
CREATE POLICY customers_tenant ON customers
  USING      (tenant_id = current_setting('app.tenant_id')::bigint)
  WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);
ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
ALTER TABLE invoices FORCE ROW LEVEL SECURITY;          -- owner obeys policy too
CREATE POLICY invoices_tenant ON invoices
  USING      (tenant_id = current_setting('app.tenant_id')::bigint)
  WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);
ALTER TABLE tenants OWNER TO schema_owner;
ALTER TABLE customers OWNER TO schema_owner;
ALTER TABLE invoices OWNER TO schema_owner;
GRANT SELECT ON tenants TO app_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON customers, invoices TO app_role;
GRANT SELECT, INSERT ON tenants TO maint_role;   -- signup; BYPASSRLS, so it sees every tenant
-- per request, inside the transaction:
--   SELECT set_config('app.tenant_id', $1, true);   -- true = txn-local, pooler-safe
-- Test policies by connecting as app_role; superusers bypass RLS even with FORCE — a test run as postgres proves nothing.
-- After a txn-local set_config ends, the setting reads as '' and ''::bigint errors → pooled connections fail closed.
```

RLS notes: policy predicates must be index-friendly (`tenant_id = const` is); avoid per-row subqueries/functions in policies on hot tables. `current_setting(..)` without `missing_ok` errors when unset — that's a feature (fail closed). The GUC is settable by whoever holds the connection, so this RLS contains app bugs (a forgotten `WHERE tenant_id`), not arbitrary SQL run as `app_role`. Signup, cross-tenant reports and admin jobs run as `maint_role` (BYPASSRLS, or give it its own policies), never as `app_role`. `SECURITY DEFINER` functions run as their owner: pin `SET search_path = pg_catalog, pg_temp` (pg_temp last), schema-qualify every table, `REVOKE EXECUTE … FROM PUBLIC` and grant only to the roles that need it, and re-check the tenant inside. On PG14 also `REVOKE CREATE ON SCHEMA public FROM PUBLIC` (the default from PG15).

## Money

```sql
amount   numeric(20,4) NOT NULL,      -- or amount_minor bigint (cents); pick one per system
currency char(3)       NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
```
- Minor-unit exponent varies (JPY 0, USD 2, KWD 3) — keep a `currencies(code, minor_units)` table.
- Round at defined points (line item, then total); record rounding mode.
- FX: store the rate and the converted amount at transaction time; never recompute history from today's rate.

## Time

```sql
issued_at   timestamptz NOT NULL,          -- instant
due_date    date        NOT NULL,          -- calendar day in tenant's zone
-- tenants.time_zone text NOT NULL  -- IANA name ('Europe/Berlin'); validate against pg_timezone_names on write
```
Use `tstzrange` for periods; `[)` half-open bounds. Future local times (local `timestamp` + zone) need a stated rule: a time skipped by DST shifts forward, a repeated time takes the first occurrence, and stored instants are recomputed when tzdata changes. (PG17 `AT TIME ZONE` shifts skipped times forward but picks the *second* occurrence of a repeated time — apply "first" explicitly.)

## updated_at trigger

```sql
SET lock_timeout = '3s';   -- CREATE TRIGGER takes SHARE ROW EXCLUSIVE on a live table
CREATE FUNCTION set_updated_at() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN NEW.updated_at := now(); RETURN NEW; END $$;
ALTER FUNCTION set_updated_at() OWNER TO schema_owner;   -- an owner other than schema_owner could replace it with a no-op
-- WHEN: a no-op UPDATE keeps its old updated_at (no churn), which also lets the audit trigger's WHEN below skip it
CREATE TRIGGER invoices_updated_at BEFORE UPDATE ON invoices
  FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION set_updated_at();
```
Trigger functions are `SECURITY INVOKER`: they run with the caller's `search_path`, so pin `SET search_path = pg_catalog, pg_temp` on every one — otherwise a role that can `CREATE` in a reachable schema (the default on PG14 and on clusters `pg_upgrade`d from it) can shadow a function or operator the trigger calls (`to_jsonb`, `-`, `<>`) and switch the guard off. On a table with generated columns the `WHEN` above is rejected (`BEFORE trigger's WHEN condition cannot reference NEW generated columns`): list the non-generated columns instead, e.g. `WHEN ((OLD.status, OLD.total, OLD.currency) IS DISTINCT FROM (NEW.status, NEW.total, NEW.currency))`, and add new columns to both lists. The audit trigger's `WHEN` below has no such limit (it is `AFTER`).

## Soft delete done right

```sql
deleted_at timestamptz,
SET lock_timeout = '3s';   -- on an existing table: CONCURRENTLY (outside a transaction) so writes aren't blocked
CREATE UNIQUE INDEX CONCURRENTLY users_tenant_email_key ON users (tenant_id, email) WHERE deleted_at IS NULL;
CREATE INDEX CONCURRENTLY projects_active_idx ON projects (tenant_id, updated_at DESC) WHERE deleted_at IS NULL;
```
Decide: do children cascade-soft-delete? Who can restore? When is data purged (GDPR)? Consider a view `active_projects` so queries can't forget the filter — create it `WITH (security_invoker = true)` (PG15+); otherwise the view runs with its owner's rights and can bypass RLS. On PG14 the view owner must itself be subject to the policy (the table owner with FORCE RLS, never a superuser/BYPASSRLS role).

## Audit log trigger

Part 1 runs once as a superuser (`SET ROLE audit_owner`; no login role can become it). Part 2 runs per audited table as `runner`.

```sql
SET ROLE audit_owner;
CREATE SEQUENCE audit_log_id_seq;            -- before PG17 identity isn't propagated to partitions; a sequence works everywhere
-- ddl-lint: ignore audit_log is deliberately not app-readable: app_role has no grants (REVOKE ALL below), so RLS has nothing to filter
CREATE TABLE audit_log (
  id         bigint NOT NULL DEFAULT nextval('audit_log_id_seq'),
  tenant_id  bigint,
  table_name text NOT NULL,
  row_pk     jsonb NOT NULL,
  action     text NOT NULL CHECK (action IN ('INSERT','UPDATE','DELETE')),
  actor      text DEFAULT NULLIF(current_setting('app.user_id', true), ''),
  before     jsonb,
  after      jsonb,
  at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (id, at)                       -- partition key must be part of the PK
) PARTITION BY RANGE (at);
ALTER SEQUENCE audit_log_id_seq OWNED BY audit_log.id;
-- SECURITY DEFINER: partitions are created (and owned) by audit_owner whoever calls it. No DEFAULT
-- partition — it blocks DETACH … CONCURRENTLY. Takes ACCESS EXCLUSIVE on audit_log briefly, hence lock_timeout.
CREATE FUNCTION audit_log_ensure_partitions(months_ahead int) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET lock_timeout = '3s' AS $$
DECLARE m timestamp;
BEGIN
  IF months_ahead IS NULL OR months_ahead NOT BETWEEN 0 AND 24 THEN RAISE EXCEPTION 'months_ahead must be 0..24'; END IF;
  FOR m IN SELECT generate_series(date_trunc('month', now() AT TIME ZONE 'UTC'),
                                  date_trunc('month', now() AT TIME ZONE 'UTC') + make_interval(months => months_ahead), interval '1 month')
  LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.audit_log FOR VALUES FROM (%L) TO (%L)',
                   'audit_log_' || to_char(m, 'YYYY_MM'), m AT TIME ZONE 'UTC', (m + interval '1 month') AT TIME ZONE 'UTC');
  END LOOP;
END $$;

-- assumes audited tables have tenant_id and id columns; adapt row_pk for composite keys
CREATE FUNCTION audit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  -- optional: a backfill may skip auditing with SET app.skip_audit = on — honoured only for backfill_role
  IF session_user = 'backfill_role' AND current_setting('app.skip_audit', true) = 'on' THEN RETURN NULL; END IF;
  INSERT INTO public.audit_log (tenant_id, table_name, row_pk, action, before, after)
  VALUES (COALESCE(NEW.tenant_id, OLD.tenant_id), TG_TABLE_NAME,
          jsonb_build_object('id', COALESCE(NEW.id, OLD.id)), TG_OP,
          CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD) - 'password_hash' END,   -- drop secret columns
          CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW) - 'password_hash' END);
  RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION audit_log_ensure_partitions(int), audit() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION audit_log_ensure_partitions(int), audit() TO schema_owner;   -- CREATE TRIGGER needs EXECUTE
REVOKE ALL ON audit_log FROM app_role;       -- a no-op unless someone granted it; audit reads go through a separate role
SELECT audit_log_ensure_partitions(1);       -- current + next month
RESET ROLE;
```
```sql
-- Part 2, as runner. The partition job (pg_cron/cron, daily) is the same SET ROLE plus
-- SELECT audit_log_ensure_partitions(3); alert when next month's partition is missing.
SET ROLE schema_owner;
SET lock_timeout = '3s';   -- the triggers attach to a live table
-- a WHEN clause can't reference OLD on INSERT, so UPDATE gets its own trigger that skips no-op updates
-- (set_updated_at has the same WHEN, so a no-op leaves updated_at alone and this trigger really skips it)
CREATE TRIGGER invoices_audit AFTER INSERT OR DELETE ON invoices
  FOR EACH ROW EXECUTE FUNCTION audit();
CREATE TRIGGER invoices_audit_upd AFTER UPDATE ON invoices
  FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION audit();
-- check: audit_owner on every row (the owner, not just relacl, decides who can DELETE/TRUNCATE) and no app_role in relacl
SELECT relname, pg_get_userbyid(relowner) AS owner, relacl FROM pg_class
WHERE relname LIKE 'audit_log%' AND relkind IN ('r','p','S');
```
`audit_log.before/after` copy PII — include it in your retention/erasure policy.

## Immutable financial records

Once `status` leaves `draft` the invoice is frozen: status moves only forward (`draft → open → paid | void`, never back to `draft`) and every other column except `updated_at` is immutable. Whitelisting the transitions matters: a trigger that only watches `total` is bypassed in two statements (`SET status = 'draft'`, then edit the amount). Deleting an issued invoice is a separate path, closed by the `BEFORE DELETE` trigger below (the multi-tenant section grants `DELETE` to `app_role`). The freeze runs as an `AFTER UPDATE` trigger on purpose: in a `BEFORE` trigger `NEW` has no value yet for `STORED` generated columns (PG18 virtual ones too), so a whole-row comparison against `OLD` would reject every update once the table has one.
```sql
SET lock_timeout = '3s';   -- CREATE TRIGGER takes SHARE ROW EXCLUSIVE on a live table
CREATE FUNCTION forbid_issued_edit() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF OLD.status = 'draft' THEN
    RETURN NULL;                                 -- drafts are editable; draft -> open is the issue step
  END IF;
  IF NEW.status IS DISTINCT FROM OLD.status AND NOT (OLD.status = 'open' AND NEW.status IN ('paid', 'void')) THEN
    RAISE EXCEPTION 'invoice %: status % -> % is not allowed', OLD.id, OLD.status, NEW.status;
  END IF;
  -- every column except status (checked above) and updated_at is frozen; new columns are covered automatically.
  -- AFTER trigger: NEW already carries computed values for generated columns, so they compare equal to OLD
  IF pg_catalog.to_jsonb(NEW) - 'status' - 'updated_at' IS DISTINCT FROM pg_catalog.to_jsonb(OLD) - 'status' - 'updated_at' THEN
    RAISE EXCEPTION 'invoice % is issued; issue a credit note instead', OLD.id;
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER invoices_forbid_issued_edit AFTER UPDATE ON invoices
  FOR EACH ROW EXECUTE FUNCTION forbid_issued_edit();
CREATE FUNCTION forbid_issued_delete() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF OLD.status <> 'draft' THEN
    RAISE EXCEPTION 'invoice % is issued; void it or issue a credit note instead', OLD.id;
  END IF;
  RETURN OLD;
END $$;
CREATE TRIGGER invoices_forbid_issued_delete BEFORE DELETE ON invoices
  FOR EACH ROW EXECUTE FUNCTION forbid_issued_delete();
ALTER FUNCTION forbid_issued_edit() OWNER TO schema_owner;
ALTER FUNCTION forbid_issued_delete() OWNER TO schema_owner;
```

## Partial payments / allocations (many-to-many with amounts)

`payments` ↔ `payment_allocations(payment_id, invoice_id, amount)` ↔ `invoices`. Invariant `sum(allocations) <= invoice.total` and `<= payment.amount`: enforce in a transaction that `SELECT … FOR UPDATE`s both parent rows, plus a nightly reconciliation query.

## Gapless per-tenant numbering

```sql
-- the invoice-insert path runs as app_role, so this table is app_role-facing: it gets the same RLS as every tenant table
CREATE TABLE tenant_counters (tenant_id bigint REFERENCES tenants(id), name text, value bigint NOT NULL,
  PRIMARY KEY (tenant_id, name));
ALTER TABLE tenant_counters ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_counters FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_counters_tenant ON tenant_counters
  USING      (tenant_id = current_setting('app.tenant_id')::bigint)
  WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);
ALTER TABLE tenant_counters OWNER TO schema_owner;
GRANT SELECT, INSERT, UPDATE ON tenant_counters TO app_role;
-- inside the invoice-insert txn (app.tenant_id set, so the policy confines it to the caller's own counters); serializes per (tenant, counter); first call for a new tenant/name returns 1
INSERT INTO tenant_counters AS c (tenant_id, name, value) VALUES ($1, 'invoice', 1)
ON CONFLICT (tenant_id, name) DO UPDATE SET value = c.value + 1
RETURNING value;
```
Sequences/identity leave gaps — fine for ids, not for legally gapless numbers.

## Partitioning

```sql
-- ddl-lint: ignore illustrative partitioning example; add ENABLE + FORCE RLS and a tenant policy as in the multi-tenant section
CREATE TABLE events (tenant_id bigint NOT NULL, id bigint GENERATED ALWAYS AS IDENTITY, at timestamptz NOT NULL, payload text,
  PRIMARY KEY (tenant_id, id, at)) PARTITION BY RANGE (at);
-- explicit UTC offset: a bare '2026-11-01' is read in the session TimeZone
CREATE TABLE events_2026_11 PARTITION OF events FOR VALUES FROM ('2026-11-01 00:00+00') TO ('2026-12-01 00:00+00');
```
- Range-by-time → retention by `DETACH … CONCURRENTLY` + `DROP`. Pre-create partitions ≥3 months ahead (pg_partman or cron) and alert when one is missing.
- **No DEFAULT partition** on tables you retire by detaching: while one exists, `DETACH … CONCURRENTLY` errors, and a stray in-range row in it makes the next `CREATE TABLE … PARTITION OF` fail. If you have one, drain it. Detach first, then create **one partition per month actually present** (the DO block reads them from the detached table; delete or archive junk, far-future and `±infinity` rows beforehand — far-future rows would get partitions too, and `±infinity` rows fit no partition, so the move fails on them) and move the rows. `OVERRIDING SYSTEM VALUE` keeps identity ids (without it `INSERT … SELECT *` fails on a `GENERATED ALWAYS` id). The parent's ACCESS EXCLUSIVE lock lasts from DETACH to COMMIT, so in one transaction its duration scales with the default partition's row count — fine for thousands of rows only:
  ```sql
  SET lock_timeout = '3s';
  BEGIN;
  -- ddl-lint: ignore drain recipe: short window by design (lock_timeout set, small default partition)
  ALTER TABLE events DETACH PARTITION events_default;
  DO $$
  DECLARE m timestamp;
  BEGIN
    FOR m IN SELECT DISTINCT date_trunc('month', at AT TIME ZONE 'UTC') FROM events_default WHERE isfinite(at) ORDER BY 1 LOOP
      EXECUTE format('CREATE TABLE %I PARTITION OF events FOR VALUES FROM (%L) TO (%L)',
                     'events_' || to_char(m, 'YYYY_MM'), m AT TIME ZONE 'UTC', (m + interval '1 month') AT TIME ZONE 'UTC');
    END LOOP;
  END $$;
  WITH moved AS (DELETE FROM events_default RETURNING tenant_id, id, at, payload)
  INSERT INTO events (tenant_id, id, at, payload) OVERRIDING SYSTEM VALUE SELECT tenant_id, id, at, payload FROM moved;
  -- ddl-lint: ignore drain recipe: re-attaching the now-empty default partition (or drop it and stop using one)
  ALTER TABLE events ATTACH PARTITION events_default DEFAULT;
  COMMIT;
  ```
  For a large default partition run the same steps without the wrapping transaction: DETACH alone is the short lock; then the DO block; then move the rows in batches outside any lock on the parent, one transaction per batch; finally ATTACH the empty table. Batch by physical block range with an advancing cursor, not `WHERE ctid IN (SELECT ctid … LIMIT n)`: that subquery re-scans from block 0 every batch and walks every page the earlier batches emptied, so total work grows quadratically. A range `ctid >= … AND ctid < …` is a TID Range Scan (PG14+) that reads only its own blocks. Get the block count once with `SELECT pg_relation_size('events_default') / current_setting('block_size')::int;`, then run the statement for `b = 0, 50, 100, …` until `b` passes it, and before ATTACH confirm `SELECT count(*) FROM events_default` is 0 — if not, re-run the sweep from `b = 0` (a failed batch, or rows written after the block count, are otherwise left behind, and rows that fit no partition would be silently re-attached to the default) (list the columns explicitly — `*` depends on column order). Run `VACUUM events_default` before ATTACH so the validation scan does not walk the emptied pages (it does not change batch cost — only bloat). Until a row is moved it is invisible to every read of the parent, so schedule this for a quiet window:
  ```sql
  -- b = 0 here; each pass adds 50 to both bounds
  WITH moved AS (DELETE FROM events_default WHERE ctid >= '(0,0)'::tid AND ctid < '(50,0)'::tid RETURNING tenant_id, id, at, payload)
  INSERT INTO events (tenant_id, id, at, payload) OVERRIDING SYSTEM VALUE SELECT tenant_id, id, at, payload FROM moved;
  ```
  While it is detached, rows that belong in no partition are rejected rather than parked.
- Hash-by-tenant → smaller per-partition indexes and vacuum; not load spreading on one node; doesn't help retention.
- Every PK/UNIQUE must contain the partition key.
- `GENERATED … AS IDENTITY` on a partitioned table: before PG17 identity is not propagated to partitions — inserts addressed directly to a partition fail, inserts through the parent work; use a sequence default if anything writes to partitions directly.
- Grant privileges on the parent only — querying a partition directly bypasses the parent's RLS policies. Confirm pruning with `EXPLAIN` (queries must filter on the key).
- Don't partition below ~100M rows unless you need bulk retention; overhead beats benefit.

## Exclusion constraint (no overlapping bookings)

```sql
CREATE EXTENSION IF NOT EXISTS btree_gist;
SET lock_timeout = '3s';
-- on a populated table this holds ACCESS EXCLUSIVE for the whole GiST build (no CONCURRENTLY):
-- add it when creating the table, or in a maintenance window
-- ddl-lint: ignore exclusion constraint on a table that is empty or in a maintenance window, per the note above
ALTER TABLE bookings ADD CONSTRAINT bookings_no_overlap
  EXCLUDE USING gist (room_id WITH =, during WITH &&);
```

## Index types

| Type | Use for |
|---|---|
| B-tree | equality, range, ORDER BY (default) |
| GIN | jsonb (`jsonb_path_ops` for `@>`), arrays, full-text `tsvector`, trigram (`pg_trgm`) |
| GiST | ranges, geometry, exclusion constraints, nearest-neighbor |
| BRIN | huge append-only tables correlated with physical order (time-series) |
| Partial | hot subset (`WHERE status = 'open'`, `WHERE deleted_at IS NULL`) |
| Covering | `INCLUDE (cols)` for index-only scans |

## Health queries

```sql
-- unused indexes (PK/UNIQUE/EXCLUDE excluded: they enforce constraints at 0 scans). Stats are per node and since
-- the last reset (pg_stat_database.stats_reset) — check replicas before dropping anything.
SELECT s.relname, s.indexrelname, s.idx_scan, pg_size_pretty(pg_relation_size(s.indexrelid))
FROM pg_stat_user_indexes s JOIN pg_index i USING (indexrelid)
WHERE s.idx_scan = 0 AND NOT i.indisunique AND NOT i.indisexclusion
ORDER BY pg_relation_size(s.indexrelid) DESC;
-- tables scanned sequentially a lot
SELECT relname, seq_scan, idx_scan, n_live_tup FROM pg_stat_user_tables
WHERE seq_scan > idx_scan AND n_live_tup > 100000 ORDER BY seq_scan DESC;
```
EXPLAIN (ANALYZE, BUFFERS) signals: Seq Scan on big table → missing/unused index; estimated vs actual rows off by 10×+ → stale stats (`ANALYZE`) or correlated columns (`CREATE STATISTICS`); `shared read` ≫ `hit` → working set exceeds memory.

## Query patterns

- Keyset pagination: `WHERE (created_at, id) < ($1, $2) ORDER BY created_at DESC, id DESC LIMIT 50` with index `(tenant_id, created_at DESC, id DESC)`.
- `NOT EXISTS` over `NOT IN (subquery)` (a NULL in the subquery makes `NOT IN` match nothing and blocks the anti-join); `IN` and `EXISTS` plan the same semi-join. Avoid N+1 (join / batch load).
- Hierarchies: adjacency list + recursive CTE; `ltree` for deep read-heavy trees.
