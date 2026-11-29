# Zero-Downtime Migrations (PostgreSQL)

## Rules for every migration file

1. `SET lock_timeout = '3s';` (and a sane `statement_timeout`) at the top. A DDL statement queued behind a long query holds its lock request and blocks **every** later query on that table. Fail fast, retry.
2. One risky statement per transaction. Disable your tool's "wrap whole file in a transaction" for migrations containing `CONCURRENTLY`, a `CALL` of a procedure that `COMMIT`s (it errors under `psql -1`), or an `ADD … NOT VALID` followed by its `VALIDATE` — in one transaction (or one `ALTER`) the pair holds ACCESS EXCLUSIVE through the whole scan, which defeats `NOT VALID` (Rails `disable_ddl_transaction!`, Django `atomic = False`, Alembic `autocommit_block()`, Prisma: run raw SQL separately).
3. Deploy order is part of the migration. Write it down: "app vN writes both → migrate → app vN+1 reads new".
4. Every migration has a down script, or is marked **one-way** with a `pg_dump -t` / snapshot step before it.
5. Test on a production-sized copy; time each step.

## Lock reference

Lock levels below were checked on PG17 (`pg_locks` inside the transaction).

| Operation | Lock | Blocks | Safe? |
|---|---|---|---|
| `ADD COLUMN` nullable, no default | ACCESS EXCLUSIVE (instant) | all, briefly | ✅ with lock_timeout |
| `ADD COLUMN … DEFAULT const` (PG11+) | ACCESS EXCLUSIVE (instant) | all, briefly | ✅ — but backfills every row with the const |
| `ADD COLUMN … DEFAULT now()` (stable) | instant | briefly | ⚠️ stamps every existing row with the migration time — add nullable, `SET DEFAULT now()`, backfill real values |
| `ADD COLUMN … DEFAULT volatile()` (`random()`, `gen_random_uuid()`, `uuid_generate_v4()`, `clock_timestamp()`, `timeofday()`, `nextval()`) | ACCESS EXCLUSIVE + rewrite | all, for rewrite | ❌ add nullable, `SET DEFAULT`, backfill |
| `ADD COLUMN … CHECK (…)` / `UNIQUE` / `PRIMARY KEY` inline | ACCESS EXCLUSIVE + full scan (CHECK) or index build (UNIQUE/PK) | all, for scan/build | ❌ add the column bare, then `ADD CONSTRAINT … CHECK … NOT VALID` + `VALIDATE`, or `CREATE UNIQUE INDEX CONCURRENTLY` + `USING INDEX` |
| `ADD COLUMN … REFERENCES t(id)` inline | ACCESS EXCLUSIVE on the table + SHARE ROW EXCLUSIVE on the referenced table, for the validation scan | all, for the scan (trivial only if the table is empty) | ❌ add the column bare, then `ADD CONSTRAINT … FOREIGN KEY … NOT VALID` + `VALIDATE CONSTRAINT` (and index the FK column) |
| `ADD COLUMN … GENERATED … AS IDENTITY` / `GENERATED ALWAYS AS (…) STORED` / `serial`/`bigserial` | ACCESS EXCLUSIVE + rewrite | all, for rewrite | ❌ add nullable + `SET DEFAULT nextval(…)` + backfill; or accept a window |
| `ALTER COLUMN TYPE` (most) | ACCESS EXCLUSIVE + rewrite | all, for duration | ❌ expand/contract. Exceptions: `varchar(n)`→larger/`text`, `numeric(p,s)`→larger p same s |
| `ALTER COLUMN SET NOT NULL` | ACCESS EXCLUSIVE + full scan | all, for scan | ⚠️ PG12+: instant if a validated `CHECK (col IS NOT NULL)` exists |
| `ADD CONSTRAINT … CHECK` | ACCESS EXCLUSIVE + full scan | **reads and writes**, for scan | ❌ use `NOT VALID` (still ACCESS EXCLUSIVE, but instant) |
| `ADD CONSTRAINT … FOREIGN KEY` | SHARE ROW EXCLUSIVE on **both** child and referenced table + scan | writes on both, for scan | ❌ use `NOT VALID` (same locks, instant) |
| `VALIDATE CONSTRAINT` | SHARE UPDATE EXCLUSIVE (FK: + ROW SHARE on referenced) | other DDL **and VACUUM/ANALYZE/autovacuum** on the table, for the scan | ✅ — schedule it; it holds off vacuum |
| `CREATE INDEX` | SHARE | writes, for build | ❌ |
| `CREATE INDEX CONCURRENTLY` | SHARE UPDATE EXCLUSIVE | other DDL, VACUUM | ✅ not in a txn; on failure leaves INVALID index → drop & retry. **Errors on a partitioned parent** → recipe below |
| `ADD UNIQUE/PRIMARY KEY` | builds index under lock | writes | ❌ → `CREATE UNIQUE INDEX CONCURRENTLY` then `ADD CONSTRAINT … USING INDEX` (not supported on partitioned tables) |
| `ADD PRIMARY KEY USING INDEX` | ACCESS EXCLUSIVE; **full scan if a column is nullable** | all, for scan | ⚠️ add + validate `CHECK (col IS NOT NULL)` first → no scan |
| `ADD CONSTRAINT … EXCLUDE` | ACCESS EXCLUSIVE, builds the index under it (no CONCURRENTLY) | all, for build | ❌ create with the table, or a maintenance window |
| `ENABLE ROW LEVEL SECURITY` | ACCESS EXCLUSIVE (instant) | all, briefly | ✅ with lock_timeout (and see the RLS recipe) |
| `CREATE TRIGGER` | SHARE ROW EXCLUSIVE | writes, briefly | ✅ with lock_timeout |
| `DROP COLUMN` | ACCESS EXCLUSIVE (instant) | briefly | ✅ only after no code reads it |
| `RENAME COLUMN/TABLE` | instant | briefly | ⚠️ breaks running app — expand/contract or view shim |
| `DROP INDEX` | ACCESS EXCLUSIVE | all | → `DROP INDEX CONCURRENTLY` |
| `REINDEX` | ACCESS EXCLUSIVE on the index + SHARE on the table | writes, **and reads** (the planner opens every index) | ❌ → `REINDEX … CONCURRENTLY` (PG12+) |
| `VACUUM FULL`, `CLUSTER`, `SET TABLESPACE`, `SET LOGGED/UNLOGGED` | ACCESS EXCLUSIVE + rewrite | all, for rewrite | ❌ pg_repack / pg_squeeze, or a window |
| `TRUNCATE`, `DROP TABLE` | ACCESS EXCLUSIVE | all | ⚠️ irreversible — backup first |
| `ATTACH PARTITION` | SHARE UPDATE EXCLUSIVE on parent, ACCESS EXCLUSIVE on the attached table + scan | the attached table, for scan | ⚠️ add a validated CHECK matching the bounds first → no scan; also scans a DEFAULT partition. A DEFAULT partition, if any, is locked ACCESS EXCLUSIVE too |
| `CREATE TABLE … PARTITION OF` | ACCESS EXCLUSIVE on the parent (and the DEFAULT partition, if any) | all, briefly | ✅ with lock_timeout; pre-create partitions ahead of need |
| `DETACH PARTITION` | ACCESS EXCLUSIVE on parent and partition (and on the DEFAULT partition, if any) | all | → `DETACH … CONCURRENTLY` (PG14+, not in a txn, **impossible while a DEFAULT partition exists**) |

## Recipe: add a NOT NULL column with real historical values

Roles as in `postgres-patterns.md` (Roles). The DDL runs as `runner` under `SET ROLE schema_owner`; the `CALL` runs as `backfill_role` (BYPASSRLS: under FORCE RLS any other non-superuser fails without `app.tenant_id`, or sees nothing — and `SET ROLE schema_owner` would not help, FORCE applies to the owner).

```sql
SET ROLE schema_owner;
SET lock_timeout = '3s';
ALTER TABLE invoices ADD COLUMN status text;                         -- instant
ALTER TABLE invoices ALTER COLUMN status SET DEFAULT 'open';         -- new rows only
-- The TRANSITIONAL default must describe what rows written by the *old* app mean
-- (the legacy writer creates issued invoices → 'open'). Switch to the target
-- default ('draft') only after every writer sets the column explicitly.
-- deploy app that writes status on every insert/update
-- backfill: keyset batches over the PK (each batch is an index range scan, never re-reads
-- finished rows), one COMMIT per batch, so SECURITY INVOKER (the default): a DEFINER procedure can't COMMIT.
-- The batch size is a literal on purpose: a plpgsql variable in LIMIT goes quadratic under force_generic_plan.
CREATE PROCEDURE backfill_invoices_status() LANGUAGE plpgsql AS $$
DECLARE last_t bigint := -9223372036854775808; last_i bigint := -9223372036854775808;
BEGIN
  LOOP
    WITH b AS (SELECT tenant_id, id FROM invoices
               WHERE (tenant_id, id) > (last_t, last_i)
               ORDER BY tenant_id, id LIMIT 5000),
         u AS (UPDATE invoices i SET status = 'open'                 -- <derived value>
               FROM b WHERE (i.tenant_id, i.id) = (b.tenant_id, b.id) AND i.status IS NULL)
    SELECT tenant_id, id INTO last_t, last_i FROM b ORDER BY tenant_id DESC, id DESC LIMIT 1;
    EXIT WHEN NOT FOUND;
    COMMIT;
    PERFORM pg_sleep(0.05);                                          -- throttle; watch replica lag
  END LOOP;
END $$;
REVOKE ALL ON PROCEDURE backfill_invoices_status() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE backfill_invoices_status() TO backfill_role;
GRANT SELECT, UPDATE (status) ON invoices TO backfill_role;
```
```sql
-- as backfill_role, outside any transaction block. The audit triggers write one audit row per
-- backfilled row: accept that, or skip them with the flag audit() honours only for backfill_role.
SET app.skip_audit = on;
CALL backfill_invoices_status();
```
```sql
SET ROLE schema_owner;                                               -- back as runner
SET lock_timeout = '3s';
DROP PROCEDURE backfill_invoices_status();
REVOKE SELECT, UPDATE (status) ON invoices FROM backfill_role;
ALTER TABLE invoices ADD CONSTRAINT invoices_status_chk
  CHECK (status IN ('draft','open','paid','void')) NOT VALID;
ALTER TABLE invoices ADD CONSTRAINT invoices_status_nn CHECK (status IS NOT NULL) NOT VALID;
ALTER TABLE invoices VALIDATE CONSTRAINT invoices_status_chk;
ALTER TABLE invoices VALIDATE CONSTRAINT invoices_status_nn;
SET client_min_messages = debug1;  -- proves the shortcut: expect "existing constraints … sufficient to prove that it does not contain nulls"
ALTER TABLE invoices ALTER COLUMN status SET NOT NULL;               -- PG12+: no scan
RESET client_min_messages;
ALTER TABLE invoices DROP CONSTRAINT invoices_status_nn;
-- down: ALTER TABLE invoices DROP COLUMN status;
```

## Recipe: change a column type (e.g. `float` → `numeric`)

0. Pick the column's **final** name now (`total_amount`, not `total_new`) so the contract step is just a drop — no rename, no extra deploy.
1. `ADD COLUMN total_amount numeric(20,4);`
2. Deploy dual-write (app writes both, or a BEFORE trigger syncs both directions so rolling back to the old app stays correct).
3. Batched backfill with explicit rounding: `round(total::numeric, 2)` (per-currency minor units).
4. **Reconcile**: compare to source of truth (sum of line items). Float drift surfaces here — decide fixes with the business, don't silently round.
5. Validate constraints (`NOT VALID` → `VALIDATE`), then `SET NOT NULL` via the CHECK path.
6. Deploy reads from `total_amount`.
7. Stop writing old; later (one-way) migration: drop the sync trigger, `DROP COLUMN total`.

Rollback before step 7: just switch reads back. After step 7: forward-fix only.

## Recipe: rename a column

Add new column → dual-write → backfill → switch reads → drop old. Or, for low-traffic tables, rename + create a view with the old name for the transition window. Never a bare rename under a running app.

## Recipe: add a foreign key

```sql
SET lock_timeout = '3s';
CREATE INDEX CONCURRENTLY child_parent_id_idx ON child (parent_id);   -- first: index the FK column
ALTER TABLE child ADD CONSTRAINT child_parent_fk
  FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID;
ALTER TABLE child VALIDATE CONSTRAINT child_parent_fk;
```

**Partitioned child table**: `ADD FOREIGN KEY … NOT VALID` on the partitioned parent fails on PG≤17 ("cannot add NOT VALID foreign key on partitioned table"), and it fails on a sub-partitioned partition too. Add it to every **leaf** partition, then on the parent — tested on PG17, the parent step attaches the already-validated partition constraints without rescanning:

```sql
SET lock_timeout = '3s';
-- ddl-lint: ignore leaf FK column is indexed via the partitioned-index recipe below (parent_id index on every leaf)
ALTER TABLE events_2026_10 ADD CONSTRAINT events_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID;
ALTER TABLE events_2026_10 VALIDATE CONSTRAINT events_parent_fk;
-- ddl-lint: ignore leaf FK column is indexed via the partitioned-index recipe below (parent_id index on every leaf)
ALTER TABLE events_2026_11 ADD CONSTRAINT events_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID;
ALTER TABLE events_2026_11 VALIDATE CONSTRAINT events_parent_fk;
-- …every leaf partition, then the parent (new partitions inherit the FK automatically; with sub-partitioning,
-- add it at each intermediate level too, bottom-up):
-- ddl-lint: ignore partitioned parent: NOT VALID is unsupported here on PG<=17; every leaf was added and validated above
ALTER TABLE events ADD CONSTRAINT events_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id);
```
The parent step is brief but takes SHARE ROW EXCLUSIVE on the parent and every partition and, briefly, ACCESS EXCLUSIVE on the referenced table — keep `lock_timeout`. Any partition without a validated matching FK gets a new constraint and a full scan under those locks.

## Recipe: index a partitioned table without blocking writes

`CREATE INDEX CONCURRENTLY` on the partitioned parent errors (on a sub-partitioned partition too). Build on every **leaf** partition and attach; with sub-partitioning use `ON ONLY` at each intermediate level and attach bottom-up:

```sql
SET lock_timeout = '3s';
CREATE INDEX events_parent_id_idx ON ONLY events (parent_id);        -- parent only, INVALID until all attached; instant
CREATE INDEX CONCURRENTLY events_2026_10_parent_id_idx ON events_2026_10 (parent_id);
ALTER INDEX events_parent_id_idx ATTACH PARTITION events_2026_10_parent_id_idx;
CREATE INDEX CONCURRENTLY events_2026_11_parent_id_idx ON events_2026_11 (parent_id);
ALTER INDEX events_parent_id_idx ATTACH PARTITION events_2026_11_parent_id_idx;
-- parent index turns valid once every partition's index is attached; new partitions get it automatically
```
For a unique index do the same with `CREATE UNIQUE INDEX` (columns must include the partition key). `ADD CONSTRAINT … USING INDEX` is not supported on the partitioned parent, but a PK *constraint* still needs no long lock: build a unique index with CIC on each leaf, turn each into the leaf's PK, then add the PK on the parent, which reuses them (checked on PG17: no index is rebuilt) and only takes brief locks:

```sql
SET lock_timeout = '3s';
CREATE UNIQUE INDEX CONCURRENTLY events_2026_10_pk_idx ON events_2026_10 (tenant_id, id, at);   -- per leaf; columns already NOT NULL
ALTER TABLE events_2026_10 ADD CONSTRAINT events_2026_10_pkey PRIMARY KEY USING INDEX events_2026_10_pk_idx;
-- …every leaf, then the parent:
-- ddl-lint: ignore parent PK reuses the validated leaf indexes (checked on PG17: no index rebuilt, brief locks only)
ALTER TABLE events ADD PRIMARY KEY (tenant_id, id, at);
```
A nullable key column makes the leaf step scan under ACCESS EXCLUSIVE: add and validate `CHECK (col IS NOT NULL)` first.

## Recipe: enable RLS on a live table

Enabling RLS before every code path sets the tenant context makes queries fail (`current_setting` unset → error) or return nothing. Order:
1. Create the app role (non-owner, `NOBYPASSRLS`); grant on parent tables only.
2. Deploy app code that runs `set_config('app.tenant_id', …, true)` in **every** transaction — web requests, background jobs, cron, admin scripts, migrations' data steps.
3. In staging, as the app role: enable + force RLS, run the full test suite and job runners.
4. Production: `CREATE POLICY` first (inert until enabled), then `ENABLE` + `FORCE ROW LEVEL SECURITY` per table, lowest-traffic tables first. Rollback = `DISABLE ROW LEVEL SECURITY`.
5. Add audit/guard triggers *after* big backfills, or the backfill writes one audit row per row.

## Recipe: backfill

- Batch by PK keyset (`WHERE (tenant_id, id) > ($t, $i) ORDER BY tenant_id, id LIMIT n`, as in the NOT NULL recipe) or a PK range (`id > $last AND id <= $last + 5000`); 1k–10k rows; commit each batch. `LIMIT n` on `WHERE col IS NULL` without an index re-reads finished rows every batch (quadratic) — if you must, first `CREATE INDEX CONCURRENTLY … WHERE col IS NULL` and drop it afterwards.
- No usable PK: batch by physical ranges, `WHERE ctid >= '(0,0)'::tid AND ctid < '(10000,0)'::tid` (block ranges; PG14+ makes these TID range scans).
- Throttle (sleep) and watch replication lag.
- Idempotent: the `WHERE` excludes already-done rows so it's restartable.
- Never in the same transaction as DDL.

## Published / logically replicated tables

- DDL is not replicated: add columns on subscribers **first**, drop them there last; coordinate type changes on both sides.
- A published table without a usable REPLICA IDENTITY (PK or `REPLICA IDENTITY USING INDEX`/`FULL`) rejects UPDATE/DELETE — backfills fail.
- Publications track tables by OID: after a table-swap partitioning migration, `ALTER PUBLICATION … ADD TABLE` the new table (and re-sync subscribers).
- Backfills generate WAL for every row: watch slot lag (`pg_replication_slots`) and disk.

## Partitioning an existing large table

You cannot `ALTER TABLE … PARTITION BY`. Create a new partitioned table, dual-write, backfill partitions, swap names in a short transaction (or attach the old table as a partition if its rows fit one partition's bounds, with a validated CHECK matching the bound to skip the scan). Plan this before the table is large.
