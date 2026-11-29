---
name: database-architect
description: Use when designing or reviewing a database schema, data model, ERD, or migration — new tables, multi-tenant SaaS data, money/currency or time-zone columns, soft deletes, audit history, indexing for query patterns, partitioning, row-level security, choosing SQL vs NoSQL or an engine, or changing a live production table (adding NOT NULL, changing a column type, backfills, zero-downtime/expand-contract migrations). Postgres-first; also MySQL, SQLite, document and key-value stores.
---

# Database Architect

## Overview

A schema is a set of decisions that are cheap now and expensive forever after. The job is not "write DDL" — it is to **surface every irreversible decision, make it explicitly, and prove the schema serves the real queries and survives the first migration on a live table.**

Core principle: **design from access patterns, enforce invariants in the database, and never change a live table with a statement whose lock you haven't named.**

Default stack assumption: PostgreSQL 14+. If the user's engine differs, say so and consult `references/engine-selection.md`.

## Workflow

Work through these phases in order. Skipping phase 1 is the most common way to produce a correct-looking schema that serves the wrong queries.

1. **Requirements & access patterns.** List entities (nouns), relationships, and cardinalities. Then list the top read/write paths with expected volume ("list open invoices for tenant, sorted by due date — 50 req/s; tenants up to 10M invoices"). If the user didn't give these, state your assumptions explicitly in the deliverable rather than stalling — and flag them as open questions.
2. **Model & engine.** Relational by default. Only pick document/KV/wide-column/time-series when a named access pattern needs it (see `references/engine-selection.md`).
3. **Logical model.** Normalize to 3NF. Denormalize only with a named read path and a named sync mechanism (trigger, same-transaction write, or async job with reconciliation).
4. **Physical design.** Walk the **Decision Checklist** below — every row gets an answer, even if the answer is "N/A because …".
5. **Indexes from queries.** Every index maps to a query in phase 1; every FK column is indexed (or the reason it isn't is stated). Composite order: equality columns → range/sort columns. Then INCLUDE for covering.
6. **Migration plan.** For each statement against an existing table: name the lock it takes and how long it holds it. Use `references/zero-downtime-migrations.md`. Every migration has a rollback (or is marked one-way with a backup step).
7. **Verify.**
   - Lint: `python3 -I <skill-dir>/scripts/ddl_lint.py <file.sql>` (`<skill-dir>` = the directory containing this SKILL.md; add `--strict` in CI so WARNs fail) on both the target DDL and each migration file. Each finding prints as `path:LINE: LEVEL [table] message` (a repeat lists its lines, `×4, lines 11,12,13,14`); fix or justify every one (it's a heuristic — false positives get a one-line justification, not silence). ERROR = certain failure (e.g. `CONCURRENTLY` in an explicit transaction, a PK/UNIQUE missing the partition key) and can't be suppressed; WARN = lock/rewrite hazard or a guess (money inferred from a column name, `NOT NULL` without a default, a missing PK) and fails only under `--strict`. `-- ddl-lint: ignore <reason>` on its own line, immediately before the statement at that `LINE` (no blank line), suppresses that statement's WARN/INFO. Pass `-` to lint stdin.
   - Execute: apply the DDL to a throwaway database and run the migration steps in order — syntax and constraint errors only show up there. Prefer Podman (full image, contrib extensions included); never borrow a Postgres bundled inside another product. Use the production major version (identity on partitions differs before PG17 — see postgres-patterns) and state which one you used. `schema.sql` = the Roles setup block from `references/postgres-patterns.md` (its `GRANT … WITH INHERIT FALSE` line is PG16+; on PG14/15 swap in the `NOINHERIT` variant given beside it (`ALTER ROLE … NOINHERIT` before the `GRANT` — order matters), or the script aborts; on managed Postgres — Azure/RDS/Cloud SQL — see the managed-service note there, since there is no superuser), then your DDL:
     ```bash
     (   # run as ONE shell command (the Bash tool keeps no variables between calls); the subshell means a failure cannot close your terminal
     N=dbarch-pgtest-$$; V=17                              # unique name per run; V = production major
     trap 'podman stop "$N" >/dev/null 2>&1' EXIT         # stops only your own container, even when psql fails under set -e; --rm deletes it
     podman run -d --rm --name "$N" -e POSTGRES_HOST_AUTH_METHOD=trust docker.io/library/postgres:$V >/dev/null &&
     for i in $(seq 60); do podman exec "$N" pg_isready -q -h 127.0.0.1 -U postgres && break; sleep 1; done &&   # TCP: ready only after init
     podman exec "$N" pg_isready -q -h 127.0.0.1 -U postgres &&                                      # still not ready after 60 tries: fail
     podman exec -i "$N" psql -U postgres -v ON_ERROR_STOP=1 < schema.sql
     )
     ```
     No `-p` needed (exec uses the local socket); pin `postgres:$V@sha256:…` if reproducibility matters. If `podman ps` can't connect, the machine needs `podman machine start`; tell the user rather than restarting a machine they may have other containers in. Test RLS with `SET ROLE <app_role>` — superusers bypass it. Say explicitly in the deliverable whether the SQL was executed or only linted.
   - Plans: on existing databases, `EXPLAIN (ANALYZE, BUFFERS)` the phase-1 queries.

## Decision Checklist (answer every row)

| Decision | Default | Deviate when |
|---|---|---|
| **Primary keys** | `bigint GENERATED ALWAYS AS IDENTITY` internal; or UUIDv7 (app-generated, an extension, or `uuidv7()` on PG18+) if IDs are generated client-side/exposed | Never random UUIDv4 as a hot B-tree PK at scale (index locality); never a mutable natural key (email, slug) as PK |
| **Public IDs** | Separate opaque id (UUIDv7/ULID) if sequential ids would leak counts | Internal-only tables |
| **Money** | `numeric(p,s)` or `bigint` minor units **+ `char(3)` currency on the same row** | Never `float`/`real`/`double`/`money` type |
| **Timestamps** | `timestamptz`, stored UTC | Never bare `timestamp` for instants |
| **Calendar values** | `date` (due date, birthday) + the zone that defines it (tenant `time_zone text` IANA name) | A due date is not an instant — don't store it as `timestamptz` |
| **Future local events** | local `timestamp` + IANA zone (rules change; recompute instant) | Past events → `timestamptz` |
| **Enumerations** | `text` + `CHECK`, or lookup table if values carry attributes / are tenant-editable | PG `enum` only for truly frozen sets (values can't be removed) |
| **Multi-tenancy** | Shared schema, `tenant_id` on every tenant table, leading every PK/unique/index, **composite FKs `(tenant_id, x_id)`** so cross-tenant references are impossible | Schema/db-per-tenant for hard isolation, per-tenant restore, or few huge tenants |
| **Tenant enforcement** | RLS policy + `ALTER TABLE … FORCE ROW LEVEL SECURITY`; app role non-owner, no `BYPASSRLS`; context via `set_config('app.tenant_id', …, true)` (transaction-local — safe with pgbouncer txn pooling). The GUC is caller-settable: this guards against app bugs, not arbitrary SQL run as the app role | Tested as the app role, never as superuser |
| **Uniqueness** | Scope to tenant: `UNIQUE (tenant_id, email)`; case-insensitive via `citext` or unique index on `lower()` | — |
| **Deletion** | Hard delete + audit/history row for most data; soft delete (`deleted_at`) only where restore/undo is a feature | If soft delete: partial unique indexes `WHERE deleted_at IS NULL`, partial indexes on hot paths, decide cascade + purge/retention |
| **History/audit** | Append-only `<table>_history` or `audit_log (table, row_id, actor, action, before jsonb, after jsonb, at)` via trigger | Regulated/financial: immutable records — corrections are new rows (credit notes, reversals), never UPDATEs |
| **Concurrency** | Optimistic `version int` column for user-edited rows; `SELECT … FOR UPDATE` for derived balances | — |
| **Derived values** | Compute from source (sum of allocations); if cached, update in the same transaction under a row lock + a reconciliation query | — |
| **Idempotency** | `UNIQUE (tenant_id, external_ref)` / idempotency key on anything fed by webhooks or retries | — |
| **Audit columns** | `created_at`, `updated_at` (trigger-maintained), `created_by` where actors matter | — |
| **Partitioning** | None until a table is projected past ~100M rows or needs bulk retention | Range by time for retention (detach + drop; pre-create partitions, no DEFAULT partition); hash by tenant for smaller per-partition indexes/vacuum (not load spreading on one node). Partition key must be in every PK/unique constraint. Decide **before** the table is large |
| **JSONB** | For genuinely schemaless, rarely-filtered attributes | Anything you filter/join/constrain on becomes a column |
| **PII / secrets** | Identify PII columns; restrict, encrypt, or tokenize; note retention | — |

## Required Deliverable

Your answer MUST contain these sections, in this order. Empty sections say "None" with a reason.

1. **Assumptions & open questions** — volumes, access patterns, anything you guessed.
2. **Decision log** — one line per Decision Checklist row: choice + why.
3. **ERD** — Mermaid `erDiagram` (keys and cardinalities, not every column).
4. **DDL** — the complete, runnable **target-state** schema (what a fresh environment/CI gets); constraints (PK, FK, UNIQUE, CHECK, NOT NULL) in the DDL, not "app enforces". For an existing database, the steps that get the live DB to this state go in section 7 — both are required.
5. **Index ↔ query map** — table: index → the phase-1 query it serves.
6. **Invariants the DB can't enforce** — and where they are enforced (app transaction, trigger, job).
7. **Migration plan** (when touching an existing DB) — ordered steps; for each: lock taken, expected duration, deploy-ordering with app code, rollback.
8. **Lint result** — `ddl_lint.py` findings and how each was resolved or justified.

## Live-Table Red Flags — STOP and use the expand/contract recipe

These statements on a populated table block reads/writes or rewrite the table. Check `references/zero-downtime-migrations.md` before emitting any of them:

- `ALTER COLUMN … TYPE` (most type changes rewrite under ACCESS EXCLUSIVE)
- `ADD COLUMN` with a volatile default (`gen_random_uuid()`, `clock_timestamp()`, `nextval()`), `GENERATED … AS IDENTITY`, `GENERATED … STORED` or `serial` — all rewrite; inline `ADD COLUMN … CHECK/UNIQUE/PRIMARY KEY` (scan or index build under ACCESS EXCLUSIVE); inline `ADD COLUMN … REFERENCES` (validation scan under ACCESS EXCLUSIVE — add the column, then `ADD CONSTRAINT … FOREIGN KEY … NOT VALID` + `VALIDATE`); adding NOT NULL without the CHECK-NOT-VALID path
- `ADD FOREIGN KEY` / `ADD CHECK` without `NOT VALID` + later `VALIDATE` (ADD CHECK blocks reads too); `ADD CONSTRAINT … EXCLUDE`; `ADD PRIMARY KEY USING INDEX` on a nullable column
- `CREATE INDEX` / `REINDEX` without `CONCURRENTLY` (REINDEX blocks reads); `CONCURRENTLY` inside a transaction block or on a partitioned parent — both error
- `VACUUM FULL`, `CLUSTER`, `SET TABLESPACE/LOGGED/UNLOGGED`, `TRUNCATE`, `DROP TABLE`, non-concurrent `DETACH PARTITION`
- `RENAME` a column/table the running app still reads
- A single `UPDATE` backfilling millions of rows
- Any DDL without `SET lock_timeout` first (DDL waiting on a lock blocks everything queued behind it)
- `ENABLE ROW LEVEL SECURITY` before every code path (jobs, cron, scripts) sets the tenant context

Also: `ADD COLUMN … NOT NULL DEFAULT 'x'` / `DEFAULT now()` is instant but stamps every existing row — see the NOT NULL recipe.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Schema designed before listing queries | Phase 1 first; every index traces to a query |
| Mutable financial records (edit a paid invoice) | Immutable after issue; corrections as new rows |
| Keyset pagination on non-unique sort key | Add unique tiebreaker: `ORDER BY created_at, id` |
| `EXCLUDE USING gist (room_id WITH =, …)` fails | `CREATE EXTENSION btree_gist` |
| DEFAULT partition on a table retired by `DETACH … CONCURRENTLY` | It makes CONCURRENTLY error; pre-create partitions instead |
| `CREATE INDEX CONCURRENTLY` on a partitioned parent | `ON ONLY` parent + CIC per partition + `ATTACH PARTITION` |

## References

- `references/postgres-patterns.md` — copy-ready DDL: role setup, tenancy + RLS, money, time, soft delete, audit trigger, `updated_at` trigger, partitioning, gapless numbering, exclusion constraints.
- `references/zero-downtime-migrations.md` — lock levels per operation, expand/contract recipes (add NOT NULL, change type, rename, add FK incl. partitioned, partitioned indexes, backfill), logical-replication notes, rollback rules.
- `references/engine-selection.md` — SQL vs NoSQL, engine choice, OLTP vs OLAP, replicas, pooling, sharding.
- `scripts/ddl_lint.py` — static checks for float money, naive timestamps, unindexed FKs, missing PKs, enums, non-concurrent indexes, unsafe ALTERs and lock/rewrite hazards; regression tests in `scripts/tests/`.
