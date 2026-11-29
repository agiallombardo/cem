# CEM database review: database-architect skill

Date: 2026-11-28 · Reviewer: the `database-architect` skill, run as three parallel reviewers · Mode: read-only. No existing file was changed; the review added only this file (it was committed together with the `database-architect` skill itself).

> **Status at commit time (2026-11-29).** This is a point-in-time review of design rev 7 and an uncommitted working tree, so line numbers refer to that tree, not to `main`. Since then, rev 9 on `main` has addressed H-C1 (rebuild queue keyed per transaction: `core.queue_rebuild()`, `summary.claim_rebuild()`), H-I1 (cut-over windows refresh once at commit), H-I3 (`jit = off` in the design doc §11.1), H-I4 (the `cem.in_supersede` / `cem.in_merge` flags were removed) and H-I5 (audit triggers added). H-I2 was handled by documenting the write access and its exposure, the second of the two fixes offered. The `migrations/` and `src/cem/` paths cited below are not on `main`; they live on the branch `feat/api-ingest-framework`, where I-C1 and I-C2 are fixed in migration 0005 and I-C3 in the ingest code (`renew_gated_lease`) and the remaining migration and ingest findings are being worked on.

## Scope and method

| Area | Files | Method |
|---|---|---|
| Hub schema | `docs/superpowers/specs/2026-11-27-cem-schema-design.md` (rev 7) and `…-cem-schema-draft.sql` (**working tree, with uncommitted edits in progress**; line numbers below refer to that tree) | Built on PG17 as a non-superuser owner with 5k customers, 512k tickets and 2M alert rows. Two-session concurrency tests. `EXPLAIN ANALYZE` on the stated access paths. |
| Migrations | `migrations/sql/0001–0003`, `migrations/versions/*.py`, `migrations/env.py` | Applied 0001, seeded 5M `load_batch` rows, then applied 0002 and 0003. Measured locks from a second session (`pg_locks`), checked for rewrites (`relfilenode`), and wrote and ran the downgrades by hand. |
| Ingest control | `2026-11-28-ingest-control-schema.md`, 0002/0003, and the real queries in `src/cem/` | Loaded 1M `ingest_job` and 6M `shadow_record` rows. Ran `EXPLAIN ANALYZE` on every claim, heartbeat, reclaim, list, parity and purge query. Ran claim, purge, parity and control races across two or three sessions. |

Everything ran on PostgreSQL 17.12 in throwaway containers, all of them now stopped. Alembic was not run end to end: its single-transaction behaviour was read from `env.py` and reproduced by wrapping the files in one transaction.

---

## Critical (correctness or data loss: fix before relying on it)

| # | Where | Finding | Evidence | Fix |
|---|---|---|---|---|
| H-C1 | draft.sql ~1909–1933 in the reviewed tree (the rebuild-queue dedupe in the queueing trigger functions, now `core.queue_rebuild()` and its ticket and cut-over branches) | **A summary rebuild can be lost silently.** The trigger skips queueing when an unprocessed row from *another* transaction covers the day. The job then claims that row and rebuilds with a snapshot that doesn't include the loader's change. | Session A updated a ticket, which queued 0 rows. Session B's rebuild saw the old status. After A committed: ticket `resolved`, 0 pending rebuild rows, summary stale. This breaks the "nothing fails silently" anti-goal. | Dedupe only within the same transaction (`requested_at = now()`, as the identity and `all_sold` branches already do) and let `v_rebuild_pending` coalesce. Or: writers take an advisory lock in shared mode and the job takes it exclusively before claiming. |
| I-C1 | 0002 `purge_shadow_records` (:294–346); `service.py:85-99`; `parity_store.py:301-317` | **A parity run can start against a half-purged shadow job, and its bogus diffs are then kept forever.** `shadow_purged_at` is stamped only after the last batch, and nothing serializes purge with parity. | A parity run committed against a job during its purge, and the trigger accepted it. The job ended up unstamped with 150k keys gone, which would produce about 150k permanent `missing_*` diffs. | Lock the eligible job with `FOR UPDATE SKIP LOCKED`, and mark "purge started" before the first delete. The parity trigger reads the shadow jobs `FOR SHARE` and refuses a job whose purge has started. Apply the same check in `_resolve_side` / `assert_sides_usable`. |
| I-C2 | 0002 :325-327; `scheduler.py:34-59`, `cli.py:508-523` | **Two concurrent purges stamp a job "purged" while most of its rows remain, and those rows are never purged.** | Caller B deleted 0 rows because it waited on A, then stamped the job, since 0 < batch size. The result was `stamped=t` with 1.45M rows left, and the job dropped out of the purge index. | Use the same `FOR UPDATE SKIP LOCKED`. Decide "done" with `NOT EXISTS (… source_key > v_hi)`, not with `v_count < p_batch`. |
| I-C3 | heartbeat `jobs.py:125-136`; gate `parity_store.py:84-87`; `store.py:124-127` | **Long parity runs lose their lease to their own heartbeat.** The heartbeat's `FOR NO KEY UPDATE SKIP LOCKED` skips the row while the worker's own `FOR SHARE` gate is held. `_STILL_OURS` still says "ours", the lease lapses, reclaim takes the job in a gap, and attempts climb until the job fails. | With 0.3 s gate transactions back to back (the length of a 250k-key slice), 0 of 10 heartbeats renewed the lease. | Renew the lease inside the gate: replace the `FOR SHARE` select with `UPDATE … SET lease_until = now()+… WHERE job_id=… AND lease_owner=… AND status='running' RETURNING …`. Also have `_STILL_OURS` require `lease_until > now()`. |

## Important

**Hub schema (draft)**
- **H-I1 — the cut-over window refresh (new, uncommitted) serializes link and hierarchy writers.**
  - What happens: while any cut-over row exists, every confirmed-link or parent change recomputes the whole window set. It does this under one global `pg_advisory_xact_lock` held to commit.
  - Evidence: about 70 ms per statement. An unrelated writer waited 3.2 s. 20k row-at-a-time link loads come to roughly 23 minutes, fully serialized.
  - Further risk (reasoned, not reproduced): deadlock, because the lock is taken after row locks.
  - Fix: refresh once per transaction through a deferred constraint trigger plus a transaction-local flag, and scope the recompute to the affected families.
- **H-I2 — the window refresh runs with invoker rights.** Every role that writes links or customers needs INSERT/UPDATE/DELETE on `core.cutover_identity_window`. That same access lets those roles rewrite which tickets count. Fix: a narrow `SECURITY DEFINER` refresh with EXECUTE revoked from PUBLIC, or document the grant and the exposure in §11.
- **H-I3 — JIT makes the headline per-customer queries about 500× slower.**

  | Query | JIT on | JIT off |
  |---|---|---|
  | `v_ticket_effective` for one identity, `LIMIT 50` | 3.3 s | 7.5 ms |
  | `v_alert_effective` for one day | 1.4 s | 22 ms |

  Fix: `jit = off`, or a high `jit_above_cost`, for the app and reporting roles. Add this to §11.1 and to the Azure server parameters.
- **H-I4 — two "only through X" guards can be bypassed by setting a GUC.** Setting `cem.in_supersede` let a plain UPDATE hide a cost entry. Setting `cem.in_merge` let a customer that still had current links be marked merged. Fix: replace the flags with state checks: the superseding row must exist; the merge needs no current confirmed link and no children.
- **H-I5 — several curated tables have no audit trigger:** `shared_key_rule`, which drives discovery; `sku` (`is_ignored`, `replaced_by_sku_id`); `unit_conversion`; `sla_policy`; `measure_definition`; `assignee.team_id`; and manual `identity_xref` rows. This contradicts §7.

**Migrations**
- **M-I1 — 0003's `NOT VALID` gains nothing** (`0003:21-24`, `env.py:22-24`).
  - What happens: Alembic runs the migration (and a multi-step `upgrade head`) in one transaction. The `DROP CONSTRAINT` holds ACCESS EXCLUSIVE on `landing.load_batch` through `VALIDATE` until commit. The header and design §9 claim the opposite.
  - Evidence: at 5M rows, a reader waited 1.0 s and a loader insert waited 1.8 s. With `VALIDATE` in its own transaction, the insert took 2.7 ms.
  - Fix: run `VALIDATE` in `op.get_context().autocommit_block()`, or as its own migration with `transaction_per_migration=True`. Correct the comments.
- **M-I2 — the 0002 and 0003 downgrades raise `NotImplementedError`, and no backup step is recorded.**
  - Hand-written downgrades work. 0003's fails once any `stopped` row exists, unless those rows are mapped to `failed` first. 0002's needs ACCESS EXCLUSIVE on `feed` / `load_batch` (so it needs `lock_timeout`).
  - The rollback list in the ingest spec §7 is stale: it lists 6 tables and 1 function, but there are 8 tables and 5 functions.
- **M-I3 — 0003's deploy order is not written down.** The order is: migrate 0003, then deploy the code that writes `stopped`. Code that reads `v_feed_health.last_run_status` must already accept `stopped`. Once a `stopped` row exists, the only way back is a forward fix.

**Ingest control**
- **I-I1 — the default job list, and the list filtered by `kind`, seq-scan the whole forever-kept job table.**
  - Evidence: 105 ms at 1M rows, growing linearly. About 0.1 ms with the indexes below.
  - Fix: add `(created_at DESC, job_id DESC)` and `(kind, created_at DESC, job_id DESC)`. For a `source_system`-only filter, add `(source_system_id, created_at DESC, job_id DESC)`.
- **I-I2 — `parity_diff` has no size cap, no retention and no way to delete.** One bad run (wrong key map, or I-C1) can write tens of millions of permanent rows. Fix: cap diffs per run. Get an owner ruling on deleting the diffs of `failed` runs.
- **I-I3 — the batched-DELETE retention on `shadow_record` doesn't fit tens of millions of rows per run.** It leaves heavy bloat and a non-atomic purge, which is the root of I-C1 and I-C2. Option: partition by `job_id`, so retention becomes `DETACH … CONCURRENTLY` + `DROP`. Decide this before the table is large.

## Minor

**Hub**
- **Rebuild trigger on `identity_link`:**
  - It has no WHEN clause or same-transaction dedupe, so a note edit over 3 links queues 3 rebuilds.
  - The `source_identity` unique key is case-sensitive while matching is case-insensitive.
  - The allocation share check takes no row lock.
- **Money and audit:**
  - `numeric(18,2)` assumes 2-decimal currencies, and `fx_rate` doesn't record the reporting currency.
  - The audit actor falls back to `session_user`.
- **Partitioning and indexes:**
  - Partitioning `alert` and `journey_event` at about 2M rows a year, with no retention, is below the skill's threshold, and it is the only reason alert uniqueness is weakened.
  - BRIN depends on loading in time order, and an interleaved backfill will defeat it.
  - §11.1's reason for `force_custom_plan` is inaccurate: generic plans also prune.
- **Query shape:**
  - The alert branch of `v_after_cutover_record` reads every partition.
  - `v_feed_run_daily` filters on an expression no index can serve.
  - `ticket_propagate_chain` is quadratic in chain length, which is harmless at 20 hops or fewer.
- **Doc drift:**
  - §9 counts 60/45/27 objects; the working tree has 61/49/29.
  - §9 and #34 still name `core.cutover_window`, and the §13.1 timings measured it.
  - The baseline creates partitions through `utc_today()+2`, so what it builds depends on the date it runs.

**Migrations**
- 0002's comment says it locks `core.source_system`; it doesn't (only `feed` and `load_batch`).
- `SET LOCAL lock_timeout` is silently ignored if a file is run with plain `psql -f`.
- Use 3 s with a retry loop in the runbook, and add a `statement_timeout`.
- 0003's `load_kind <> 'backfill'` filter walks past backfill rows in `load_batch_success_idx`. Add a matching partial index, built CONCURRENTLY.
- `v_feed_health` took about 30 s at 5M batches; add partial indexes on `status='running'` and `status='failed'`.
- `v_feed_run_daily` doesn't count `stopped` as succeeded or failed.

**Ingest**
- **Indexes:**
  - Every heartbeat is a non-HOT update because of `ingest_job_lease_idx (lease_until)`. Replacing it with `(job_id) WHERE status='running'` made 197 of 200 heartbeats HOT.
  - `ingest_job_claim_idx` is unused.
  - `ingest_job_status_idx` is 98% `succeeded` rows; make it partial.
- **Locking and history:**
  - `control()` can take `FOR NO KEY UPDATE` instead of `FOR UPDATE`.
  - `refuse_reopen` still allows edits to `attempts` and `last_error` on terminal rows.
  - Clocks are mixed: some code uses the app's `:now`, the rest the DB's `now()`.
  - The reclaim comment at `runner.py:515` is stale.
- **Grants and cleanup:**
  - `ANALYZE parity_pair` needs MAINTAIN granted to the app role.
  - The spec says `ingest_checkpoint` cleanup "may be cleaned", but no cleanup job exists.

## Decision Checklist (hub, summary)

**Agree:**
- **Keys and IDs:** primary keys, public IDs.
- **Time:** timestamps (UTC guard verified), calendar values.
- **Types:** enumerations, JSONB.
- **Tenancy:** N/A (single organization).
- **Data handling:** deletion, idempotency, audit columns.
- **PII:** the owner's call, but there is no erasure path and the audit log copies rows.

**Partly disagree:**
- money (see Minor › Money and audit)
- uniqueness (case-sensitivity, alert key)
- history/audit (H-I5)
- concurrency (H-C1, H-I1, allocation lock)
- partitioning (below threshold for `alert` and `journey_event`)

**Disagree:** derived values (H-C1).

## Verified working
- **Hub — guards and refusals:**
  - Writes are refused from a non-UTC or non-ISO session, including writes directly into a partition.
  - Out-of-range partition rows are refused.
  - Overlapping confirmed links are refused, as are link delete, repoint and re-date.
  - Cost entries are immutable; duplicate `submission_id` is refused; audit-log TRUNCATE is refused.
- **Hub — derived data:**
  - The ticket chain is counted once, and a 22-hop chain is refused.
  - Cut-over covers the whole family, and the drift view is empty after changes.
  - Discovery keeps hubs out of groups.
  - 15- and 18-character Salesforce IDs are handled correctly.
- **Hub — timings with JIT off:**

  | Query | Time |
  |---|---|
  | `lookup_by_any_id` | 24–48 ms |
  | Per-identity tickets | 7.5 ms |
  | Full `v_ticket_effective` | 265 ms |
  | Ticket rollup for one day | 10 ms |

- **Migrations:**
  - 0001 → 0003 apply on 5M rows with no rewrite.
  - A `lock_timeout` failure rolls 0002 and 0003 back cleanly.
  - The hand-written downgrades work and the migrations reapply cleanly.
- **Ingest:**
  - Concurrent SKIP LOCKED claims never double-claim.
  - Reclaim, the page-lock fence and pause/cancel behave as designed.
  - DELETE and TRUNCATE are refused, including through CASCADE.
  - Timings:

    | Operation | Time |
    |---|---|
    | Claim | 10 ms |
    | Reclaim | 4.7 ms |
    | Heartbeat | 0.14 ms |
    | Due-check | 0.9 ms |
    | 250k-key slice | 325 ms |
    | 50k purge batch | 20–37 ms |

## Linter notes (feedback on the skill's linter)

All four defects below were fixed in `ddl_lint.py` before this review was committed, and are pinned by the Round4 tests I1–I4 in `scripts/tests/run_tests.py`. They are kept as a record of what the run found.

- **False positives:**
  - It doesn't recognise `SET LOCAL lock_timeout` in Alembic-wrapped files that have no explicit `BEGIN`.
  - It doesn't count an `EXCLUDE USING gist` whose leading column is the FK as an index for that FK.
  - It doesn't treat `UNIQUE NULLS NOT DISTINCT` as a stand-in for a primary key.
- **Missed:** `ADD … NOT VALID` followed by `VALIDATE` in the same file when the transaction is implicit. That is the M-I1 case.
- **Justified, needing a `-- ddl-lint: ignore` reason:** most FK-without-index warnings, which point at small lookup tables that are never deleted from.
