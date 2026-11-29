# Ingest control schema (migration 0002) — design

Date: 2026-11-28 · Status: approved by the owner · SQL: [0002_ingest_control.sql](../../../migrations/sql/0002_ingest_control.sql)

Adds six tables and one view to `landing` for the loader framework: job queue and scheduling, per-page
checkpoints, pause / resume / cancel, backfill windows, shadow runs and parity comparisons. No existing
table is altered. The CEM hub design ([2026-11-27-cem-schema-design.md](2026-11-27-cem-schema-design.md))
listed loaders and the scheduler as later plans; this is the schema for that plan.

## 1. Assumptions and retention

| Assumption | Used for |
|---|---|
| Tens of feeds, each running every 5–60 minutes: up to a few thousand jobs a day, about 1 million a year | `ingest_job` unpartitioned; claim indexes are partial on `status = 'queued'`, so they stay small however long history grows |
| A handful of workers | `FOR UPDATE SKIP LOCKED` claims without contention |
| Shadow runs cover a whole feed: up to tens of millions of keys per run for tickets | `shadow_record` keyed (job, key); purged after 30 days (below) |
| Parity diffs are a small fraction of keys | `parity_diff` stores only mismatches; matches are counted |

**Retention (owner, 2026-11-28)**

- **Shadow hashes are purged 30 days after their shadow job finishes.** `landing.purge_shadow_records()`
  deletes in batches and stamps the job `shadow_purged_at`; it refuses a retention under 30 days and
  skips a job a running parity run is still reading. A purged shadow job can no longer be a parity side.
  Parity results are not affected: `parity_diff` keeps its own keys and hashes.
- **Job history is kept forever.** DELETE and TRUNCATE are refused on `ingest_job`, `ingest_job_batch`,
  `parity_run` and `parity_diff`. Revisit partitioning if `ingest_job` passes ~10 million rows.

## 2. Decision log

| Decision | Choice | Why |
|---|---|---|
| Primary keys | `bigint` identity; `shadow_record` keyed (job_id, source_key); `ingest_checkpoint` keyed by job | Matches 0001; natural keys where the row is one-per-pair |
| Public IDs | N/A | Job IDs are internal; the API exposes them to trusted internal apps only |
| Money | N/A | None |
| Timestamps | `timestamptz`, UTC; the UTC guard on all six tables | Same rule as 0001 |
| Calendar values | N/A. Backfill windows are instants (`window_from` inclusive, `window_to` exclusive) | Sources filter by instant |
| Future local events | N/A. `not_before` is an instant | Scheduling is by interval, not by local wall clock |
| Enumerations | `text` + `CHECK` | Fixed sets with no attributes |
| Multi-tenancy, tenant enforcement | N/A | Single organization; access control belongs to infrastructure (hub design §2) |
| Uniqueness | One active job per (feed, lane): partial unique index. One parity run per job. One diff per (run, left key, right key), `NULLS NOT DISTINCT` | Gives coalescing, stops the scheduler queuing twice, makes a compare re-run idempotent |
| Deletion | Refused on jobs, batch links and parity results (kept forever). `shadow_record` purged by function after 30 days; `ingest_checkpoint` may be cleaned | Owner's retention rulings |
| History / audit | The job row is the history: `requested_by`, `control_requested_by`, timestamps, `last_error`. A terminal job cannot change status (trigger) | Operational table, not curated data, so not in `core.audit_log` |
| Concurrency | Lease (`lease_owner`, `lease_until`) plus `SKIP LOCKED`; pause and cancel are *requests* the worker honours between pages | Advisory locks are lost under the transaction-mode pooler |
| Derived values | `lane` is a generated column. `v_ingest_status` is computed live | Nothing cached |
| Idempotency | Partial unique index (coalescing); checkpoint written in the same transaction as the page; hash dedupe in landing | A retried page writes nothing new |
| Audit columns | `created_at`, `updated_at` (set_updated_at) on the job and checkpoint; `seen_at` and `started_at` on the others | Lint INFO justified below |
| Partitioning | None | Volumes in §1 |
| JSONB | `ingest_job.params`, for loader options only, never content | Never filtered on |
| PII / secrets | None stored. Shadow and parity rows hold keys and hashes only | Hub design: no content copies |

## 3. Entities

```mermaid
erDiagram
  feed ||--o{ ingest_job : "has jobs"
  ingest_job ||--o{ ingest_job_batch : "ran as"
  load_batch ||--o| ingest_job_batch : "belongs to"
  ingest_job ||--o| ingest_checkpoint : "resumes from"
  ingest_job ||--o{ shadow_record : "saw (shadow)"
  ingest_job ||--o| parity_run : "compares (parity)"
  ingest_job ||--o{ parity_run : "is a side of"
  feed ||--o{ parity_run : "left / right side"
  parity_run ||--o{ parity_diff : "found"
```

## 4. Lanes and job lifecycle

`lane` puts `scheduled` and `manual` together as `delta` work; `backfill`, `shadow` and `parity` each
have a lane of their own. A feed can have one active job (queued, running or paused) per lane, so a
backfill can run beside the regular deltas, but two deltas never run at once.

```
queued --claim--> running --page loop--> succeeded
   ^                 |  \--error, attempts < max--> queued (not_before = backoff)
   |                 |  \--error, attempts = max--> failed
   |                 \--control_request=pause--> paused --resume--> queued
   \--------------------control_request=cancel--> cancelled  (from queued or running)
```

Terminal states (succeeded, failed, cancelled) are final; the trigger refuses any change to them.

## 5. Index ↔ query map

| Index | Query |
|---|---|
| `ingest_job_active_uq` | Coalescing insert `ON CONFLICT (source_system_id, entity, lane) WHERE status IN (…) DO NOTHING`; scheduler "is this feed already queued" |
| `ingest_job_claim_idx` | Worker claim across all sources (tested: index-only scan) |
| `ingest_job_claim_source_idx` | Bundle claim for one source system (tested: index-only scan) |
| `ingest_job_lease_idx` | Reclaim running jobs with expired leases |
| `ingest_job_feed_idx` | Job history of a feed; also the feed foreign key |
| `ingest_job_status_idx` | API job list filtered by status |
| `ingest_job_batch` PK, `(job_id, segment)` | Job of a batch; batches of a job; also the job_id foreign key |
| `ingest_checkpoint` PK | Load and save the resume point |
| `shadow_record` PK | Ordered scan of one shadow run's keys for a merge-join compare |
| `parity_run` unique `job_id` | Parity result of a job |
| `parity_run_feeds_idx`, `parity_run_right_feed_idx` | Parity history between two feeds; both feed foreign keys |
| `parity_run_*_shadow_idx` | Shadow job foreign keys (partial: most are NULL) |
| `parity_diff_page_idx` | Paged diffs of a run, optionally by kind |
| `ingest_job_shadow_purge_idx` | Shadow jobs due for purge, oldest first (tested: index-only scan) |

## 6. Rules the database cannot enforce

| Rule | Enforced by |
|---|---|
| The checkpoint and the page's landing writes commit together | Runner: one transaction per page |
| `landing.source_cursor` moves only when a delta job succeeds | Runner |
| Every run segment opens a `load_batch` and links it in `ingest_job_batch` | Runner |
| Only the lease holder updates a running job | Worker updates include `WHERE lease_owner = :me`; a worker that loses its lease stops |
| Backfill priority is below scheduled deltas | App default when it enqueues |
| `key_map` names a registered key map; `params` holds no content | Loader registry, validated by the API |
| Shadow jobs write nothing to `source_record`, `source_record_current` or `core` | Runner's shadow store |
| The shadow purge runs | Scheduler's daily maintenance task calls `purge_shadow_records()` until it returns 0, one transaction per call. Alert if `ingest_job_shadow_purge_idx` holds jobs finished over 31 days ago |
| Only the owner role could disable the keep-forever triggers | Infrastructure should withhold DELETE on the four history tables as well |

## 7. Migration plan

A new migration on top of 0001. Every statement creates a new, empty table, index or view. The foreign
keys take a brief SHARE ROW EXCLUSIVE lock on `landing.feed`, `landing.load_batch` and
`core.source_system`; `lock_timeout = 5s` bounds the wait. Deploy the migration before the worker and
scheduler code that uses it. Rollback: none needed for an empty addition. If one is wanted, drop the six
tables, the view and `landing.ingest_job_refuse_reopen()`. Alembic's downgrade is left unimplemented,
like 0001.

## 8. Verification

**Lint** (`ddl_lint.py`): 0 errors, 0 warnings, 5 INFO "no created_at" on `ingest_job_batch`,
`ingest_checkpoint`, `shadow_record`, `parity_run` and `parity_diff`. Justified: each carries its own time
(the batch's `started_at`, `updated_at`, `seen_at`, `started_at`), or is a child row written in the same
transaction as its parent.

**Executed** on a fresh PostgreSQL 17 container: 0001, then 0002 in one transaction, both without
errors. `core.v_missing_utc_guard` is empty. Behaviour confirmed:

- A manual start on a feed with a queued scheduled job is refused by `ingest_job_active_uq`, and the
  `ON CONFLICT … DO NOTHING` form coalesces it (nothing inserted; the queued job is found)
- A backfill runs beside the scheduled job; a backfill without a window is refused
- A job for an unregistered feed is refused by the feed foreign key
- `running` without a lease is refused; the `SKIP LOCKED` claim works
- A pause or cancel request on a paused job is refused; a finished job cannot be reopened
- A new scheduled job is accepted once the previous one has finished
- Checkpoint, batch link, shadow record, parity run and diffs insert correctly
- A duplicate diff, a `hash_differs` row with equal hashes, and a parity run comparing a feed's
  current state with itself are all refused
- `v_ingest_status` returns the counts
- A write from a session set to America/New_York is refused by the UTC guard
- Both claim queries use their partial indexes (index-only scans)

Retention, also executed:

- `purge_shadow_records('7 days')` is refused
- With a running parity run reading the old shadow job, the purge deletes nothing
- Once that run completes, a batch size of 2 deletes 2, 2, 1, then 0 rows. The old job is stamped
  purged; a shadow job finished 10 days ago keeps its rows
- A parity run against the purged shadow job is refused; the earlier parity result is still there
- DELETE on `ingest_job` and TRUNCATE on `parity_diff` are refused; stamping a non-shadow job purged is refused
- The purge eligibility query uses `ingest_job_shadow_purge_idx`
- The original 18 checks were re-run on the final file with the same results

Not measured: claim and status timings at volume, and concurrent claims by several workers (the
`SKIP LOCKED` behaviour itself is standard Postgres).

## 9. Revision after the cold review (2026-11-28)

Six cold reviewers (security, bugs, edge cases, performance, regression, API usability) read the code
and schema. The owner's rulings on the decisions they raised: API keys get read/operate scopes; the
audit actor is stored as `app/person`; a stopped run gets its own status (migration 0003); migration
0001 stays the reviewed baseline and later draft revisions ship as new migrations.

**0002 changes** (not yet deployed anywhere, so edited in place):

| Change | Why |
|---|---|
| `landing.parity_close_with_job()` trigger: a parity job reaching a terminal status closes its still-running `parity_run` as failed and deletes its scratch pairs | A cancelled or reclaimed parity job left its run `running` forever, which blocked the shadow purge for the shadow jobs it named |
| `landing.parity_slice` (kept forever): one row per committed slice with its own counts | A run's totals were recounted at the end against live data, mixing snapshots, and `matched` could go negative. Now each slice's diffs, counts and row commit together; totals are sums; a resumed run skips done slices |
| `landing.parity_pair` (UNLOGGED scratch, unique right key per run) | The named-key-map path held one transaction for the whole run. Pairs now load in batches across transactions and are diffed in slices; the unique index enforces a one-to-one map |
| `purge_shadow_records(p_keep, p_batch, p_job_id, p_after_key)` returns `(deleted, job_id, last_key)` | Each call restarted at the front of the job's key range and re-walked entries earlier calls had deleted (O(n²) over a large shadow run). The caller now passes the last key back. Loop until `job_id IS NULL` |

**0003 (`migrations/sql/0003_stopped_runs.sql`)** changes two baseline objects:

- `landing.load_batch.status` gains `stopped`: a segment ended by pause or cancel. It is neither a
  success nor a failure. Lock: the CHECK is swapped `NOT VALID` then validated, so loaders are not blocked.
- `landing.v_feed_health` counts only non-backfill successes as the feed's last success. Same columns,
  so `v_late_feed` and grants are untouched.

Executed on PostgreSQL 17 (0001, 0002, 0003 in order, no errors; lint 0 errors, 0 warnings):
`stopped` accepted and an unknown status refused; a feed with only a stopped run and a backfill success
is `never_loaded`; a failure followed by a stopped run stays `failing`; cancelling a queued parity job
closes its run with a reason and removes its pairs; the purge is blocked while a parity run reads the
shadow job, then deletes 3, 3, 1 rows by key range and stamps the job (also when the count is an exact
multiple of the batch); a second left key mapped to the same right key is refused; `parity_slice`
refuses delete; `core.v_missing_utc_guard` is empty.

## 10. full_compare deletion detection (migration 0004, 2026-11-28)

Some sources can list every live record but cannot say which were deleted. A loader declaring
`load_kind = 'full_compare'` pages through the whole source on every run; CEM then marks as deleted
any live record the pass did not see. Design §7 holds: nothing is hard-deleted; a vanished record gets
a deleted version (`is_deleted = true`, empty payload `{}`) and stops counting. A record that comes
back gets a new live version through the normal hash comparison.

**Objects (new, in `landing`; nothing existing altered)**

| Object | Role |
|---|---|
| `full_compare_state` (LOGGED, kept forever) | One row per job: `started_at`, phase `paging → sweep → done`, exact `seen_count`, `live_count` and `candidate_count` at sweep start, `deleted_count`, `sweep_after_key`, `restarts` |
| `full_compare_seen` (UNLOGGED scratch) | Every key the pass saw, keyed `(job_id, source_key)`. Written in each page's transaction |
| `full_compare_candidates()` | One anti-join count before the sweep: live keys, and how many the sweep would mark |
| `full_compare_sweep()` | One slice: scans the next N current keys in key order, locks and re-checks the unseen live ones, writes their deleted versions |
| `purge_full_compare_seen()` | Deletes seen keys of finished jobs in key batches; same calling contract as `purge_shadow_records` |

**Decisions**

| Decision | Choice | Why |
|---|---|---|
| Seen-key storage | UNLOGGED table | Tens of millions of keys per run; no WAL. A loss is detected, not trusted |
| Detecting a lost seen set | `seen_count` in the LOGGED state row, compared with the scratch table's row count at resume and before the sweep | A crash or failover empties unlogged tables. Sweeping with an incomplete set would mark live records deleted, which is the hub's first anti-goal. On mismatch the pass restarts from page 1 (`restarts + 1`) |
| What can be marked | Live current keys last received before the run began (`last_received_at < started_at`), not in the seen set | A key written meanwhile by a backfill or by this run is never swept |
| Safety limit | `CEM_INGEST_FULL_COMPARE_MAX_DELETE_RATIO` (default 0.2) checked before any mark; an empty pass over a non-empty feed is refused too | A broken or truncated source listing must never wipe a feed. Raise the setting for a planned purge |
| Sweep granularity | Key-range slices, one transaction each, resume from `sweep_after_key` | No long transactions; pause and cancel are honoured between slices |
| Deleted payload | `{}` with `landing.empty_payload_hash()` = Python `payload_hash({})` | One canonical deleted version; a later source-reported deletion with an empty payload is recognised as unchanged |
| Backfill jobs of a full_compare loader | Behave as normal backfills: no seen set, no sweep | A window is a partial listing |
| Retention | State kept forever (job history); seen keys purged once the job is done or terminal, by the scheduler's daily maintenance | Owner's retention rulings |

**Verified** on PostgreSQL 17 (0001 to 0004 in order, no errors; lint 0 errors, 0 warnings, 2 INFO
justified: the state row has `updated_at`, the seen table is scratch):

- With 10 current keys (one already deleted), 5 seen and one key received during the run, the count is
  9 live and 4 to mark
- A sweep in slices of 4 marked 1, 1, then 2 keys, exactly the unseen live ones, each with an
  empty-payload deleted history row. The already-deleted key and the key received during the run were
  untouched. Re-running the sweep marked nothing. An empty feed returns 0/0
- The seen purge keeps a running job's keys, then deletes 2, 2, 1 in key order once the state is done
- The state refuses delete, a `sweep` phase without counts, and more deletions than candidates; a write
  from America/New_York is refused; `core.v_missing_utc_guard` is empty; the sweep's key walk is an
  index-only scan of the current table's primary key

The runner side (paging writes, restart after loss, safety refusal, pause/cancel/lease during the sweep,
volume) is tested in `tests/integration/` and `tests/unit/`.

## 11. Job control log (migration 0006, 2026-11-29)

Section 2 says the job row is the job's history, but pause, resume and cancel only left
`control_request` / `control_requested_by`, which are cleared when a worker applies the request, so who
acted was lost (logging review, 2026-11-29). `landing.ingest_job_control` is an append-only log, kept
forever: one row per control call with its immediate outcome (`applied`, `requested`, `noop`,
`refused` with the API error code), and one `honoured` row when a worker later applies a pending
request (actor = the operator who asked). Actor is the stored `app/person` (or `cli/person`,
`scheduler`); `request_id` links the row to the API request's log events.

| Decision | Choice | Why |
|---|---|---|
| Event table, not columns | One row per call | A job can be paused and resumed many times; columns keep only the last |
| Mutability | UPDATE, DELETE and TRUNCATE refused | Audit history (owner: job history kept forever) |
| Indexes | `(job_id, at, control_id)` for a job's history; `(actor, at DESC)` for "what did this person do" | The two audit questions |

Executed on PostgreSQL 17 after 0001–0005 (lint 0 errors, 0 warnings; 1 INFO justified, `at` is the
row's time): requested then honoured rows keep the actor; a refusal without an error code, an error
code without a refusal, an unknown action and an empty actor are refused; UPDATE, DELETE and TRUNCATE
are refused; a write from America/New_York is refused; `core.v_missing_utc_guard` is empty.
