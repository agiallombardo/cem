# Ingest control schema — design

Date: 2026-11-28 · Status: approved by the owner · SQL: the `landing` ingest objects of [0001_baseline.sql](../../../migrations/sql/0001_baseline.sql)

> **Squashed, 2026-12-18.** The migrations this document was written against (0001 to 0009: the reviewed baseline, the ingest
> service's 0002 to 0007, hub schema revision 10 and the extensions) were squashed into one baseline, `0001_baseline.sql`,
> because no hub had been deployed. Every "0002" to "0007" below is the NAME OF A FORMER MIGRATION and is kept as the history of
> the design; the objects they created are in the baseline's `landing` schema, and no file of those names exists any more. The
> migration now called `0002` is the review fixes (design section 13.4). "Deploy order", "downgrade" and "upgrade" passages
> describe the former chain.


Adds eight tables and one view to `landing` for the loader framework: job queue and scheduling, per-page
checkpoints, pause / resume / cancel, backfill windows, shadow runs and parity comparisons. No existing
table is altered. The CEM hub design ([2026-11-27-cem-schema-design.md](2026-11-27-cem-schema-design.md))
listed loaders and the scheduler as later plans; this is the schema for that plan.

## 1. Assumptions and retention

| Assumption | Used for |
|---|---|
| Tens of feeds, each running every 5–60 minutes: up to a few thousand jobs a day, about 1 million a year | `ingest_job` unpartitioned; claim indexes are partial on `status = 'queued'`, so they stay small however long history grows |
| A handful of workers | `FOR UPDATE SKIP LOCKED` claims without contention |
| Shadow runs cover a whole feed: up to tens of millions of keys per run for tickets | `shadow_record` keyed (job, key), partitioned by job; dropped 30 days after the job (section 13) |
| Parity diffs are a small fraction of keys | `parity_diff` stores only mismatches; matches are counted |

**Retention (owner, 2026-11-28)**

- **Shadow hashes are purged 30 days after their shadow job finishes.** The purge drops the job's partition
  (section 13: `landing.shadow_purge_begin`, `DETACH ... CONCURRENTLY`, `landing.shadow_purge_finish`) and
  stamps the job `shadow_purged_at`; it refuses a retention under 30 days and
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
| Timestamps | `timestamptz`, UTC; the UTC guard on all eight tables | Same rule as 0001 |
| Calendar values | N/A. Backfill windows are instants (`window_from` inclusive, `window_to` exclusive) | Sources filter by instant |
| Future local events | N/A. `not_before` is an instant | Scheduling is by interval, not by local wall clock |
| Enumerations | `text` + `CHECK` | Fixed sets with no attributes |
| Multi-tenancy, tenant enforcement | N/A | Single organization; access control belongs to infrastructure (hub design §2) |
| Uniqueness | One active job per (feed, lane): partial unique index. One parity run per job. One diff per (run, left key, right key), `NULLS NOT DISTINCT` | Gives coalescing, stops the scheduler queuing twice, makes a compare re-run idempotent |
| Deletion | Refused on jobs, batch links and parity results (kept forever). `shadow_record` partition dropped after 30 days (section 13); `ingest_checkpoint` may be cleaned | Owner's retention rulings |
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
| `ingest_job_lease_idx` `(job_id) WHERE status = 'running'` | Reclaim running jobs with expired leases (few rows, filtered on `lease_until`; `lease_until` is not indexed, so a heartbeat is a HOT update) |
| `ingest_job_feed_idx` | Job history of a feed; also the feed foreign key |
| `ingest_job_feed_delta_idx` (partial, `lane = 'delta'`, same columns) | The retry hold-off probe: the newest delta jobs of a feed, at most `RECENT_JOBS` (16) entries read. `ingest_job_feed_idx` also holds the backfill, shadow and parity jobs, kept forever, which a LIMIT 16 over it could walk past |
| `ingest_job_status_idx` | API job list filtered by status (any status, terminal ones too, so not partial) |
| `ingest_job_created_idx`, `ingest_job_kind_idx`, `ingest_job_source_idx` | API job list with no filter, by kind, by source system alone, newest first (PG17 has no skip scan). The source filter is `j.source_system_id = (SELECT … FROM core.source_system WHERE code = :c)`, an InitPlan that becomes an index condition; filtering `ss.code` through the join would take the id from the join and lose the index order (tested with EXPLAIN on the statement `list_jobs` runs) |
| `parity_pair_right_uq`, `parity_pair_unmapped_idx` | One-to-one key map; the named path's right-key slices; its unmapped-pair slices |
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
| A job holds a lease exactly while it is running; only a running job becomes `succeeded`; a closed parity run keeps its result | The database: CHECK `ingest_job_check3` (`(status = 'running') = (lease_owner IS NOT NULL)`, and a running job has `lease_until`), trigger `ingest_job_refuse_unearned_success` (a status change to `succeeded` needs `OLD.status = 'running'`) and trigger `parity_refuse_closed_edit` (no change of `status`, `finished_at` or `error` once the run is `completed` or `failed`). Every worker path already keeps these: it sets status and lease together, and ends a job `WHERE status = 'running'`. They exist so a role with column `UPDATE` (the API's) cannot forge a finished job or rewrite a result. The API role holds no UPDATE on `parity_run` at all (a cancel closes the run through the definer trigger), and `ParityStore.finish_run` fails the job when the run it closes was not running, so a result written by someone else never ends as `succeeded` |
| Backfill priority is below scheduled deltas | App default when it enqueues |
| `key_map` names a registered key map; `params` holds no content | Loader registry, validated by the API |
| Shadow jobs write nothing to `source_record`, `source_record_current` or `core` | Runner's shadow store |
| The shadow purge runs | Scheduler's daily maintenance task runs the three-step partition purge (section 13) until `shadow_purge_begin` returns no row. Alert if `ingest_job_shadow_purge_idx` holds jobs finished over 31 days ago |
| Only the owner role could disable the keep-forever triggers | Infrastructure should withhold DELETE on the four history tables as well |

## 7. Migration plan

A new migration on top of 0001. Every statement creates a new, empty table, index, view or function.
The foreign keys take SHARE ROW EXCLUSIVE on `landing.feed`, `landing.load_batch` and
`core.source_system`, held until the migration's transaction commits (one transaction per migration,
`migrations/env.py`); the file is quick, and `lock_timeout = 5s` bounds the wait. Deploy the migration
before the worker and scheduler code that uses it.

Rollback: forward-fix only (README "Deploying migrations"): take a backup / PITR point before the
upgrade; Alembic's downgrade raises. Undoing 0002 by hand means dropping, in this order, the view
`landing.v_ingest_status`; the eight tables `parity_pair`, `parity_slice`, `parity_diff`, `parity_run`,
`shadow_record`, `ingest_checkpoint`, `ingest_job_batch`, `ingest_job` (their triggers go with them;
0004–0006 objects that reference `ingest_job` first); and the functions
`landing.parity_close_with_job()`, `landing.purge_parity_pairs()`, `landing.shadow_partition_ensure()`,
`landing.parity_refuse_purged_shadow()`, `landing.ingest_job_refuse_reopen()` and
`landing.refuse_delete()` (also used by 0004 and 0006). `landing.shadow_purge_begin()` and
`landing.shadow_purge_finish()` belong to 0005, not 0002. The per-job partitions
`landing.shadow_record_j<N>` (one per shadow job that ever ran) are dropped before the parent
`shadow_record` (or detached and dropped), or the parent's DROP fails. Every function pins `SET
search_path = pg_catalog, pg_temp`.

Trigger names: the keep-forever guards here are `keep_forever` (DELETE) and `refuse_truncate`
(TRUNCATE). Main's schema draft names its truncate guards `no_truncate`; these are not renamed, so a
catalog query by trigger name must match both.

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

- `purge_shadow_records('7 days')` is refused (superseded by section 13: `shadow_purge_begin('7 days')` is refused)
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
| `landing.parity_close_with_job()` trigger, `SECURITY DEFINER` (the one such function: the API role that cancels holds no UPDATE on `parity_run`; search path pinned, names schema-qualified): a parity job reaching a terminal status closes its still-running `parity_run` as failed (since round 1 of 2026-11-29 it no longer deletes the scratch pairs inline: `landing.purge_parity_pairs()` does, in key batches) | A cancelled or reclaimed parity job left its run `running` forever, which blocked the shadow purge for the shadow jobs it named |
| `landing.parity_slice` (kept forever): one row per committed slice with its own counts | A run's totals were recounted at the end against live data, mixing snapshots, and `matched` could go negative. Now each slice's diffs, counts and row commit together; totals are sums; a resumed run skips done slices |
| `landing.parity_pair` (UNLOGGED scratch, unique right key per run) | The named-key-map path held one transaction for the whole run. Pairs now load in batches across transactions and are diffed in slices; the unique index enforces a one-to-one map |
| `purge_shadow_records(p_keep, p_batch, p_job_id, p_after_key)` returns `(deleted, job_id, last_key)` (replaced by the partition drop in section 13) | Each call restarted at the front of the job's key range and re-walked entries earlier calls had deleted (O(n²) over a large shadow run). The caller now passes the last key back. Loop until `job_id IS NULL` |

**0003 (`migrations/sql/0003_stopped_runs.sql`)** changes two baseline objects:

- `landing.load_batch.status` gains `stopped`: a segment ended by pause or cancel. It is neither a
  success nor a failure. Lock: the CHECK is dropped and re-added `NOT VALID` (ACCESS EXCLUSIVE on
  `load_batch`, held until 0003's own transaction commits: loaders wait for the rest of that short
  file); the wrapper then runs `VALIDATE CONSTRAINT` in an autocommit step after the commit, under SHARE
  UPDATE EXCLUSIVE only, so the validation scan does not block loaders. Deploy order: 0003 first, then
  the code that writes `stopped`; readers of `v_feed_health.last_run_status` must accept `stopped`.
- `landing.v_feed_health` counts only non-backfill successes as the feed's last success. Same columns,
  so `v_late_feed` and grants are untouched.
  Migration 0008 (hub schema revision 10) goes one step further: the consecutive-failures count also skips
  backfills. A failed backfill no longer counts in `consecutive_failures` and no longer makes a feed `failing`
  (API `/feeds/health` and `/feeds/late`). Same columns again.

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
| `purge_full_compare_seen()` | Deletes seen keys of finished jobs in key batches; same calling contract as `purge_parity_pairs` |

**Decisions**

| Decision | Choice | Why |
|---|---|---|
| Seen-key storage | UNLOGGED table | Tens of millions of keys per run; no WAL. A loss is detected, not trusted |
| Detecting a lost seen set | A sentinel seen key `''` written in the first page's transaction (a restart deletes it first), checked with `seen_count` in the LOGGED state row at resume and in every sweep slice: `seen_count > 0` with no sentinel row means the set was lost | A crash or failover empties unlogged tables whole. Sweeping with an incomplete set would mark live records deleted, which is the hub's first anti-goal. On a lost set the pass restarts from page 1 (`restarts + 1`) |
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
`refused` with the API error code), one `honoured` row when a worker later applies a pending
request (actor = the operator who asked), and one `dropped` row when a pending request never takes
effect (the job finished, failed or ran out of attempts first; actor = who asked), and (round 5) one `merge` row when a start request coalesced into a queued job and changed it (see section 15). Actor is the stored `app/person` (or `cli/person`,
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

## 12. Cold review round 1 (2026-11-29; 0002–0006 not yet deployed, edited in place)

| Change | Why |
|---|---|
| Named key-map slices are ranges of the RIGHT key, bounding both `parity_pair` (via `parity_pair_right_uq`) and the right side; unmapped pairs get their own left-key slice family (`parity_pair_unmapped_idx`) | A left-key range of pairs maps to right keys scattered over the whole right side, so each slice joined the whole other side: quadratic at tens of millions of keys |
| Slices are planned one at a time inside each slice's transaction (the key `slice_keys` rows on, per source, the smallest) | Planning counted both sides and walked the larger one end to end in one transaction |
| `landing.purge_parity_pairs(p_batch, p_parity_id, p_after_key)`: deletes pairs of ended runs in key batches; the worker drives it right after a run, the daily maintenance and `cem ingest purge-seen` sweep the rest. The trigger no longer deletes pairs | One unbounded DELETE ran inside claim and cancel transactions |
| `parity_run.truncated`; `CEM_INGEST_PARITY_MAX_DIFFS` (default 1,000,000) | `parity_diff` is kept forever and had no cap per run. A run past the cap stops `failed`, `truncated = true`; the stored diffs are the first ones found and the counts those of the committed slices. Deleting diffs of failed runs is not decided |
| Job list indexes `(created_at DESC, job_id DESC)`, `(kind, …)`, `(source_system_id, …)`; lease index on `(job_id) WHERE status = 'running'`; `ingest_job_batch.segment` integer | Unfiltered job list was a sort of the whole table; heartbeats were non-HOT; smallint segment could overflow |
| `SET search_path = pg_catalog, pg_temp` on every landing function (0002–0006 and the 0005 downgrade copies); `landing.empty_payload_hash` stays unpinned (inlined) and qualifies `pg_catalog` | Main's draft revision 8 requires it (tests/schema/round5_paths.sql); tested in `tests/integration/test_database.py` |
| One transaction per migration (`transaction_per_migration=True`); 0003 validates its CHECK in an autocommit step | Every lock was held to the end of the whole upgrade chain |
| v_feed_health's last success orders `finished_at DESC NULLS LAST`, served by the partial index `load_batch_last_success_idx` | A row without `finished_at` sorted first; the success index did not cover the backfill filter |
| Parity cancel text is `cancelled by operator` | The run's error is served to read-scope keys; who cancelled is in the control log |

## 13. Shadow records partitioned by job_id (finding D2, 2026-11-29; 0002 and 0005 edited in place)

Owner decision 2026-11-29: `landing.shadow_record` is partitioned by `job_id`, so retention is
`DETACH PARTITION ... CONCURRENTLY` plus `DROP TABLE` instead of a batched `DELETE` of tens of millions
of rows (dead tuples, index bloat, a long purge). Designed with the database-architect skill. (This is
section 13: section 12 above records the cold-review round 1 changes.)

### Assumptions and open questions

- A shadow job holds one full listing of one feed: up to tens of millions of rows. Shadow jobs are
  occasional (validating a loader), so tens to a few hundred are alive at once (30-day retention).
- Readers: parity slices read one job's rows by `(job_id, source_key)` ranges; the shadow writer inserts
  one job's rows per page; the projection check reads one job's rows. Every reader filters `job_id = :job`,
  so partition pruning applies.
- The application connects as the role that owns the `landing` schema (no GRANTs in 0001-0006), so it may
  run DDL there. OPEN, a known follow-up: a later least-privilege split needs SECURITY DEFINER wrappers
  for create and drop, and a way to DETACH (which requires owning the parent).

### Decision log

| Decision | Reason |
|---|---|
| `PARTITION BY LIST (job_id)`, one partition per shadow job; not RANGE | Retention is per job (each job's 30 days start at its own `finished_at`); a range partition could be dropped only when its last job expires. No DEFAULT partition: `DETACH ... CONCURRENTLY` errors while one exists |
| Partition name `landing.shadow_record_j<job_id>`, built only from the integer `job_id` (`format('%I')` in SQL, an `int()` in Python) | No identifier comes from a returned string |
| Primary key stays `(job_id, source_key)` | It contains the partition key; it serves the parity slices, the writer's `ON CONFLICT` and the projection check, per partition |
| The foreign key `shadow_record.job_id -> ingest_job` is DROPPED | A partition clones the FK, and attaching or dropping a partition with an FK takes SHARE ROW EXCLUSIVE on `landing.ingest_job`, the hottest table (it blocks every heartbeat, claim and page update while it waits). Integrity instead: partitions are created only by `landing.shadow_partition_ensure` for an existing shadow job, `ingest_job` rows are never deleted (`keep_forever`), and a partition holds only its own `job_id` (the partition bound) |
| Creation at the start of a shadow run, in its own short transaction before the first page, idempotent | Not at enqueue (a cancelled queued job would leave a table) and not inside a page transaction (DDL stays out of the job-gated transaction). `runner.run_job` calls `store.ensure_shadow_partition` when it starts a shadow run that still has pages to fetch, inside the run's error handling: a failure is a `RunResult`, never an escape from `run_job` |
| Creation method: `CREATE TABLE` standalone + `ADD CONSTRAINT ... CHECK (job_id = N)` + triggers + `ATTACH PARTITION ... FOR VALUES IN (N)` | ATTACH takes SHARE UPDATE EXCLUSIVE on the parent (readers and writers of other partitions go on) and skips the scan thanks to the CHECK; `CREATE TABLE ... PARTITION OF` would take ACCESS EXCLUSIVE on the parent. The function carries `SET lock_timeout = '5s'` (reverts when it returns; the job row, taken `FOR NO KEY UPDATE` at the top and held to the end of the caller's transaction, serializes two callers for one job and re-checks that the job is a running shadow job: no advisory lock, which a transaction-mode pooler does not keep): a timeout (55P03) is a transient failure of the run that the worker defers without counting an attempt |
| UTC guard on every partition | A statement trigger on a partitioned parent does not reach its partitions. Each partition gets its own `utc_guard` (and `refuse_truncate`); `core.v_missing_utc_guard` checks partitions too (relkind `r`) and stays empty. The parent keeps its own |
| Retention: three steps driven by the caller (scheduler maintenance and `cem ingest purge-shadow`) | `DETACH ... CONCURRENTLY` cannot run in a transaction block or a function, so step 2 is one autocommit statement. Each step is resumable from the catalog state |
| `CEM_SHADOW_PURGE_BATCH` removed | The shadow purge has no batch. The seen-key and parity-pair purges keep a fixed batch (`scheduler.PURGE_BATCH`, 50,000), no longer a setting |

### Objects

- `landing.shadow_record` (0002): partitioned parent, columns as before, no FK, plus its `utc_guard`.
- `landing.shadow_partition_ensure(p_job_id bigint) RETURNS void` (0002): locks the job row `FOR NO KEY UPDATE`
  first (serializing two callers for one job) and refuses unless the job exists with
  `kind = 'shadow'` and `finished_at IS NULL`; returns at once if the partition is attached; completes and
  attaches a standalone table left by an earlier attempt; otherwise creates, CHECKs, adds the triggers and
  attaches.
- `landing.shadow_purge_begin(p_keep interval DEFAULT '30 days', p_job_id bigint DEFAULT NULL) RETURNS TABLE
  (job_id, partition_name, state)` (0005): keeps every 0005 guarantee: the 30-day floor, the READ COMMITTED
  check, `FOR UPDATE SKIP LOCKED` on the job, the re-check of running parity runs in a new statement,
  skip-and-try-next. It sets `shadow_purge_started_at` (from then on `landing.parity_refuse_purged_shadow`
  raises U0001). A job whose purge started earlier but did not finish is still due: it resumes. `state`
  comes from the catalog: `attached`, `detach_pending` (`pg_inherits.inhdetachpending`), `detached` (a
  table that is no partition), `absent`. No row when nothing is due.
- Step 2, not a function: exactly one autocommit statement, `ALTER TABLE landing.shadow_record DETACH
  PARTITION landing.shadow_record_j<N> CONCURRENTLY` for `attached`, `... FINALIZE` for `detach_pending`
  (an interrupted earlier detach), nothing for `detached` and `absent`. No `statement_timeout` or
  `lock_timeout` is set on it: a session-level `SET` is unsafe behind the transaction-mode pooler and
  `SET LOCAL` is impossible outside a transaction, so the server defaults apply.
- `landing.shadow_purge_finish(p_job_id bigint) RETURNS bigint` (0005): one transaction; requires
  `shadow_purge_started_at`; refuses while the partition is still attached or detaching; drops the detached
  table; stamps `shadow_purged_at = clock_timestamp()`; returns the rows removed (`pg_class.reltuples`, or an
  exact `count(*)` when the table was never analyzed and `reltuples` is -1). Idempotent for a stamped job.
- `landing.purge_shadow_records` (the batched DELETE) is removed from 0002 and 0005. The 0005 downgrade
  drops the two new purge functions, restores the 0002 trigger function and drops the column.
- Every function is `LANGUAGE plpgsql` with `SET search_path = pg_catalog, pg_temp` and schema-qualified
  bodies; `tests/integration/test_database.py` checks it.

### Index and query map

- Primary key `(job_id, source_key)` per partition: parity slices (range on `source_key` within one job),
  the shadow writer's `ON CONFLICT`, the projection check. Pruning: every reader filters `job_id = :job`.
- `ingest_job_shadow_purge_idx (finished_at, job_id) WHERE kind = 'shadow' AND finished_at IS NOT NULL AND
  shadow_purged_at IS NULL`: `shadow_purge_begin`'s selection (unchanged).

### Invariants the database cannot enforce, and where

- `shadow_record.job_id` refers to a shadow `ingest_job`: `shadow_partition_ensure` checks it at creation;
  `ingest_job` rows are never deleted (trigger); the partition bound pins the `job_id`.
- Every shadow run calls `shadow_partition_ensure` before writing (`runner.run_job`, shadow path, at run
  start). A shadow row of a job without a partition fails with SQLSTATE 23514 and no constraint name
  (`is_systemic_write_error` recognises it); a shadow page failure is a retryable run failure, and the
  retry ensures the partition again. Tested with and without the call.
- The purge caller runs the three steps in order (`cem.ingestion.scheduler.purge_shadow`); each step is
  resumable from the catalog state. A failure in any step raises; the next call resumes.
- Two purge callers at once never take the same job in the same moment (`SKIP LOCKED`); one that begins a
  job the other has begun but not finished may run the DETACH after it, which then fails (not a partition).
  `purge_shadow` then reads the job's state again (`shadow_purge_begin` with the job named): no row
  (stamped, or held by the other purger) or a partition that is `detached` / `absent` is success and the
  purge goes on with the other jobs; only a partition still `attached` / `detach_pending` is a failure.

### Migration plan

0002 and 0005 are not deployed: they are edited in place, no expand/contract. A fresh database gets the
partitioned parent; a development database that applied an earlier copy must be recreated. Locks at
deploy: none beyond table creation. At run time: `shadow_partition_ensure` takes SHARE UPDATE EXCLUSIVE on
the parent for the ATTACH (milliseconds; it waits behind a running `DETACH ... CONCURRENTLY`, bounded by
`lock_timeout` 5s, then the run is deferred: requeued with a delay, no attempt counted, so a purge that
waits for old snapshots only delays shadow jobs). `DETACH ... CONCURRENTLY` takes SHARE UPDATE EXCLUSIVE on the
parent and the partition and waits for transactions with older snapshots; it blocks no row read or
write. `DROP TABLE` takes ACCESS EXCLUSIVE on the detached table only. Rollback: forward-fix policy (R3).

### Verification

- `ddl_lint.py` on `0002_ingest_control.sql` and `0005_purge_parity_locks.sql`: 0 errors, 0 warnings (0002 has
  the same seven INFO "no created_at" notes as before: `shadow_record` carries `seen_at`).
- Executed on PostgreSQL 17: `tests/integration/test_retention_db.py` covers ensure (idempotent, refuses a
  non-shadow or finished job, partition has `utc_guard` and `refuse_truncate`, `v_missing_utc_guard` empty,
  adopts a leftover standalone table), the three-step purge (including resume after begin, after detach,
  and from a real `detach_pending` state made by a cancelled `DETACH ... CONCURRENTLY`), the 30-day floor,
  a running parity run blocking begin, parity refused with U0001 after begin;
  `test_concurrency_db.py` covers the races; `test_ingest_e2e_db.py` covers the shadow run creating its own
  partition and writing into it.

## 14. Cold review round 2 (2026-11-29; 0002–0006 still not deployed, edited in place)

| Change | Why |
|---|---|
| `shadow_partition_ensure` serializes on the job row (`SELECT … FOR NO KEY UPDATE`, which also re-checks kind and finished state under the lock); the advisory lock is gone | The stated invariant is "no advisory locks" (transaction-mode pooler); a reclaim overlapping the old owner's ensure would race on CREATE / ATTACH without a serialization point |
| `purge_parity_pairs` and `purge_full_compare_seen`, when called with a named run / job, read its status by primary key instead of the loose-index-scan CTE; all three batched functions (`purge_parity_pairs`, `purge_full_compare_seen`, `full_compare_sweep`) carry `SET plan_cache_mode = force_custom_plan` | The CTE restarted at the run's lowest key on every call and walked every dead index entry of the batches already deleted (quadratic); after five calls plpgsql chose a generic plan, where `(p_after_key IS NULL OR key > p_after_key)` is no index bound, so each batch rescanned from the start |
| A shadow run whose ensure times out on the partition lock (55P03) is **deferred**: `RunResult.deferred`, `JobStore.defer` requeues with a backoff delay (it grows with the job's consecutive deferrals, see round 3) and does NOT count an attempt; the ensure moved inside the run's try | The ensure sat before the try, so its failure escaped `run_job`, the job stayed `running` to lease expiry and a reclaim cost an attempt; a purge's `DETACH … CONCURRENTLY` (no timeout) would burn `max_attempts` of every shadow run starting meanwhile |
| The worker refills a freed place through the global priority-ordered claim (any source system) after `reclaim_expired()`; the heartbeat tracks a claim generation per job (a refill claim does NOT move `last_ok`; superseded by round 4 below: the fence is per job). Round 3: the refill also runs every `ingest_poll_s` while places are free, its reclaim excludes the slot's own lease owner (round 4: only its live job ids), and `run_bundle` never spawns a job id that already has a live task (the claim is released, no attempt); `_lost` is keyed by (job id, generation); a deferral's delay grows with the job's consecutive deferrals (counted in the worker, capped at `ingest_retry_max_s`; ERROR after an hour in total, now the sum of the delays imposed: see "Worker findings (2026-11-30)"); 0003 sets `lock_timeout = '5s'` around its CONCURRENTLY / VALIDATE steps (removed in round 4) | Same-system-only refill left places idle and starved other systems; a slot sitting in an endless bundle never reclaimed crashed workers' jobs; a re-claimed job id could be cancelled as lost by a renewal in flight |
| `list_jobs` filters `j.source_system_id` through a scalar subquery on the code | See the index map above |
| `cem db upgrade` classifies raw `psycopg.Error` (migrations use the driver cursor); `is_db_unavailable` knows `psycopg.OperationalError` (incl. lock timeout 55P03) and `InterfaceError` | A guard's `RaiseException` or a lock timeout escaped as a traceback with the server's message; now `error: database_error: <class>` (exit 1) or `database_unavailable` (exit 3), class name only |
| 0003 builds `load_batch_last_success_idx` `CONCURRENTLY IF NOT EXISTS` in the wrapper's autocommit step (an invalid leftover is dropped first) | Plain CREATE INDEX held SHARE on `load_batch` inside the migration's transaction |

### Round 4 (2026-11-29)

| Change | Why |
|---|---|
| 0003's autocommit step issues no session-level `SET lock_timeout` / `RESET`; the CONCURRENTLY / VALIDATE steps run on the server defaults (`0003_stopped_runs.sql` header and README "Deploying migrations" say so, including that the index build waits for older transactions database-wide and a re-run is safe) | A session `SET` is unsafe behind the transaction-mode pooler (it can stick on a pooled backend, the `RESET` can miss it) and 5 s aborts `CREATE INDEX CONCURRENTLY` whenever an older transaction lasts longer, leaving an INVALID index |
| `reclaim_expired(live_owner, live_ids)` skips a row only when it is the slot's AND its job id is live in the bundle; `claim(..., exclude_ids)` (also the anchor) never returns the bundle's live ids | The round-3 owner exclusion also hid rows the slot abandoned (job_crashed, lost, failed release) until the bundle ended; and a live job another slot had reclaimed could be claimed straight back |
| The heartbeat fences per job: `proven[job]` is set at claim and moved on each successful renewal; a failing heartbeat cancels only jobs not proven for `ingest_lease_s`. The refill is skipped while `clock - last_ok > 2 * ingest_heartbeat_s`. No release is attempted for a fenced job. Its lease is not always a whole lease old: a page commit renews the lease, so a job whose pages still commit while heartbeats fail can be fenced with a lease that is younger, and lose an attempt (fixed: a committed page that renewed the lease is proof, see "Worker findings (2026-11-30)") | The round-3 `last_ok` fence cancelled jobs claimed seconds earlier with a fresh lease (each costing an attempt) in a flapping outage |
| One worker-wide generation counter (`_lost` is worker-wide) | Each bundle's own counter collided across slots |
| `_deferrals` entries carry a last-touched time and are evicted on insert when idle for `DEFER_ALERT_S + ingest_retry_max_s`; the count is per worker process (a restart resets it); the entry is now a `_Deferral` record, see "Worker findings (2026-11-30)" | The dict grew for the life of the process |
| `job_claimed_twice` is WARNING ("caught by the spawn guard"); repeats of a refill `claim_failed` are WARNING without a traceback (`repeat=true`) until a refill succeeds (and an ERROR with a traceback again every 15 minutes, see "Worker findings (2026-11-30)") | The exclusion makes the duplicate unexpected; an outage flooded ERROR tracebacks |
| `shadow_detach_handled_elsewhere` adds `error_type` (and `sqlstate` later, see "Worker findings (2026-11-30)"); `shadow_job_purged` logs `partition_state` = the state it finished from (the re-read one on that path) and `previous_state` = the state the purger began with, as the other event does | Consistent, value-free events |
| README / `.env.example`: a slot reclaims during a long bundle only while it has a free place; the retry settings also drive the shadow deferral backoff; operator events listed | Accuracy |

## 15. Cold review round 5 (2026-11-30; 0002–0006 still not deployed)

| Change | Why |
|---|---|
| `ReadConn` is `Depends(read_conn, scope="function")`; `WriteConn` / `write_conn` deleted (unused) | A request-scoped yield dependency holds the pooled connection and its transaction until the response body is sent; slow clients pinned pooler backends |
| `Settings.database_url` is validated with `make_url` (fixed message, `from None`); the CLI, `cem db upgrade`, `migrations/env.py` and the API lifespan print or log the exception class only | `make_url` quotes a fragment of the URL (a password) in its error |
| Outside `CEM_ENVIRONMENT=dev` startup refuses a database URL without `sslmode=verify-full` (or `verify-ca`) and a root certificate (`sslrootcert` in the URL, or `PGSSLROOTCERT`), and the built-in default URL (see the fix round below for the rules) | libpq `prefer` never verifies the server and may fall back to plaintext |
| `hashing._decimal_text` is `format(value, "f")` with trailing zeros stripped only after a `.`; a non-zero value with an adjusted exponent beyond +/-1000, or written with more than 1000 fractional digits (trailing zeros count), is refused, so the text stays under about 2000 characters; every existing vector keeps its bytes | `normalize()` rounded to the ambient 28-digit context (different 29-digit values hashed the same) and `Decimal("1E+1000000")` raised `decimal.Overflow` |
| `ArithmeticError` / `OverflowError` in hashing and in `prepare_row` (`source_updated_at.astimezone`) become `ValueError`, a row-level rejection | One sentinel value failed the whole page on every retry |
| `until` of a feed pause must be at most 3650 days ahead (`MAX_PAUSE_SPAN`, a little under 10 calendar years; schema and `service.pause_feed`, so API and CLI) | A year-10000 instant cannot be read back by the driver: `feed_states` failed every scheduler tick |
| `SafeText` (`cem.schemas.types`): query, path and body strings refuse control characters (NUL, C0/C1, lone surrogates) | NUL reached PostgreSQL as a `DataError` (500) |
| `example_http`: ids go through `_safe_key`; date conversion is inside the per-item `try`; an item dated later than the clock (taken before the request) + `MAX_CLOCK_SKEW` (5 min) is loaded but does not move the watermark (no clamp; see the fix round below); the configured URL's query string is merged (`copy_merge_params`) | Template-loader defects that real loaders would copy |
| G1: `FeedState` gains `recent_job_statuses` (the newest 16 ended delta jobs, newest first, read through `ingest_job_feed_delta_idx` with an inner LIMIT) and `last_job_age_s` (`now() - finished_at` on the database clock). `is_due` holds a feed off after a failed job for `min(expected_interval, ingest_retry_base_s * 2^(consecutive failed jobs - 1), ingest_retry_max_s)` (no jitter), after a cancelled job for `min(expected_interval, ingest_retry_base_s)`; a success resets it; manual starts never ask; backfill, shadow and parity jobs do not count. No new table | Due-ness looked only at the last success: a failed job was re-enqueued on the next 30 s tick (up to ~2800 jobs a day per feed, each re-paging the source) |
| G3: 0003's wrapper also builds `load_batch_running_idx` and `load_batch_failed_idx` (`(source_system_id, entity, started_at DESC)`, partial on `status`) `CONCURRENTLY IF NOT EXISTS`, with the same invalid-leftover drop; no session-level SET. EXPLAIN on the test server: all load_batch laterals of `v_feed_health` use an index | The running_since, last-failure and failure-count laterals scanned every run of a feed (load_batch is never purged) |
| G4: 0006 extends `ingest_job_control.action` with `merge` and adds `changed_fields text[]` (set exactly for a merge, outcome `applied`, only the names kind / priority / start_watermark / not_before). `JobStore.enqueue` writes the row in the merge transaction (actor = the merging requester) when the merge changed the job (`EnqueueResult.merged_fields`); a pure no-op coalesce writes none. `start_job` emits the `job_control` audit event (`action=merge`, `changed_fields`, no actor). `ControlAction` (schemas), `JobControlOut.changed_fields`, the controls API text, README and the `cem ingest controls` output (a last column) follow | A coalescing start changed a queued job (start watermark, priority, kind, not_before) with no durable record of who did it, while `requested_by` stayed the first requester |
| G7: `_FEED_STATES` orders the last success `finished_at DESC NULLS LAST` | The comment said "same rule as v_feed_health" but a NULL-finished success sorted first, and `load_batch_last_success_idx` (NULLS LAST) could not serve it |
| G8: 0003 adds `load_batch_check` (`(status = 'running') = (finished_at IS NULL)`) and `load_batch_check1` (`finished_at IS NULL OR finished_at >= started_at`) NOT VALID, and the wrapper VALIDATEs them; the names are what PostgreSQL 17 generates when main's draft builds `landing.load_batch` (checked on a throwaway database, since dropped), so a later draft-sync migration (0008) must not add them again. The stopped/succeeded insert test now sets `finished_at`; the `store.py` / `jobs.py` comments name `load_batch_check1` | The checks existed only in the draft and in code comments |
| `scheduling.maintenance_due` `astimezone(UTC)` (the G10 defect class): not reachable with a stored value. `last_maintenance` is only ever a `clock()` result held in the scheduler process (never read from the database), so it cannot carry an out-of-range instant; no guard added | Checked, no change |

### Fix round for the round-5 review (2026-11-30, branch `fix/round-5-findings`; not yet cold reviewed)

Fixes for `docs/reviews/2026-11-30-round-5-cold-review.md`. 0002 and 0003 are still undeployed and edited in place.

| Change | Why |
|---|---|
| R5-1: `example_http` takes the clock before the request. An item dated later than that clock + `MAX_CLOCK_SKEW` is loaded but ignored for the watermark; it is never clamped. Residual: an item dated 0 to 5 minutes ahead can still move the cursor ahead of changes stamped in that gap, which can be skipped, up to 5 minutes per such item. The credential-like query parameter list gains `code`, `client_secret`, `signature`, `subscription_key` and `x_api_key` (a `-` in a name is read as `_`) | A clamped far-future item matched every later `updated_since` and moved the cursor 5 minutes past each run's own fetch, so changes were lost on every run |
| R5-2 / R5-6: outside dev the URL needs `sslmode=verify-full` or `verify-ca`, and `sslrootcert` (or `PGSSLROOTCERT`). A CA file path (`sslrootcert=<CA file path>`) is the normal route; `sslrootcert=system` works only with `verify-full` and libpq 16+ and may need `SSL_CERT_FILE`; with `verify-ca` use a CA file path. A blank `sslrootcert` in the URL is refused (`PGSSLROOTCERT` is read only when the parameter is absent). A repeated query parameter is refused; several hosts are written in one parameter (`?host=h1,h2&port=1,2`). A raw `@` or `?` in the query string (an unescaped password spilling into it) is refused; a percent-encoded `%40` is fine. The URL must use the exact `postgresql+psycopg` driver and have a host (or `?host=/socket/dir`); an `@` left in the host or database name (an unescaped password) is refused. Each refusal exits 2 naming `CEM_DATABASE_URL`, never quoting it. `migrations/env.py` raises Alembic's `CommandError` ("invalid configuration: ...", or "the database URL is not valid") instead of a traceback. The API's `startup_failed` event carries `setting=CEM_DATABASE_URL` | libpq does not use the operating system's store by default, so a URL that passed startup failed on every connection (exit 3, "retry later") with nothing pointing at the certificate. A wrong driver surfaced as `NoSuchModuleError` |
| R5-3 / minor 20: `v_feed_health`'s failed-load lateral uses `b.started_at > COALESCE(ls.started_at, '-infinity'::timestamptz)`, an index condition for `load_batch_failed_idx`. New partial index `ingest_job_feed_delta_idx` (see the index map) | The `IS NULL OR` form could not be an index condition, so the failed-load count read every failed load a feed ever had; the hold-off probe was not bounded when a feed had many backfill, shadow or parity jobs |
| R5-4: `scheduler.tick` counts the feeds that would be due but for the hold-off as `held_off` in `scheduler_tick`, and logs one `feed_held_off` event (`source_system`, `entity`, `hold_s`: the whole hold, `remaining_s`: what is left of it on the database clock, `last_status`) when a feed enters the hold (the loop keeps the held set between ticks). While held, a feed looks late with no queued job. `cem ingest start` and the API start bypass the hold. No `next_retry_at` field was added | An operator saw a late feed, no queued job and `enqueued=0`, which looks like a dead scheduler |
| R5-5 / minor 19 / minor 18: the CLI prints the SQLSTATE and constraint name of a database error (`database_error: IntegrityError [23514] load_batch_check`; never the server's message). 0003's three VALIDATEs are one `ALTER TABLE ... VALIDATE CONSTRAINT a, VALIDATE CONSTRAINT b, VALIDATE CONSTRAINT c` (one lock, one scan). Every `load_batch` close statement uses `GREATEST(clock_timestamp(), started_at)` | A failed 0003 validation could not be diagnosed; a database clock step back broke `load_batch_check1` until the clock caught up |
| Merge: `_MERGE` moves `not_before` to `now()` only when it lies in the future of `clock_timestamp()`, so a merge by a transaction that began first no longer reports a change for a no-op. `start_job` links the merge audit event to the request's wide event. The CLI prints `merged=<names>` and the API returns `merged_fields` (names, never values) | A no-op coalesce could write a merge row; the caller was not told what changed |
| Input rules: `SafeName` and `SafeWatermark` put the length limit before the control-character scan, which is one compiled regex. The 422 rule names are `control_characters`, `until_in_past` and `until_too_far`. A `cursor` that is empty, over 512 characters or has a control character is 422 `validation_error`; any other bad cursor is 422 `invalid_cursor` (`fields` names the cursor, the message no rule; `invalid_job_request` is 422 with a message only). `start_watermark` is at most 500 characters and not empty (an empty one would silently reload the whole source). The CLI applies the same text rules to its arguments (exit 2; an invalid UTF-8 argument included). `until` is at most 3650 days ahead | Minors 12 to 16 |
| API keys: a secret must be ASCII and unique among the apps; a legacy `name:secret` entry whose secret contains a `:` after a first part shorter than 16 characters is refused as a likely scope typo (`app:operat:secret`); a legacy secret whose first part is 16 or more characters with a `:` is accepted; a secret that needs a `:` must be written with its scope. A refusal names the entry by position ("entry 2"), never by the name taken from the input (it may be a swapped secret) | A typo became a silently useless key; two apps could share a secret |
| Worker: a heartbeat renewal is bounded to one `ingest_heartbeat_s` (a hung one counts as a failed one; the bound is one heartbeat interval plus up to about 10 s of psycopg cancel/drain on a dead connection). A job already fenced as lost is left out of the renewal (it stays in `active`, so the refill still excludes it), but one still not done a lease (`ingest_lease_s`) after it was fenced is cancelled again, and again every further lease, with a `lost_job_recancelled` WARNING (a finished job, or an id re-claimed under a new generation, is untouched; it works while the renewal itself fails). When every active job is lost the beat is still an empty round trip to the database and counts as proof of health only if it succeeds (a failure is `heartbeat_failed`). The refill logs one `refill_suspended` WARNING per episode while it is skipped for lack of lease proof | A hung heartbeat stalled the loop and suspended the refill in silence; a lost job's dead lease was renewed while it unwound |
| API: a failure raised after the response had started is logged `outcome=failure` at ERROR (the status sent is kept) | It was logged as a success |
| CLI: a closed stdout ends every interactive command (including `ingest list` and the job line of `start` and `parity`, not `--help`) with exit 141 without a message (one handler in the command group; a daemon logs its crash event instead); a stderr that is closed (`2>&-`), whose reader went away or that fails on write (EPIPE, EIO, EBADF, a full disk) does not change any exit code, an escaping exception included (stderr is wrapped for the length of a command, an exit hook settles it after the excepthook, and under `2>&-` fd 2 is reserved on /dev/null for the process; the messages are lost, never printed to stdout); an `OSError` that is not a connection failure (full disk, permission) is `unexpected_error` (exit 1), not a database outage; `database_error` carries the SQLSTATE and constraint | A broken pipe was reported as `database_unavailable` |

### Worker findings (2026-11-30)

Deferred worker findings, fixed on branch `claude/worker-findings-c0739a` (cold reviewed; fix rounds 1 and 2 applied: see the rows "Fix round 1" and "Fix round 2"). No migration.

| Change | Why |
|---|---|
| Shutdown: after the grace the guard cancels every job, then again each `ingest_lease_s` while one is still not done (`shutdown_job_recancelled`), except a job fenced as lost (the heartbeat re-cancels those). A cancelled bundle does the same instead of an unbounded `gather`. The scheduler runs a tick (and `--once`'s inline maintenance) as a task it can cancel: after `stop`, a tick gets `ingest_shutdown_grace_s`, the maintenance none, then they are cancelled (not an error); `--once` starts no inline maintenance once stopped | A job whose close swallowed the first cancel, or a tick stuck in the database, held the process after SIGTERM until the supervisor's SIGKILL |
| A unit of work that commits after renewing the lease (`store.renew_gated_lease` returns the `time.monotonic()` taken before the UPDATE when it matched; `sql_unit_of_work` calls the `LEASE_RENEWED` observer, a ContextVar, after the commit with the age) moves the job's `proven` time; a commit without a renewal does not. The heartbeat never moves `proven` back. `health.last_ok` is untouched | A job whose pages kept committing (each renewing the lease) while heartbeats failed was fenced with a lease younger than `ingest_lease_s` and lost an attempt (the "known" item of round 4) |
| `_defer` retries once after a failure (`job_defer_retried`, WARNING, no traceback); a second failure is `job_crashed` as before | A blip on the requeue left a deferred job `running` until its lease expired, costing an attempt. Safe: `defer` is owner-fenced and needs status `running`, so the retry after an applied first try matches nothing |
| A refill that keeps failing: repeats stay WARNING (`repeat=true`, now with `failing_for_s`), but an ERROR with a traceback again each `REFILL_ALERT_S` (15 min) | A long outage was visible once, at the start |
| Fix round 1: the release after a cancel is a task of its own, bounded to half a lease, logs its own failure and is awaited to its end even if re-cancelled; a bundle's wind-down forwards a second cancel to its jobs (skipping lost ones while the heartbeat lives), waits for beat/guard with `asyncio.wait` (an outer cancel is not swallowed), and a refill starts its fresh jobs before handing duplicates back. The scheduler treats only a task it cancelled for stop as stopped (any outcome), propagates any other cancel, re-cancels each lease, starts no maintenance once stop is set | A re-cancel orphaned a release (a stuck job row, a leaked raw error); a stray cancel made `--once` succeed; worst-case exit after SIGTERM = grace + one lease + half a lease, plus the driver's drain |
| Fix round 2: `cancel_and_wait` (`cancelling.py`) cancels tasks and waits for them to the end, re-cancelling each `ingest_lease_s` and forwarding an outer cancel; it winds down the bundle's heartbeat and guard and the scheduler's tick and maintenance. The heartbeat, refill, duplicate hand-back and slot leave when a cancel surfaced as an error (`task.cancelling()`); a helper that died of an exception is logged (`bundle_helper_crashed`). `Worker.run` owns its slot tasks: when one fails or is cancelled it cancels the others and waits for all before the pool closes, then raises. The release after a cancel is cancelled again each lease past its bound. The guard leaves a lost job to the heartbeat only while that is alive. The scheduler retrieves a finished tick's exception even when its caller is cancelled | An unrenewable cancel left the heartbeat looping (the slot dead, SIGTERM never exiting); with concurrency > 1 the pool closed (and the engine was disposed) while a sibling's job ran; a raw error text could reach asyncio's handler; a lost job with a dead heartbeat was cancelled by nobody |
| Fix round 3 (H1, H2): `_release_after_cancel` re-cancels its release against an absolute deadline (`ingest_lease_s` after the last cancel it sent) that a cancel of the waiter never moves; `_wind_down` sends one cancel per event (its own timer, restarted at a full lease after any pass, or a forwarded outer cancel) and logs `shutdown_job_recancelled` for each pass at least half a lease after the last warned one, whoever triggered it | The guard, wind-down and slot loop re-cancel on the same period and restarted both timers, so a release that swallowed its timeout's cancel held shutdown for ever, and a cancelled `run()` never logged `shutdown_job_recancelled` |
| `_deferrals` holds `_Deferral(count, deferred_s, last, delay)`; at each deferral `deferred_s += min(now - last, previous delay)`; `job_deferred` is ERROR when `deferred_s` > `DEFER_ALERT_S` | The total was `now - first`, so a job paused for hours and deferred again logged "deferred over an hour" |
| `proven[job]` is dropped when the job ends; the first bundle's proof time is the clock taken before `claim_bundle` (`run_bundle(..., claimed_at=)`) | The map grew with every refilled job of a long bundle; a slow claim postponed the first proof past the lease start |
| `claim_bundle`, the refill claim and `_release_duplicate` are bounded to `ingest_lease_s / 2` (a heartbeat is at most a third of a lease, so what a claim took still gets a renewal before it lapses): a timeout is the existing `claim_failed` / `job_release_failed` path | A hung claim stalled a slot (or a bundle's loop, so neither stop nor the refill gate was reached). A claim that had committed waits for its lease and costs an attempt, like any lost acknowledgement |
| `shadow_detach_handled_elsewhere` adds `sqlstate` (null when the error has none); tests pin it and `shadow_job_purged`'s `previous_state` (only when a concurrent purger moved the job). The worker docstring and README say a lost-then-abandoned row is reclaimed "once its lease has expired", and list the missing worker and purge events | Consistent, value-free events; accuracy |
