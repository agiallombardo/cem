# Cold review of round 5 (commit 9519755)

Date: 2026-11-30. Branch `feat/api-ingest-framework`, [PR 4](https://github.com/agiallombardo/cem/pull/4).
Range: `aaad20f..9519755` (38 files). Six independent Opus reviewers, one per axis, each reading the whole diff.

**Verdict: fix-first.** No Critical findings, 6 Important, 23 Minor (duplicates merged). Nothing in this document has been fixed: the owner asked for the findings to be documented only. No Ship is recorded for 9519755.

**Status (2026-11-30):** R5-1 to R5-6 and the 23 minors are fixed and committed on branch `fix/round-5-findings` (`fa9242f`). The text of this document below is kept as the record of what was found, and was not edited. Also fixed there from the deferred lists: a hung heartbeat, the heartbeat of a lost job, a failure after the response started, duplicate, non-ASCII and typo API keys, a broken pipe, an empty `start_watermark`, and the integration-database text. For R5-4 the scheduler event, the `held_off` count and the documentation were added, but no `next_retry_at` field. That work was then cold reviewed once (verdict fix-first); its findings are being fixed.

| Axis | Verdict |
|---|---|
| Security | clean (minors only) |
| Performance | concerns |
| Regression | concerns |
| Bug | concerns |
| API / CLI usability | concerns |
| Edge cases | concerns |

Evidence labels: **reproduced** = a reviewer ran it; **read** = found by reading, not run. The reviewers ran the unit tests (664 passed) but no integration tests, because they may not use a database. The full suite (926 tests, PostgreSQL 17) was run separately by the main session on the same code and passed.

## Were the 15 round-5 targets fixed?

| Result | Findings |
|---|---|
| Fixed | G1, G2, G4, G5, G6, G7, G8, G9, G10, G11, G12, G13, G15 |
| Partly fixed | G3 (see R5-3), G14 (see R5-1) |

## Important findings

### R5-1. Example loader: one far-future item makes every later run lose changes
- **Where:** `src/cem/ingestion/sources/example_http.py:163,177,184`. Found by: bug and edge-case reviewers. **Reproduced.**
- **What happens:** an item dated far ahead (for example 2099) is clamped to fetch time + 5 minutes and still moves the watermark. It matches every later `updated_since`, so every run moves the cursor 5 minutes past its own fetch. Changes stamped in those 5 minutes are never fetched, and the runner applies no overlap.
- **Effect:** silent, permanent data loss in the template that real loaders copy. With 5-minute runs, 0 of 12 changes loaded over 6 runs, with no error. With hourly runs about 8% of changes are lost.
- **Wrongly documented as correct** in the module docstring, README, spec section 15 and `tests/unit/test_example_http.py` (`test_a_far_future_item_does_not_push_the_watermark_past_fetch_time`). The cap came from the fix brief, which specified it.
- **Fix:** do not clamp. An item later than the cap must not move the watermark at all; still load the record. Take the clock before the request. Change the test to expect an unchanged watermark, add a two-run test, and correct the three texts.

### R5-2. The database TLS instructions are wrong
- **Where:** `README.md:54-61`, `.env.example:10-20`, `src/cem/config.py:220-223`. Raised by five of the six reviewers (all but performance). **Reproduced** by four of them against the bundled libpq 18.
- **What happens:** the text says `sslrootcert` is needed only for a CA outside the system trust store. libpq does not use the system store by default: without `sslrootcert` it needs `~/.postgresql/root.crt`. `verify-ca` with `sslrootcert=system` is refused by libpq.
- **Effect:** following the README, startup passes and then every connection fails with `database_unavailable: OperationalError` (exit 3, "retry later"), with nothing pointing at the certificate. It fails closed, so it is not a security hole. It would hit the first non-dev deploy.
- **Fix:** say `sslrootcert` is always needed: `sslrootcert=system` (with `verify-full` only, libpq 16+) for a public CA, or a CA file. Say `verify-ca` is for a private CA. Ideally check for it at startup, and note under exit codes that TLS failures also exit 3.

### R5-3. Feed health still reads every failed load a feed has ever had
- **Where:** `migrations/sql/0003_stopped_runs.sql`, `v_feed_health`, the `cf` lateral. Found by: performance (the open part of G3). **Read**, not EXPLAINed.
- **What happens:** `ls.started_at IS NULL OR b.started_at > ls.started_at` cannot be an index condition, so the new failed-load index serves only its prefix.
- **Effect:** cost still grows forever on `/feeds/health`, `/feeds/late` and feed pause/resume. `test_v_feed_health_laterals_use_an_index_on_load_batch` misses it: it only checks that the index names appear somewhere.
- **Fix:** `b.started_at > COALESCE(ls.started_at, '-infinity'::timestamptz)` (0003 is undeployed), and assert the index condition in the test.

### R5-4. A feed waiting after a failure is not visible anywhere
- **Where:** `src/cem/ingestion/scheduler.py:206-232`, `scheduling.py` (`retry_hold_s`, `is_due`), feed-health and ingest-status schemas. Found by: usability. **Read.**
- **Effect:** for up to an hour an operator sees a late feed, no queued job and `enqueued=0`, which looks like a dead scheduler. After a cancel, not even a failure shows.
- **Fix:** add `held_off` to `scheduler_tick`, log one `feed_held_off` event when a feed enters the hold, ideally expose `next_retry_at`, and document that `cem ingest start` bypasses it.

### R5-5. A failed 0003 validation cannot be diagnosed
- **Where:** `migrations/versions/0003_stopped_runs.py:38-42,89-90`, `README.md:461-467`, `src/cem/cli.py:800-811`. Found by: usability (Important) and regression (Minor). **Read.**
- **Effect:** this is the one upgrade step expected to fail on real data. The CLI prints only `database_error: IntegrityError`, not which check failed, and leaves the new checks enforced with Alembic still at 0002. The README gives no query and no remedy.
- **Fix:** document a pre-flight query: `SELECT load_batch_id, status, started_at, finished_at FROM landing.load_batch WHERE (status='running') <> (finished_at IS NULL) OR finished_at < started_at`. Print the SQLSTATE and constraint name. State that every `load_batch` writer must satisfy both checks once the file commits.

### R5-6. A wrong but parseable database URL passes startup and then fails obscurely
- **Where:** `src/cem/config.py:195-203`, `src/cem/cli.py:275-283,805-811`, `migrations/env.py:19-25`, `src/cem/main.py:80-85`. Found by: usability. **Reproduced** with `postgres://`, `mysql://`, `sqlite://` and `postgresql+asyncpg://`.
- **Effect:** messages such as `database_error: NoSuchModuleError` (exit 1) never name `CEM_DATABASE_URL`, although the README promises exit 2 for bad configuration. The specific texts in `env.py` are never shown.
- **Fix:** require the `postgresql+psycopg` driver and a host in the validator, with a fixed message; raise `CommandError` in `env.py`; name the setting in `startup_failed`.

## Minor findings from this review

**Configuration and database URL**
1. `config.py:194-203`, `README.md:59-60`: a password with an unescaped `@` and no `:` after it is accepted. Part of the password becomes the hostname, and running `alembic` directly prints it (reproduced). `cem ingest status` did not print it. Refuse `@` in the host or database name.
2. `config.py:217-219`: a repeated `sslmode` is accepted because the comment assumes libpq uses the last one. It receives an invalid value, and every connection fails (reproduced by security). Refuse a repeated parameter.
3. `config.py:202`: the malformed-URL message repeats the setting name and does not mention percent-encoding.
4. `migrations/env.py:18`, `README.md:468-469`: `alembic stamp` outside dev prints a raw validation traceback. No value leaks (reproduced).
5. `README.md:53-54`: "every `cem` command refuses to start" is not true of `cem ingest list` (reproduced).
6. `pyproject.toml:8`: `fastapi>=0.115` allows versions without `Depends(scope=...)`. The floor should be 0.121 (from the changelog, not run).

**Example loader**
7. `example_http.py:68-70`: the list of credential-like query parameters misses `code`, `client_secret`, `signature`, `subscription-key` and `x-api-key`, and now matters because the query string is kept.

**Merge logging**
8. `jobs.py:106-112`: `LEAST(not_before, now())` can report a change for a pure no-op when the merging transaction began first, writing a merge row (possibly attributed to `scheduler`). Raised by bug and edge cases (read).
9. `service.py:328-332`, `api/v1/ingest.py`: the merge audit event is not linked to the request's wide event.
10. `cli.py:445`, `service.py:333`: the merging caller is not told which fields changed.
11. `README.md:77,182-186,267-273,313-314`: merge rows, `changed_fields` and the new CLI column are only partly documented.

**Input checks**
12. `schemas/types.py:39-49`: the control-character scan runs before the length limit on optional fields; 10 MB takes about 0.4 s on the event loop (measured). No request-body cap was found. Use a compiled regex and put the limit inside the type.
13. `schemas/types.py:38-49`, `schemas/ingest.py:223-229`: callers see only `value_error`, not which rule failed; the OpenAPI text does not describe it.
14. `cli.py` start, parity, feed-pause and feed-resume: the control-character rule covers only the API. Invalid UTF-8 arguments likely end as exit 1 instead of 2 (read).
15. `README.md:130-131` against `:139`: two different error codes are documented for a bad cursor.
16. `schemas/types.py:36`: "10 years" is 3650 days, two or three days short of 10 calendar years (reproduced).

**Hashing**
17. `hashing.py:50-54` against its docstring: a value with more than 1000 trailing decimal places is refused, which the docstring does not say; the stated text limit is too low (reproduced).

**Migrations and database**
18. `store.py:81`, `jobs.py:192,256,265`: a backward database clock step between start and finish now breaks `load_batch_check1`; it heals when the clock catches up. Use `GREATEST(clock_timestamp(), started_at)`.
19. `0003_stopped_runs.py:38-42`: three separate VALIDATEs scan the table three times; one statement would scan once.
20. `jobs.py:63-65` and spec section 15: the hold-off probe is not bounded by 16 rows when a feed has many backfill, shadow or parity jobs. The test forces the plan and inserts only delta jobs.

**Documentation**
21. `README.md:317-319`: `unexpected_error` (exit 1) is not listed among the exit codes.
22. `README.md:461-467`: the 0003 step is one long, hard-to-scan sentence.
23. `.env.example` and README should say that exit 3 also covers TLS verification failures.

Also reported as minor, already covered above: the TLS text (security and bug, see R5-2) and the 0003 pre-flight query (regression, see R5-5).

## Still open from earlier reviews

These were reported before round 5 and were not in its 15 targets. They have **not** been rechecked against 9519755 unless a line says so.

**Worker (round 4)**
- If heartbeats fail for a whole lease while page commits still succeed, a busy job can be fenced and lose an attempt. The spec's "a whole lease old by construction" is wrong.
- A hung heartbeat suspends the refill for that slot, and nothing is logged.
- A long refill failure logs at error level only once.
- A job already fenced as lost is still heartbeated while it unwinds.
- A job paused for hours and then deferred again can log a false "deferred over an hour" error.
- The per-job lease-proof map grows for the life of a bundle; the first bundle's proof time is taken slightly late.
- README and docstring say abandoned rows are reclaimed "at once"; they wait for the lease to expire. The spec's round-2 deferral row is out of date. The operator event list in the README is incomplete.
- The changed purge events have no test assertions, and the detach event logs only the wrapper error type.

**Parity, purge and queue (rounds 1-3)**
- Resuming a named-map parity run counts a whole side in one transaction; that path also reads the right side twice.
- The scheduler's next unnamed purge call walks dead index entries of runs it already drained.
- A lost commit acknowledgement on a deferral is handled as a crash.
- The job-list EXPLAIN test disables join types and so can hide a bad plan.
- Deferral counts are per worker process (owner accepted).

**Coverage pass (aaad20f), minors**
- Security: the API connects as the schema owner; manual purges and `ingest run` record no operator; an overlong rejected key is stored in full; error messages echo caller input although the API says they do not; the log-leak tests have gaps; parity hashes are unsalted and readable with a read key.
- Performance: duplicated traceback work and slow redaction patterns in `logging.py`; a connection is checked out before parameter validation; customer lookup is linear in the hub; rejected rows are never cleaned up.
- Bug and edge cases: two apps may share a secret; a scope typo becomes a silently useless key; non-ASCII secrets never match; a broken pipe is reported as a database outage; `*_status` fields are redacted by mistake; the redaction-failure line cannot be correlated; a client-supplied key name is echoed in a 422; malformed JSON is refused before authentication; a failure after the response started is logged as a success; non-string dict keys hash like strings; the parity oracle misses one kind of non-one-to-one map; a failed source import hides the real error on retry; an empty `start_watermark` means a full reload; a failed backfill chunk marks a healthy feed as failing.
- Regression: `job_retry` logs a raw datetime; the README and `.env.example` describe the integration-test database wrongly; two stale comments.

**Not verified at all**
- The coverage pass was not repeated for the usability axis on files it had not read.
- `main`'s own files were not re-reviewed on this branch.
- No query plan in R5-3 or the hold-off probe was checked on realistic data.

## Waiting on a decision or another session
- May the diffs of failed parity runs be deleted? They are kept forever for now.
- Migration 0007 waits for the schema session's final revision 10 change list. 0003 now adds the two `load_batch` checks, so 0007 must leave them out.
