# Schema regression scripts

SQL scripts that exercise the CEM hub schema in
`docs/superpowers/specs/2026-11-27-cem-schema-draft.sql` (PostgreSQL 17). They run against a database built
from that file; nothing else is needed (no fixture file: each script builds the rows it uses, and the
round scripts rebuild a small fixture inline at the top of each item and roll it back).

## Run everything

```
tests/schema/run_all.sh                                          # psql on PATH, PG* environment variables
tests/schema/run_all.sh podman exec -i dbarch-pgtest psql -U postgres   # any psql command prefix
```

For every script `run_all.sh` creates a fresh database (`<prefix>_<script>_<pid>`, default prefix
`cem_schema_test`, override with `CEM_TEST_DB_PREFIX`), sets the database defaults `timezone = 'UTC'` and
`datestyle = 'ISO, MDY'`, checks that a new session really has both, applies the schema file with
`ON_ERROR_STOP`, runs the script, and drops the database again (`CEM_KEEP_DB=1` keeps it). It also exports
`PGTZ=UTC` and `PGDATESTYLE='ISO, MDY'` so a value in the caller's environment cannot override the database
defaults (a psql run through `podman exec` does not see the exports; the session check covers that case). The
connecting role needs `CREATE DATABASE` and `CREATE EXTENSION`. It runs under bash 3.2 (macOS `/bin/bash`), exits
non-zero when any script fails and prints `ALL PASSED` only when every script passed. The scripts are fed with
`psql -f -`, so psql's own messages carry a `psql:<stdin>:<line>:` prefix.

## Example seed data

The baseline and the draft seed only the lookup rows that fit any installation (CEM is a framework). A script that uses
rows of the example seed pack, `seeds/example/*.sql` (units and their conversions, cost categories, team functions), says
so in its first line, `-- needs: example-seeds`; `run_all.sh` then applies the whole pack to that script's test database
(from the draft or from the migrated template), as `cem db seed example` does, before the script runs. The others run on
the bare baseline. A script that relies on a default (`core.offering.default_unit_code` is `each`) says so.

## Run against a migrated database

The same scripts also run against a database built by the Alembic migrations (0001 to head), to show that the
migrations converge to the draft:

```
CEM_TEST_DATABASE_URL=postgresql+psycopg://postgres@127.0.0.1:5432/postgres \
  tests/schema/run_migrated.sh podman exec -i dbarch-pgtest psql -U postgres
```

`run_migrated.sh` creates a uniquely named template database on the server, upgrades it to head with Alembic (the
URL goes through `set_main_option('sqlalchemy.url')`, as `tests/integration/conftest.py` does), runs `run_all.sh`
with `CEM_TEMPLATE_DB` set and drops the template at the end, also on failure. `CEM_TEST_DATABASE_URL` and the psql
command prefix must name the same server. In this mode `run_all.sh` creates every test database with
`TEMPLATE "<name>"` instead of an empty one and does not apply the schema file. The rules under "What pass means"
are the same: a migrated database has to pass every script unchanged. `make test-schema` and
`make test-schema-migrated` call the two runners (psql command in `PSQL`, see the Makefile).

A migrated database differs from the draft in a few deliberate places, all listed in section 5.1 of the design: the
ingest tables and their functions, the `load_batch` indexes of 0003, the `COALESCE` form of `v_feed_health`,
`v_partition_horizon`'s RANGE filter, the last position of `summary.rebuild_queue.queued_xid`. The scripts allow for the ones that matter:
`round4_regression.sql` expects `core.analyze_partitioned_parents()` to return 5 plus `landing.shadow_record` when that
table exists, and `round5_paths.sql` lists `landing.empty_payload_hash` (inlined on purpose by 0004) among the
unpinned SQL functions. `smoke4.sql` needs no allowance: `v_partition_horizon` lists the five RANGE tables in both.

## Run one script by hand

Each script expects a fresh database with the schema loaded and a UTC, `ISO, MDY` session (the schema refuses
writes from any other time zone or DateStyle):

```
createdb cem_t
psql -d cem_t -c "ALTER DATABASE cem_t SET timezone = 'UTC'" -c "ALTER DATABASE cem_t SET datestyle = 'ISO, MDY'"
psql -d cem_t -v ON_ERROR_STOP=1 -X -q -f docs/superpowers/specs/2026-11-27-cem-schema-draft.sql
psql -d cem_t -X -q -A -P null=NULL -f - < tests/schema/smoke3.sql
```

Use a new database per script: the scripts reuse the same business keys, so a second script in the same database
collides with the first. Order is free because every script gets its own database.

## What "pass" means

`run_all.sh` passes a script only when all of these hold; any one failing prints the reason and fails the run:

1. `psql` exits with status 0.
2. The output holds no `ERROR:` or `FATAL:` line, no psql message (`invalid command`, `unterminated quoted
   string`, `no rows returned for \gset`, `invalid variable name`, a lost connection), and no `NOTICE:  FAIL` line
   (`feed_test.sql` reports some checks as notices). The scripts raise their expected errors inside
   `pg_temp.err()`, so any error that reaches the output is unexpected.
3. The last line of the output is `END_OF_SCRIPT`. Every script ends with `\echo END_OF_SCRIPT`, so a script that
   died, was killed or was cut off half way cannot pass, whatever it printed before.
4. Every result set that has an `ok_*` column has at least one row (a header with no row fails: an assertion over
   an emptied view must not pass), and every `ok_*` cell is `t`. `f` and NULL both fail. The output is parsed
   with the unit separator (0x1f) as field separator, so a `|` in a data column cannot shift the columns. The
   row-count footer (`(N rows)`) is left on: it closes each result set, the runner rebuilds each row from the
   header's field count (so a newline inside a cell cannot end the set early and hide the rows after it), and the
   number of rows it read must equal N. A script must therefore not run `\pset footer off`.
5. At least one such result set exists.
6. The number of such result sets equals the count recorded for the script in `expected_sets.txt`.
7. Nothing on psql's standard error (kept in its own file, apart from the output of rules 2 to 4) is an error, a
   failed check or a psql message.

Expected failures (a guard refusing a statement) are asserted too: the script runs the statement through
`pg_temp.err()` and an `ok_*` column compares the result to the expected refusal (SQLSTATE and message prefix; never
`IS NOT NULL`, which would accept any error). `err()` always rolls the statement back, so a "nothing changed"
check after it proves nothing; such results are plain listings, not `ok_*` columns. A guard that stops raising
turns its column to `f`. Result sets without an `ok_*` column are listings for a human to read; they do not decide
pass or fail. Every boolean assertion is named `ok_*`, otherwise the runner would not see it.

## Scripts

`run_all.sh` runs the five scripts first, then every `round5_*.sql`, then every `round6_*.sql`, then every `round7_*.sql`, then every `round8_*.sql` (a script
named like these is picked up without a change to the runner). There are 19 scripts in all.

| script | covers | needs dblink |
| --- | --- | --- |
| `smoke3.sql` | loops, merges, deals, tickets, alerts, partitions, money, overage on one connected data set | no |
| `smoke4.sql` | review list after a steward override, old mode refused, non-UTC session refused | no |
| `feed_test.sql` | feed health states, run-per-day view, feed constraints, UTC guard on the landing tables | no |
| `round3_regression.sql` | items C1-C5, I1-I15, M1-M3, each in its own rolled-back transaction | no |
| `round4_regression.sql` | items S1-S7, Q2-Q5, X1-X2, each in its own rolled-back transaction | no |
| `round5_cutover.sql` | cut-over windows: the maintained window table, drift view, refresh, effective ticket and alert | no |
| `round5_deals.sql` | E14, B5, B6, B7: lines that end before they start, unattached add-ons, mismatch from a line end, the "1 means not stated" rule | no |
| `round5_guards.sql` | S2-S6, E1, E7, E13: cost and merge guards, link status one way, TRUNCATE refusals, URL checks, audit, merges, Salesforce id matching, chain propagation | no |
| `round5_misc.sql` | E5 two sessions in the share check, E6 load_batch, E8-E12, E15, B8, P5 | yes |
| `round5_paths.sql` | S1 pinned function search paths and the planted-function attack, the queue key by transaction id, alert triggers on partitions | yes |
| `round5_queue.sql` | E2, E3, B3, P3, R5, B10, P4: the summary rebuild queue and its claim | yes |
| `round6_cutover.sql` | N3 first cut-over row race in both orders, P8 no wait on another open transaction and one refresh per transaction, P7 day rebuild queued per changed identity, P9 windows for every identity of a covered customer, S8 a direct write to the window table as a non-superuser role (the script creates and drops the role) and the drift view | yes |
| `round6_feeds.sql` | the two rules of the stopped status: a `stopped` run is neither a success nor a failure (and needs a finish time), a backfill is never the feed's last success; a success needs a finish time; audit of measure definitions and manual references | no |
| `round6_guards.sql` | S1b inlined functions free of implicit casts, S6b audit on insert, S7 merge mark against a pending link, S10 lock classes and timeouts, N4 merge with an open proposal on the survivor, E16 TRUNCATE, share check isolation level, `finished_at`, merged customers in the issue view | yes |
| `round6_queue.sql` | N1, N2, N5, N6, N7, S9, P10 purge, the status-only exception (P3), a new column covered by default, old and new identity, direct partition writes and partition-moving updates, the claim and the monitor | yes |
| `round7_cutover.sql` | F1 what a transaction touched is recorded and only those families are refreshed at commit (lock classes, no lock timeout on the commit path, 180-transaction randomized equivalence with a full recompute, concurrent committers), F3 a per-customer row that changes the set of system pairs queues the whole entity, F5 request rows never updated, F7 a chain with a changed identity is queued whole | yes |
| `round7_guards.sql` | F2 customer row locks (FOR KEY SHARE by links, FOR UPDATE by the mark; rename not blocked, no two-loader deadlock, mark/link and mark/re-parent in both orders, mark READ COMMITTED only), F6 xref audit on demotion, F7 merge keeps no unconfirmable proposal, F8 share tolerance and feed-health backfills | yes |
| `round7_queue.sql` | F4 key moves queue both tickets and ticket_id / alert_id changes refused, F5 queue rows immutable except marking processed, F7 whole-chain delete and no-equality column types, F8 empty statements return at once | no |
| `round8_fixes.sql` | G1 the commit-time refresh fires once per transaction however many customers it touched, G2 no advisory lock per customer or parent (20,000 proposals and 20,000 children in one statement; the F2 properties re-proved), G3 the scoped refresh of 90 families beats the full recompute, G4 one big family is cheap and the rewritten window view equals the old one on a random hierarchy, G5 the old root of a re-parented or merged family is locked (three races), G6 the pair-set decisions run under the one edit lock of `core.source_cutover` (class CEM4, key 0; both reviewers' cases, and since the V round writers of different pairs wait too), G7 merge_customer and proposals in both directions, G8 comparable types, G9 `deal_quantity` under a planted search path, H1 a change of a cut-over row outside READ COMMITTED is refused (insert, delete; zero-row statements pass), H2 reversed by the V-round owner decision: date moves of one pair wait for each other and an update takes the one lock, H3 a transaction that records nothing arms nothing, H5 the scoped-refresh key threshold, L1 a re-point (legacy, successor, entity) waits for an edit of the old pair and takes the one lock (two-session race against a delete), L2 and M3 every update of a cut-over row that matches a row, whatever column it sets (a `note` too), is refused outside READ COMMITTED while a zero-row update passes, L4c the exact 100-key (scoped) and 101-key (full) boundary, M1 the id of a cut-over row cannot change (`= DEFAULT` skipped the statement triggers), M2 races of a re-point against a delete for health-finding, measure, ticket and alert rows (lock set: the one lock), M5 two re-points of ticket rows in opposite orders do not deadlock, V1 the `summary.day_state` read runs after the lock wait (a day that completes or is backfilled during the wait; the row version a waiting update or delete sees), V2 a re-point against a multi-row delete does not deadlock in either order and two examples of the deadlock rule in design item 55 (a row lock before an edit, `CEM2` before an edit) are detected (only these two examples are tested), V3 the lock is held before every row trigger on every path (plain DML, MERGE, ON CONFLICT DO UPDATE, CTEs), what a changed row records, no foreign-key action or function writes the table, refusals of MERGE, ON CONFLICT and id changes outside READ COMMITTED for every entity, V4 the update trigger's FULL JOIN is timed (10,000 rows after 20 small updates), and a race of the last two deletes of a pair for every entity | yes |

dblink: `round5_misc.sql`, `round5_paths.sql`, `round5_queue.sql`, `round6_cutover.sql`, `round6_guards.sql`,
`round6_queue.sql`, `round7_cutover.sql`, `round7_guards.sql` and `round8_fixes.sql` (the full list is `grep -l dblink *.sql`) run
`CREATE EXTENSION IF NOT EXISTS dblink` in their own test database (never in the schema file) and open a second session
with `dblink_connect` to test what one transaction does or does not see of another's rows. This needs: the dblink
extension installed on the server (the contrib package; the official postgres image has it), a role allowed to create
it (dblink is not a trusted extension, so a superuser), and a second connection to the same database that needs no
password from the server itself (the connection string is `dbname=<db> user=<role>` with no host: a local socket with
`trust`, or `peer` for the server's own OS user). Without these the nine scripts fail, and the run fails.
`round6_cutover.sql` also needs a role that may `CREATE ROLE`: it creates a non-superuser role (named after the database), writes to the window
table as that role and drops it again. `round8_fixes.sql` loads 20,000 rows through the customer and link guards (a minute or so in all) and
asserts the server's `max_locks_per_transaction` is 64 or less, because the point of its G2 items is that no per-customer lock exists. The V-round sections need the second session to wait for the edit lock, so they take a few seconds of real sleeping (the whole script takes several minutes).

No script depends on the calendar year or day: years are taken from `core.utc_today()`, and the dates that
decide a status (`smoke3.sql` T7, the `round5_paths.sql` and `round5_queue.sql` queue days) are relative to it.

## Known limitations of the test runner and of the tests (documented, not fixed)

- **The runner could leave a result set uncounted (W5), fixed.** `run_all.sh` used to merge psql's standard error into its
  standard output, so an interleaved `psql:` fragment could be glued to a result header and the whole set was silently
  not counted (totals of 963 instead of 964, 278 to 279 instead of 280 for `round8_fixes.sql`). Now standard output and
  standard error go to separate files (stderr is scanned for errors, failed checks and psql messages) and the number of
  `ok_*` result sets of each script must equal the count in `expected_sets.txt`; a script without a recorded count fails
  too. When a script gains or loses an `ok_*` result set, re-record on a verified-good tree:
  `CEM_RECORD_SETS=1 tests/schema/run_all.sh <psql command>` (it rewrites the file only when every script passed; review the
  diff). The counts are the same for the draft and for a migrated database. Remaining limit: the count proves that
  no set vanished, not that a set which should not exist is absent from a script that lost one and gained another.
- **A timing assertion (W3), loosened.** `ok_v4_a_10000_row_date_move_after_twenty_small_updates_takes_under_2500_ms`
  in `round8_fixes.sql` is a wall-clock limit (measured 325 to 395 ms on an idle server; it was 1,500 ms, about 1.3 times
  headroom on a busy one, and is now 2,500 ms for shared CI runners). Still a timing check: re-run it alone if it fails under load.
- **A load-dependent assertion (W4), fixed.** `ok_v2_limit2_s1_holds_cem2_exclusive` waited 1 s (the default of `pg_temp.q`)
  for a full refresh and failed in 4 of 16 parallel runs and on a slow CI runner. Limit 2's refresh and edit now wait up to 60 s.
- **Deadlock cases (W1).** Only the row lock and `CEM2` examples of the rule are tested; the rule and its other examples are
  in design item 55 (limits 3 and 4).
