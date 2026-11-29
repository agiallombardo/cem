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

## Run one script by hand

Each script expects a fresh database with the schema loaded and a UTC, `ISO, MDY` session (the schema refuses
writes from any other time zone or DateStyle):

```
createdb cem_t
psql -d cem_t -c "ALTER DATABASE cem_t SET timezone = 'UTC'" -c "ALTER DATABASE cem_t SET datestyle = 'ISO, MDY'"
psql -d cem_t -v ON_ERROR_STOP=1 -X -q -f docs/superpowers/specs/2026-11-27-cem-schema-draft.sql
psql -d cem_t -X -q -A -P null=NULL -P footer=off -f - < tests/schema/smoke3.sql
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
   with the unit separator (0x1f) as field separator, so a `|` in a data column cannot shift the columns.
5. At least one such result set exists.

Expected failures (a guard refusing a statement) are asserted too: the script runs the statement through
`pg_temp.err()` and an `ok_*` column compares the result to the expected refusal (SQLSTATE and message prefix; never
`IS NOT NULL`, which would accept any error). `err()` always rolls the statement back, so a "nothing changed"
check after it proves nothing; such results are plain listings, not `ok_*` columns. A guard that stops raising
turns its column to `f`. Result sets without an `ok_*` column are listings for a human to read; they do not decide
pass or fail. Every boolean assertion is named `ok_*`, otherwise the runner would not see it.

## Scripts

`run_all.sh` runs the five scripts first, then every `round5_*.sql`, then every `round6_*.sql`, then every `round7_*.sql` (a script
named like these is picked up without a change to the runner).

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
| `round7_guards.sql` | F2 advisory customer lock (rename not blocked, no two-loader deadlock, mark/link and mark/re-parent in both orders, mark READ COMMITTED only), F6 xref audit on demotion, F7 merge keeps no unconfirmable proposal, F8 share tolerance and feed-health backfills | yes |
| `round7_queue.sql` | F4 key moves queue both tickets and ticket_id / alert_id changes refused, F5 queue rows immutable except marking processed, F7 whole-chain delete and no-equality column types, F8 empty statements return at once | no |
| `round5_queue.sql` | E2, E3, B3, P3, R5, B10, P4: the summary rebuild queue and its claim | yes |

dblink: `round5_misc.sql`, `round5_paths.sql` and `round5_queue.sql` run `CREATE EXTENSION IF NOT EXISTS dblink` in
their own test database (never in the schema file) and open a second session with `dblink_connect` to test what
one transaction does or does not see of another's rows. This needs: the dblink extension installed on the server
(the contrib package; the official postgres image has it), a role allowed to create it (dblink is not a trusted
extension, so a superuser), and a second connection to the same database that needs no password from the server
itself (the connection string is `dbname=<db> user=<role>` with no host: a local socket with `trust`, or `peer` for
the server's own OS user). Without these the three scripts fail, and the run fails.

No script depends on the calendar year or day: years are taken from `core.utc_today()`, and the dates that
decide a status (`smoke3.sql` T7, the `round5_paths.sql` and `round5_queue.sql` queue days) are relative to it.
