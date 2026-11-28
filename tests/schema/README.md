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
`cem_schema_test`, override with `CEM_TEST_DB_PREFIX`), sets the database default time zone to UTC, applies the
schema file with `ON_ERROR_STOP`, runs the script, and drops the database again (`CEM_KEEP_DB=1` keeps it).
The connecting role needs `CREATE DATABASE` and `CREATE EXTENSION`. It exits non-zero when any script fails.

## Run one script by hand

Each script expects a fresh database with the schema loaded and a UTC session (the schema refuses writes
from any other time zone):

```
createdb cem_t && psql -d cem_t -c "ALTER DATABASE cem_t SET timezone = 'UTC'"
psql -d cem_t -v ON_ERROR_STOP=1 -X -q -f docs/superpowers/specs/2026-11-27-cem-schema-draft.sql
psql -d cem_t -X -q < tests/schema/smoke3.sql
```

Feed the script on stdin (as above) rather than with `-f`, and use a new database per script: the scripts
reuse the same business keys, so a second script in the same database collides with the first.

Order is free because every script gets its own database; the usual order is `smoke3`, `smoke4`,
`feed_test`, `round3_regression`, `round4_regression`. Further `round5_*.sql` scripts sit alongside and are
run last by `run_all.sh` when present.

## What "pass" means

* Every `ok_*` column in the output is `t` (never `f` and never NULL). Expected failures (a guard refusing a
  statement) are asserted too: the script runs the statement through `pg_temp.err()`, which returns the
  SQLSTATE and message of the error, and an `ok_*` column compares that to the expected refusal. A guard that
  stops raising turns its column to `f`.
* No `ERROR:` line appears in the output. The scripts raise their expected errors inside `pg_temp.err()`,
  so any error that reaches the output is unexpected.
* No `NOTICE:  FAIL` line appears (`feed_test.sql` reports some checks as notices).
* The result sets that are not `ok_*` columns are listings for a human to read; they do not decide pass or fail.

`run_all.sh` checks the first two rules and the notice rule from the output and prints one line per script.

## Scripts

| script | covers |
| --- | --- |
| `smoke3.sql` | loops, merges, deals, tickets, alerts, partitions, money, overage on one connected data set |
| `smoke4.sql` | review list after a steward override, old mode refused, non-UTC session refused |
| `feed_test.sql` | feed health states, run-per-day view, feed constraints, UTC guard on the landing tables |
| `round3_regression.sql` | items C1-C5, I1-I15, M1-M3, each in its own rolled-back transaction |
| `round4_regression.sql` | items S1-S7, Q2-Q5, X1-X2, each in its own rolled-back transaction |

No script depends on the calendar year: years are taken from `core.utc_today()` or are far from it.
