# CEM

CEM (Customer Enterprise Management) is a PostgreSQL hub that gives one view of each customer across
source systems (ticketing, alerting, CRM and others) that each know the customer differently. It keeps
key metadata, the correlation between systems and aggregates, and links back to the source record.

This repository is the **API, the database and the loaders only**. Dashboards, steward screens and the
cost-entry form are separate apps that call the API. No UI is served from here.

## Architecture

Diagrams: [system, Azure and local stack](docs/diagrams/architecture/README.md) and
[dlt ingestion](docs/diagrams/ingestion/README.md).

```
HTTP  ->  api (FastAPI routes, auth)  ->  repositories / service  ->  SQL (psycopg via SQLAlchemy Core)
CLI   ->  cem.cli                      ->  service / ingestion     ->  SQL
```

- **api** (`src/cem/api`): routes under `/api/v1`, Bearer auth, error shape. Routes stay thin.
- **repositories** (`src/cem/repositories`): hand-written SQL for reads and writes. `schemas/` holds the
  Pydantic request and response models.
- **ingestion** (`src/cem/ingestion`):
  - `registry`: loaders register by `(source_system, entity)` with `@register`; `sources/` modules are imported at startup.
  - loaders (`base.py`, `sources/`): fetch one page at a time from one source system.
  - `runner`: runs a loader page by page; owns the feed check, the `load_batch` row, change detection, rejects, checkpoints and the cursor.
  - `store`: the landing-layer SQL behind the runner.
  - `jobs`: the job queue (`landing.ingest_job`): enqueue, claim, lease, retry, pause, resume, cancel.
  - `scheduler`: enqueues a job for every due feed; the daily purges (shadow hashes, full_compare seen keys, parity pairs) run as a task of their own, so ticks never wait for them.
  - `worker`: claims bundles of jobs and runs them, refilling a place as soon as a job of the bundle ends.
  - `parity` / `parity_store`: compares two sides and records the differences.
  - `service`: operator actions shared by the API and the CLI.

**SQL first.** The schema lives in `migrations/sql/*.sql` (applied in order by Alembic revisions in
`migrations/versions`). There are no ORM models and no autogenerate. Change the database by adding a new
SQL migration; do not edit an applied one.

## Database rules every caller must follow

The target is Azure PostgreSQL 18, with the TimescaleDB, pgvector and Apache AGE extensions (migration 0009), behind a **transaction-mode pooler**. A session-level `SET` does not
survive there, and every table carries a trigger that refuses writes from a non-UTC or non-ISO session.
So:

- Open every transaction with `cem.db.transaction.transaction(engine, actor)`. Its first statement sets
  `TimeZone = UTC`, `DateStyle = ISO, MDY` (exactly: the hub schema's guard requires it from hub schema revision 8; migration 0008 takes the hub from revision 7 to revision 10) and `cem.actor` with `set_config(..., true)` (local to the
  transaction). `cem.actor` is the audit actor read by the audit and cost triggers; an empty actor is an error.
- A write from a session that is not UTC is refused by the database. Do not bypass the helper.
- No advisory locks. The pooler does not keep them. Job ownership uses a lease plus `FOR UPDATE SKIP LOCKED`;
  `landing.shadow_partition_ensure()` serializes concurrent callers on the job row (`FOR NO KEY UPDATE`).
- Apache AGE is preloaded and enabled, and nothing queries it yet. A future AGE query must not set anything on the
  session: inside its transaction use schema-qualified names (`ag_catalog.cypher(...)`, result type
  `ag_catalog.agtype`) and, where AGE needs `ag_catalog` on the path for its operators, `SET LOCAL search_path`.
  The hub's functions pin `search_path = pg_catalog, pg_temp`, so inside one of them nothing of `ag_catalog` is
  found unqualified. No `LOAD 'age'`: it is preloaded.
- Connections use `prepare_threshold=None` (no server-side prepared statements), which the pooler
  needs. `cem.db.engine.create_engine` sets it; use it rather than building an engine yourself.
- Timestamps are `timestamptz` in UTC. Loaders must return timezone-aware datetimes; naive ones are rejected.

### Transport security

- **Database TLS.** When `CEM_ENVIRONMENT` is not `dev`, startup (the API, every `cem` command that reads
  configuration, including `cem db upgrade`, and the worker and scheduler) refuses a `CEM_DATABASE_URL` that
  does not carry `sslmode=verify-full` (or `verify-ca`) and a root certificate, and refuses the built-in default
  URL (`cem:cem@localhost`). libpq's default `prefer` never verifies the server and may fall back to plaintext.
  Example:
  `CEM_DATABASE_URL=postgresql+psycopg://cem:<password>@<host>:6432/cem?sslmode=verify-full&sslrootcert=/etc/ssl/<ca>.pem`.
  - `sslrootcert=<CA file path>` (or the `PGSSLROOTCERT` environment variable, read only when the URL has no
    `sslrootcert` parameter) is always required outside dev; a blank `sslrootcert` in the URL is refused. libpq
    does not use the operating system's trust store by default, so the normal route is the path of a CA file (a
    bundle holding the CA that signed the server certificate). With `verify-ca` use a CA file path.
  - `sslrootcert=system` is for `verify-full` only (libpq 16 or newer; `verify-ca` with it is refused). With the
    `psycopg[binary]` wheel it looks in the wheel's own OpenSSL directory (`/usr/lib/psycopg-openssl` on the macOS
    wheel; the Linux wheel and a live connection were not checked), so it may need `SSL_CERT_FILE` or
    `SSL_CERT_DIR` to find the CA file.
  - A TLS verification failure at connect time exits 3 (`database_unavailable`), like any connection failure: if
    every connection fails right after a deploy, check the CA file first.
  - `dev` keeps the old behaviour (any URL, the default included).
- **Database URL rules** (every environment). The URL must use the exact driver `postgresql+psycopg` and name a
  host (or a Unix socket directory with `?host=/socket/dir`), must not repeat a query parameter (several hosts
  go in one parameter: `?host=h1,h2&port=1,2`), and must have special characters in the user or password
  percent-encoded (`@` as `%40`, `:` as `%3A`, `/` as `%2F`); an `@` left in the host or database name, or a raw
  `@` or `?` in the query string, is refused (a percent-encoded `%40` in a query value, such as a certificate path,
  is fine). A wrong URL exits 2 with a fixed message that names
  `CEM_DATABASE_URL` and the rule, never the URL. `alembic` run directly prints
  `FAILED: invalid configuration: ...` with the setting names and rules, no value.
- **`cem serve` is plain HTTP** and sends Bearer API keys in the clear. Run it only behind a TLS-terminating
  proxy or ingress (and bind it to loopback or a private interface); never expose it directly.

## Authentication

Each calling app has a Bearer API key, configured in `CEM_API_KEYS` as comma-separated
`name:scope:secret` entries (secret at least 16 characters, ASCII only, and different for every app; the name may use letters, digits,
`.`, `_`, `-`). The key identifies the **app** and its **scope**:

| Scope | May call |
|---|---|
| `read` | every GET route |
| `operate` | GET routes and every write (POST) route |

A write with a `read` key is refused: 403 `forbidden_scope`. So is `GET /ingest/jobs/{job_id}/controls`,
the one read that needs `operate`: it names the people who paused, resumed or cancelled a job. The old `name:secret` form is still
accepted, means `read`, and logs a deprecation warning at startup. In that form a secret that contains `:` after a
first part shorter than 16 characters is refused as a likely scope typo (`app:operat:secret`): write the scope (a
first part of 16 or more characters is accepted as part of the secret). A refusal names the entry by its position
(`entry 2`), never by its name. Example:
`CEM_API_KEYS=dashboards:read:<secret>,steward-ui:operate:<secret>`.

- `Authorization: Bearer <secret>` on every call except `/api/v1/health/*`.
- Every read route runs its statements under `CEM_API_STATEMENT_TIMEOUT_MS` (default 15000, `SET LOCAL` in the
  request's transaction); a slower statement is cancelled and answered as `503 query_timeout` (no `Retry-After`: the same request
  would be cancelled again; the request log carries `query_timeout=true`, not `db_unavailable`). An unreachable database stays `503 database_unavailable`.
- `X-CEM-Actor: <person>` names the signed-in person (UTF-8, no control or format characters). The audit
  actor `<app>/<person>` must fit 200 characters, so the person may use `200 - len(app) - 1`: a longer
  value is refused (400 `invalid_actor`), never clipped. It is **required on writes** (400
  `actor_required` without it, 400 `invalid_actor` if malformed). On reads it is optional.
- The **audit actor** (`cem.actor`, `requested_by`) is `<app>/<person>`, for example `steward-ui/alice`.
  A read without the header is recorded as just the app name. The CLI records `cli/<person>` and applies
  the same rules to `--actor` (exit 2 when it is blank, has control characters or is over 196 characters).
- With no keys configured every authenticated call is refused.
- **`CEM_ENVIRONMENT` is required and has no default** (`dev`, `staging`, `prod`, ...). Without it the API and
  every `cem` command that reads configuration (`cem ingest list` does not) refuse to start: a configuration error on stderr naming the setting, exit 2.
  `.env.example` sets `CEM_ENVIRONMENT=dev`. It is the `environment` field of every log event and
  decides whether the docs are served.
- Outside `CEM_ENVIRONMENT=dev`, secrets containing `change-me` (the `.env.example` placeholders) are
  refused at startup (the message names the entry by position, never by name). A bad configuration prints the setting names and rules, never the values.

Entra ID (or managed-identity) token validation is not built yet. The seam is marked
`TODO(entra)` in `src/cem/api/auth.py`: replace `authenticate_app`, keep the `Caller` shape and keep
requiring `X-CEM-Actor`.

## API overview

Interactive OpenAPI docs (`/docs`, `/redoc`, schema at `/openapi.json`) are served only when `CEM_ENVIRONMENT=dev`; elsewhere they are disabled. All routes are under `/api/v1`. Operation ids are stable (`<tag>_<function>`, e.g. `ingest_start_job`).

| Method | Path | Purpose |
|---|---|---|
| GET | `/health/live` | Process is up (no database, no auth) |
| GET | `/health/ready` | Database answers `SELECT 1` (no auth) |
| GET | `/customers/lookup` | Find a customer by any ID from any source system |
| GET | `/customers/{customer_id}/tickets` | A customer's effective tickets, newest first (numbers, states, times, source link; merges followed); page `{items, next_cursor}` |
| GET | `/customers/{customer_id}/contracts` | Contracts of the customer's account family (`core.v_contract`); a null `term_end` is open-ended |
| GET | `/customers/{customer_id}/offboarding-gaps` | What is still live for an offboarding customer (`core.v_offboarding_gap`) |
| GET | `/offboarding/due` | Account families due for offboarding by contract (`core.v_offboarding_due`); page `{items, next_cursor}` |
| POST | `/agent/ask` | Ask the read-only agent a question; `{"question"}` in, `{"text", "messages"}` out (A2UI messages); see [The read-only agent](#the-read-only-agent) |
| GET | `/feeds/health` | Health of every registered feed |
| GET | `/feeds/late` | Feeds that need attention now, worst first |
| POST | `/feeds/{source_system}/{entity}/pause` | Pause a feed (optional `until`; without it the feed is switched off) |
| POST | `/feeds/{source_system}/{entity}/resume` | Resume a feed |
| POST | `/ingest/jobs` | Start a manual, backfill, shadow or parity job: 201 (new, `Location` header) or 200 (coalesced) |
| GET | `/ingest/jobs` | List jobs, newest first (filter by status, kind, source system, entity); page `{items, next_cursor}` |
| GET | `/ingest/jobs/{job_id}` | One job with its checkpoint progress |
| GET | `/ingest/jobs/{job_id}/parity` | The parity run of a parity job (jobs also carry `parity_id`) |
| GET | `/ingest/jobs/{job_id}/controls` | A job's pause / resume / cancel / merge history, oldest first (needs `operate`); page `{job_id, items, next_cursor}` |
| POST | `/ingest/jobs/{job_id}/pause` | Pause a job (pausing a paused job is a 200 no-op) |
| POST | `/ingest/jobs/{job_id}/resume` | Resume a paused job from its checkpoint |
| POST | `/ingest/jobs/{job_id}/cancel` | Cancel a job |
| GET | `/ingest/status` | Queue summary |
| GET | `/ingest/parity/{parity_id}` | A parity run's summary |
| GET | `/ingest/parity/{parity_id}/diffs` | A parity run's differences, paged |

POST routes need the `operate` scope and `X-CEM-Actor`. Feed pause and resume return the feed's current
state (`is_enabled`, `paused_until`, `health`). Request bodies are strict: an unknown field (a typo such as
`untill`) is 422 `validation_error`, never silently ignored; `until` on a feed pause must be in the future and
at most 3650 days ahead (a little under 10 calendar years; the CLI `feed-pause --until` applies the same rule). Free-text query, path and body values
(a source system, entity, lookup `key`, `cursor`, `start_watermark`, `key_map`) must not contain control characters
(NUL, C0/C1 controls, lone surrogates): 422, never echoed back. The CLI applies the same rules to its arguments
(exit 2, an invalid UTF-8 argument included). `start_watermark` is also at most 500 characters and not empty (an empty
one would silently reload the whole source; omit it to start where the feed left off). For a 422 `validation_error` the `message` names each failing field with the rule it broke
(`control_characters`, `until_in_past`, `until_too_far`, or the usual length and type rules), and `fields` lists only the paths; neither holds a value.
`requested_by` (who started a job, `<app>/<person>`) is shown to `operate` keys only: in `GET /ingest/jobs` and
`GET /ingest/jobs/{job_id}` it is `null` for a `read` key (the people who acted are not shown to read-only
callers, as with the controls route). A backfill window must lie between 1970-01-01 and 366 days ahead.

**Pagination.** `GET /ingest/jobs`, the parity diffs, a job's controls, a customer's tickets and the offboarding-due list are keyset-paged: `limit` (at most
500) and an opaque `cursor`. Pass the response's `next_cursor` back as `cursor` until it is null. Jobs order
by `(created_at DESC, job_id DESC)`, diffs by `(diff_kind, parity_diff_id)`, controls by `control_id`
(oldest first). There are no offsets; a cursor that is empty, over 512 characters or has a control character is 422 `validation_error`
(like any other bad value); any other bad cursor is 422 `invalid_cursor`. The controls route returns the
FIRST page (default limit) with `next_cursor`: a client that wants the whole history must follow `next_cursor`.

**Errors.** Every failure is `{"error": {"code", "message", "request_id"}}`. A 422 `validation_error` adds `fields` (the
paths of the failing request fields, never their values; `message` names each one with its rule; at most 20 are listed, each path clipped to 100 characters, and `message` ends `(and N more)` when there were more); `invalid_cursor` has `fields` (the cursor parameter) but its `message` names no rule; `invalid_job_request` has a `message` only, no `fields`. 409 `conflicting_active_job` adds `active_job_id`. Other
409 codes: `invalid_job_state`, `job_busy`, `feed_disabled`, `shadow_purged`, `shadow_not_ready`.
`POST /ingest/jobs` answers 409 `feed_disabled` for a feed that is switched off or retired (no worker would
ever claim the job); a feed paused until a time (`paused_until`) accepts it, and the job waits queued until
the pause ends. A parity side that is not a registered feed is 404 `feed_not_registered`.
`job_busy` is transient: a worker's page transaction holds the job's row, so a pause, resume or cancel could
not take it. That call is retried for about 6 seconds (3 tries) before it gives up; the answer is 409
`job_busy` with a `Retry-After` header, and the request may simply be sent again. Only the last try writes
a `refused` row to the control log. `POST /ingest/jobs` can answer `job_busy` too, but only when it must merge into a
*queued* job whose row stays locked by another transaction: it waits about 2 seconds in all (4 tries of 500 ms)
for that lock and writes no control-log row. Creating a job is not bounded: a start may wait behind another
start's, or a scheduler tick's, uncommitted insert in the same lane, and when that commits the start answers as for any active job (coalesce 200, 409 `conflicting_active_job`, or 201 if the other rolled back).
An answer that needs no write (a running or paused equivalent job: 200 `coalesced`, or a different request: 409
`conflicting_active_job`) never waits. `cem ingest start` and `cem ingest parity` exit 4 on `job_busy`.

**Other statuses, limits and what to do.**

| Status / code | Meaning | What to do |
|---|---|---|
| 400 `actor_required`, `invalid_actor` | `X-CEM-Actor` missing or malformed on a write | Fix the header; do not retry as is |
| 400 `bad_request` | A body the JSON parser cannot read at all: invalid UTF-8, nesting thousands deep, a number of thousands of digits. Ordinary invalid JSON is a 422 | Fix the body; do not retry as is |
| 401 `unauthorized` / 403 `forbidden_scope` | No or wrong key / a `read` key on a write | Fix the credentials |
| 404 | `job_not_found`, `parity_not_found`, `feed_not_registered` | Do not retry |
| 405 `method_not_allowed` | `Allow` lists every method of the path | Use one of them |
| 409 `conflicting_active_job`, `invalid_job_state`, `feed_disabled`, `shadow_purged`, `shadow_not_ready` | The request conflicts with the current state | Do not retry as is; read the state first |
| 409 `job_busy` | A worker holds the job's row (pause, resume, cancel), or another transaction holds the feed's queued job that a start must merge into (transient) | Retry after `Retry-After` (5 s) |
| 413 `payload_too_large` | The request body is over **1 MiB**; nothing was done (a declared `Content-Length` is refused before any byte is read; a chunked body is counted as a route reads it: a route that takes no body, such as a pause, ignores it) | Send less |
| 422 `validation_error`, `invalid_cursor`, `invalid_job_request` | The request is not valid | Fix the request; do not retry as is |
| 500 `internal_error`, `database_error` | A fault on our side | Report the `request_id`; retry only an idempotent call |
| 503 `query_timeout` | A read statement ran longer than `CEM_API_STATEMENT_TIMEOUT_MS` and was cancelled (SQLSTATE 57014): the database answered, the query was too slow. Writes keep `database_unavailable` | The same request will hit it again: narrow it (a smaller `limit`, a filter) or raise the timeout; no `Retry-After` is sent |
| 503 `database_unavailable`, `not_ready` | The database is unreachable or timed out (`/health/ready` answers `not_ready` after 5 s; the check is cut off and finishes draining in the background, and a probe that arrives meanwhile is answered `not_ready` without a second connection) | Retry after `Retry-After` (5 s) with the same request, except `POST /ingest/jobs`: see the recipe below |

A write that got no answer (a timeout, a dropped connection, a 5xx) may or may not have been applied.
Each write route's answer is read in the same transaction as the change, so a 503 or 500 means the change
was **not** committed, except when the connection was lost while the commit was being acknowledged.
Recipe: **pause, resume and cancel** (a job or a feed) are safe to send again: they only move to the
requested state, so a repeat is a no-op (200) or a 409 `invalid_job_state`. **`POST /ingest/jobs` is the
exception.** While the job it started is still active, a repeat returns that same job (200, `coalesced`);
once that job has ended, the identical request starts a **new** job (a whole new pass over the source).
So after a timeout, `GET /ingest/jobs?source_system=...&entity=...&status=queued` (and `running`, `paused`)
first, and send the start again only if no job of yours is there. The API takes no `Idempotency-Key` yet.
There is no per-key rate limit in the API itself: apply one at the TLS proxy, which should also cap the
request size (the API refuses a declared body over 1 MiB with 413 on every route, and a chunked one as a route reads it).

**Compatibility.** `/api/v1` changes only additively: new routes, new optional request fields, new
response fields, new enum values (a feed's `last_run_status` gained `stopped` this way) and new error codes.
Readers must ignore unknown response fields and accept unknown enum values and codes. A removal, a rename or a changed meaning would
be a new version (`/api/v2`) served beside this one.

### Examples

Set up once (`cem serve` listens on 127.0.0.1:8000 here; use TLS in a real deployment, and put a real
`CEM_API_KEYS` secret in `KEY`). Reads need only the `Authorization` header; writes also need `X-CEM-Actor`.
The start, pause and resume calls need a loader that is registered (the only one in this repository is the
template `example_http` / `items`) and a `landing.feed` row for it (no migration adds one), and `42` and `7`
below stand for a job id and a parity run id from your own system. The examples change state: they start,
pause, resume and cancel things.

(Page through a list by passing the response's `next_cursor` as `&cursor=...`; the controls history needs an `operate` key.)

```bash
API=http://127.0.0.1:8000/api/v1
KEY='replace-me'
OP=(-H "Authorization: Bearer $KEY" -H "X-CEM-Actor: alice")

curl $API/health/live
curl $API/health/ready
curl "${OP[@]}" "$API/customers/lookup?key=ACME-001"
curl "${OP[@]}" $API/feeds/health
curl "${OP[@]}" $API/feeds/late
curl "${OP[@]}" -X POST $API/feeds/example_http/items/pause -H 'Content-Type: application/json' -d '{"until": "2030-01-01T00:00:00Z"}'
curl "${OP[@]}" -X POST $API/feeds/example_http/items/resume
curl "${OP[@]}" -X POST $API/ingest/jobs -H 'Content-Type: application/json' -d '{"kind": "manual", "source_system": "example_http", "entity": "items"}'
curl "${OP[@]}" "$API/ingest/jobs?status=running&limit=20"
curl "${OP[@]}" $API/ingest/jobs/42
curl "${OP[@]}" $API/ingest/jobs/42/parity
curl "${OP[@]}" "$API/ingest/jobs/42/controls?limit=100"
curl "${OP[@]}" -X POST $API/ingest/jobs/42/pause
curl "${OP[@]}" -X POST $API/ingest/jobs/42/resume
curl "${OP[@]}" -X POST $API/ingest/jobs/42/cancel
curl "${OP[@]}" $API/ingest/status
curl "${OP[@]}" $API/ingest/parity/7
curl "${OP[@]}" "$API/ingest/parity/7/diffs?kind=hash_differs&limit=100"
```

## Ingestion

A loader pulls one entity from one source system. A **feed** (`landing.feed`, one row per
`(source system, entity)`) registers what is expected to load; nothing loads for an unregistered feed.
Jobs live in `landing.ingest_job`.

**Jobs and lanes.** Kinds are `scheduled`, `manual`, `backfill`, `shadow` and `parity`. A feed may have
one active job (queued, running or paused) per lane: `scheduled` and `manual` share the `delta` lane;
`backfill`, `shadow` and `parity` each have their own. So a backfill runs beside the regular deltas but
two deltas never run at once. Default priorities: scheduled and manual 100, shadow and parity 20,
backfill 10 (higher runs first).

**Scheduling.** `cem ingest scheduler` ticks every `CEM_INGEST_SCHEDULER_TICK_S` seconds and enqueues a
`scheduled` job for every feed that is enabled, not retired, not paused, has a registered loader, has no
active delta job, and whose last successful `load_batch` is older than the feed's `expected_interval`
(or that never loaded). A partial unique index makes a double enqueue impossible, even with two schedulers.
After a delta job (scheduled or manual) ends `failed`, the feed is held off before the next scheduled
job: `min(expected_interval, CEM_INGEST_RETRY_BASE_S doubled per consecutive failed job, capped at
CEM_INGEST_RETRY_MAX_S)`, counted from that job's `finished_at` on the database clock; after a `cancelled`
job `min(expected_interval, CEM_INGEST_RETRY_BASE_S)`. A success resets it, a manual start ignores it, and
backfill, shadow and parity jobs never count. A feed in the hold-off looks late with no queued job, which can look like a dead
scheduler: the `scheduler_tick` event counts such feeds as `held_off`, and one `feed_held_off` event (`source_system`,
`entity`, `hold_s`: the whole hold, `remaining_s`: what is left of it, `last_status`) is logged when a feed enters the hold, not on every tick. `cem ingest start` (and the
API) bypasses the hold. There is no `next_retry_at` field.
Once per UTC day the scheduler also runs the shadow purge and the scratch sweeps (see Retention).

**Workers, leases and retries.** `cem ingest worker` claims due jobs with `FOR UPDATE SKIP LOCKED` and
a lease (`CEM_INGEST_LEASE_S`) that a heartbeat renews every `CEM_INGEST_HEARTBEAT_S`. One renewal is bounded to one
heartbeat interval plus up to about 10 s of psycopg cancel/drain on a dead connection: a hung one counts as a failed one.
A job whose lease could not be renewed is cancelled as lost and left out of later renewals; if it is still not done a lease after
that (its close hangs) it is cancelled again, and again every further lease (a `lost_job_recancelled` warning with its `job_id`).
When every running job is lost the beat is still an empty round trip to the database, and it counts as proof the
database is reachable only if it succeeds. A job's lease also counts as proven when one of its units committed after
renewing it (a gated page commit), so a job that keeps writing pages is not fenced for failing heartbeats; a unit that
commits without renewing (the lease was not due) proves nothing. A job whose lease expires (crashed worker) is reclaimed. A failed run is requeued with exponential backoff and jitter
(`CEM_INGEST_RETRY_BASE_S`, capped at `CEM_INGEST_RETRY_MAX_S`) until `CEM_INGEST_MAX_ATTEMPTS` (the default
for every job, however it was started), then it is `failed`. A 429 or 503 with a `Retry-After` (seconds or an HTTP
date; garbage, zero, negative and past dates are ignored) makes the wait at least that long (stretched by up to 25% at random, so workers do not all resume together; a value near the cap gets little or no stretch, one equal to the cap none, and one beyond it is spread over the cap's top quarter),
never more than `CEM_INGEST_RETRY_MAX_S`; the attempt is counted as for any failure. A loader or source session that cannot be built
(missing credentials, say) is a failed run too (`job_setup_failed`, ERROR): retried, or failed at once when the error is a
configuration one. A requeue, failure or deferral that the lease fence refused (the job was reclaimed first) is logged as
`job_write_lost` and the job as `lost`, not as a retry. Terminal states (succeeded, failed, cancelled) are final.

**Coalescing.** Starting a job while the feed already has an active job in that lane never creates a
second one. Only an *equivalent* request is merged: a queued job absorbs it (priority bumped), a running
or paused one is returned as is, and the API answers 200 with `coalesced: true` instead of 201. A
different request (another backfill window, other parity sides or mode, another start watermark) is
refused with 409 `conflicting_active_job`, naming the `active_job_id`. When a request is merged into a queued job
and changes it (kind, priority, start watermark or `not_before`), the call says which: the API response has
`merged_fields` (the names, never the values; `null` when nothing changed) and `cem ingest start` and `cem ingest parity` print `merged=<names>` at the end of the same line. A merge
that changes nothing writes no control row. A changing merge writes a `merge` row to the control log (with
`changed_fields`, and the actor of the merging caller) and the `job_control` audit event. The audit event has its own
`audit_event_id`, which is copied onto the request's `request_completed` event; the audit event carries the `request_id`.

**Bundling and per-source limits.** A worker claims up to `CEM_INGEST_BUNDLE_MAX` due jobs of one source
system (the highest-priority due job's) together and runs them concurrently under one shared gate: at most
`CEM_INGEST_SOURCE_MAX_CONCURRENCY` in-flight requests and a token bucket of
`CEM_INGEST_SOURCE_RATE_PER_S` requests per second (0 = unlimited). `CEM_INGEST_SOURCE_LIMITS` (JSON keyed by
source system code, `max_concurrency` and `rate_per_s`) overrides them per source system. **These limits are per process.**
Run more workers and the source sees the sum; size each as limit / processes.
On SIGTERM a worker lets running jobs finish their current page for `CEM_INGEST_SHUTDOWN_GRACE_S`, then cancels them;
the open page rolls back, the batch is closed and the job is released at once (back to `queued`, no attempt
counted) to resume from its checkpoint. If the release itself fails, the lease expires and the job is reclaimed.
A job still not done a lease (`CEM_INGEST_LEASE_S`) after that cancel (its close hangs) is cancelled again, and again
every further lease (a `shutdown_job_recancelled` warning with its `job_id`). A job fenced as lost is left to the
heartbeat's own `lost_job_recancelled` (also by the grace pass) only while the heartbeat is alive. A close shorter than a
lease is not interrupted by the shutdown guard (the heartbeat's fence and a cancel of the whole bundle can still cut a
job), so one job cannot hold the process for ever. The same applies when the bundle itself is cancelled (a second cancel
is forwarded to the jobs and to the heartbeat, never abandoned), and `--concurrency N` waits for every slot to end
(cancelling the others when one fails, re-cancelling each lease) before the pool is closed. The release after the cancel is
bounded to half a lease, cancelled again each lease past that, and always awaited to its end (a failure is one
`job_release_failed`). The worst-case exit after SIGTERM is the grace plus one lease for each cancel a close swallows
(the lost-job re-cancels run on the heartbeat's clock, one lease apart, and duplicate hand-backs of a refill add up to
half a lease each), plus half a lease for the release and the driver's own drain; a hung claim delays it by up to half
a lease. A helper of a bundle (heartbeat, shutdown guard) that died of an exception is logged once
(`bundle_helper_crashed`, value-free). The scheduler honours SIGTERM the same way: a tick still running gets the
grace and is then cancelled (not an error, whatever the cancel surfaces as; no maintenance is started after it), and is
cancelled again each lease while it is not done; a tick that outlasts the larger of one lease and a minute (a connection that went dead without an
error) is cut off, plus the driver's own cancel and drain (about 10 s on a dead connection), and logged as `scheduler_tick_failed`, and the next tick runs; a feed whose queued job is locked by another transaction is skipped after one 500 ms lock timeout (`feed_enqueue_busy`, WARNING) and retried by the next tick; a start or tick waiting behind another's uncommitted insert is not bounded by that timeout (it then skips that feed or answers as for any active job, and the tick's other feeds are kept), so a slow peer tick can hold others up until the bound above; `--once` does not start its inline maintenance once stopped, and that
maintenance is cancelled at once. A cancel that did not come from stop is never taken for a clean stop. `CEM_INGEST_HEARTBEAT_S` must be at most `CEM_INGEST_LEASE_S / 3`. Loaders that declare the same `bundle_key` share one
HTTP client (auth, connection pool); a loader without one gets its own. `cem ingest worker --concurrency N` runs N bundles at once.
Free places of a bundle are refilled when a job ends and every `CEM_INGEST_POLL_S` while places are free, through
the same global, priority-ordered claim a new bundle uses (any source system, after reclaiming expired leases; never
more than `CEM_INGEST_BUNDLE_MAX` running at a time, so the connection sizing below still holds): one long job (a
multi-day backfill, a full_compare sweep) neither leaves the other places idle nor keeps more urgent or later-due
jobs of other systems waiting, and a crashed worker's jobs are reclaimed while a slot has a free place in a long bundle
(a slot whose every place is taken reclaims when one ends). The refill is skipped while the heartbeat is failing (one `refill_suspended` WARNING per episode).
A job already fenced as lost is not heartbeated again while it unwinds, and a beat that has only lost jobs is not proof of health.
Its reclaim and claim skip only the jobs the bundle is still running (a job whose lease lapsed mid-fetch is left to
the heartbeat, never claimed a second time); a row the slot abandoned (a crashed or lost job, a failed release) is
reclaimed once its lease expires. A heartbeat failure cancels only a job whose lease was not proven (claimed or renewed) for a whole
lease, so a job claimed since keeps running at no attempt. A bundle never runs one job twice. A claim (a new bundle's, a refill's) and the hand-back of a duplicate claim are
bounded to half a lease: a hung one is a failed one (`claim_failed`, `job_release_failed`), so a slot cannot stall behind it;
if the claim had in fact committed, its rows wait for their lease and cost an attempt, like any lost acknowledgement. A refill
that keeps failing is logged once at ERROR with a traceback, then at WARNING (`repeat=true`, `failing_for_s`), and at ERROR
again after every 15 minutes of failure; this needs working heartbeats: while they fail the refill is suspended
(`refill_suspended`, `heartbeat_failed` each beat, `lease_expired_unrenewed`) and no claim is attempted. A shadow run whose partition lock times out behind a running
purge (`DETACH ... CONCURRENTLY` waits for old snapshots, without a time limit) is deferred: requeued with a
backoff delay that grows with the job's consecutive deferrals (counted per worker process, a restart resets it; capped
at `CEM_INGEST_RETRY_MAX_S`; logged at ERROR once the delays the worker imposed add up to more than an hour: a pause, or a
wait for a place, between deferrals does not count) and **no attempt counted**, so a long purge only delays shadow jobs. A deferral
that fails to commit is tried once more (`job_defer_retried`); it is safe because the write is owner-fenced. A
shutdown or cancel closes a load batch `stopped`, not `failed`, so it does not count as a failed run; a run
that fails and is requeued (or ends failed) also closes any batch of the job still `running`.

**Pages, checkpoints, cursor.** The runner calls `fetch_page` repeatedly. Each page's landing writes
and its `landing.ingest_checkpoint` commit in one transaction, so a crash resumes at the last committed
page (possibly in another process). Records are hashed (sha256 of canonical JSON); a row is written
only when its hash differs from `landing.source_record_current`. Bad rows (naive timestamp, a
key with a NUL or a lone surrogate, a payload string the database refuses, a constraint) go to
`landing.rejected_row` (a key that cannot be stored is stored as NULL).
**One open reject per item:** while a reject of the same source system, entity, key and reason is
unresolved (`resolved_at IS NULL`), a repeat adds no row. Its `rejected_at` stays the first sighting (for a
group merged by 0007: the newest row's time). A different payload refreshes `payload` and `load_batch_id`: the batch
where the payload last changed, not the last sighting. The same payload writes no new row version and locks nothing; a
missing payload (or JSON `null`) never replaces a stored one; a backfill adds an absent reject, never overwrites one.
A reject without a usable key (none, blank, a NUL or lone surrogate, or over 2048 bytes) is never merged.
Resolve a reject and a repeat opens a new row; reopening one while another of that key and reason is open fails
on `rejected_row_open_key_idx`. A page's rejects are recorded in one call at the end of the page write, in (key,
reason) order and in slices of 1,000, so a delta and a backfill of one feed cannot deadlock on each other. A person
resolving many rejects can still deadlock with a loader that CHANGES the rows: resolve one reason at a time, in
small batches, in key order (run it until it updates nothing):
```sql
SET timezone = 'UTC'; SET datestyle = 'ISO, MDY';
UPDATE landing.rejected_row SET resolved_at = now() WHERE rejected_row_id IN (
  SELECT rejected_row_id FROM landing.rejected_row WHERE source_system_id = 1 AND entity = 'account'
  AND resolved_at IS NULL AND reason = 'the reason you handled'
  ORDER BY source_key COLLATE "C", reason COLLATE "C" LIMIT 1000 FOR UPDATE);
```
The counters still count every refused row. A payload jsonb refuses is stored as NULL. The code needs `SELECT`,
`INSERT` and `UPDATE (payload, load_batch_id)` on `landing.rejected_row`, and `md5()` (not in FIPS mode). A clipped
overlong key is its first 478 characters, `…#` and 32 hex digits of its SHA-256 (see "Deploying migrations", the 0007 runbook, step 6).
Errors are classified by SQLSTATE: a
data exception (class 22) is always the row's own, even when every row of a small chunk has it; a missing
partition, or every row of a chunk failing with one other SQLSTATE, is systemic and fails the run
non-retryably (the same write would fail again) instead of rejecting rows and moving the cursor on.
**Page cap.** `CEM_INGEST_MAX_PAGES_PER_RUN` (default 100000) fails a run that pages past it (a source that
never ends). It is counted per backfill chunk (it restarts when the next window begins) and per full_compare
pass, not over the whole job; raise it for a full_compare over more than pages x page size keys.
Every real load opens a `landing.load_batch`.
`landing.source_cursor` advances only when a `scheduled` or `manual` job finishes; backfill and shadow never move it.

**Backfill.** Needs `window_from` (inclusive) and `window_to` (exclusive), both with a UTC offset. The
window is walked in chunks of the loader's `backfill_chunk` (default 1 day), aligned from `window_from`
so a resume reproduces the same boundaries. The loader sees the chunk as `ctx.window_from` / `ctx.window_to`.

**full_compare loads.** For a source that can list every live record but cannot say which were deleted, declare
`load_kind = "full_compare"`. The loader returns the FULL listing over its pages (not a delta). The runner records
every key the source returned (including records it flagged deleted and rows it rejected) in
`landing.full_compare_seen`, in the same transaction as each page. After the last page it sweeps the feed's
current records in key order, one slice (`CEM_INGEST_FULL_COMPARE_SWEEP_BATCH`, default 10000 keys) per transaction, and
gives every live key that was not seen a deleted version (empty payload, `is_deleted`; nothing is hard-deleted).
A key that comes back later gets a new live version. Keys written after the run started (by another lane) are never swept.
The run counts as one `full_compare` batch, `rows_changed` includes the keys marked deleted, and the cursor advances at the end.

- **Needs a job.** Start it with `cem ingest start` (or the scheduler). `cem ingest run` refuses (exit 2): it has no job
  to checkpoint. A `backfill` job of a full_compare loader is an ordinary backfill: no seen keys, no sweep.
- **Safety ratio.** If the sweep would mark more than `CEM_INGEST_FULL_COMPARE_MAX_DELETE_RATIO` (default 0.2) of the
  feed's live records, or the source returned nothing while live records exist, the job FAILS (not retried) and marks nothing
  (`full_compare would mark 812 of 1000 live records deleted (81.2%), above the limit of 20%; nothing was marked`). For a planned
  purge, raise the ratio (up to 1) for that run, for example `CEM_INGEST_FULL_COMPARE_MAX_DELETE_RATIO=0.9`, restart the worker,
  start the job, then lower it again.
- **Pause and cancel** are honoured between pages and between sweep slices; a resume continues the sweep where it stopped,
  and a cancel keeps the deletions already made. The last page does not finish the run: the sweep does.
- **Seen keys are scratch.** The table is UNLOGGED (no WAL), so a crash or failover can empty it. The state row
  (`landing.full_compare_state`) holds the exact count of recorded keys; when the table disagrees the run restarts from page
  one instead of sweeping with a partial set (`restarts` counts these, and it is logged). Nothing is marked from an incomplete set.
- **Progress** is in the job: `GET /ingest/jobs/{id}` has `full_compare` (`phase`, `seen_count`, `live_count`,
  `candidate_count`, `deleted_count`, `restarts`).
- **Purge of seen keys.** Seen keys are kept until the run is finished (state `done`, or the job succeeded, failed or was
  cancelled; a paused job keeps them). The scheduler purges them daily with the shadow purge; `cem ingest purge-seen` runs it by hand.

**Pause, resume, cancel.** These are requests the worker honours **between pages**, never mid-page.
A running job keeps status `running` until it reaches a page boundary, then becomes `paused` or
`cancelled`; the open batch is closed `stopped` with the rows so far (neither a success nor a failure, see below).
Resume requeues from the checkpoint in a new batch. Pause is refused (409) on a finished job and on **parity
jobs**; pausing a job that is already paused (or already has a pause pending) is a 200 no-op. Cancel works from
queued, running **and paused**: a paused job is cancelled immediately. `attempts` counts failed attempts only
(claiming a job does not count one).

Every control call is logged in the append-only `landing.ingest_job_control` (kept forever): who asked
(`<app>/<person>` or `cli/<person>`), the action and its outcome: `applied` (took effect at once), `requested`
(recorded on a running job), `honoured` (a worker applied an earlier request; the actor is who asked), `noop`,
`refused` (with its error code), `merge` (a start request that coalesced into a queued job and changed it; outcome `applied`, the actor is the merging caller, and `changed_fields` names the job fields that changed, never their values) or `dropped` (an earlier request that never took effect because the job finished (succeeded at its last page),
failed, or ran out of attempts, or a cancel replaced a pending pause; the actor is who asked). Read it with `GET /ingest/jobs/{job_id}/controls` or
`cem ingest controls JOB_ID`, whose last column is `changed_fields` (`-` when empty). The `job_control` audit event in
the logs never names the actor; it carries the `request_id` that links to the log row, and the API's `request_completed`
event carries the audit event's `audit_event_id`.

**Stopped runs and feed health.** A run segment ended by pause or cancel closes its `load_batch` as
`stopped` (migration 0003): neither a success nor a failure. It can be a feed's last run
(`last_run_status = stopped`). Feed health counts only non-backfill successes as the feed's last
success, so a backfill never makes a feed look healthy or late. Since migration 0008 a failed backfill is not a
failure either: `consecutive_failures` and the `failing` state count scheduled and manual runs only, so
`/feeds/health` and `/feeds/late` no longer show a feed as failing because of its backfills. Details: [section 9 of the design](docs/superpowers/specs/2026-11-28-ingest-control-schema.md).

**Start with a watermark override.** `start_watermark` (API) / `--from-watermark` (CLI) replaces the
stored cursor as the job's starting point. It is valid for `manual` and `shadow` jobs only.

**Shadow runs.** A `shadow` job runs the loader for real but writes nothing to `source_record`,
`source_record_current` or `core`, and opens no `load_batch` (so feed health is not affected). It stores only keys and hashes
in `landing.shadow_record` (the payload hash and, if the loader has one, a projection hash).

**Parity.** A `parity` job compares two sides (key to hash) and records each difference
(`missing_left`, `missing_right`, `hash_differs`) in `landing.parity_diff`; matches are only counted.
A side is a feed's current landing state or a shadow job.

- Default compare mode `payload_hash`, with identity keys (a left key must equal the right key), compares the raw payload
  hash. It is meaningful only between sides of the same payload shape, such as a shadow run against the current state of the same feed.
- Comparing two different systems (legacy vs new) needs `compare_mode = projection_hash` between two
  shadow runs whose loaders implement `parity_projection` identically, and usually a **key map**: a function
  registered with `@register_key_map("name")` in `cem.ingestion.parity` that translates a left key to a right key (or `None`).
  A key map must be one-to-one; if two left keys map to one right key the run fails.
- A feed's current state cannot be compared with itself.
- The job's `source_system` / `entity` is the LEFT feed: `parity.left` must be that feed's current state or a
  shadow job of that feed (422 `invalid_job_request` otherwise).
- A run stores at most `CEM_INGEST_PARITY_MAX_DIFFS` (default 1,000,000) differences. A run that finds more
  stops `failed` with `truncated: true`: the stored diffs are the first ones found and the counts are those of
  the part compared. A configuration failure (key map, projection, shadow side, the cap) is not retried; a
  transient one (connection lost, deadlock, timeout) is retried with backoff and resumes from the committed
  slices. A cancelled run's error reads `cancelled by operator`; who cancelled is in the job's control log.

**Operating from the CLI.** `cem ingest` commands: `list`, `run`, `scheduler`, `worker`, `start`,
`parity`, `jobs`, `status`, `pause`, `resume`, `cancel`, `controls`, `purge-shadow`, `purge-seen`, `feed-pause`, `feed-resume`
(see `uv run cem ingest --help`) plus `parity-show` (`PARITY_ID` or `--job JOB_ID`) and `parity-diffs`.
`cem ingest run SOURCE ENTITY` runs a loader once, directly, with no job row (so no pause or resume).
Write commands take `--actor` (the person); the audit actor is `cli/<person>`, default `cli/<OS user>`.
`list`, `status`, `jobs`, `parity-show`, `parity-diffs` and `controls` take `--json`. `jobs` filters by `--status`,
`--kind`, `--source-system`, `--entity` and pages with `--cursor` (the next cursor is the last line printed on stdout).
`controls JOB_ID` shows a job's control history (oldest first, `--limit` / `--cursor`; `--json` prints the API's
`{job_id, items, next_cursor}`); its text columns are time, action, outcome, actor, error code, request id and, last,
the `changed_fields` of a `merge` row.
`cancel` and `feed-pause` without `--until` ask for confirmation; pass `--yes` to skip it.

**Exit codes.**

| Code | Meaning |
|---|---|
| 0 | ok |
| 1 | a run failed, or a confirmation was declined; also any other database error (a failing migration, a missing table, a refused statement) as `error: database_error: <class>` followed by the SQLSTATE and the constraint name when the driver gives them (`IntegrityError [23514] load_batch_check`; never the server's message); also any other unexpected failure as `error: unexpected_error: <class>`, which includes an `OSError` that is not a connection failure (a full disk, a permission error) |
| 2 | bad input or configuration (including `invalid_cursor`, a bad `--actor`, a missing `CEM_ENVIRONMENT` and domain refusals such as `conflicting_active_job`); `cem db upgrade` also exits 2 as `error: migration_error: ...` on an Alembic refusal; `cem ingest worker` exits 2 when `CEM_DB_POOL_SIZE + CEM_DB_MAX_OVERFLOW` is below `concurrency * (CEM_INGEST_BUNDLE_MAX + 1) + 1` (defaults 10 + 10 allow `--concurrency` up to 3) |
| 3 | the database is unavailable: cannot connect, timed out (`error: database_unavailable: <class>`; the API's 503 rule); this covers a TLS verification failure at connect time too |
| 4 | transient, try again (`job_busy`: a worker holds the job's row; `pause`, `resume` and `cancel` are retried for about 6 seconds first; `start` and `parity` give up after about 2 seconds when the queued job they must merge into stays locked by another transaction) |
| 141 | a closed stdout (`cem ... \| head`) ends an interactive command quietly, including `ingest list` and the job line of `start` and `parity` (not `--help`, which click prints before any command runs); the worker and scheduler log their crash event instead. A stderr that is closed (`2>&-`), whose reader went away or that fails on write (EPIPE, EIO, EBADF, a full disk) does not change the exit code of any command, an exception that escapes a command included: its messages are lost and nothing goes to stdout instead. Under `2>&-` fd 2 is pointed at /dev/null for the process, so prompts can be answered and `serve` starts |

## Daily rollups

`cem summary rollup [--table ticket_daily|alert_daily|alert_step_daily] [--loop]` fills `summary.ticket_daily`,
`summary.alert_daily` and `summary.alert_step_daily` and marks each built day `complete` in `summary.day_state`
(`scripts/run/rollup.sh` runs the loop; compose service `rollup`). A day is built in one transaction (delete the day,
`INSERT ... SELECT` from `core.v_ticket_effective`, `core.v_ticket_audit_mode`, `core.v_alert_effective` and
`core.alert_step`, mark complete) under an advisory lock per table and day, so a reader sees the old day or the new day.
Per table it builds in full (every identity) the days from the start to yesterday (UTC, never today) that are not
complete, the days from the earliest `from_day` of the table's unprocessed `<entity>_all_day` queue rows, and the last
`CEM_ROLLUP_LOOKBACK_DAYS` (`alert_step_daily` has no queue). Over `CEM_ROLLUP_MAX_DAYS`, the last days and yesterday go
first, then never-built days, then `*_all_day` rebuilds oldest first; when the cap stops a pass early it queues one
`<entity>_all_day` row from the first day it left out. A queue row that names one identity (`ticket_day`, `alert_day`) or
the records naming none (`ticket_noid_day`, `alert_noid_day`) rebuilds only those rows, per target (one identity, or the
no-identity target): from the target's earliest `from_day` to yesterday, skipping days that are not complete (the full
build handles those) and days built in full this pass, and leaving `day_state` alone. Targets are served oldest waiting row
first, at most `CEM_ROLLUP_MAX_TARGET_DAYS` target-days a pass; a target that alone exceeds the budget (it is first, nothing else ran) builds its oldest days,
is marked processed and queues one `rollup_cap_continuation` row (same scope and identity) from the first day it left out,
which waits behind everything queued before it; once other targets ran, a target that does not fit the rest of the budget is not started
(it is first next pass, so a churning large target cannot rebuild the same first days forever); targets not reached keep their rows untouched.
A day wanted by at least `CEM_ROLLUP_TARGET_CROSSOVER` targets (a bulk change touching many identities) is built in full instead, as far as
`CEM_ROLLUP_MAX_DAYS` has room after the days the full plan already holds (the last days, the never-built ones and the `*_all_day` rebuild
days), and is dropped from every target. The promoted days are the oldest block of such days (from the first day that many targets want),
so the targets that start inside it advance. A promoted build touches no queue row, so a target the pass does not reach whose leading days
were built that way (or in the full plan) has its rows marked processed and gets one `rollup_crossover_continuation` row (same scope and
identity) from its first day nothing built, in the targets' queue order, in the same transaction: the next pass does not promote the same
days again, and a bulk change of 2,000 identities over a year converges in a few passes (measured with `tests/unit/test_rollup_targets.py`: 4 passes, 362 full days and 5,691 target-days
instead of 400 passes and 724,000 target-days without crossover; the test bounds it: at most 6 passes and fewer than 10,000 target-days). The threshold counts
targets, not cost: on a large hub (many identities per day) raise `CEM_ROLLUP_TARGET_CROSSOVER` with the hub, since one full day costs
about as much as that many identity days. Finished targets are marked
processed together in one statement; a continuation is written in the transaction that marks its target. A target that fails (a
statement error, or a timeout, lock timeout, deadlock or serialization failure: SQLSTATE 57014, 55P03, 40P01, 40001; a transient one is retried
once) is logged (`rollup_target_failed`: table, identity id, `days_built`, `resume_from` (the failing day when it kept progress, else null), error type). A target that failed before building any day keeps its rows
unprocessed; one that failed after building some days has its rows marked processed and one `rollup_cap_continuation` row queued
from the failing day (same scope and identity, one transaction), so the next pass resumes there and does not rebuild the days it
built (if that write fails too, `rollup_target_progress_lost` is logged and the rows stay unprocessed). Either way the rest of the
pass is planned again without it (up to three times, with only the budget left; once a target has built days the leftover is not given to an oversized target, which
is left first for the next pass, but while no target day has been charged the oversized target is still split), and the days the
failed target built are charged to the budget. So a bad target, even a first one larger than the budget, costs the others at most the
days it built once (a target that keeps failing at its first day builds none, so it costs them nothing and cannot starve an oversized
target behind it); only a lost database connection ends the table early. The table's result of that pass (what was built before and around the failure) is
still kept for the loop's pause, and the table then fails the pass (`rollup_table_failed`). So a steady stream of edits
to old tickets of one identity costs that identity's rows only and cannot starve another target. Back-dated rows of any
scope still lower the start, so a back-dated record becomes a gap and is built in full. A pass marks exactly the queue rows
it read as processed once their work is built. One `rollup_table` log line per table per pass: `days_built` (full days, crossover days
included), `crossover_days` (of those, the days promoted from identity targets), `target_days_built` (includes the days a target built before it failed), `targets_finished` (targets that built
days and ended with no continuation; a target with nothing left to build is claimed but not counted), `targets_advanced` (unreached targets
moved on by the crossover), `targets_left`, `target_failures`, `rows_written`, `queue_claimed`, `capped`, `duration_ms`.

To rebuild every ticket day (for instance after tickets with no times changed status while a pre-0010 trigger was live), queue one
full rebuild; `NULL` means from the first record, or give the first day:

```sql
INSERT INTO summary.rebuild_queue (scope, from_day, reason)
VALUES ('ticket_all_day', NULL, 'rebuild after 0010');  -- or DATE '2026-01-01'
```

*Open backlog.* A ticket counts in a day's `open_backlog_count` when it was opened before the day's end and not ended
before it. Ended means `resolved_at` or `closed_at` before the day's end, whatever the status (a cancelled ticket with a
`closed_at` counts until then). A ticket whose current status is not open (`core.norm_status.is_open`) and that has neither
`resolved_at` nor `closed_at` has no usable end time and is left out of the backlog for every day. `updated_at` is not an
end time: it moves on every re-pull. A ticket is *counted* on the days before its first end time while its status is open or it has a
`resolved_at` or `closed_at`. A status-only change that flips that (an open ticket closed with no time, a closed ticket whose end time is
filled in or cleared, a reopen) changes every day since the ticket opened, so it queues its rebuild from the opened day (the start of its
chain), see migration 0010; a status-only change that leaves it as it was (a raw `source_status`, an open to open move) queues only the
earlier of today and its end times, since no day changes. A rebuild gives the same answer as the days built before.

A failing table is logged (`rollup_table_failed`) and the others
still run (a table whose only failures are single targets still reports what it built, and that counts for the pause below), and one `rollup_pass_failed` event names them; the loop keeps going (compose restarts it if it dies). A one-shot run
exits 3 when every failed table failed because the database is unavailable (see the exit codes), else 1. After a capped pass
in which a capped table moved on (its first left-out day is later than the last pass's, fewer never-built days were left out, or its
identity targets moved on: a target that built days finished, the crossover advanced targets, fewer targets are left, or days were built and the line moved, i.e. the oldest row of the oldest target the pass did not reach (the internal `queue_head`, not a log field; failed targets are left out) is later or gone or the split target's continuation starts later; or it was not capped or had no targets left before) the loop
waits at most 60 s, not the full interval; a capped table that stands still (nothing built or finished, or the same days or the same split target's continuation built again; a target with no day to build
does not count)
gets the full interval and, from the third such pass, a `rollup_not_converging` warning (also when the same split target's
continuation comes back unchanged three passes in a row while other targets progress; the event then names `split_identity_id` and
`split_from_day`). Without `CEM_ROLLUP_START_DATE` the start is the earliest day already built, lowered
by queued rebuilds (never below the first real record; a queue row with no `from_day` means the first real record); once
days exist, unsetting `CEM_ROLLUP_START_DATE` does not move the start earlier than them.

| Setting | Default | Meaning |
|---|---|---|
| `CEM_ROLLUP_MAX_DAYS` | 100 | most days built per table per pass; must be greater than `CEM_ROLLUP_LOOKBACK_DAYS` + 1 |
| `CEM_ROLLUP_MAX_TARGET_DAYS` | 2000 | most identity-scoped days (queue rows naming one identity or none) rebuilt per table per pass |
| `CEM_ROLLUP_TARGET_CROSSOVER` | 50 | a day wanted by at least this many identity targets is built in full instead (one statement for every identity), within the room `CEM_ROLLUP_MAX_DAYS` leaves; at least 2 |
| `CEM_ROLLUP_LOOKBACK_DAYS` | 3 | last days rebuilt every pass (late records the triggers do not queue) |
| `CEM_ROLLUP_INTERVAL_S` | 3600 | seconds between passes of `--loop` |
| `CEM_ROLLUP_START_DATE` | unset | first day to build (default: the earliest day already built, else first ticket open / alert receipt day, which scans the whole table). Setting it is recommended in production |

Grants of the rollup role (group `rollup`; it must not get `DELETE` on the queue or `UPDATE` beyond `processed_at`):

```sql
GRANT USAGE ON SCHEMA core, summary TO <role>;
GRANT SELECT ON core.v_ticket_effective, core.v_ticket_audit_mode, core.v_alert_effective, core.ticket, core.alert, core.alert_step TO <role>;
GRANT SELECT, INSERT, DELETE ON summary.ticket_daily, summary.alert_daily, summary.alert_step_daily TO <role>;
GRANT SELECT, INSERT, UPDATE ON summary.day_state TO <role>;
GRANT SELECT, INSERT, UPDATE (processed_at) ON summary.rebuild_queue TO <role>;
```

## Retention

- **Shadow hashes** are purged `CEM_SHADOW_RETENTION_DAYS` (default 30) after their shadow job finishes.
  The setting has a minimum of 30 and the database function `landing.shadow_purge_begin()` refuses less.
  `landing.shadow_record` is partitioned by job: each shadow run creates its own partition at its start
  (`landing.shadow_partition_ensure()`), so the purge drops a partition instead of deleting rows. The
  scheduler runs the purge daily as a task of its own; `cem ingest purge-shadow` runs it by hand. For each
  due job it takes three steps: `landing.shadow_purge_begin()` (marks the purge started; from then on no
  parity run can use the job), one autocommit `ALTER TABLE landing.shadow_record DETACH PARTITION ...
  CONCURRENTLY` (it waits for older snapshots, and blocks no row read or write), and
  `landing.shadow_purge_finish()` (drops the table, stamps the job). Each step resumes from the catalog
  state, so an interrupted purge is finished by the next run. Both the shadow runs
  (`landing.shadow_partition_ensure()` creates the partition) and the purge need the database role that
  owns the `landing` schema, which is the role the application connects as.
  A purged shadow job can no longer be a parity side; a parity result is unaffected because `parity_diff` keeps its own keys and hashes.
- **full_compare seen keys** are removed once their run is finished, by the same daily maintenance
  (`landing.purge_full_compare_seen()`, `cem ingest purge-seen`). The state row stays with the job history.
- **Parity scratch pairs** (named key maps) are removed in key batches once their run ended: by the worker
  right after the run, and by the same daily maintenance and `cem ingest purge-seen` for what is left (a run
  closed by a lease reclaim or a cancel). `landing.purge_parity_pairs()` never touches a running run.
- **Job history and parity results are kept forever.** The database refuses DELETE and TRUNCATE on
  `ingest_job`, `ingest_job_batch`, `parity_run` and `parity_diff`.

Design and rationale: [docs/superpowers/specs/2026-11-28-ingest-control-schema.md](docs/superpowers/specs/2026-11-28-ingest-control-schema.md).
Migration 0002 (the ingest control schema) was approved by the owner on 2026-11-28.

## OpenRouter client

`cem.llm.openrouter.OpenRouterClient` calls [OpenRouter](https://openrouter.ai/docs) for chat completions
(with function tools, for the agent below) and embeddings. **Only the read-only agent uses it**, and only
when `POST /agent/ask` or `cem agent ask` is called; nothing else sends CEM data anywhere. Its
settings are optional (`CEM_OPENROUTER_API_KEY`, `CEM_OPENROUTER_CHAT_MODEL`,
`CEM_OPENROUTER_EMBEDDING_MODEL`); a call without the key or its model raises `OpenRouterConfigError`. It logs
nothing, and its errors hold no key, prompt, input or response.

Keyword search, when CEM gets it, is planned on PostgreSQL's built-in text search (no search tables exist yet).

## The read-only agent

`POST /api/v1/agent/ask` (a `read` key; body `{"question"}`) and `cem agent ask "<question>"` answer in
plain text plus [A2UI](docs/superpowers/specs/2026-12-04-cem-a2ui-catalog-design.md) messages
(`createSurface`, `updateComponents`, `updateDataModel`) for the results the answer rests on. Design:
[docs/superpowers/specs/2026-12-18-rollup-cube-examples-agent-design.md](docs/superpowers/specs/2026-12-18-rollup-cube-examples-agent-design.md).

- **Records** (customers, identities, tickets, contracts, offboarding, feeds) come from this API, called with the
  agent's own `read` key. **Totals and trends** come from Cube, using the queries in
  [`cube/examples/`](cube/examples/README.md); the model picks an example and fills typed parameters, and never
  writes SQL or a Cube query.
- It cannot write: only GET calls exist, and every emitted component is checked against a closed list (no
  action, no input component, no send-to-sales on `OverageCard`). Ticket and alert content and people's
  personal data are never fetched, so they cannot be shown.
- At most 6 tool rounds per question. The OpenRouter model must support function calling.
- Without its settings the API answers 503 `agent_not_configured` (the message names the variables) and the
  CLI exits 2. A model failure is 502 `agent_upstream_error`.
- The Cube queries are read from `cube/examples/` in the source tree (the image copies them).
- The `DataFreshness` footer says when the numbers were read; it does not yet check `summary.day_state`.

| Variable | Meaning |
|---|---|
| `CEM_OPENROUTER_API_KEY`, `CEM_OPENROUTER_CHAT_MODEL` | The model (see above) |
| `CEM_AGENT_API_URL` | Base URL of the CEM API the agent reads records from, e.g. `http://localhost:8000` |
| `CEM_AGENT_API_KEY` | A `read` key from `CEM_API_KEYS` for the agent's own use (secret) |
| `CEM_CUBE_API_URL` | Base URL of Cube, e.g. `http://localhost:4000` |
| `CEM_CUBE_API_SECRET` | Cube's `CUBEJS_API_SECRET`; signs a 60-second HS256 token per request (secret) |
| `CEM_AGENT_TIMEOUT_S` | Overall deadline of one ask, default 90; past it the route answers `502 agent_upstream_error` |
| `CEM_AGENT_MAX_TOKENS` | `max_tokens` sent on each model call, default 1500 |
| `CEM_AGENT_MAX_TOOL_CALLS` | Tool calls per ask, default 12; after that the model must answer |
| `CEM_AGENT_MAX_CONCURRENCY` | Asks answered at once per API process, default 4; another ask is refused at once with `503 agent_busy` |

## Adding a source system

Data steps (hub design, [section 9](docs/superpowers/specs/2026-11-27-cem-schema-design.md)). Add rows, not tables:

1. Insert a `core.source_system` row (and set the old system's successor if it replaces one).
2. Insert `code_map` rows translating its statuses, severities, priorities and classes.
3. Insert `shared_key_rule` rows if it uses another system's customer IDs (mark `key_is_salesforce_id` for Salesforce IDs).
4. Insert `sla_policy` rows for its service targets, and `measure_definition` rows if it produces measures.
5. Insert a `landing.feed` row for each entity it will load, with its expected interval and when it counts as late.
6. Write its loader (below).
7. When customers move from an old system to the new one, insert `source_cutover` rows. Until a customer has one, the new system's records for it are shadows.

These are data changes, made through reviewed SQL, not application code.

Writing the loader: copy `src/cem/ingestion/sources/example_http.py` and subclass `cem.ingestion.base.Loader`.

- Class attributes: `source_system` (the `core.source_system.code`) and `entity` (the feed's entity); optionally
  `load_kind` (`delta`, `full_compare` (see "full_compare loads"), `backfill`), `backfill_chunk`, and `bundle_key`.
- `fetch_page(ctx) -> Page`: fetch **one** page with `ctx.session.request(...)` so the rate limit and
  concurrency cap apply. A loader is stateless between pages: everything needed to continue is in the
  `FetchContext` (`watermark`, `progress_watermark`, `page_token`, `window_from`/`window_to`, `job_kind`).
- Return `Page(records, next_page_token, watermark)`. `next_page_token=None` ends the job (or the backfill chunk);
  `watermark` is the cursor reached once the page commits. Records are `SourceRecord(source_key, payload, is_deleted, source_updated_at)`.
- Optional: override `make_client(settings)` for auth headers or a base URL; implement `parity_projection(payload)`
  to support projection parity; `load_core` is only for feeds with `lands_in = 'core'`.
- Decorate the class with `@register` and put the module in `src/cem/ingestion/sources/`; it is imported at startup.
- **Strip content and personal data before returning records** (hub design section 11). Ticket, alert and
  finding descriptions, comments, payloads, messages and customers' personal data never reach CEM. Project
  each record to an explicit allow-list of fields (see `ALLOWED_FIELDS` in the example); never a deny-list.
- Record references to other systems' IDs in `identity_xref`, and leave steward-owned columns out of upserts.
- Hashing is strict and exact: a `Decimal` hashes as its full plain-notation text (every digit, no rounding to the
  ambient decimal context; an exponent beyond +/-1000, or more than 1000 fractional digits, trailing zeros included, is refused), and a value that overflows (a datetime at year
  9999 in a negative offset, an out-of-range `source_updated_at`) rejects that one row to `landing.rejected_row`,
  never the page. In your loader, derive `source_key` only from a string or integer id (see `_safe_key` in the
  example), convert dates inside the per-item `try`, cap the cursor at the clock read before the pass's first request and carry that clock to every page in the page token
  (the example uses `"<page>|<iso>"`), so a change made between two pages cannot push the cursor past an item already read.
  An item dated after it is loaded and ignored for the cursor (never clamped: a clamped value matches every later
  `updated_since` and loses changes on every run). Subtract ONE fixed overlap (`QUERY_OVERLAP`) from the cursor when the query
  value is built, never when it is stored, so the cursor stays a true high-water mark; hash dedupe skips an unchanged row's new version, but the overlap is NOT free: every run re-reads the window and
  its unchanged rows are locked and logged by the upsert, and a rejected item inside it is rejected again on every run while the
  cursor stands still: it no longer adds a `rejected_row` (the open one stays, see "One open reject per item"), but each run still counts it in
  `rows_rejected` and `reject_ratio_24h`, so the overlap still costs reads, locks and a rejected-row count. The example's overlap is `ExampleHttpLoader.query_overlap`
  (5 minutes; a loader whose source has an inclusive `updated_since` and commits in order sets it to `timedelta(0)`). A live job never
  stores a cursor below the one it started from. The `"<page>|<iso>"` token is forward-only: an older worker cannot read it, so drain or replace
  every worker before a paged job continues.
  Treat a response without `next_page` (or with anything but null or a greater integer) as an error, not as the end of
  the data. Merge the configured URL's query string instead of replacing it (the example does:
  `?tenant=1` is kept, the loader's own `page` / `updated_*` parameters win on a clash).
- **Do not use offset / page-number paging for a delta load of a set that is being updated.** When the source orders by a field
  that changes (`updated_at`), an item updated between two pages jumps to the front and pushes another item over the page
  boundary, so that item is missed in the pass and can stay missed run after run; the overlap does not help. Use a keyset
  cursor (the last `updated_at` plus id) or a snapshot cursor the source holds still for the pass. The example pages by
  number only because its endpoint is imaginary.
- Read through `ctx.session`: `read_bounded(...)` returns the decoded body of a successful response through a byte limit, and
  `request(..., max_bytes=...)` does the same for a response you want to inspect. Every exchange runs under
  `CEM_INGEST_HTTP_TOTAL_TIMEOUT_S` (unset: the larger of 300 s and twice `CEM_INGEST_HTTP_TIMEOUT_S`; a value you set must exceed `CEM_INGEST_HTTP_TIMEOUT_S`), counted after the wait for the
  concurrency permit and the rate limit, so a source that drips bytes cannot hold a permit for ever.
- A `LoaderConfigError` (`cem.ingestion.errors`) or an HTTP 3xx/4xx other than 408/425/429 fails the job at once and is not
  retried; 5xx and transport errors are. A token is sent only over https outside `CEM_ENVIRONMENT=dev`.
- Add unit tests with a fake session (see `tests/unit/test_example_http.py`).

## Logging

Logging conventions: see `src/cem/logging.py`. Every process (`cem-api`, `cem-worker`, `cem-scheduler`, `cem-cli`) logs
one-line JSON events (`CEM_LOG_JSON=false` for a console renderer) with `timestamp` (UTC), `level`, `message`
(constant) and the deploy context `service`, `version`, `environment`, `instance` (`host:pid`).

- **One event per request**: `request_completed` carries `method`, `route` (the full template, e.g.
  `/api/v1/ingest/jobs/{job_id}`, or `unmatched`: also the route of a request refused 413 on its declared `Content-Length`, which is
  decided before routing; a chunked body that is too large logs its real route), `status_code`, `duration_ms`, `outcome`
  (`success`, `client_error`, `denied`, `declined`, `cancelled`, `failure`), `request_id`, `app`, `scope`,
  `error_code` and business ids (`job_id`, `parity_id`). A returned 4xx is INFO, a 5xx is ERROR, health probes are
  DEBUG, a client disconnect is `cancelled`. Query strings, tokens and the actor are never logged. Routes add
  fields through `cem.api.middleware.request_log(request)`.
- **Request ids**: an incoming `X-Request-ID` is accepted only if it matches `[A-Za-z0-9._-]{1,64}`; it is echoed on
  every response, including the 500.
- **Errors** are recorded as value-free fields (`cem.logging.error_fields`): `error_type`, `root_error_type`,
  `error_code`, `frames` and a capped `causes` chain. Exception messages are never logged (they can echo SQL
  parameters or keys). An unhandled exception is logged exactly once, by the outermost request middleware; one raised after the response
  had started keeps the status already sent but is logged `outcome=failure` at ERROR.
- **Audit**: failed authentication is the separate `auth_denied` event (`category=authentication`,
  `outcome=denied`, `reason` = `missing_key` | `invalid_key` | `forbidden_scope` | `bad_actor_header`), emitted by
  `cem.logging.audit_event` on the `cem.audit` logger, which is never filtered by `CEM_LOG_LEVEL`.
- **Levels**: `CEM_LOG_LEVEL` (`DEBUG` | `INFO` | `WARNING` | `ERROR` | `CRITICAL`, case-insensitive, validated at
  startup) applies to the `cem` loggers only; the root logger and third parties (SQLAlchemy, httpx, psycopg) stay at
  WARNING. uvicorn's access log is disabled (it records client addresses and query strings).
- **Backstop**: a redaction processor masks values under secret-like keys (`token`, `secret`, `password`,
  `authorization`, `api_key(s)`, `cookie`, `database_url`) and any string shaped like `name:scope:secret` or a bearer
  token. `tests/unit/test_log_canary.py` runs a real uvicorn server and asserts no canary secret reaches the output.
- **Worker and purge events an operator should watch** (all value-free): `load_deferred` (a run's partition lock timed
  out behind a purge; no attempt counted), `job_deferred` (the requeue after it; ERROR once the delays imposed on a job
  add up to more than an hour; a pause or a wait for a place between deferrals does not count), `job_defer_retried`
  (WARNING: the deferral's write failed and is tried once more), `job_claimed_twice` (WARNING: the spawn guard caught a claim of a job this bundle is
  still running and handed it back; no attempt), `claim_failed` (a claim that failed or timed out; repeats of a refill
  failure are WARNING with `repeat=true` and `failing_for_s`, no traceback, and ERROR again every 15 minutes),
  `heartbeat_failed` (WARNING: a renewal failed or timed out), `lease_expired_unrenewed` and `lease_not_renewed`,
  `lost_job_recancelled` and `shutdown_job_recancelled` (WARNING: a job whose close hung is cancelled again after a lease,
  by the heartbeat or by the shutdown), `job_release_failed` (ERROR: a release failed; the lease expires and the job is
  reclaimed), `job_setup_failed` (ERROR: the loader or its session could not be built; the run is retried or failed), `job_write_lost` (WARNING: a requeue, failure or deferral, or the runner's own end of a non-retryable failure, matched nothing because the lease was reclaimed first; the job is logged `lost`), `feed_enqueue_busy` (WARNING: the scheduler skipped a feed whose queued job was locked by another transaction; the next tick retries it), `job_crashed` (ERROR: the worker's own bookkeeping for a job failed; the lease expires and the job is
  reclaimed), `refill_suspended` (WARNING: the refill is skipped because the heartbeat is failing), and from the
  scheduler `feed_held_off` and the `held_off` count on `scheduler_tick`, `scheduler_maintenance_failed` (ERROR: a
  purge step failed; retried on the next pass), `shadow_job_purged` (`job_id`, `partition_state`, and `previous_state`
  only when a concurrent purger moved the job on) and `shadow_detach_handled_elsewhere` (INFO: our detach failed but
  another purger had handled the job; `error_type` and `sqlstate`, the latter null when the error carries none).
- `/api/v1/health/ready` logs only when readiness changes (healthy to unhealthy and back), not on every probe.

## Running it

**Docker.** `docker compose --profile app up --build` (or `podman compose`) starts PostgreSQL, applies the
migrations, then runs the API on `http://127.0.0.1:8000` (`CEM_API_PORT` moves it), the worker, the
scheduler and the daily rollup, all with `CEM_ENVIRONMENT=dev`. This needs Docker Compose 2.24+ (with podman-compose only 1.6.0 is
verified); an older Docker Compose cannot parse the file at all, so `make db-up` fails too. Set `CEM_API_KEYS`
in `.env` or the shell first; of the other settings in `.env` only `CEM_OPENROUTER_*` reach the containers. For
the dlt feeds, copy `.env.ingest.example` to `.env.ingest` (optional; read by the worker only) and
[register the feeds](docs/ingestion-dlt.md). Stop with `docker compose --profile app down` (the data volume stays).

**Azure App Service.** Azure runs the source on its built-in Python runtime, not the image: see
[docs/deploy-azure-app-service.md](docs/deploy-azure-app-service.md) (its steps are untested). Both ways start
the processes with `scripts/run/{api,worker,scheduler,rollup}.sh`.

## Local development

Prerequisites: [uv](https://docs.astral.sh/uv/), Python 3.12+, and podman or docker for the local PostgreSQL 18
(`docker-compose.yml`: an image with TimescaleDB, pgvector and Apache AGE, built on the first `make db-up`; its
data volume is new, so data in a former PostgreSQL 17 volume is not carried over; Postgres listens on 127.0.0.1 only, port 5432 or `CEM_DB_PORT`). With podman run
`make db-up CONTAINER=podman` (needs a compose provider such as podman-compose; or `COMPOSE=podman-compose`).

The development database sorts text with the ICU collation `en-US` (`POSTGRES_INITDB_ARGS` in
`docker-compose.yml`), because its image is Alpine, whose libc would sort by code point. This is close to Azure's
`en_US.utf8` (glibc) but not identical to it. The collation is fixed when the database cluster is created: recreate
an existing `cem_pg18data` volume (`docker compose --profile app down -v`, which **deletes the local data**).

```
cp .env.example .env     # then edit: UNCOMMENT and set CEM_API_KEYS (empty = every call is refused)
make install             # uv sync
make db-up               # start PostgreSQL 18 on localhost:5432 (user, password and database: cem)
make db-migrate          # uv run cem db upgrade (head; for a fresh dev database, never a deployed hub)
make serve               # uv run cem serve  (http://127.0.0.1:8000/docs)
make lint                # ruff check + ruff format --check
make format              # ruff check --fix + ruff format
make typecheck           # mypy src
make test                # unit tests: pytest -m "not integration"
make test-integration    # starts the DB, creates cem_test, runs pytest -m integration
make test-schema         # SQL regression scripts against the draft schema (psql command in PSQL)
make test-schema-migrated  # the same scripts against a database built by the migrations (also needs TEST_DB_URL)
# e.g. (PSQL must reach the same server as TEST_DB_URL):
#   make test-schema-migrated PSQL="podman exec -i dbarch-pgtest psql -U postgres" \
#     TEST_DB_URL=postgresql+psycopg://postgres@127.0.0.1:5432/postgres
```

**Tests.** Unit tests need no database. Integration tests need PostgreSQL 18 with `timescaledb`, `vector` and `age` available (and `timescaledb` and `age` preloaded), and are skipped unless
`CEM_TEST_DATABASE_URL` is set; the URL names a server and a role that may create databases (any existing database on
it, normally `postgres`). That database is not touched: the tests create a throwaway `cem_it_<random>_test` on that server, apply
every migration to it and drop it at the end. `make test-integration` sets it to
`postgresql+psycopg://cem:cem@localhost:5432/cem_test` (override with `TEST_DB_URL=...`).

**Migrations.** `uv run cem db upgrade [REVISION]` (default `head`) runs Alembic against `CEM_DATABASE_URL`, using the
`alembic.ini` next to the package (never one in the current directory).
Deploy a migration before the worker and scheduler code that uses it (0007 is the exception: code first). See "Deploying migrations".
On a deployed hub name the target revision: 0007 and 0008 each have their own runbook, so never cross them with a bare `cem db upgrade`.

### Deploying migrations

- **Back up first.** Take a backup or note a point-in-time-restore (PITR) point right before `cem db upgrade`.
- **Forward-fix only.** Downgrades are not supported (every revision's `downgrade` raises, except 0005's,
  which only works on a database whose head is 0005: from head, 0010's, 0009's, 0008's, 0007's and 0006's `downgrade` raise first). To go back, restore the backup / PITR point, or ship a new migration
  that fixes forward.
- **One transaction per migration.** Each revision commits on its own (`migrations/env.py`), so its locks are
  released when it commits; a failure rolls back that revision only, and the ones before it stay applied.
- **0003 deploy order.** Migrate 0003 first, then deploy the code that writes the `stopped` batch status.
  Every reader of `landing.v_feed_health.last_run_status` must accept `stopped`. Once a `stopped` row exists,
  only a forward fix goes back.
- **0003 index step.** After its transaction commits, 0003 builds `load_batch_last_success_idx`,
  `load_batch_running_idx` and `load_batch_failed_idx` with `CREATE INDEX CONCURRENTLY`, then validates its CHECKs. Both run
  in autocommit on the server's default timeouts (no session-level `SET`, which a transaction-mode pooler does not keep).
  Neither blocks writers, but the index build waits for every transaction older than its snapshot, database-wide: run
  `uv run cem db upgrade 0003` in a quiet window. If it is interrupted, a re-run is safe (an invalid leftover index is dropped and rebuilt).
- **0003 validation step.** The CHECKs are the widened status set and `load_batch_check` / `load_batch_check1`
  (`finished_at` is NULL exactly while running, and never before `started_at`). One `ALTER TABLE ... VALIDATE CONSTRAINT`
  statement validates all three (one lock, one scan of `load_batch`) and fails if an older row breaks one of the two.
  - Pre-flight, on the database before you upgrade (it should return no row):
    `SELECT load_batch_id, status, started_at, finished_at FROM landing.load_batch WHERE (status = 'running') <> (finished_at IS NULL) OR finished_at < started_at;`
  - If validation fails, the CLI prints `database_error: IntegrityError [<sqlstate>] <constraint>` naming the check.
    Fix the rows that query returns, then re-run `uv run cem db upgrade 0003`: that is safe.
  - Until then Alembic stays at 0002, and the new checks are already enforced on every new or updated row.
  - Every writer of `load_batch` must satisfy both checks once the file has committed.
- **0007 (reject dedupe): code first. Do these six steps in order.**
  1. **Grant** (first): `GRANT SELECT, INSERT, UPDATE (payload, load_batch_id) ON landing.rejected_row TO <loader
     role>;` Without it the code-first window looks healthy, then every page with a keyed reject fails once the
     index exists. The schema owner needs nothing.
  2. **Deploy the new code and replace EVERY worker and scheduler.** Older code fails the page on every duplicate
     open reject once the index exists. A hub below 0006: `uv run cem db upgrade 0006` first, then deploy and replace,
     then step 4 (with no running worker, go straight to 0007). Without the index a bad item still adds a row per run.
  3. **Pre-flight** (informational): each group it lists keeps one row open and `open_rows - 1` are resolved.
     `SELECT source_system_id, entity, source_key, reason, count(*) AS open_rows FROM landing.rejected_row
     WHERE resolved_at IS NULL AND source_key ~ '[^\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]' AND octet_length(source_key) <= 2048 GROUP BY 1, 2, 3, 4 HAVING count(*) > 1;`
  4. **Upgrade:** `uv run cem db upgrade 0007` (not a bare `cem db upgrade`: it would go on to 0008, which has its own runbook). A lock wait over 5 s fails it with `error: database_unavailable:
     LockNotAvailable` (exit 3): nothing was applied, re-run in a quiet window. An entity name over about 600 bytes
     with an open reject of a very long key fails it with `ProgramLimitExceeded` (exit 3, not retryable): resolve those first.
  5. **`VACUUM (ANALYZE) landing.rejected_row`** (the resolved extras are new row versions).
  6. **After the last old worker is gone**, resolve old-form clipped keys (511 characters and `…`) that a new-form row
     of the same feed and reason replaced (re-run until it updates nothing; other keys ending in `…` stay open; `enable_nestloop` keeps it linear):
     ```sql
     BEGIN; SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY'; SET LOCAL enable_nestloop = off;
     UPDATE landing.rejected_row SET resolved_at = now() WHERE rejected_row_id IN (
       SELECT o.rejected_row_id FROM landing.rejected_row o WHERE o.resolved_at IS NULL
       AND char_length(o.source_key) = 512 AND right(o.source_key, 1) = '…' AND EXISTS (
         SELECT 1 FROM landing.rejected_row n WHERE n.source_system_id = o.source_system_id
         AND n.entity = o.entity AND n.reason = o.reason AND n.resolved_at IS NULL
         AND char_length(n.source_key) = 512 AND left(n.source_key, 480) = left(o.source_key, 478) || '…#')
       ORDER BY o.source_key COLLATE "C", o.reason COLLATE "C" LIMIT 1000 FOR UPDATE OF o); COMMIT;
     ```
  - What it does, in one transaction that cannot half-apply (details in the SQL header): resolves
    (`resolved_at = now()`, one value, the only mark of them) every open reject except the newest of its source system,
    entity, key and reason, deletes nothing, then builds the partial unique index `rejected_row_open_key_idx`. Extras
    keep their payload, batch and `rejected_at`; a kept row without a payload takes its group's newest. Blank or
    over-2048-byte keys are neither resolved nor indexed. `v_feed_health.open_rejected_rows` drops once.
  - Locks: `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`: writers of `rejected_row` (a loader recording a reject, a
    person resolving one) and VACUUM wait until it commits; readers do not. About 0.6 s for 200,000 open rows, 2 s
    for 400,000 with 200,000 extras; the table can more than double and the statement needs temporary disk (232 MB
    there). Not `CREATE INDEX CONCURRENTLY`: that fails on a duplicate arriving while it runs.
  - Recording 1, 50 and 500 rejects over 200,000 open ones takes about 1.3, 2.5 and 12 ms (8 ms if nothing changes).
    The check for rejects already open is bounded by the page's keys, but without current statistics it reads the
    feed's open rows once per 1,000-reject slice (cost grows with page size x open rows): 60,000 new rejects over
    60,000 open rows take 2 s (0.9 s without the check), over 200,000 open rows 4-5 s (about 1 s); step 5 removes it.
  - Way back: `DROP INDEX landing.rejected_row_open_key_idx;` lets older code run again (the new code runs without
    it) but dedupe is off; `cem db upgrade` will not rebuild it (the database is stamped 0007 or later): run `psql "${CEM_DATABASE_URL/+psycopg/}" -v
    ON_ERROR_STOP=1 -1 -f migrations/sql/0007_reject_dedupe.sql` (non-zero exit on failure). A page that checked just
    before the drop fails once (42P10), is retried. An invalid or differently defined index of that name fails the
    page (`RejectIndexUnusableError`, 42P10) until dropped and rebuilt (above).
- **A hub whose baseline was loaded with psql** (not through Alembic) has no `alembic_version` row: mark it
  with `uv run alembic stamp 0001` once (from the repository root, `CEM_DATABASE_URL` set; a bad one prints `FAILED: invalid configuration: ...`), then `uv run cem db upgrade 0006`, then the 0007 runbook, then the 0008 runbook ("Migration 0008"). A bare `cem db upgrade` here would run 0003, 0007 and 0008 in one call without their runbooks.

#### Migration 0008: schema revision 10

0008 brings the hub to schema revision 10: cut-over windows, a per-statement rebuild queue, http(s) URL checks and the
triggers the draft has and 0007 lacks. The file is `migrations/sql/0008_schema_rev10.sql`; its header lists every change,
every lock and the re-run rules. The file commits before the last steps, so a failed upgrade is not all-or-nothing: see
"Failure states".

**Precondition.** The database must be at 0007 before this runbook starts: `SELECT version_num FROM alembic_version;` returns
`0007`. A database at 0006 first does the 0007 steps (code first), ending with `uv run cem db upgrade 0007`, and only then
this runbook. 0007 is code first, 0008 is migrate first; a bare `cem db upgrade` from 0006 would run both without either
runbook.

**Runbook.**

1. Back up, or note a point-in-time-restore point. Going back is a forward fix only.
2. For every role that writes links or inserts child customers: `GRANT UPDATE (created_at) ON core.customer TO <role>;`
   (column level, never table level; design section 12). It works at 0007, so do it before the upgrade.
3. Make the grants that already work at 0007: the groups `queue`, `ticket_read`, `ticket_read_cols`, `merge_cols`, `sla_result`, `cutover_read`, `audit_core`,
   `audit_fin` and `cost_entry_read` of "Grants", for the writers each one names (the objects exist before the upgrade; what a
   holder of each group can do is described under "Grants": grant them to those writers only). Without them the writers of
   tickets, alerts, SLA results, links, customers, cut-overs and of the audited tables fail with `permission denied` from the
   moment the file commits, and so do the writers of the tables of the last sentence of this step whose rights on
   `summary.rebuild_queue` are narrower than that sentence says, calls of `core.merge_customer()` with column-level `UPDATE` on
   `core.customer`, and superseding entries with column-level `SELECT` on `fin.cost_entry`. **Every role that writes `core.ticket` (insert, update or delete) needs `SELECT` on `core.ticket` (group `ticket_read`), whichever
   column it changes (a bookkeeping column such as `source_url` too) and whatever else it holds. Roles that insert, delete, or
   update a column that counts also need `queue`; a role that updates other columns needs `ticket_read` only. Why: the
   triggers of 0008 read `core.ticket` as the caller when a ticket is in a migration chain (and the update trigger always
   does); the 0006 triggers read less of it (nothing on a delete, fewer columns on an insert or update), and a ticket outside a chain never reaches the read, so a quick test with unchained
   tickets can pass and a chained one fail with `42501` from the commit on. `ticket_read` is table-level `SELECT`. A role
   that must stay column-restricted takes the group `ticket_read_cols` instead: `SELECT` on the six columns `ticket_id`,
   `migrated_from_ticket_id`, `chain_root_ticket_id`, `chain_depth`, `opened_at` and `source_identity_id` (tested for updates,
   deletes and inserts of chained tickets; leaving out any one of them fails some statement). A role that reads `fin.cost_entry` by columns only and inserts
   superseding entries needs `cost_entry_read`. A role with column-level rights that calls `core.merge_customer()` needs `merge_cols`,
   and a writer of `core.deal`, `core.deal_offering_override`, `core.identity_allocation`, `core.measure_definition`, `core.sku`,
   `core.sku_offering_map`, `core.sold_line`, `core.source_cutover` or `core.unit_conversion` that does not hold table-level `SELECT`
   on `summary.rebuild_queue` (column-level `SELECT` on the columns of 0006 is not enough) needs `queue`; a `core.source_cutover`
   writer needs `queue` unless it holds table-level `SELECT` and `INSERT` on
   `summary.rebuild_queue`, and `queue_xid` is not enough for it (details, and a
   smaller grant for the other eight that is possible only after the upgrade, under "Grants").**
4. List and keep what the upgrade resets. Save the output of all four queries (psql `\o`, or copy it): step 11 sets it again. With `quote_all_identifiers = on`
   (a database or role default) the names print quoted, and the queries list the same rows.
   - Options of the views (`CREATE OR REPLACE VIEW` clears them):
     `SELECT oid::regclass, reloptions FROM pg_class WHERE relkind = 'v' AND reloptions IS NOT NULL AND relnamespace IN (SELECT oid FROM pg_namespace WHERE nspname IN ('core', 'fin', 'landing', 'summary'));`
   - Grants on the three views the file drops and creates again and on the four-argument `core.deal_quantity` (it is dropped;
     the new six-argument one has the default `EXECUTE` for `PUBLIC`; no row means the default):
     `SELECT oid::regclass::text AS object, relacl::text AS acl FROM pg_class WHERE oid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) AND relacl IS NOT NULL UNION ALL SELECT oid::regprocedure::text, proacl::text FROM pg_proc WHERE oid = to_regprocedure('core.deal_quantity(text,numeric,numeric,numeric)') AND proacl IS NOT NULL;`
   - What a dropped and recreated view loses besides that (`core.v_deal_review`, `core.v_deal_offering`, `summary.v_rebuild_pending`):
     column grants, comments (of the view and of its columns), `INSTEAD OF` triggers, rules and column defaults. One row each:
     `SELECT 'column grant' AS what, a.attrelid::regclass::text AS object, a.attname || ' ' || a.attacl::text AS value FROM pg_attribute a WHERE a.attrelid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) AND a.attacl IS NOT NULL UNION ALL SELECT 'comment', c.oid::regclass::text, obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.oid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) AND obj_description(c.oid, 'pg_class') IS NOT NULL UNION ALL SELECT 'column comment', a.attrelid::regclass::text, a.attname || ': ' || col_description(a.attrelid, a.attnum) FROM pg_attribute a WHERE a.attrelid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) AND a.attnum > 0 AND col_description(a.attrelid, a.attnum) IS NOT NULL UNION ALL SELECT 'trigger', t.tgrelid::regclass::text, pg_get_triggerdef(t.oid) FROM pg_trigger t WHERE t.tgrelid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) AND NOT t.tgisinternal UNION ALL SELECT 'rule', r.schemaname || '.' || r.tablename, r.definition FROM pg_rules r WHERE r.schemaname || '.' || r.tablename IN ('core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending') UNION ALL SELECT 'default', d.adrelid::regclass::text, a.attname || ' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum WHERE d.adrelid IN (SELECT to_regclass(n) FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n);`
   - Triggers that are not in the default firing mode (`D` disabled, `R` replica, `A` always; `CREATE OR REPLACE TRIGGER` makes
     them `O` again; the file replaces triggers on the tables of the hub, the partitions of `core.alert` included; the old
     trigger `identity_link_rebuild` is replaced by `identity_link_rebuild_ins` and `identity_link_rebuild_upd`, so a mode listed for it
     applies to both new ones):
     `SELECT tgrelid::regclass, tgname, tgenabled FROM pg_trigger WHERE NOT tgisinternal AND tgenabled <> 'O' AND tgrelid IN (SELECT c.oid FROM pg_class c WHERE c.relnamespace IN (SELECT oid FROM pg_namespace WHERE nspname IN ('core', 'fin', 'landing', 'summary'))) ORDER BY 1, 2;`
5. Run the pre-flight queries (see "Pre-flight") and fix every row they return. Run each fix in a session that is UTC
   with `DateStyle = ISO, MDY`: the guards refuse other sessions.
6. If `summary.rebuild_queue` holds very many processed rows, delete the old ones (the conversion rewrites day rows under
   a lock): `DELETE FROM summary.rebuild_queue WHERE processed_at IS NOT NULL AND processed_at < now() - interval '30 days';`
7. End long-running and idle transactions. The index steps wait for every older transaction in the database and have no
   timeout. List them, oldest first:
   `SELECT pid, usename, state, xact_start, left(query, 60) AS query FROM pg_stat_activity WHERE datname = current_database() AND xact_start IS NOT NULL AND pid <> pg_backend_pid() ORDER BY xact_start;`
8. Stop merges, writers and readers of the hub tables (the API included), or pick a quiet window. Do not detach or attach
   partitions during the upgrade. They stay stopped until step 12.
9. Run one upgrade at a time, and with one login role for all upgrades: `uv run cem db upgrade 0008`. If it prints nothing for a
   long time, it is waiting for older transactions (any running or idle one, there is no timeout: the query of step 7
   lists them) or for a lock (the file's lock waits end after 5 s with an error). A session that waits for a lock shows here:
   `SELECT pid, pg_blocking_pids(pid) AS blocked_by, wait_event_type, state, left(query, 60) AS query FROM pg_stat_activity WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0;`
10. Check the version: `SELECT version_num FROM alembic_version;` must return `0008`. If the CLI printed an error, see
    "What the CLI prints", fix the cause and run it again.
11. Run the infrastructure's grants, the `cutover_new` group of "Grants" for the writers of links, customers and
    cut-overs and the job groups (`job_refresh`, `job_purge`, `job_claim`) for the roles that run those jobs (their objects
    exist only now), and `queue_xid` for a writer of the nine tables of step 3, `core.source_cutover` excepted, that you give it instead of `queue`, then set again what step 4 listed: the options of the views (`ALTER VIEW <view> SET (<option> = <value>)`),
    the grants and column grants, comments, `INSTEAD OF` triggers, rules and column defaults of the three views, the `REVOKE` on
    `core.deal_quantity` (the new six-argument one: `REVOKE EXECUTE ON FUNCTION core.deal_quantity(text,numeric,numeric,numeric,numeric,numeric) FROM PUBLIC;`
    if the old one had it) and the firing mode of every trigger it listed (`ALTER TABLE <table> DISABLE TRIGGER <name>`,
    `ENABLE REPLICA TRIGGER <name>` or `ENABLE ALWAYS TRIGGER <name>`; a mode listed for `identity_link_rebuild` is set on
    `identity_link_rebuild_ins` and `identity_link_rebuild_upd`, the old name no longer exists). Create again the objects of yours
    that you dropped for the pre-flight (see "Pre-flight", last item), in the reverse order.
12. Start the writers, the API and the merges again, and deploy the code and the rebuild job that use `summary.claim_rebuild()`.
13. Schedule the operations (see "Operations to schedule").

**Pre-flight.** The wrapper runs five read-only checks first, and again on every re-run. If any finds a row, it fails with
one error naming every `table.column` and count (never a value) and the objects of check five. Run the same queries yourself;
each should return no row.

- URLs, one query per column. `<table>.<column>` is each of `core.source_system.record_url_template` and `source_url` of
  `core.source_identity`, `core.ticket`, `core.alert`, `core.deal`, `core.sold_line`, `core.automation_rule`,
  `core.health_finding` and `core.journey_event`:
  `SELECT * FROM <table> WHERE <column> IS NOT NULL AND <column> !~* '^https?://';`
  Fix each row: correct the URL or set it to NULL.
- Queue rows the file cannot convert (a day row for a customer without an identity, or an `all_sold` row with a target):
  `SELECT * FROM summary.rebuild_queue WHERE (scope IN ('ticket_day', 'alert_day') AND source_identity_id IS NULL AND customer_id IS NOT NULL) OR (scope = 'all_sold' AND (source_identity_id IS NOT NULL OR customer_id IS NOT NULL));`
  Before 0008, correct the row. After the file has committed, queue rows are immutable: `DELETE` the bad row and insert a
  correct one.
- Duplicate open proposals (the new unique index refuses them). Each group is one identity and customer with the ids of its
  proposals:
  `SELECT source_identity_id, customer_id, array_agg(identity_link_id ORDER BY identity_link_id) FROM core.identity_link WHERE link_status = 'proposed' AND valid_to IS NULL GROUP BY source_identity_id, customer_id HAVING count(*) > 1;`
  Links cannot be deleted. Reject all but one proposal of each group (the check `identity_link_check1` demands `decided_by`
  on a rejected link, so set all three columns):
  `UPDATE core.identity_link SET link_status = 'rejected', decided_by = '<who>', decided_at = now() WHERE identity_link_id = ANY ('{<all ids of the group but the first>}');`
- Customers on a loop of `COALESCE(merged_into_customer_id, parent_customer_id)`. The cut-over window views follow that
  chain for at most 40 levels and would compute wrong windows. This query lists the customers on a loop, with their
  parents. It ends on any data and finds loops of up to 41 customers; a customer that only leads into a loop is not
  listed:
  `WITH RECURSIVE walk(start_id, customer_id, lvl) AS (SELECT customer_id, COALESCE(merged_into_customer_id, parent_customer_id), 1 FROM core.customer WHERE COALESCE(merged_into_customer_id, parent_customer_id) IS NOT NULL UNION ALL SELECT w.start_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id), w.lvl + 1 FROM walk w JOIN core.customer c ON c.customer_id = w.customer_id WHERE w.customer_id <> w.start_id AND w.lvl < 41 AND COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL) SELECT c.customer_id, c.merged_into_customer_id, c.parent_is_overridden, c.source_parent_customer_id, c.override_parent_customer_id, c.parent_customer_id FROM core.customer c WHERE c.customer_id IN (SELECT start_id FROM walk WHERE customer_id = start_id) ORDER BY c.customer_id;`
  Fix ONE customer of each loop, and pick one whose `merged_into_customer_id` is NULL (a merge cannot be undone, and a
  merged customer follows its merge, not its parent). Look at the parents first. If `parent_is_overridden` is true there,
  clear the override (or set `override_parent_customer_id` to the right parent):
  `UPDATE core.customer SET parent_is_overridden = false, override_parent_customer_id = NULL WHERE customer_id = <customer_id>;`
  Otherwise clear the source parent (or set the right one):
  `UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = <customer_id>;`
  Run the query again until it returns no row. If every customer of a loop is merged, no UPDATE can repair it: restore
  from the backup or ask the schema owner.
- Objects of yours that depend on an object the file drops. The file drops the views `core.v_deal_offering`,
  `core.v_deal_review`, `summary.v_rebuild_pending` and `core.v_cutover_identity` and the functions `core.cutover_window(text)`,
  `core.ticket_chain_head(bigint)`, `core.ticket_effective_parent(bigint)` and `core.deal_quantity(text,numeric,numeric,numeric)`
  without `CASCADE`: anything of yours that depends on one of them stops the `DROP` with `2BP01` every time and leaves half state A.
  The check follows `pg_depend` (views and materialized views through their `_RETURN` rule, rules, functions with
  a `BEGIN ATOMIC` body or the row type of a dropped view in their signature, constraints, defaults, policies, triggers, indexes,
  columns of that row type) and leaves out the views the file replaces itself. Of a rule on a view the file drops it leaves out
  two things only: its `_RETURN` rule, and the rule's reference to its own view (or that view's row type). A rule on a dropped
  view that reads or calls anything else the file drops (another dropped view, `core.deal_quantity`, ...) is reported as
  `rule <name> on view <view>`: the file drops those objects one after the other, and a rule that still names one stops the
  `DROP` with `2BP01`. The check is conservative: it also reports such a rule when the file drops the other object only after
  the rule's own view (the rule would die first, and the upgrade would pass). It does not see the text of a plpgsql or `LANGUAGE sql 'string'` function body: such a function fails
  when it is called after the upgrade. Run it in a session with the search path and the quoting pinned (`RESET search_path; RESET quote_all_identifiers;`
  afterwards):
  `SET search_path = pg_catalog, pg_temp; SET quote_all_identifiers = off; WITH dropped_rel AS (SELECT to_regclass(n)::oid AS oid FROM unnest(ARRAY['core.v_deal_offering', 'core.v_deal_review', 'summary.v_rebuild_pending', 'core.v_cutover_identity']) n WHERE to_regclass(n) IS NOT NULL), target(classid, objid) AS (SELECT 'pg_class'::regclass::oid, oid FROM dropped_rel UNION ALL SELECT 'pg_type'::regclass::oid, t.oid FROM pg_type t JOIN dropped_rel r ON t.typrelid = r.oid UNION ALL SELECT 'pg_type'::regclass::oid, t.typarray FROM pg_type t JOIN dropped_rel r ON t.typrelid = r.oid WHERE t.typarray <> 0 UNION ALL SELECT 'pg_proc'::regclass::oid, to_regprocedure(n)::oid FROM unnest(ARRAY['core.cutover_window(text)', 'core.ticket_chain_head(bigint)', 'core.ticket_effective_parent(bigint)', 'core.deal_quantity(text,numeric,numeric,numeric)']) n WHERE to_regprocedure(n) IS NOT NULL) SELECT dependent FROM (SELECT DISTINCT CASE WHEN d.classid = 'pg_rewrite'::regclass AND EXISTS (SELECT 1 FROM pg_rewrite r WHERE r.oid = d.objid AND r.rulename = '_RETURN') THEN (SELECT CASE c.relkind WHEN 'm' THEN 'materialized view ' ELSE 'view ' END || c.oid::regclass::text FROM pg_class c WHERE c.oid = (SELECT r.ev_class FROM pg_rewrite r WHERE r.oid = d.objid)) WHEN d.classid = 'pg_class'::regclass AND d.objsubid <> 0 AND EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = d.objid AND c.relkind IN ('v', 'm')) THEN (SELECT CASE c.relkind WHEN 'm' THEN 'materialized view ' ELSE 'view ' END || c.oid::regclass::text FROM pg_class c WHERE c.oid = d.objid) ELSE pg_describe_object(d.classid, d.objid, d.objsubid) END AS dependent FROM pg_depend d JOIN target t ON t.classid = d.refclassid AND t.objid = d.refobjid WHERE d.deptype = 'n' AND NOT (d.classid = 'pg_rewrite'::regclass AND EXISTS (SELECT 1 FROM pg_rewrite r WHERE r.oid = d.objid AND r.ev_class IN (SELECT oid FROM dropped_rel) AND (r.rulename = '_RETURN' OR (d.refclassid = 'pg_class'::regclass AND d.refobjid = r.ev_class) OR (d.refclassid = 'pg_type'::regclass AND EXISTS (SELECT 1 FROM pg_type t WHERE t.typrelid = r.ev_class AND d.refobjid IN (t.oid, t.typarray))))))) x WHERE dependent <> ALL (ARRAY['view core.v_after_cutover_record', 'view core.v_alert_effective', 'view core.v_cutover_window', 'view core.v_health_finding_effective', 'view core.v_ticket_audit_mode', 'view core.v_ticket_effective', 'view core.v_ticket_live']) ORDER BY dependent;`
  The error reads `N object(s) depend on objects 0008 drops: <names>` (the first ten names, then `and N more`; control characters
  in a name are printed escaped). The fix, per object: save what you need to build it again BEFORE you drop it: for a view its
  definition (`SELECT pg_get_viewdef('<view>'::regclass, true);`), owner, grants (`relacl`, column grants `attacl`), options
  (`reloptions`), comment and defaults; for a function `SELECT pg_get_functiondef('<function>'::regprocedure);`, owner and `proacl`.
  Drop the objects of yours that depend on it first (a view of yours that reads your view goes before it: drop in dependency order,
  create again in the reverse order). For a rule: save its definition (`SELECT definition FROM pg_rules WHERE schemaname = '<schema>' AND tablename = '<view>' AND rulename = '<rule>';`),
  drop it (`DROP RULE <rule> ON <schema>.<view>;`) and create it again after the upgrade, against what replaces the view. For a column of a dropped row type, a column default, a CHECK constraint or an index that names
  a dropped function, change it in place (`ALTER TABLE ... ALTER COLUMN ... TYPE` or `DROP DEFAULT`, `DROP CONSTRAINT`) instead of dropping
  the table, and put it back after the upgrade. Then run the upgrade and create everything again against what replaces the dropped
  object: `core.v_deal_offering` and `core.v_deal_review` and `summary.v_rebuild_pending` come back with other columns
  (`ends_before_start`; no `max_rebuild_id`), `core.deal_quantity` with six arguments, and the cut-over objects
  (`core.v_cutover_identity`, `core.cutover_window`, `core.ticket_chain_head`, `core.ticket_effective_parent`) are replaced by the
  views `core.v_cutover_pair`, `core.v_cutover_default`, `core.v_cutover_window_expected`, `core.v_cutover_window` and
  `core.v_ticket_chain_head`: rebuild your object on those (the header of `migrations/sql/0008_schema_rev10.sql`, change 1, lists
  them). Step 11 creates the objects you dropped here again.

**Locks and duration.** The file starts `READ COMMITTED` itself (a database default of `REPEATABLE READ` or `SERIALIZABLE`
does not matter), then takes every lock it needs, in one fixed order, with `lock_timeout = 5s` (**5 s is per lock**, not for
the whole file). A busy object fails the file before it changed anything: run `cem db upgrade` again. In this order:

1. `ACCESS EXCLUSIVE` on 45 views: the 25 the file replaces, drops or creates, and every other view of `core`, `fin`,
   `landing` and `summary` that reads one of them or one of the tables in step 2, also through the functions a view calls.
   They are locked readers first (`ALTER VIEW IF EXISTS v SET SCHEMA <its own schema>`: it changes nothing, not even an
   option, a column default, a grant or a comment, and locks only that view; it needs `CREATE` on the schema, as the file's
   `CREATE OR REPLACE VIEW` does; a view that does not exist yet is skipped). A transaction that reads ONE of these views waits for the file
   and then runs: it cannot deadlock with it.
2. `ACCESS EXCLUSIVE` on `core.source_system`, `source_identity`, `identity_link`, `deal`, `sold_line`, `ticket`,
   `automation_rule`, `alert` (and its partitions), `health_finding`, `journey_event` (and its partitions) and
   `summary.rebuild_queue`.
3. `SHARE ROW EXCLUSIVE` (readers continue, writers wait) on `core.assignee`, `customer`, `identity_xref`,
   `measure_definition`, `shared_key_rule`, `sku`, `sla_policy`, `source_cutover`, `ticket_sla_result`,
   `unit_conversion`, `fin.cost_entry`, `fin.fx_rate`, `fin.sold_line_price` and `landing.source_record` (and its
   partitions).
4. `SHARE UPDATE EXCLUSIVE` on `landing.load_batch`.

They are held until the file's transaction commits, which includes the conversion of the queue rows and the cut-over window
fill at its end. The checks are added
`NOT VALID`, so no validating scan runs under these locks (the scans run after the commit under a lock that blocks no
writer). Not covered: a query or transaction that reads several views, a join of the tables with no view, a writer that
locks several of the tables in another order than the file, and `core.lookup_by_any_id` (it reads tables) can still deadlock with the file. PostgreSQL ends one of the two with `40P01`:
the file's transaction is rolled back, or the reader's query fails. Both are safe to retry. Stop such readers.

**Failure states.** A run that started below 0007 may have committed 0007 already: read `SELECT version_num FROM alembic_version;`
to see where it stopped (below `0007`: see the 0007 runbook, step 4; `0007` committed: if 0007 was not done through its runbook (an accidental bare upgrade from 0006), do its steps 1, 2, 5 and 6 now, stopping or replacing the old workers first, then continue with this runbook; version `0007` can also mean half state A or B of this file, see the two bullets below, and in half state B the capture of step 4 may be lost: restore view options, grants and trigger modes from the backup's catalog). The CLI output does
not say which revision failed. In order: pre-flight; `identity_link_open_proposal_uq` (`CREATE UNIQUE INDEX CONCURRENTLY`, first,
because the new `core.merge_customer` needs it); the file (one transaction); the other indexes (`CONCURRENTLY`;
`rebuild_queue_scope_day_idx` first, it serves the trigger probes while the others are rebuilt) and one
`VALIDATE CONSTRAINT` per table, in autocommit on the server's default timeouts; at last, in the transaction that stamps
the version, a check that every index exists, is valid and has the draft's definition, that the old
`rebuild_queue_ticket_day_idx` is gone and that every new check is validated. A same-named index with another definition is
dropped and built again. Everything is re-runnable.

- Failure in the unique index step or in the file (half state A): nothing of 0008 but, perhaps, `identity_link_open_proposal_uq`
  has changed (0007 plus that index; a lock timeout, a deadlock or a cancelled statement in the file leaves exactly this). Until the re-run, the old `core.merge_customer` fails with `23505` when both customers
  hold an open proposal for the same identity, and a loader's duplicate open proposal is refused. **Stop merges and run the
  upgrade again promptly.**
- Failure after the file, in an index, a `VALIDATE` or the final check (half state B): the file's changes are committed,
  Alembic stays at 0007, revision-10 code is in place and the new checks guard every new or updated row. **From the file's commit
  on, writes by roles that lack the grants of "Grants" fail with `permission denied`**: those of tickets, alerts, SLA results,
  links, customers, cut-overs and of the audited tables, those of the nine tables of the last sentence of runbook step 3 by a writer
  whose rights on `summary.rebuild_queue` are narrower than that sentence says, `core.merge_customer()` with column-level `UPDATE` on `core.customer`
  and superseding cost entries with column-level `SELECT`, unless the groups of runbook step 3 were made, and those of links,
  customers and cut-overs also until the `cutover_new` group is made (their triggers write the new cut-over tables as the
  caller). Run `cem db upgrade` again. If it stays stuck, make the `cutover_new` group right away, and the group `queue_xid` for the
  writers you give it instead of `queue`; both are made once more after 0008 only if a role was missed. A re-run runs the pre-flight again, which can stop it (see the table) although the file's
  changes stay.
- Two upgrades at once: the file's transaction and the final check lock the `alembic_version` row first (waiting at most 5 s)
  and stop with "the version is no longer 0007" when the other upgrade stamped 0008 meanwhile; the second one normally also
  stops with "being built by another session". In a race the outcome is one of these, each safe: an upgrade that ends with
  `database_unavailable: OperationalError` (read `root_error_type` in the log line: `DeadlockDetected`), "0008 is not
  complete" or a lock error, after which `cem db upgrade` is run again once. An index build by another login role is only
  recognised while the index is invalid: use one login role. A second upgrade drops an index an earlier run left behind
  (an invalid one, or one with another definition) only while the version is still 0007. **If one of two overlapping upgrades was
  killed** (kill, lost connection, server restart), check the seven indexes even when the version reads 0008; the query
  returns seven rows, every `indisvalid` must be `t`, and `indisunique` must be `t` for `core.identity_link_open_proposal_uq` and `f` for the other six:
  `SELECT n.nspname || '.' || c.relname AS index, i.indisvalid, i.indisunique FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname || '.' || c.relname IN ('core.identity_link_open_proposal_uq', 'core.source_identity_sfkey_idx', 'summary.rebuild_queue_scope_day_idx', 'summary.rebuild_queue_done_idx', 'summary.rebuild_queue_identity_idx', 'summary.rebuild_queue_customer_idx', 'landing.load_batch_success_idx') ORDER BY 1;`
  An invalid or missing one, or one whose `indisunique` is wrong: `DROP INDEX CONCURRENTLY IF EXISTS <index>;` (the name the query
  printed), then build it again with its own statement below, each one on its own and outside a transaction (they are the
  definitions of `migrations/versions/0008_schema_rev10.py`). The first is `UNIQUE`: built without it, the new
  `core.merge_customer` fails with "there is no unique or exclusion constraint matching the ON CONFLICT specification" and a
  second open proposal is no longer refused, and the database stays stamped `0008`, so no re-run repairs it.

  ```sql
  CREATE UNIQUE INDEX CONCURRENTLY identity_link_open_proposal_uq ON core.identity_link (source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL;
  CREATE INDEX CONCURRENTLY rebuild_queue_scope_day_idx ON summary.rebuild_queue (scope, queued_xid, from_day) WHERE processed_at IS NULL;
  CREATE INDEX CONCURRENTLY source_identity_sfkey_idx ON core.source_identity (lower(core.sf_id18(source_key)));
  CREATE INDEX CONCURRENTLY rebuild_queue_done_idx ON summary.rebuild_queue (processed_at) WHERE processed_at IS NOT NULL;
  CREATE INDEX CONCURRENTLY rebuild_queue_identity_idx ON summary.rebuild_queue (source_identity_id, queued_xid) WHERE processed_at IS NULL AND source_identity_id IS NOT NULL;
  CREATE INDEX CONCURRENTLY rebuild_queue_customer_idx ON summary.rebuild_queue (customer_id, queued_xid) WHERE processed_at IS NULL AND customer_id IS NOT NULL;
  CREATE INDEX CONCURRENTLY load_batch_success_idx ON landing.load_batch (source_system_id, entity, finished_at DESC NULLS LAST) WHERE status = 'succeeded';
  ```

**What the CLI prints.** Each run is `uv run cem db upgrade 0008` (`CEM_ENVIRONMENT=dev`); if `alembic_version` is below 0007, the error is 0007's: see the 0007 runbook, step 4. A structured log line precedes only the
`database_*` errors.

| Printed on stderr | Exit | What it means and what to do |
| --- | --- | --- |
| `error: migration_error: 0008 pre-flight: core.ticket.source_url: 1 row(s) are not an http(s) URL; see README 'Deploying migrations'` | 2 | A pre-flight check found rows. Fix the rows it names and run again. On a first run nothing of 0008 has changed; on a re-run after half state A or B the earlier run's changes (the unique index, the file) stay, only this run changed nothing of 0008. A re-run runs the checks again. |
| `error: migration_error: 0008 pre-flight: 2 object(s) depend on objects 0008 drops: view public.v_x, function public.f(); see README 'Deploying migrations'` | 2 | Objects of yours depend on a view or function the file drops (see "Pre-flight", last item). Drop them, run the upgrade, create them again. Up to ten names, then `and N more`. |
| `error: migration_error: 0008: index summary.rebuild_queue_done_idx is being built by another session; run one upgrade at a time` | 2 | Another upgrade (or a session building that index) is running. Wait until it ends, then run again. |
| `error: migration_error: 0008: the version is no longer 0007 (another upgrade finished); nothing was changed by this run` | 2 | Another upgrade stamped 0008 while this one waited. Check `SELECT version_num FROM alembic_version;`: at 0008 there is nothing to do. |
| `error: migration_error: 0008: the version is no longer 0007 (another upgrade finished); this run stamps nothing` | 2 | The same, found by the final check at its end. The other upgrade's own final check decides whether the database is complete: run `cem db upgrade` again only if the version is still 0007. |
| `error: migration_error: 0008: the version is no longer 0007 (found: 0005); nothing was changed by this run` (also `this run stamps nothing`) | 2 | The table holds something other than `0007` or `0008` (`found: no version row` for an empty table, `found: 0007, 0008` for two rows): this is not another upgrade finishing. This run started because Alembic read `0007`, so the schema is at least 0007 and 0008 is not complete. **Do not stamp `0001`** (that recipe is for a hub loaded with psql; here it makes `cem db upgrade` fail with `DuplicateTable`). Look at `SELECT version_num FROM alembic_version;`, restore the single row with `uv run alembic stamp --purge 0007` (`CEM_DATABASE_URL` set), find out who changed the table, then run `cem db upgrade` again: it is re-runnable from half state A or B. |
| `error: migration_error: 0008: the version is no longer 0007 (another upgrade finished); index summary.rebuild_queue_identity_idx was not dropped` | 2 | A second upgrade found an index an earlier run left behind and the version had moved meanwhile: the index is left as it is. If one upgrade was killed (kill, lost connection), check the seven indexes even at 0008 (see "Failure states"). |
| ``error: migration_error: 0008 is not complete: index summary.rebuild_queue_done_idx is missing; the version stays at 0007, run `cem db upgrade` again`` | 2 | The final check found something missing or not validated. The file is committed. Run again. Two upgrades at once can also end here. |
| `error: database_unavailable: LockNotAvailable` | 3 | **In the SQL file**: a lock wait of 5 s ended. Half state A (the unique index is built, nothing else of 0008 changed): stop merges, find the session (the open-transactions query of runbook step 7, the blocker query of step 9), run again promptly. |
| `error: database_unavailable: DeadlockDetected` | 3 | **In the SQL file**: deadlock with a session that reads several of the locked views or tables (see "Locks and duration", "Not covered"); the file is rolled back, half state A. Run again promptly; stop such readers. |
| `error: database_unavailable: QueryCanceled` | 3 | **In the SQL file**: a statement was cancelled, normally by a `statement_timeout` that is the role's or the database's default (a lock wait counts against it: with 2 s it ends before the file's 5 s lock timeout). Half state A. Remove the timeout for the upgrade (see below), run again promptly. |
| `error: database_unavailable: OperationalError` | 3 | **Every other step**: the unique-index build before the file, the file's first statement (the lock on the version row), the index builds, `VALIDATE`, the final check's lock on the version row. Read the log line's `root_error_type`: `DeadlockDetected` (two upgrades at once), `LockNotAvailable` (another session holds the version row, i.e. another upgrade; the wait ends after 5 s), `QueryCanceled` (`statement_timeout`, see below), otherwise the connection (the class names it). State: unique-index build, nothing of 0008 changed (an invalid leftover index is dropped); version-row lock at the file's start, half state A; index builds, `VALIDATE`, final check, half state B. Run `cem db upgrade` again once (after overlapping upgrades, check the indexes first, see "Failure states"). |
| `error: database_error: DependentObjectsStillExist [2BP01]` | 1 | An object of yours that depends on a dropped view or function appeared after the pre-flight. The file rolled back (half state A at most). Drop the object (see "Pre-flight", last item), run again. |
| `error: database_error: IntegrityError [23505] identity_link_open_proposal_uq` | 1 | A duplicate open proposal appeared after the pre-flight. Nothing else of 0008 has changed. Fix it (see "Pre-flight"), run again. |
| `error: database_error: UniqueViolation [23505] cutover_identity_window_pkey` | 1 | **In the SQL file** (half state A). A chain of more than 40 customers on `COALESCE(merged_into_customer_id, parent_customer_id)` (a long chain of merges; the pre-flight lists loops of up to 41 customers only): the window views follow 40 levels, so a customer-scoped cut-over row near the bottom and one near the top reach the same identity through two tops and compute two windows for it. Delete the customer-scoped `core.source_cutover` rows of that family that sit more than 40 levels below its top (add them again once the chain is shorter), run again. |
| `error: database_error: IntegrityError [23514] ticket_source_url_check` | 1 | `VALIDATE` found a row that appeared after the pre-flight. The file is committed. Fix the row, run again. |

Removing a `statement_timeout` for the upgrade. A role default (`ALTER ROLE <role> SET statement_timeout`) and a database
default (`ALTER DATABASE <db> SET statement_timeout`) both apply, the role's first; `ALTER ROLE <role> RESET statement_timeout`
removes only the role's, so a database default stays and still cancels. Either run `ALTER DATABASE <db> RESET statement_timeout;`
(and set the old value again afterwards), or `ALTER ROLE <role> SET statement_timeout = 0;` for the role that runs the upgrade (it
overrides both; new sessions only) and `ALTER ROLE <role> RESET statement_timeout;` (or `SET statement_timeout = '<old>'`) when the upgrade is done.

**Behaviour changes.**

- Feed health: a failed backfill no longer counts in `consecutive_failures` and no longer makes a feed `failing` (API
  `/feeds/health` and `/feeds/late`); a feed that never succeeded counts its failures that are not backfills.
- Every writer must run with `DateStyle` exactly `ISO, MDY` (and UTC): `cem.db.transaction.transaction()` does.
- Rows of `core.source_cutover` change only at `READ COMMITTED`, and so does `core.merge_customer()` (marking a customer
  merged); other isolation levels are refused.
- `identity_link.link_status` moves one way (`proposed` to `confirmed` or `rejected`).
- A cost entry is marked superseded only by inserting its superseding row; no session setting authorises it any more. The
  origin of a merge override (`core.customer.parent_override_origin`) is a plain column.
- `TRUNCATE` is refused on `core.identity_link`, `core.source_cutover` and `landing.source_record`.
- `core.v_deal_offering` has a new column, `ends_before_start`, before `needs_review` (a reader that reads the columns by
  position sees them shift), and the quantity rule "1 means not stated" changed (`core.deal_quantity`, six arguments).
- Every insert, every delete and every update of a column that counts, on a ticket, an alert or an SLA result, queues
  rebuild rows: `summary.rebuild_queue` grows from the commit on, before any consumer exists to claim them.
- A full rebuild is queued (`reason = 'migration 0008'`) for the three rollups that had complete days: `ticket_daily`,
  `alert_daily` and `customer_offering_daily`. `customer_risk_daily` and `alert_step_daily` have no queue scope: their owner
  job must recompute them if their days are needed.
- Queue consumers must claim work with `summary.claim_rebuild()`. `max_rebuild_id` is gone from `summary.v_rebuild_pending`,
  and a failed run can no longer clear `processed_at`.
- `summary.v_missing_day` has a new column, `never_built`.
- Dropped: `core.cutover_window`, view `core.v_cutover_identity`, `core.ticket_chain_head`, `core.ticket_effective_parent`
  and the four-argument `core.deal_quantity`.
- `core.ensure_year_partitions()` no longer raises when it cannot create a partition: it logs `WARNING partition creation failed for: ...`
  and returns. Alert on any row of `core.v_partition_horizon` with `below_minimum` (see "Operations to schedule"); the view now lists every
  `RANGE`-partitioned table of `core` and `landing`, one without year partitions too.
- `core.identity_allocation` rows are written at `READ COMMITTED` only (other levels are refused); a write waits up to 5 s for the lock
  of its identity and then fails; a total within 0.00001 of 1 counts as 1.
- `core.lookup_by_any_id()` (API `GET /customers/lookup`): a Salesforce key matches its 15- and 18-character spelling whichever one
  is stored and whichever one is given (compared as the 18-character form, case of that form ignored); the keys of other systems match as
  stored, case ignored.
- `core.v_contract` and `core.v_deal_unattached`: a deal whose parent is missing, deleted or not won heads its own contract (and an
  expansion or amendment without a won parent is listed as unattached; before: only one with no `parent_deal_id`); only won deals and
  lines with `end_date >= start_date` count in `core.v_contract`.
- Refused for good, whoever writes: a second open proposal for one identity and customer (`identity_link_open_proposal_uq`) and a
  value that is not an http(s) URL in the nine URL columns.
- `ticket_id`, `alert_id` and `source_cutover_id` cannot be changed by an `UPDATE` (refused).

**Grants.** Every trigger and every function it calls runs with the caller's rights, so a least-privilege writer needs more
than at 0007: `USAGE` on the schemas and table rights on the relations the new triggers touch (no sequence privilege: the ids
are identity columns; `EXECUTE` is unchanged, the new functions have PostgreSQL's default for `PUBLIC`). The groups below are
what each writer needs in addition to what it needs at 0007; `<role>` is the writer. A role that already holds a privilege
needs nothing more for it. The `before` groups name objects that exist at 0007 (runbook steps 2 and 3); the `after` groups
name objects that exist only after it (step 11). The integration tests derive the list from the catalog (every relation and
schema a trigger of a writer's table reaches through the functions it calls, at 0007 and at head) and run these very
statements.

| Writer of | Before the upgrade | After it |
| --- | --- | --- |
| `core.ticket`: inserts, deletes, updates of a column that counts | `queue`, `ticket_read` (or `ticket_read_cols` for a role that must stay column-restricted) | |
| `core.ticket`: updates of any other column (`source_url` and the other bookkeeping columns) | `ticket_read` (or `ticket_read_cols`) | |
| `core.alert` and its partitions: inserts, deletes, updates of a column that counts (a role that writes only a partition needs the same, nothing on `core.alert`) | `queue` | |
| `core.ticket_sla_result` | `queue`, `sla_result` | |
| `core.identity_link` (confirmed links, status changes, ending a link) | `queue`, `cutover_read`, and `GRANT UPDATE (created_at) ON core.customer` (runbook step 2) | `cutover_new` |
| `core.customer` (parent change, merge; a rename needs nothing new; `merge_cols` too for a role with column-level `UPDATE` that calls `core.merge_customer()`) | `queue`, `cutover_read` | `cutover_new` |
| `core.source_cutover` | `cutover_read`, and `queue` unless the writer holds table-level `SELECT` and `INSERT` on `summary.rebuild_queue` (see the second note) | `cutover_new` |
| `core.assignee`, `shared_key_rule`, `sla_policy`, `identity_xref` | `audit_core` | |
| `core.sku`, `measure_definition`, `unit_conversion` | `audit_core`, and `queue` for a writer that does not hold table-level `SELECT` on `summary.rebuild_queue` (see the first note) | |
| `fin.fx_rate`, `fin.sold_line_price` | `audit_fin` | |
| `fin.cost_entry` (a superseding insert needs `UPDATE (is_superseded)` on the table, as at 0007), with `SELECT` on the table | nothing new | |
| `fin.cost_entry`, a superseding insert, with column-level `SELECT` only | `cost_entry_read` | |
| `core.deal`, `core.deal_offering_override`, `core.identity_allocation`, `core.sku_offering_map`, `core.sold_line` | nothing new, but `queue` for a writer that does not hold table-level `SELECT` on `summary.rebuild_queue` (see the first note) | |
| the role that runs `core.refresh_cutover_windows()` | | `job_refresh` |
| the role that runs `summary.purge_rebuild_queue()` | | `job_purge` |
| the role that runs `summary.claim_rebuild()` (the rebuild job) | | `job_claim` |

Notes for roles with column-level rights.

- The rows marked "see the first note" (`core.deal`, `core.deal_offering_override`, `core.identity_allocation`, `core.measure_definition`,
  `core.sku`, `core.sku_offering_map`, `core.sold_line` and `core.unit_conversion`) say what a writer needs when it holds
  table-level `SELECT` on `summary.rebuild_queue` (as the group `queue` gives it): nothing new, or `audit_core`, as in the row. A writer
  without table-level `SELECT` on the queue needs `queue` as well, because 0008 reads the new column `queued_xid` of the queue and
  column-level `SELECT` on the columns of 0006 does not include it. Table-level `SELECT` with `INSERT` on the columns of 0006 is
  enough for these eight tables.
- `core.source_cutover` (the second note) is the exception: a cut-over edit runs the cut-over refresh when it commits, as the caller,
  and the refresh inserts and reads `source_identity_id` of the queue, which the 0006 triggers of this table never touched. A
  writer needs `queue` (table-level `SELECT` and `INSERT`) unless it holds those already: table-level `SELECT` with `INSERT` only on the
  columns its 0006 trigger wrote (`scope`, `from_day`, `reason`) is refused, and so is `queue_xid`.
- A smaller grant is possible only after the upgrade, because the column does not exist before it: `SELECT (queued_xid)` on
  the queue (group `queue_xid`) instead of `queue` for the writers of the eight tables of the first note (tested for each), not for
  `core.source_cutover`. Writes of those writers fail with `permission denied` from the file's commit until it is made, so `queue`
  before the upgrade is the normal way.
- A role with column-level `UPDATE` on `core.customer` that calls `core.merge_customer()` needs group `merge_cols`, because the
  function now also writes `parent_override_origin`; a role with table-level `UPDATE` needs nothing for it.

```sql
-- group queue: the rebuild queue (before 0008; a writer that held INSERT and USAGE at 0007 only gains SELECT)
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, INSERT ON summary.rebuild_queue TO <role>;
-- group ticket_read: every role that writes core.ticket (insert, update, delete), any column: the triggers read the table of a chained ticket, the update trigger always; since 0010 the update trigger also reads core.norm_status (before 0008 and before 0010)
GRANT SELECT ON core.ticket TO <role>;
GRANT SELECT ON core.norm_status TO <role>;
-- group ticket_read_cols: the least-privilege form of ticket_read: the columns of core.ticket that the triggers read, and core.norm_status (before 0008 and before 0010)
GRANT SELECT (ticket_id, migrated_from_ticket_id, chain_root_ticket_id, chain_depth, opened_at, source_identity_id) ON core.ticket TO <role>;
GRANT SELECT ON core.norm_status TO <role>;
-- group merge_cols: a role with column-level UPDATE on core.customer that calls core.merge_customer(): the function now writes this column (before 0008)
GRANT UPDATE (parent_override_origin) ON core.customer TO <role>;
-- group sla_result: what the SLA-result trigger reads, in addition (before 0008)
GRANT SELECT ON core.ticket TO <role>;
-- group cutover_read: what the cut-over refresh reads (before 0008)
GRANT SELECT ON core.customer, core.identity_link, core.source_cutover, core.ticket, summary.day_state TO <role>;
-- group audit_core: the audit log of core (before 0008)
GRANT INSERT ON core.audit_log TO <role>;
-- group audit_fin: the audit log of fin (before 0008)
GRANT INSERT ON fin.audit_log TO <role>;
-- group cost_entry_read: a superseding insert reads the flag and the link of cost entries; for a role without table-level SELECT (before 0008)
GRANT SELECT (is_superseded, supersedes_entry_id) ON fin.cost_entry TO <role>;
-- group cutover_new: the new cut-over tables and views, for the writers of the cutover_read group (after 0008)
GRANT SELECT, INSERT, DELETE ON core.cutover_refresh_request, core.cutover_refresh_xact TO <role>;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.cutover_identity_window TO <role>;
GRANT SELECT ON core.v_cutover_pair, core.v_cutover_window_expected TO <role>;
-- group job_refresh: the role that calls core.refresh_cutover_windows() (after 0008)
GRANT USAGE ON SCHEMA core, summary TO <role>;
GRANT SELECT, INSERT ON summary.rebuild_queue TO <role>;
GRANT SELECT ON core.identity_link, core.source_cutover, core.ticket, summary.day_state, core.v_cutover_pair, core.v_cutover_window_expected TO <role>;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.cutover_identity_window TO <role>;
-- group job_purge: the role that calls summary.purge_rebuild_queue() (after 0008)
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, DELETE ON summary.rebuild_queue TO <role>;
-- group job_claim: the role that calls summary.claim_rebuild() (after 0008)
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, UPDATE (processed_at) ON summary.rebuild_queue TO <role>;
-- group queue_xid: instead of queue for a writer of the eight tables of the first note that holds no table-level SELECT on the queue: the column it reads (after 0008; not enough for core.source_cutover)
GRANT SELECT (queued_xid) ON summary.rebuild_queue TO <role>;
```

What a holder can do with each group, so that you grant it only to trusted roles. The audit logs and the rebuild queue
are evidence and work lists: **never grant `UPDATE` or `DELETE` on `summary.rebuild_queue` to a writer** (only `job_purge` may delete
and `job_claim` may set `processed_at`: a deleted or wrongly processed row is a rebuild that never runs and a stale rollup
nobody sees), **and never `UPDATE` or `DELETE` on `core.audit_log` or `fin.audit_log`**.

- `queue`: can read every queued identity and customer and add rebuild rows (extra work for the rebuild job, nothing hidden).
- `queue_xid`: reads the transaction id of each queue row, nothing else.
- `ticket_read`, `sla_result`: read every column of every ticket (both are `SELECT` on `core.ticket`; grant to roles that already write tickets or SLA results). `ticket_read` also reads `core.norm_status`, the status lookup (not sensitive).
- `ticket_read_cols`: reads six columns of every ticket (key, migration link, chain root and depth, open time, identity) and the status lookup `core.norm_status`, nothing else.
- `merge_cols`: can set the override origin (`steward` or `merge`) of any customer. A holder who sets `merge` on a steward's parent
  override makes it give way: at the next Salesforce parent change of that customer the override is dropped and the parent
  becomes Salesforce's again. A holder who sets `steward` on a merge-origin override makes it stay: later Salesforce parent
  changes of that customer no longer drop it.
- `cost_entry_read`: reads two flag columns of the cost entries, nothing else.
- `audit_core`, `audit_fin`: can insert audit rows with any table name, row key and actor (a forged audit entry). Grant them
  to the roles that write the audited tables only.
- `cutover_read`: reads customers, links, tickets and cut-over rows. Nothing is written.
- `cutover_new`: can write and delete the computed cut-over windows and the refresh requests, so it can move which
  system's records count for an identity until the next refresh or `core.v_cutover_window_drift` shows it. Grant it to the writers of links,
  customers and cut-overs only.
- `job_refresh`, `job_purge`, `job_claim`: the same windows as `cutover_new`; delete processed (or, by a wrong call, any) queue rows;
  mark queue rows processed without a rebuild. Grant each to its job role only.

Writers of links and child customers also keep the column grant of runbook step 2. The new views have no grant; `core.v_deal_review`,
`core.v_deal_offering` and `summary.v_rebuild_pending` are dropped and created again, so they lose theirs, and the four-argument
`core.deal_quantity` is dropped (grants of readers: step 4 lists them, step 11 sets them again); every other relation keeps its
grants. `CREATE OR REPLACE VIEW` clears the options of the views it replaces (`security_barrier`, `security_invoker`,
`check_option`) and `CREATE OR REPLACE TRIGGER` resets the firing mode of the triggers it replaces to the default: step 4 lists
both and step 11 sets them again.

**Partitions you detach.** The file covers the partitions that are attached while it runs. A partition of `core.alert`,
`core.journey_event` or `landing.source_record` that is detached during the upgrade gets none of it. Before you `ATTACH` it,
add its `source_url` check: `ALTER TABLE <partition> ADD CONSTRAINT alert_source_url_check CHECK (source_url IS NULL OR source_url ~* '^https?://')`
(`journey_event_source_url_check` for `core.journey_event`). It scans the partition: fix rows that are not http(s) URLs
first. A partition detached after the file has committed carries the check already (valid, or `NOT VALID` until the `VALIDATE` step
ran): the `ADD` fails with "already exists"; run `ALTER TABLE <partition> VALIDATE CONSTRAINT alert_source_url_check;` instead. `ATTACH` refuses a partition without it (`child table is missing constraint`). After the `ATTACH`, run the two `DO`
blocks near the end of `migrations/sql/0008_schema_rev10.sql`: the one that opens with the comment "No-truncate trigger on
the partitions that exist now" (the `landing.source_record` partitions) and the one that opens with "The alert rebuild
triggers on the alert partitions that exist now" (the `core.alert` partitions). The other triggers come with `ATTACH`.

**Operations to schedule.** Nightly: `SELECT core.refresh_cutover_windows();` (group `job_refresh`). Daily:
`SELECT summary.purge_rebuild_queue();` (group `job_purge`; deletes processed queue rows older than 30 days; the argument
changes that). The rebuild job claims work with `SELECT * FROM summary.claim_rebuild();` (group `job_claim`). Alert on any row of
`core.v_cutover_window_drift` (it must stay empty) and on any row of `core.v_partition_horizon` with `below_minimum` (a year
partition could not be created: `core.ensure_year_partitions` only warns).

#### Migration 0009: extensions

0009 runs `CREATE EXTENSION IF NOT EXISTS` for `timescaledb`, `vector` (pgvector) and `age` (Apache AGE). They are
enabled only: no table is a hypertable, no column is a vector and no graph exists.

**Precondition.** The database is at 0008 (`SELECT version_num FROM alembic_version;` returns `0008`): on a deployed
hub do the 0007 and 0008 runbooks first.

1. Back up, or note a point-in-time-restore point. Going back is a forward fix only (`downgrade` raises).
2. **Allow them on the server.** Azure: `azure.extensions` lists all three, `shared_preload_libraries` holds
   `timescaledb` and `age`, and the server is restarted
   ([deployment guide](docs/deploy-azure-app-service.md)).
3. **Right after that restart**, `uv run cem db upgrade 0009`. While `age` is preloaded, a database that does not
   have the extension refuses `TRUNCATE` with `schema "ag_catalog" does not exist` (seen locally with AGE 1.8.0).
   That is this hub until step 3, and any **other database on the same server**: create the extension there too,
   or do not share the server.

It is one transaction: if the server refuses one of the three, none is created, the version stays at `0008`, the
command fails, and after the fix the same command finishes. It sets nothing on the session, and no role needs a new
grant for what it does today.

If `timescaledb` is not preloaded, the server ends the connection, so the CLI prints
`error: database_unavailable: OperationalError` (exit 3); the server log says `extension "timescaledb" must be
preloaded`. Retrying does not help: fix the setting.

#### Migration 0010: backlog trigger and chained-ticket index

0010 does two things and needs no extension (it applies whether or not 0009's extensions are enabled, but it sits after 0009
in the chain, so a database at 0008 reaches it only through 0009). It is `uv run cem db upgrade 0010` (or a bare
`cem db upgrade`, which is head).

**Grant first, then upgrade.** The new function reads `core.norm_status` as the updating role (it is not `SECURITY DEFINER`), and
PostgreSQL checks that right when the statement starts, whatever rows it touches. So from 0010 on **every `UPDATE` of
`core.ticket`, even of `source_url` alone, needs `SELECT` on `core.norm_status`**, and a writer without it is refused with
`42501 permission denied for table norm_status`. Before running the upgrade, `GRANT SELECT ON core.norm_status TO <role>` to
every role that updates `core.ticket` (the groups `ticket_read` and `ticket_read_cols` of "Grants" now include it; the table exists
before 0010, so the grant can be made first and is harmless to the old function). A database already at 0010 from an earlier build
needs the grant now: re-running the upgrade does not make it, so `GRANT SELECT ON core.norm_status TO <role>` for each such role.

1. `core.queue_ticket_rebuild()` is replaced (one transaction, `lock_timeout` 5 s, no table locked). The daily rollup counts a ticket
   in `open_backlog_count` on the days before its first end time only while it is *counted*: its status is open
   (`core.norm_status.is_open`) or it has a `resolved_at` or `closed_at`. A status-only change (nothing but `norm_status`,
   `source_status`, `resolved_at`, `closed_at` changed) now takes the cheap path (the earlier of today and its resolved and
   closed days) only when that state is the same before and after; any other status-only change queues the rebuild from the
   ticket's first day, like any other change. So an open ticket closed with no time, a closed ticket whose time is filled in
   or cleared, an open ticket whose only time is cleared as it closes, and a reopen all reach back to the opened day; a
   `source_status`-only change, or an open to open `norm_status` move, on a long-open ticket with no times queues only today
   (no churn). Before 0010 these queued only today and the built days older than `CEM_ROLLUP_LOOKBACK_DAYS` kept the old
   answer. Rebuild queue rows queued before 0010 are not corrected; if tickets changed status while the old function was live,
   queue a full rebuild (`ticket_all_day`, the `INSERT` in "Daily rollups").
2. `ticket_chain_identity_idx` on `core.ticket (source_identity_id, opened_at DESC, ticket_id DESC) WHERE chain_depth > 0`
   (the customer ticket page reads one identity's migrated tickets through it). It is built after the transaction commits, in
   autocommit, with `CREATE INDEX CONCURRENTLY` (no write is blocked; it waits for transactions older than its snapshot,
   database-wide, so run it in a quiet window; no session-level `SET`, see 0003). If it is interrupted, run the command again:
   an invalid leftover is dropped and rebuilt, and the version is stamped only when the index exists and is valid.

**Run one upgrader at a time.** A second `cem db upgrade` that starts while the first is building the index finds the first's
invalid, in-progress index and drops it; the outcome is not deterministic: either upgrader may fail its final check (below), or the index is built twice. Run the command again (it builds the
index once more); do not start two.

**0009 first, or stamp it.** 0010 sits after 0009 in the chain. Until the planned squash of 0001-0009, a hub whose server does not
have the extensions (0009 refuses without `timescaledb`, `vector` and `age`) reaches 0010 only by marking 0009 as applied:
`uv run alembic stamp 0009` (from the repository root, `CEM_DATABASE_URL` set), then `uv run cem db upgrade`. 0009 itself stays
undone, which is what "extensions optional" means. The squash must keep 0010 reachable the same way.

| Printed on stderr | Exit | What it means and what to do |
| --- | --- | --- |
| ``error: migration_error: 0010 is not complete: core.ticket_chain_identity_idx is missing or invalid; the version stays at 0009, run `cem db upgrade` again`` | 2 | The index build was interrupted, cancelled, or dropped by a second upgrader. The function change is committed. Run the command again. |

*Customer ticket page cost.* `GET /customers/{id}/tickets` reads, per identity of the customer, the identity's unchained tickets in
`ticket_identity_opened_idx` order and its chained tickets through `ticket_chain_identity_idx`. The chained part is bounded: it
computes the effective time only for rows no older than the smallest effective time among the first `limit + 1` surviving rows (see
the comment in `src/cem/repositories/customers.py`), so a first page reads about `limit + 1` rows of that index per identity; a deep
page also computes the effective time of the rows above its cursor (cheap, no view probe, no sort). The unchained part stops after
`limit + 1` visible rows, but a *fully superseded legacy identity* (every ticket has a live successor, so none shows) and a successor
identity's chained rows (no index covers `chain_depth = 0`) are still walked end to end on every page, in cheap steps: measured on
PostgreSQL 18 with an identity of N legacy tickets all superseded and N successor tickets, a page takes about 31 ms at N = 10,000,
44 ms at 20,000 and 67 ms at 40,000 (page 1 and a page halfway through alike), i.e. about 19 ms fixed plus 12 ms per 10,000 tickets of
history (per identity pair), so the 15 s read timeout is reached only at about 12 million.

Run the background processes in separate shells: `uv run cem ingest scheduler` and `uv run cem ingest worker`.
Build the daily summaries once with `uv run cem summary rollup` (see "Daily rollups").

## Layout

```
src/cem/
  agent/          read-only agent: cube, records, tools, loop, a2ui, service
  api/            auth, deps, errors, middleware, router, v1/ (health, customers, offboarding, feeds, ingest, agent)
  db/             engine (pooler-safe engine), transaction (UTC/ISO/actor per transaction)
  ingestion/      base, registry, runner, store, jobs, scheduler, scheduling, worker, session,
                  service, parity, parity_store, hashing, errors, sources/
  repositories/   SQL for customers, feeds, ingest
  summary/        rollup (daily summary tables)
  schemas/        Pydantic request and response models
  cli.py config.py logging.py main.py
migrations/
  sql/            numbered SQL migrations (0001 baseline, 0002 ingest control, 0003 stopped runs,
                  0004 full_compare, 0005 purge / parity locks, 0006 job control log,
                  0007 reject dedupe,
                  0008 hub schema revision 10, 0009 extensions,
                  0010 backlog trigger and chained-ticket index)
  versions/       Alembic revisions that apply them
  env.py
tests/
  unit/           no database
  integration/    needs CEM_TEST_DATABASE_URL
  schema/         SQL regression and smoke scripts (run_all.sh: the draft; run_migrated.sh: the migrated database)
scripts/        run/ (one script per process), webjobs/ (App Service)
docker/         the local PostgreSQL image
docs/superpowers/specs/   design documents and the schema draft
```
