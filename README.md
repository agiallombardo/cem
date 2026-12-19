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
  - `staged` and `extract`: the base loader and the dlt extraction of the Salesforce and ServiceNow feeds, staged in
    `dlt_raw` and then written to `landing` only ([docs/ingestion-dlt.md](docs/ingestion-dlt.md)).

**SQL first.** The schema lives in `migrations/sql/*.sql` (applied in order by Alembic revisions in
`migrations/versions`: `b0001` the baseline, `b0002` the review fixes). There are no ORM models and no autogenerate. Change
the database by adding a new SQL migration; do not edit an applied one.

## Database rules every caller must follow

The target is Azure PostgreSQL 18, behind a **transaction-mode pooler**. It runs on stock PostgreSQL 18; TimescaleDB, pgvector and Apache AGE are optional (see "Optional extensions"). A session-level `SET` does not
survive there, and every table carries a trigger that refuses writes from a non-UTC or non-ISO session.
So:

- Open every transaction with `cem.db.transaction.transaction(engine, actor)`. Its first statement sets
  `TimeZone = UTC`, `DateStyle = ISO, MDY` (exactly: the hub schema's guard requires it) and `cem.actor` with `set_config(..., true)` (local to the
  transaction). `cem.actor` is the audit actor read by the audit and cost triggers; an empty actor is an error.
- A write from a session that is not UTC is refused by the database. Do not bypass the helper.
- No advisory locks. The pooler does not keep them. Job ownership uses a lease plus `FOR UPDATE SKIP LOCKED`;
  `landing.shadow_partition_ensure()` serializes concurrent callers on the job row (`FOR NO KEY UPDATE`).
- Apache AGE is optional, and nothing queries it yet. If it is enabled, a future AGE query must not set anything on the
  session: inside its transaction use schema-qualified names (`ag_catalog.cypher(...)`, result type
  `ag_catalog.agtype`) and, where AGE needs `ag_catalog` on the path for its operators, `SET LOCAL search_path`.
  The hub's functions pin `search_path = pg_catalog, pg_temp`, so inside one of them nothing of `ag_catalog` is
  found unqualified. No `LOAD 'age'` where it is preloaded.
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
| `read` | every GET route and `POST /agent/ask` (it writes nothing) |
| `operate` | GET routes, `POST /agent/ask` and every write (POST) route |

A write with a `read` key is refused: 403 `forbidden_scope`. So is `GET /ingest/jobs/{job_id}/controls`,
the one read that needs `operate`: it names the people who paused, resumed or cancelled a job. The old `name:secret` form is still
accepted, means `read`, and logs a deprecation warning at startup. In that form a secret that contains `:` after a
first part shorter than 16 characters is refused as a likely scope typo (`app:operat:secret`): write the scope (a
first part of 16 or more characters is accepted as part of the secret). A refusal names the entry by its position
(`entry 2`), never by its name. Example:
`CEM_API_KEYS=dashboards:read:<secret>,steward-ui:operate:<secret>`.

- `Authorization: Bearer <secret>` on every call except `/api/v1/health/*`.
- Every read route runs its statements under `CEM_API_READ_STATEMENT_TIMEOUT_MS` (default 15000 ms, 0 = no limit, transaction-local; it applies to each statement of a read, not to the whole request: some reads run 2-3 statements); a slower statement is cancelled and answered as `503 query_timeout` (no `Retry-After`: the same request
  would be cancelled again; the request log carries `query_timeout=true`, not `db_unavailable`). An unreachable database stays `503 database_unavailable`.
- `X-CEM-Actor: <person>` names the signed-in person (UTF-8, no control or format characters). The audit
  actor `<app>/<person>` must fit 200 characters, so the person may use `200 - len(app) - 1`: a longer
  value is refused (400 `invalid_actor`), never clipped. It is **required on writes** (400
  `actor_required` without it, 400 `invalid_actor` if malformed). On reads it is optional. Only the app half
  of the actor is authenticated (by its API key); CEM does not verify the person, it trusts the calling app
  to authenticate its users.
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

Write routes (every POST except `/agent/ask`) need the `operate` scope and `X-CEM-Actor`. Feed pause and resume return the feed's current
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
| 503 `query_timeout` | A read statement ran longer than `CEM_API_READ_STATEMENT_TIMEOUT_MS` (default 15000 ms, 0 = no limit) and was cancelled (SQLSTATE 57014): the database answered, the query was too slow. Writes keep `database_unavailable` | The same request will hit it again: narrow it (a smaller `limit`, a filter) or raise the timeout; no `Retry-After` is sent |
| 503 `database_unavailable`, `not_ready` | The database is unreachable or timed out (`/health/ready` answers `not_ready` after 5 s; the check is cut off and finishes draining in the background, and a probe that arrives meanwhile is answered `not_ready` without a second connection) | Retry after `Retry-After` (5 s) with the same request, except `POST /ingest/jobs`: see the recipe below. |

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
The start, pause and resume calls need a registered loader (the examples use the template `example_http` /
`items`; the [dlt feeds](docs/ingestion-dlt.md) are the others) and a `landing.feed` row for it (no migration adds one), and `42` and `7`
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
unresolved (`resolved_at IS NULL`), a repeat adds no row. Its `rejected_at` stays the first sighting. A different payload refreshes `payload` and `load_batch_id`: the batch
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
overlong key is its first 478 characters, `…#` and 32 hex digits of its SHA-256.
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

- **Needs a job.** Start it with `cem ingest start` (or the scheduler). `cem ingest run` refuses (exit 2): a worker must run
  and resume it. A `backfill` job of a full_compare loader is an ordinary backfill: no seen keys, no sweep.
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
`stopped`: neither a success nor a failure. It can be a feed's last run
(`last_run_status = stopped`). Feed health counts only non-backfill successes as the feed's last
success, so a backfill never makes a feed look healthy or late. A failed backfill is not a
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
`cem ingest run SOURCE ENTITY` runs a loader once, in this process, as a `manual` job it owns (so it can be paused or cancelled like any job, and a worker never runs the feed's delta lane at the same time). While any job of the feed's delta lane is queued, running or paused it is refused (exit 2, `conflicting_active_job`, naming the job) and does nothing. A failed run ends its job `failed` (exit 1); Ctrl-C puts the job back to `queued` for a worker to resume. It takes `--actor` like the other write commands. A failed run is a failed delta-lane job, so it counts toward the scheduler's retry hold-off for that feed, like an API-started manual job. A run that ends paused, cancelled or lost exits 1; SIGTERM (like Ctrl-C) returns the job to `queued` (exit 143 for SIGTERM). A feed that is paused until a future time (`feed-pause --until`) can still be run this way; a switched-off or retired feed cannot. If the refusing job is stale, because nothing runs workers or the process that held it died, the refusal says how to clear it: `cem ingest cancel JOB_ID` frees the lane of a queued or paused job without a worker (`resume` only queues a paused job for a worker). For a running job whose lease has expired, `cem ingest worker --once` reclaims it (back to queued, or failed when its attempts are used up; it runs it again only if the feed is due and not paused), and `cancel` then frees the lane if it is still queued. Nothing reclaims an expired lease except a worker.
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
| 143 | `cem ingest run` was terminated by SIGTERM; its job was returned to the queue when possible (the message says which) |
| 141 | a closed stdout (`cem ... \| head`) ends an interactive command quietly, including `ingest list` and the job line of `start` and `parity` (not `--help`, which click prints before any command runs); the worker and scheduler log their crash event instead. A stderr that is closed (`2>&-`), whose reader went away or that fails on write (EPIPE, EIO, EBADF, a full disk) does not change the exit code of any command, an exception that escapes a command included: its messages are lost and nothing goes to stdout instead. Under `2>&-` fd 2 is pointed at /dev/null for the process, so prompts can be answered and `serve` starts |

## Daily rollups

`cem summary rollup [--table ticket_daily|alert_daily|alert_step_daily] [--loop]` fills `summary.ticket_daily`,
`summary.alert_daily` and `summary.alert_step_daily` and marks each built day `complete` in `summary.day_state`
(`scripts/run/rollup.sh` runs the loop; compose service `rollup`). A day is built in one transaction (delete the day,
`INSERT ... SELECT` from `core.v_ticket_effective`, `core.v_ticket_audit_mode`, `core.v_alert_effective` and
`core.alert_step`, mark complete) under an advisory lock per table and day, so a reader sees the old day or the new day.
Per table it builds in full (every identity) the days from the start to yesterday (UTC, never today) that are not
complete (a *waiting* day is planned apart, see below), the days from the earliest `from_day` of the table's unprocessed `<entity>_all_day` queue rows, and the last
`CEM_ROLLUP_LOOKBACK_DAYS` (`alert_step_daily` has no queue). Over `CEM_ROLLUP_MAX_DAYS`, the last days and yesterday go
first, then never-built days, then `*_all_day` rebuilds oldest first (all of them days that are not waiting); when the cap stops a pass early it
queues one `<entity>_all_day` row from the first of those days it left out. A queue row that names one identity (`ticket_day`, `alert_day`) or
the records naming none (`ticket_noid_day`, `alert_noid_day`) rebuilds only those rows, per target (one identity, or the
no-identity target): from the target's earliest `from_day` to yesterday, skipping days that are not complete (the full
build handles those) and days built in full this pass, and leaving `day_state` alone. Targets are served oldest waiting row
first, at most `CEM_ROLLUP_MAX_TARGET_DAYS` target-days a pass; a target that alone exceeds the budget (it is first, nothing else ran) builds its oldest days,
is marked processed and queues one `rollup_cap_continuation` row (same scope and identity) from the first day it left out,
which waits behind everything queued before it; once other targets ran, a target that does not fit the rest of the budget is not started
(it is first next pass, so a churning large target cannot rebuild the same first days forever); targets not reached keep their rows untouched.
A day wanted by at least `CEM_ROLLUP_TARGET_CROSSOVER` targets (a bulk change touching many identities) is built in full instead, as far as
`CEM_ROLLUP_MAX_DAYS` has room after the days the full plan already holds (the last days, the never-built ones, the `*_all_day` rebuild
days and the waiting days it takes), and none once the pass's day builds have stopped, and is dropped from every target. The promoted days are the oldest block of such days (from the first day that many targets want),
so the targets that start inside it advance. A promoted build touches no queue row, so a target the pass does not reach whose leading days
were built that way (or in the full plan) has its rows marked processed and gets one `rollup_crossover_continuation` row (same scope and
identity) from its first day nothing built, in the targets' queue order, in the same transaction: the next pass does not promote the same
days again, and a bulk change of 2,000 identities over a year converges in a few passes (measured with `tests/unit/test_rollup_targets.py`: 4 passes, 362 full days and 5,691 target-days
instead of 400 passes and 724,000 target-days without crossover; the test bounds it: at most 6 passes and fewer than 10,000 target-days). The threshold counts
targets, not cost: on a large hub (many identities per day) raise `CEM_ROLLUP_TARGET_CROSSOVER` with the hub, since one full day costs
about as much as that many identity days. Finished targets are marked
processed together in one statement; a continuation is written in the transaction that marks its target. A target that fails (a
statement error, a statement timeout (57014), a resource limit (53200, 53400, 54000, 54001) or a lock timeout, deadlock or serialization failure (55P03, 40P01, 40001; only these three are retried,
once, never a statement timeout, which would time out again)) is logged (`rollup_target_failed`: table, identity id, `days_built`, `resume_from` (its failing day), error type). A failed target goes to the back of
the line, whether it built some days first or none: its rows are marked processed and one `rollup_cap_continuation` row is queued
from the failing day (same scope and identity, one transaction; the new `rebuild_id` is the newest), so the next pass resumes there behind the
other targets and does not rebuild the days it built (if that write fails too, `rollup_target_progress_lost` is logged and the rows stay unprocessed).
The failure counts for the pass stop below. The rest of the
pass is planned again without it (up to three times, with only the budget left; once a target has built days the leftover is not given to an oversized target, which
is left first for the next pass, but while no target day has been charged the oversized target is still split), and the days the
failed target built are charged to the budget. So a bad target, even a first one larger than the budget, costs the others at most the
days it built once (a target that keeps failing at its first day builds none, so it costs them nothing, and it is behind them every pass); only a lost database connection ends the table early. The table's result of that pass (what was built before and around the failure) is
still kept for the loop's pause, and the table then fails the pass (`rollup_table_failed`). So a steady stream of edits
to old tickets of one identity costs that identity's rows only and cannot starve another target. Back-dated rows of any
scope still lower the start, so a back-dated record becomes a gap and is built in full. A pass marks exactly the queue rows
it read as processed once their work is built. One `rollup_table` log line per table per pass: `days_built` (full days, crossover days
included), `crossover_days` (of those, the days promoted from identity targets), `target_days_built` (includes the days a target built before it failed), `targets_finished` (targets that built
days and ended with no continuation; a target with nothing left to build is claimed but not counted), `targets_advanced` (unreached targets
moved on by the crossover), `targets_left`, `target_failures`, `rows_written`, `queue_claimed`, `capped` (the cap left fresh days out, or the room left waiting days out), `waiting_left` (waiting days the room left out, and days a day stop left untried),
`stopped` (the pass stopped, see below), `days_stopped` and `backlog_built` (see below), `day_failures` (full days that failed, promoted and waiting ones included), `duration_ms`.

**Waiting days.** A day is *waiting* when its `summary.day_state` row is not `complete`, or is `complete` with no `completed_at`: `building` (never
built, planned and not reached, or being built) or a complete day whose rebuild failed or was not reached. The rollup treats every such row as waiting,
whoever wrote it. Cube counts only status `complete`, so a waiting complete day keeps its earlier totals in Cube, possibly stale, until a retry
succeeds; a `building` day is not shown. `summary.v_missing_day` lists missing days only (no `complete` row); the waiting days are found with
`status = 'building' OR completed_at IS NULL`.

A full day (the last days, a gap, a `*_all_day` row, a promoted day or a waiting day) that fails (a statement timeout, a resource limit, a data
error; a lock timeout, deadlock or serialization failure is retried once first) is logged as `rollup_day_failed` (`table`, `day`, `error_type`,
`root_error_type`, `error_code`, `frames`, `causes`; `error_code` is the SQLSTATE of a database error, `57014` for a statement timeout, else the
exception class) and counted in `day_failures`. The rules of a table's pass:

1. **Plan.** The fresh days (not waiting: the last days, gaps, `*_all_day` days) within `CEM_ROLLUP_MAX_DAYS` as above. The waiting days are a last
   tier that takes only the room the fresh days leave, in date order rotated by one each pass, so a few that always fail cannot keep the others from
   being tried. A waiting day is never cut into the cap continuation (its row keeps it wanted).
2. **Order.** Fresh days newest first (yesterday first unless it is itself waiting), then the promoted days, then the identity targets, then the waiting days. Before building,
   every planned fresh day with no `day_state` row gets a `building` row (one statement), so the start (the earliest row) covers it even after a crash.
3. **Day stop.** Two day builds failing in a row end the pass's day builds (a built day resets the count; a target build neither resets nor adds).
4. **Pass stop.** If the first two builds of a table's pass both fail (nothing built, targets included), the pass builds nothing more and logs
   `rollup_pass_stopped` (`table`, `failures`); the result has `stopped`. A systemic failure (a too-low `CEM_ROLLUP_STATEMENT_TIMEOUT_MS`, a broken view)
   costs two statement timeouts a pass when nothing was built; once something was built, each failing target costs one timeout per pass (it then goes to
   the back). The targets that did not run keep their rows; the result reports them (`targets_left`; the oldest unreached row, `queue_head`, is internal, not a log field).
   The limit: with `CEM_ROLLUP_LOOKBACK_DAYS=0` and no fresh day, two always-failing targets stop the pass before the waiting days are tried, until the next UTC
   day's gap is built.
5. **Not built = waiting.** Every day a phase planned and did not build, failed or untried, is marked waiting in one statement: a day with no row
   becomes `building`, a row loses its `completed_at` and keeps its status (a complete day stays `complete` for Cube). This is unconditional, also
   for a day another rollup process just built (the next pass rebuilds it).
6. **Claims always.** The `*_all_day` rows read at pass start are claimed and the cap continuation is queued on every pass, stopped or not: every day
   they asked for is built, waiting, or covered by the continuation. The crossover's advanced targets are claimed likewise.
7. **No promotion after a stop.** No day is promoted once the day builds have stopped; the room for promotion is `CEM_ROLLUP_MAX_DAYS` minus the
   planned days (fresh and waiting). A promoted day follows rules 2 to 5 as any full day.
8. **A failed target goes to the back** (above).

Two day failures in a row end the day builds, and days that keep failing are tried last, so they never hold up yesterday, the queue claims or the cap continuation. A table
with failed days still reports its result (for the loop's pause) and then fails the pass (`rollup_table_failed`, exit code as for any failed
table); a lost database connection, a full disk (53100) or a failure to record waiting days also aborts the table.

To see and unblock it: `rollup_day_failed` names the day and the error, and `summary.day_state` lists the waiting days
(`SELECT summary_table, day, status FROM summary.day_state WHERE status = 'building' OR completed_at IS NULL ORDER BY 1, 2`). Fix the data of
that day, or raise `CEM_ROLLUP_STATEMENT_TIMEOUT_MS` for a day that is only slow, or move `CEM_ROLLUP_START_DATE` past days that should not be
built at all (their `day_state` rows stay waiting and come back if the start is later unset, and a skipped complete day keeps its last totals in Cube, so keep the
start set or delete those rows; add `AND day >= <start>` to the query above to list only the days the start still covers); the next passes build the waiting days (last, rotated).
Run only one rollup process: two at once can claim a target edit on a complete-but-waiting day that the other is rebuilding from an older snapshot.

`cem summary rollup` owns the queue scopes `ticket_day`, `ticket_noid_day`, `ticket_all_day`, `alert_day`, `alert_noid_day` and
`alert_all_day`. Any other consumer claims with `summary.claim_rebuild(text[])` and its own scopes; the zero-argument
`summary.claim_rebuild()` must not run while the rollup does. Changing `core.norm_status.is_open` for a status changes which
tickets count as backlog for every past day, and nothing queues that: insert a `ticket_all_day` row with the `INSERT` below.

To rebuild every ticket day (for instance after tickets with no times changed status while the b0002 trigger was live), queue one
full rebuild; `NULL` means from the first record, or give the first day:

```sql
INSERT INTO summary.rebuild_queue (scope, from_day, reason)
VALUES ('ticket_all_day', NULL, 'rebuild after b0003');  -- or DATE '2026-01-01'
```

*Open backlog.* A ticket counts in a day's `open_backlog_count` when it was opened before the day's end and not ended
before it. Ended means `resolved_at` or `closed_at` before the day's end, whatever the status (a cancelled ticket with a
`closed_at` counts until then). A ticket whose current status is not open (`core.norm_status.is_open`) and that has neither
`resolved_at` nor `closed_at` has no usable end time and is left out of the backlog for every day. `updated_at` is not an
end time: it moves on every re-pull. A ticket is *counted* on the days before its first end time while its status is open or it has a
`resolved_at` or `closed_at`. A status-only change that flips that (an open ticket closed with no time, a closed ticket whose end time is
filled in or cleared, a reopen) changes every day since the ticket opened, so it queues its rebuild from the opened day (the start of its
chain), see migration b0003; a status-only change that leaves it as it was (a raw `source_status`, an open to open move) queues only the
earlier of today and its end times, since no day changes. A rebuild gives the same answer as the days built before.

A failing table is logged (`rollup_table_failed`) and the others
still run (a table whose only failures are single targets still reports what it built, and that counts for the pause below), and one `rollup_pass_failed` event names them; the loop keeps going (compose restarts it if it dies). A one-shot run
exits 3 when every failed table failed because the database is unavailable (see the exit codes), else 1. After a capped pass
in which a capped table moved on the loop waits at most 60 s, not the full interval. Capped means the cap left fresh days out or the room left
waiting days out (`waiting_left`, which also counts the days a day stop left untried; the result's `capped` is logged). Moved on: no earlier capped pass, or the first left-out fresh day (internal, like `gaps_left`; not log fields) is later or gone, or fewer days are left out
(never-built, waiting and failed-this-pass days; `waiting_left` is logged, and counts the days a day stop left untried, promoted days included; `day_failures` is logged), or the identity targets moved on (a target that built days finished, the crossover advanced targets, fewer targets are left, or
days were built and the line moved, i.e. the oldest row of the oldest target the pass did not reach (internal, not a log field; failed targets are left out; `targets_left` is logged) is later
or gone or the split target's continuation starts later), or the table was not capped or had no targets left before. A pass that stopped (`stopped`) never counts as moved (identity-target progress included). After a day stop (`days_stopped`, logged: the pass's day builds ended early, two failed day builds in a row or the pass stopped; untried days wait), unless stopped, the cut counts as moved only on first sight, or when days outside the lookback tier were built (`backlog_built`, logged: fresh days older than the last `CEM_ROLLUP_LOOKBACK_DAYS` days, promoted days, and waiting days of any date) and the first left-out day is later or gone or fewer days are left out; identity-target progress still counts. A capped table that stands still (nothing built or
finished, or the days built offset by as many newly failed ones, or the same days or the same split target's continuation built again; a target with no day to build does not count)
gets the full interval and, from the third such pass, a `rollup_not_converging` warning (also when the same split target's
continuation comes back unchanged three passes in a row while other targets progress; the event then names `split_identity_id` and
`split_from_day`). Waiting days that keep failing count as work left: a table whose room leaves the same number of them out pass after pass, or a table
whose pass stops (`rollup_pass_stopped`) with days left out, or whose waiting days keep failing while it is capped (days left out), gets the full interval and `rollup_not_converging`; a table whose failing waiting days all fit in the room is not capped, unless a day stop left days untried or the cap left fresh days out, and gets no warning:
its failing days show as `rollup_day_failed` and `rollup_table_failed` only. Without `CEM_ROLLUP_START_DATE` the start is the earliest day already built, lowered
by queued rebuilds (never below the first real record; a queue row with no `from_day` means the first real record); once
days exist, unsetting `CEM_ROLLUP_START_DATE` does not move the start earlier than them.

| Setting | Default | Meaning |
|---|---|---|
| `CEM_ROLLUP_MAX_DAYS` | 100 | most days built per table per pass; must be greater than `CEM_ROLLUP_LOOKBACK_DAYS` + 1 |
| `CEM_ROLLUP_MAX_TARGET_DAYS` | 2000 | most identity-scoped days (queue rows naming one identity or none) rebuilt per table per pass |
| `CEM_ROLLUP_TARGET_CROSSOVER` | 50 | a day wanted by at least this many identity targets is built in full instead (one statement for every identity), within the room `CEM_ROLLUP_MAX_DAYS` leaves; at least 2 |
| `CEM_ROLLUP_LOOKBACK_DAYS` | 3 | last days rebuilt every pass (late records the triggers do not queue) |
| `CEM_ROLLUP_INTERVAL_S` | 3600 | seconds between passes of `--loop` |
| `CEM_ROLLUP_STATEMENT_TIMEOUT_MS` | unset | `statement_timeout` (milliseconds) of every full-day and target-day build; unset keeps the role or database default. `0` is the same as unset. At most 2147483647. A timed-out day waits for a retry (see "Daily rollups": a complete one keeps its earlier totals); a timed-out target is logged and left for the next pass |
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
The ingest control schema (part of the baseline) was approved by the owner on 2026-11-28.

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
- No surface carries a `DataFreshness` footer or an `asOf` property: nothing reads `summary.day_state` yet, and a request time would claim the summaries are complete to now (the rollup never builds today). Ticket and alert totals cover complete days only (a complete day whose rebuild failed keeps its earlier totals until a retry succeeds); contract and feed counts are live.
- The agent does not offer `current_overage_by_offering` yet: `summary.v_current_overage` reads `customer_offering_daily`, which no job builds, so the tool would answer "nothing is over" to every question. The Cube example file stays; the tool appears once the table is built.
- Compose (`docker compose --profile app`) does not configure the agent: no Cube service and no `CEM_AGENT_*` or `CEM_CUBE_*` are passed. Set them on the `api` service; `CEM_AGENT_API_URL` is `http://localhost:8000` on the `api` service itself and `http://api:8000` from any other container.

| Variable | Meaning |
|---|---|
| `CEM_OPENROUTER_API_KEY`, `CEM_OPENROUTER_CHAT_MODEL` | The model (see above) |
| `CEM_AGENT_API_URL` | Base URL of the CEM API the agent reads records from, e.g. `http://localhost:8000` on the `api` service itself, `http://api:8000` from any other container of the compose stack |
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
in `.env` or the shell first; of the other settings in `.env` only `CEM_OPENROUTER_*` and `CEM_ROLLUP_*` (for the `rollup` service only, so a bad rollup value cannot stop the API, worker or scheduler; set `CEM_ROLLUP_START_DATE` in production) reach the containers. Passing `CEM_ROLLUP_*` through from `.env` needs Docker Compose v2 (its bare-key form); with podman-compose export them in the shell instead (not verified). Compose does not configure the read-only agent: it has no Cube service and passes no `CEM_AGENT_*` or `CEM_CUBE_*`, so `POST /agent/ask` answers 503 `agent_not_configured` until you add those variables to the `api` service yourself (see "The read-only agent"). For
the dlt feeds, copy `.env.ingest.example` to `.env.ingest` (optional; read by the worker only) and
[register the feeds](docs/ingestion-dlt.md). Stop with `docker compose --profile app down` (the data volume stays).

**Azure App Service.** Azure runs the source on its built-in Python runtime, not the image: see
[docs/deploy-azure-app-service.md](docs/deploy-azure-app-service.md) (its steps are untested). Both ways start
the processes with `scripts/run/{api,worker,scheduler,rollup}.sh`.

## Local development

Prerequisites: [uv](https://docs.astral.sh/uv/), Python 3.12+, and podman or docker for the local PostgreSQL 18
(`docker-compose.yml`: an image with TimescaleDB, pgvector and Apache AGE available, built on the first `make db-up`; they are optional for the hub, but the image's setup
already creates `timescaledb` and `age` in `template1`, so every database created on the local server has them, and `cem db extensions enable` only adds `vector` there; its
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

**Tests.** Unit tests need no database. Integration tests need PostgreSQL 18 (stock is enough; the tests of the optional `timescaledb`, `vector` and `age` extensions skip, with a reason, when the server lacks them, and run on the project's image) and are skipped unless
`CEM_TEST_DATABASE_URL` is set; the URL names a server and a role that may create databases (any existing database on
it, normally `postgres`). That database is not touched: the tests create a throwaway `cem_it_<random>_test` on that server, apply
every migration to it and drop it at the end. `make test-integration` sets it to
`postgresql+psycopg://cem:cem@localhost:5432/cem_test` (override with `TEST_DB_URL=...`).

**Migrations.** `uv run cem db upgrade [REVISION]` (default `head`) runs Alembic against `CEM_DATABASE_URL`, using the
`alembic.ini` next to the package (never one in the current directory). There are two revisions: `b0001` is the baseline
(the whole hub schema as one reviewable SQL file, `migrations/sql/0001_baseline.sql`; it replaced the nine migrations
before it, since no hub had been deployed) and `b0002` is the review fixes (`0002_review_fixes.sql`). The `b` is deliberate:
the nine old migrations used the ids `0001` to `0010`, so a database stamped with one of them fails loudly (`Can't locate
revision identified by '0002'`) instead of being taken for this chain. **A database built before the squash must be
recreated** (locally: `docker compose --profile app down -v`, then `uv run cem db upgrade`); there is no upgrade path. A new hub, local or deployed, runs
`uv run cem db upgrade` once. Deploy a migration before the worker and scheduler code that uses it. See "Deploying
migrations".

### Deploying migrations

- **Back up first.** Take a backup or note a point-in-time-restore (PITR) point right before `cem db upgrade`.
- **Forward-fix only.** Downgrades are not supported (every revision's `downgrade` raises). To go back, restore the
  backup / PITR point, or ship a new migration that fixes forward.
- **One transaction per migration.** Each revision commits on its own (`migrations/env.py`), so its locks are
  released when it commits; a failure rolls back that revision only, and the ones before it stay applied.
- **A hub whose baseline was loaded with psql** (not through Alembic) has no `alembic_version` row: mark it
  with `uv run alembic stamp b0001` once (from the repository root, `CEM_DATABASE_URL` set; a bad one prints
  `FAILED: invalid configuration: ...`), then `uv run cem db upgrade`.
- **b0002 (review fixes)** is five small fixes: scoped `summary.claim_rebuild(text[])`, assignee audit rows without
  e-mail, name and user name, finished ingest jobs keep `attempts` and `last_error`, `stopped` in
  `landing.v_feed_run_daily`, and `core.source_system.key_format`. It runs in two transactions. On a hub with live
  ingestion, **drain the ingest workers for the whole run** (the `ADD COLUMN` on `core.source_system` queues behind
  every insert that checks a source system).
- **b0003 (ticket backlog trigger and chained-ticket index)** replaces `core.queue_ticket_rebuild()` and builds
  `ticket_chain_identity_idx` concurrently. **Grant `SELECT` on `core.norm_status` to every role that updates `core.ticket` before
  you upgrade** (see "Migration b0003" below); build the index in a quiet window and run one upgrader at a time.
- **Register every source system with its `key_format`.** It says how the keys of that system are compared by
  `core.lookup_by_any_id`: `plain` (case-insensitively, the default) or `sf_id` (Salesforce-style ids, matched by both
  their 15- and 18-character forms). It belongs to the system, not to its code: Salesforce is only the example. b0002
  sets `sf_id` on an existing row coded `salesforce`; a system registered after it, under any code, states its own
  `key_format`, or its ids match as `plain`.

### Optional extensions

TimescaleDB, pgvector and Apache AGE are **optional**. The hub installs and runs on stock PostgreSQL 18 with only the
contrib modules the baseline creates (`pg_trgm`, `btree_gist`); nothing in the schema depends on the three: no table is a
hypertable, no column is a vector and no graph exists. On a server that has them, turn them on with

```
uv run cem db extensions enable            # all three
uv run cem db extensions enable vector age # or only the named ones
```

It runs `CREATE EXTENSION IF NOT EXISTS` (`timescaledb` and `vector` into `public`, `age` into its own `ag_catalog`) in one
transaction, skips what is already there (so a second run changes nothing) and is not a migration: the schema version
does not move. If the server cannot create one, nothing is created and the command exits 2 naming what is missing, for
example `error: extension_unavailable: vector: not available on this server (install its package; on Azure add 'vector' to
the azure.extensions server parameter)` or `timescaledb: not in shared_preload_libraries (add it to the server setting
and restart the server)`. A role that may not create the extension (a database owner without superuser, for `vector` and `age`;
`timescaledb` is trusted) is refused by the server: `error: database_error: ProgrammingError [42501]`, exit 1, nothing
created; run the command as a role that may. When the role also cannot read `shared_preload_libraries` and `timescaledb` is not preloaded, the command cannot say so up front: `CREATE EXTENSION` fails with timescaledb's own error as `database_error`, exit 1. Names are case-insensitive. On Azure the prerequisites are in the [deployment guide](docs/deploy-azure-app-service.md).
While `age` is preloaded, a database that does not have the extension refuses `TRUNCATE` with
`schema "ag_catalog" does not exist` (seen locally with AGE 1.8.0): on such a server run the command in every database
on it, or do not preload `age`.

### Database roles

The app connects as two database identities:

| Process | Setting | Role needs |
| --- | --- | --- |
| Migrations (`cem db upgrade`), the CLI, the ingest worker and scheduler | `CEM_DATABASE_URL` | The **owner**: DDL, partition create and drop for the shadow and record tables, the shadow and parity work. |
| The API (`cem serve`) | `CEM_API_DATABASE_URL` | A **least-privilege role** that holds only what the routes use (below). |

The API must have a role of its own. If `CEM_API_DATABASE_URL` is unset, or names the same user, host, port and database as
`CEM_DATABASE_URL` (compared parsed, not as text), the API would run as the owner: in `CEM_ENVIRONMENT=dev` it then falls
back to `CEM_DATABASE_URL` and logs one warning at startup, `api_db_url_fallback` (no value in it); **outside `dev` the API
refuses to start** (exit 2, naming the setting) unless `CEM_API_DATABASE_URL_FALLBACK=allow` is set, which turns the refusal
into that warning. Before serving, the API also asks the database which role it actually connects as (one short check in `create_app`, so a refusal is a clean exit 2; it uses the URL as given, `options` included, and is bounded by about 10 s overall: DNS, connect and both queries, with a 5 s statement limit set by `SET LOCAL statement_timeout`). A role that owns the database, a CEM schema or any relation in one, is a superuser, has BYPASSRLS or REPLICATION, or is a member of such a role, of the owner roles, or of `pg_write_all_data`, `pg_read_all_data`, `pg_maintain`, `pg_execute_server_program`, `pg_read_server_files` or `pg_write_server_files` is treated the same way (the login role counts too; refusal outside `dev` unless the fallback is `allow`; in `dev` the warning names the right found). If the database cannot be reached the check is skipped with an `api_role_check_skipped` warning and repeated on the pool's connections until one succeeds (an owner-like role then fails every connection). Connect-time failures, a wrong password included, count as unreachable: the API starts, the guard re-checks, and requests answer 503 until it connects. Only an error after connecting, other than a connection, resource or operator-intervention class (SQLSTATE `08`, `53`, `57`), is refused outside `dev`; the guard refuses that one connection and checks the next. (Run `cem db upgrade` first, then restart the API if the migrations ran as a role other than the database's owner.) Every process (API, worker, scheduler, CLI) validates `CEM_API_DATABASE_URL` when it is set, and a bad
value stops it. The URL follows the same rules as the other (driver, percent-encoding, and outside `dev`
`sslmode=verify-full` plus `sslrootcert`).

Create the role and its password yourself (the command does neither), run the migrations, then grant it with the owner's
`CEM_DATABASE_URL`:

```
CREATE ROLE cem_api LOGIN PASSWORD '<password>';        -- once, as an administrator
uv run cem db upgrade
uv run cem db api-role grant cem_api                    # one transaction; safe to repeat
uv run cem db api-role grant cem_api --print            # the SQL instead, with the reason for each line (no connection)
```

Run it again after an upgrade that changes the API's tables. It **converges**: in the same transaction it first revokes
everything the role holds on tables, views, sequences, functions and schemas in `core`, `landing`, `fin` and `summary`
(column privileges go with their table), then grants the list below, so a privilege added by hand is removed (`--print`
shows the revokes too). It exits 2 for a bad or unknown role name, for the owner itself and for a role that is a
superuser, has `BYPASSRLS` or is a member of the role that owns the schema, 3 when the database is unreachable and 1 for any other database error (for example when the connected role may not
grant). Then set `CEM_API_DATABASE_URL=postgresql+psycopg://cem_api:<password>@<host>/<db>` for the API.

What the role holds (nothing else; no `ALL`, `CREATE`, `TRUNCATE`, `DELETE`, `TRIGGER` or `REFERENCES` anywhere):

| Object | Privilege | Needed by |
| --- | --- | --- |
| schemas `core`, `landing` | `USAGE` | every route |
| `core.source_system`, `source_identity`, `identity_link`, `norm_identity_status`, `customer` | `SELECT` on the columns `core.lookup_by_any_id` reads | `GET /customers/lookup` (`core.customer` also `offboarded_on`: the customer reads resolve the id they are given) |
| `core.v_customer_resolved`, `core.v_identity_last_customer` | `SELECT` | `GET /customers/lookup` (a view is read as its owner, so its tables are not granted) |
| `core.ticket` | `SELECT` on `ticket_id`, `source_identity_id`, `chain_root_ticket_id`, `chain_depth`, `opened_at`, `source_deleted_at`, `is_audit_mode` | `GET /customers/{id}/tickets` (the page query probes these columns itself) |
| `core.v_ticket_live`, `v_ticket_effective`, `v_customer_tree`, `v_contract`, `v_offboarding_gap`, `v_offboarding_due` | `SELECT` | `GET /customers/{id}/tickets`, `/contracts`, `/offboarding-gaps`, `GET /offboarding/due` |
| `core.deal` | `SELECT (deal_id, source_system_id, source_identity_id, source_key, source_url, close_date, source_deleted_at)` | `GET /customers/{id}/contracts`, `GET /offboarding/due`: `core.v_contract` reads the sold lines through an inlined SQL function that runs as the caller, so the tables under it are read with the role's own rights, on the columns the function names only (no price, cost or `fin` table); the route also reads the deal's own reference columns |
| `core.sold_line` | `SELECT (sold_line_id, deal_id, sku_id, quantity, unit_code, start_date, end_date, created_at, source_deleted_at)` | the same two |
| `core.sku` | `SELECT (sku_id, is_bundle, is_ignored)` | the same two |
| `core.sku_offering_map` | `SELECT (sku_id, offering_id, quantity_rule, quantity_ratio, unit_code, valid_from, valid_to)` | the same two |
| `core.offering` | `SELECT (offering_id, default_unit_code)` | the same two |
| `core.unit_conversion` | `SELECT (offering_id, from_unit_code, to_unit_code, valid_from, valid_to, factor)` | the same two |
| `core.v_sku_chain` | `SELECT (sku_id, hop_sku_id, lvl)` | the same two (a view: its tables are read as its owner) |
| `landing.v_feed_health`, `v_late_feed`, `v_ingest_status` | `SELECT` | `GET /feeds/health`, `/feeds/late`, `/ingest/status`, the feed state of the feed routes |
| `landing.feed`, `ingest_job`, `ingest_checkpoint`, `ingest_job_control`, `parity_run`, `parity_diff`, `full_compare_state` | `SELECT` | the `GET /ingest/*` routes, and the read-back and row locks of every write route |
| `landing.feed` | `UPDATE (is_enabled, paused_until)` | `POST /feeds/{source_system}/{entity}/pause`, `/resume` |
| `landing.ingest_job` | `INSERT` (the request columns only) | `POST /ingest/jobs` |
| `landing.ingest_job` | `UPDATE (kind, status, priority, start_watermark, not_before, control_request, control_requested_by, finished_at)` | a start that merges into a queued job; `POST /ingest/jobs/{id}/pause`, `/resume`, `/cancel` |
| `landing.ingest_job_control` | `INSERT` (the six request columns, never `at`) | the same two |
| `landing.parity_run` | `INSERT` (the request columns) | `POST /ingest/jobs` with `kind=parity` |
| `core.audit_log` | `INSERT` (group `audit_core`) | pausing or resuming a feed: trigger `feed_audit` writes its row as the caller |

**Column grants cannot restrict values; the schema refuses the ones that would corrupt job state.** A caller that has raw
SQL as this role (the API itself does not run any) is held by three guards that apply to every role, the owner included:
a job holds a lease exactly while it is `running` (CHECK `ingest_job_check3`), so it cannot be marked `succeeded` or
`failed` while the worker's lease and `load_batch` still say it runs; only a `running` job can become `succeeded` (trigger
`ingest_job_refuse_unearned_success`: a queued or paused job cannot be forged finished); and a parity run that is
`completed` or `failed` keeps its `status`, `finished_at` and `error` (trigger `parity_refuse_closed_edit`). The role holds no
right on `landing.parity_run` beyond `SELECT` and the request columns of `INSERT`, so it cannot write a result at all: cancelling
a parity job closes its run through the trigger `parity_close_with_job`, which is `SECURITY DEFINER` (the one function that is;
search path pinned, names schema-qualified, reachable only as that trigger), and the worker fails a job whose run was not
running when it finished instead of ending it `succeeded`. A finished job
already could not reopen or change its attempt record. **Still not refused:** the role can set `status` among the non-running
values and `finished_at` on a queued or paused job (cancel it, mark it failed without an attempt), insert jobs with any
`priority`, `max_attempts` or `requested_by`, set `priority` or `not_before` on a queued job, and write `core.audit_log`
rows. Treat the role's password like the API's own secret.

It has no sequence rights (the ids are identity columns), no `EXECUTE` beyond what `PUBLIC` has, nothing on `fin`, `summary`,
`landing.source_record*` or `landing.shadow_record*`, and no default privileges are set. The API reads no record table, so a
partition the worker creates later needs no grant for the API, and an `ALTER DEFAULT PRIVILEGES` would only hand every
future table to the role. `tests/integration/test_api_role_db.py` runs every route as this role and checks that it cannot
do owner work.

**Docker Compose.** The API container uses the fallback (owner) and logs the warning. To give it the role, create it with
`podman compose exec postgres psql -U cem -d cem -c "CREATE ROLE cem_api LOGIN PASSWORD 'cem_api'"` (development password),
run `podman compose --profile app run --rm migrate cem db api-role grant cem_api`, and set `CEM_API_DATABASE_URL` for the `api` service
(`postgresql+psycopg://cem_api:cem_api@postgres:5432/cem`).

### Example seed data

CEM is a framework, so a fresh hub holds only the lookup rows that fit any installation. Lists that an installation
extends are lookup tables, not `CHECK` lists: `core.source_domain` (the kinds of source system), `core.team_function`
(what a team does), `core.unit`, `fin.cost_category`; add a row to extend one. The baseline seeds the eight source
domains, one team function (`other`) and one unit (`each`); every row that describes one organisation (units such as
`endpoint` and their conversions, cost categories, team functions such as `soc`) is an **example** in `seeds/example/`.
Edit the files in a source checkout to match the organisation (or copy and edit them; a copy is applied through the script `--print` writes, whose header
is `BEGIN`, `SET LOCAL TimeZone 'UTC'`, `DateStyle`, the `cem.actor` setting, and ends with `COMMIT`) and apply the pack with

```
uv run cem db seed example           # one transaction; safe to run again (INSERT ... ON CONFLICT DO NOTHING)
uv run cem db seed example --print   # write the SQL to stdout, connect nowhere (honours --actor)
```

To pipe the script into `psql`, use `psql -v ON_ERROR_STOP=1` (otherwise a failed run still exits 0).
It prints `example: 3 files applied`, records the rows in the audit log under `cli/<person>` (`--actor` as for the other
commands) and, like `cem db extensions enable`, is not a migration. `cem db seed example` reads only the fixed `seeds/example/` directory. Nothing needs these rows to start,
except that entering costs needs at least one `fin.cost_category` row (the pack provides examples).

### What the schema does that a caller must know

- Feed health: a failed backfill does not count in `consecutive_failures` and does not make a feed `failing` (API
  `/feeds/health` and `/feeds/late`); a feed that never succeeded counts its failures that are not backfills.
- Every writer must run with `DateStyle` exactly `ISO, MDY` (and UTC): `cem.db.transaction.transaction()` does.
- Rows of `core.source_cutover` change only at `READ COMMITTED`, and so does `core.merge_customer()` (marking a customer
  merged); other isolation levels are refused.
- `identity_link.link_status` moves one way (`proposed` to `confirmed` or `rejected`).
- A cost entry is marked superseded only by inserting its superseding row; no session setting authorises it. The
  origin of a merge override (`core.customer.parent_override_origin`) is a plain column.
- `TRUNCATE` is refused on `core.identity_link`, `core.source_cutover` and `landing.source_record`.
- `core.v_deal_offering` has `ends_before_start` before `needs_review`, and the quantity rule "1 means not stated" is
  `core.deal_quantity` with six arguments.
- Every insert, every delete and every update of a column that counts, on a ticket, an alert or an SLA result, queues
  rebuild rows: `summary.rebuild_queue` grows from the first commit on, before any consumer exists to claim them.
- Queue consumers claim work with `summary.claim_rebuild(text[])` for their own scopes (the zero-argument `summary.claim_rebuild()` claims every scope, including the rollup's; do not run it alongside `cem summary rollup`).
  `summary.v_rebuild_pending` has no `max_rebuild_id`, and a failed run cannot clear `processed_at`.
- `core.ensure_year_partitions()` does not raise when it cannot create a partition: it logs `WARNING partition creation failed for: ...`
  and returns. Alert on any row of `core.v_partition_horizon` with `below_minimum` (see "Operations to schedule"); the view lists every
  `RANGE`-partitioned table of `core` and `landing`, one without year partitions too.
- `core.identity_allocation` rows are written at `READ COMMITTED` only (other levels are refused); a write waits up to 5 s for the lock
  of its identity and then fails; a total within 0.00001 of 1 counts as 1.
- `core.lookup_by_any_id()` (API `GET /customers/lookup`): a key of a system whose `key_format` is `sf_id` matches its 15- and
  18-character spelling whichever one is stored and whichever one is given (compared as the 18-character form, case of that form
  ignored); the keys of other systems match as stored, case ignored.
- `core.v_contract` and `core.v_deal_unattached`: a deal whose parent is missing, deleted or not won heads its own contract (and an
  expansion or amendment without a won parent is listed as unattached); only won deals and lines with `end_date >= start_date`
  count in `core.v_contract`.
- Refused whoever writes: a second open proposal for one identity and customer (`identity_link_open_proposal_uq`) and a
  value that is not an http(s) URL in the nine URL columns.
- `ticket_id`, `alert_id` and `source_cutover_id` cannot be changed by an `UPDATE` (refused).
- Money: the reporting currency is USD. `fin.fx_rate.rate_to_usd` is the rate from a currency to USD on a date; USD has
  no row (its rate is 1 by definition, and the table refuses it). Amounts are `numeric(18,2)` (unit prices `numeric(18,4)`),
  a deliberate precision: a value with more decimals is rounded half away from zero (12.345 becomes 12.35).

**Grants.** Every trigger and every function it calls runs with the caller's rights, so a least-privilege writer needs
`USAGE` on the schemas and table rights on the relations the triggers touch (no sequence privilege: the ids are identity
columns; `EXECUTE` is PostgreSQL's default for `PUBLIC`). The groups below are what each writer needs in addition to the
rights on the tables it writes (and `USAGE` on their schema); `<role>` is the writer. The integration
tests derive the list from the catalog (every relation and schema a trigger of a writer's table reaches through the functions it
calls) and run these very statements as roles that hold exactly these groups (`tests/integration/test_grants_db.py`).

| Writer of | Groups |
| --- | --- |
| `core.ticket`: inserts, deletes, updates of a column that counts | `queue`, `ticket_read` (or `ticket_read_cols` for a role that must stay column-restricted) |
| `core.ticket`: updates of any other column (`source_url` and the other bookkeeping columns) | `ticket_read` (or `ticket_read_cols`) |
| `core.alert` and its partitions: inserts, deletes, updates of a column that counts (a role that writes only a partition needs the same, nothing on `core.alert`) | `queue` |
| `core.ticket_sla_result` | `queue`, `sla_result` |
| `core.identity_link` (confirmed links, status changes, ending a link) | `queue`, `audit_core`, `cutover_read`, `cutover_new`, and `GRANT UPDATE (created_at) ON core.customer` |
| `core.customer` (parent change, merge; a rename needs nothing; `merge_cols` too for a role with column-level `UPDATE` that calls `core.merge_customer()`; a merge also writes `core.identity_link`: table rights on it) | `queue`, `audit_core`, `cutover_read`, `cutover_new` |
| `core.source_cutover` | `audit_core`, `cutover_read`, `cutover_new`, and `queue` unless the writer holds table-level `SELECT` and `INSERT` on `summary.rebuild_queue` (see the second note) |
| `core.assignee`, `shared_key_rule`, `sla_policy`, `identity_xref`, `code_map`, `product_map`, `source_domain`, `team_function` | `audit_core` |
| `core.sku`, `measure_definition`, `unit_conversion` | `audit_core`, and `queue` for a writer that does not hold table-level `SELECT` on `summary.rebuild_queue` (see the first note) |
| `fin.fx_rate`, `fin.sold_line_price`, `fin.labor_rate` | `audit_fin` |
| `fin.cost_entry` (a superseding insert needs `UPDATE (is_superseded)` on the table), with `SELECT` on the table | `audit_fin` |
| `fin.cost_entry`, a superseding insert, with column-level `SELECT` only | `audit_fin`, `cost_entry_read` |
| `core.deal`, `core.deal_offering_override`, `core.identity_allocation`, `core.sku_offering_map`, `core.sold_line` | `audit_core` for all but `core.deal` and `core.sold_line`; `deal_read` for `core.sold_line`; and `queue` for a writer that does not hold table-level `SELECT` on `summary.rebuild_queue` (see the first note) |
| the role that runs `core.refresh_cutover_windows()` | `job_refresh` |
| the role that runs `summary.purge_rebuild_queue()` | `job_purge` |
| the role that runs `summary.claim_rebuild()` (the rebuild job) | `job_claim` |

Notes for roles with column-level rights.

- The rows marked "see the first note" (`core.deal`, `core.deal_offering_override`, `core.identity_allocation`, `core.measure_definition`,
  `core.sku`, `core.sku_offering_map`, `core.sold_line` and `core.unit_conversion`) need the queue's column `queued_xid`: the group
  `queue` gives it (table-level `SELECT`); the smaller group `queue_xid` (`SELECT (queued_xid)` only) is enough for these eight tables.
- A writer of `core.identity_allocation` needs `SELECT` on the columns `identity_allocation_id`, `source_identity_id`, `share`,
  `valid_from` and `valid_to` of that table: the share check reads them at commit.
- `core.source_cutover` (the second note) is the exception: a cut-over edit runs the cut-over refresh when it commits, as the caller,
  and the refresh inserts and reads `source_identity_id` of the queue. A writer needs `queue` (table-level `SELECT` and `INSERT`)
  unless it holds those already; `queue_xid` is not enough.
- A role with column-level `UPDATE` on `core.customer` that calls `core.merge_customer()` needs group `merge_cols`, because the
  function also writes `parent_override_origin`; a role with table-level `UPDATE` needs nothing for it.

```sql
-- group queue: the rebuild queue
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, INSERT ON summary.rebuild_queue TO <role>;
-- group ticket_read: every role that writes core.ticket (insert, update, delete), any column: the triggers read the table of a chained ticket, the update trigger always; since b0003 the update trigger also reads core.norm_status (a role that only inserts or deletes tickets holds it through this group and does not need it)
GRANT SELECT ON core.ticket TO <role>;
GRANT SELECT ON core.norm_status TO <role>;
-- group ticket_read_cols: the least-privilege form of ticket_read: the columns of core.ticket that the triggers read, and core.norm_status (b0003)
GRANT SELECT (ticket_id, migrated_from_ticket_id, chain_root_ticket_id, chain_depth, opened_at, source_identity_id) ON core.ticket TO <role>;
GRANT SELECT ON core.norm_status TO <role>;
-- group merge_cols: a role with column-level UPDATE on core.customer that calls core.merge_customer(): the function writes this column
GRANT UPDATE (parent_override_origin) ON core.customer TO <role>;
-- group sla_result: what the SLA-result trigger reads, in addition
GRANT SELECT ON core.ticket TO <role>;
-- group cutover_read: what the cut-over refresh reads
GRANT SELECT ON core.customer, core.identity_link, core.source_cutover, core.ticket, summary.day_state TO <role>;
-- group audit_core: the audit log of core
GRANT INSERT ON core.audit_log TO <role>;
-- group deal_read: a sold line's triggers read its deal: the key and the identity
GRANT SELECT (deal_id, source_identity_id) ON core.deal TO <role>;
-- group audit_fin: the audit log of fin
GRANT INSERT ON fin.audit_log TO <role>;
-- group cost_entry_read: a superseding insert reads the flag and the link of cost entries; for a role without table-level SELECT
GRANT SELECT (is_superseded, supersedes_entry_id) ON fin.cost_entry TO <role>;
-- group cutover_new: the cut-over tables and views, for the writers of the cutover_read group
GRANT SELECT, INSERT, DELETE ON core.cutover_refresh_request, core.cutover_refresh_xact TO <role>;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.cutover_identity_window TO <role>;
GRANT SELECT ON core.v_cutover_pair, core.v_cutover_window_expected TO <role>;
-- group job_refresh: the role that calls core.refresh_cutover_windows()
GRANT USAGE ON SCHEMA core, summary TO <role>;
GRANT SELECT, INSERT ON summary.rebuild_queue TO <role>;
GRANT SELECT ON core.identity_link, core.source_cutover, core.ticket, summary.day_state, core.v_cutover_pair, core.v_cutover_window_expected TO <role>;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.cutover_identity_window TO <role>;
-- group job_purge: the role that calls summary.purge_rebuild_queue()
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, DELETE ON summary.rebuild_queue TO <role>;
-- group job_claim: the role that calls summary.claim_rebuild()
GRANT USAGE ON SCHEMA summary TO <role>;
GRANT SELECT, UPDATE (processed_at) ON summary.rebuild_queue TO <role>;
-- group queue_xid: instead of queue for a writer of the eight tables of the first note that holds no table-level SELECT on the queue: the column it reads (not enough for core.source_cutover)
GRANT SELECT (queued_xid) ON summary.rebuild_queue TO <role>;
```

What a holder can do with each group, so that you grant it only to trusted roles. The audit logs and the rebuild queue
are evidence and work lists: **never grant `UPDATE` or `DELETE` on `summary.rebuild_queue` to a writer** (only `job_purge` may delete
and `job_claim` may set `processed_at`: a deleted or wrongly processed row is a rebuild that never runs and a stale rollup
nobody sees), **and never `UPDATE` or `DELETE` on `core.audit_log` or `fin.audit_log`**.

- `queue`: can read every queued identity and customer and add rebuild rows (extra work for the rebuild job, nothing hidden).
- `queue_xid`: reads the transaction id of each queue row, nothing else.
- `deal_read`: reads two columns of every deal (key and identity), nothing else.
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

**Partitions you detach.** A partition of `core.alert`, `core.journey_event` or `landing.source_record` that you detach carries
its `source_url` check (`alert_source_url_check`, `journey_event_source_url_check`) and `ATTACH` refuses a partition without it
(`child table is missing constraint`). The other triggers come with `ATTACH`, except two kinds that you create on the
partition yourself after it: the no-truncate trigger on a `landing.source_record` partition and the alert rebuild triggers on a
`core.alert` partition (copy them from a sibling partition: `pg_get_triggerdef` of its triggers).

**Operations to schedule.** Nightly: `SELECT core.refresh_cutover_windows();` (group `job_refresh`). Daily:
`SELECT summary.purge_rebuild_queue();` (group `job_purge`; deletes processed queue rows older than 30 days; the argument
changes that). A rebuild job of your own claims work with `SELECT * FROM summary.claim_rebuild(ARRAY[...]);` (group `job_claim`), naming only its own scopes. `cem summary rollup` owns `ticket_day`, `ticket_noid_day`, `ticket_all_day`, `alert_day`, `alert_noid_day` and `alert_all_day`: it reads them with a plain `SELECT` and marks only the rows it read, so the zero-argument `summary.claim_rebuild()` (which marks every unprocessed row processed) must not run while the rollup does, or it takes the rollup's rows and those days stay complete with stale data. Alert on any row of
`core.v_cutover_window_drift` (it must stay empty) and on any row of `core.v_partition_horizon` with `below_minimum` (a year
partition could not be created: `core.ensure_year_partitions` only warns).

#### Migration b0003: backlog trigger and chained-ticket index

b0003 does two things and needs no extension (it applies whether or not the optional extensions are enabled). It is
`uv run cem db upgrade b0003` (or a bare `cem db upgrade`, which is head).

**Grant first, then upgrade.** The new function reads `core.norm_status` as the updating role (it is not `SECURITY DEFINER`), and
PostgreSQL checks that right when the statement starts, whatever rows it touches. So from b0003 on **every `UPDATE` of
`core.ticket`, even of `source_url` alone, needs `SELECT` on `core.norm_status`**, and a writer without it is refused with
`42501 permission denied for table norm_status`. Before running the upgrade, `GRANT SELECT ON core.norm_status TO <role>` to
every role that updates `core.ticket` (the groups `ticket_read` and `ticket_read_cols` of "Grants" include it; the table exists
at b0002, so the grant can be made first and is harmless to the old function). The upgrade checks this first, from the catalogs, before any
change: it refuses (`CommandError`, exit 2 `migration_error`, message `b0003 refused:`) and names the roles (names only) that hold `UPDATE` on
`core.ticket`, on the table or on any column, own or inherited, and cannot `SELECT` the two columns the trigger reads, `core.norm_status.code`
and `is_open` (table-level or column-level `SELECT` is enough); the version stays at b0002 until the grants are made. Every
non-superuser role is checked, the table's owner included (it needs the right too: a different owner of `core.norm_status` is
named), and so is a group role that holds the `UPDATE`: grant `SELECT` to the role that holds the `UPDATE`, a group role included. Only the built-in
`pg_*` roles and superusers are not checked. When `PUBLIC` holds `UPDATE` on `core.ticket` and cannot read them, the error says so once
(instead of listing every role) and the fix is `GRANT SELECT ON core.norm_status TO PUBLIC`, or, narrower, `REVOKE UPDATE ON core.ticket FROM PUBLIC` and grant `UPDATE` on `core.ticket` plus `SELECT` on `core.norm_status` to the writer roles only.

**Upgraded with the first b0003?** The release first shipped as b0003 ran an older check that skipped `core.ticket`'s owner and every role
that is a member of the owner (a `NOINHERIT` member included); the check above came later, as an edit to the same revision (catalog reads before any
DDL, so the schema b0003 leaves is the same). A hub already at b0003 does not run it again: run the same check yourself (any role that can
read the catalogs) and grant what it lists, `GRANT SELECT ON core.norm_status TO <role>` (for the `PUBLIC` line `TO PUBLIC`, or the narrower fix above: `REVOKE UPDATE ON core.ticket FROM PUBLIC` and grant `UPDATE` on `core.ticket` plus `SELECT` on `core.norm_status` to the writer roles only). Until then
those roles' updates of `core.ticket` fail with `42501`.

```sql
SELECT r.rolname FROM pg_roles r
WHERE NOT r.rolsuper AND r.rolname !~ '^pg_'
  AND has_any_column_privilege(r.oid, 'core.ticket', 'UPDATE')
  AND NOT (has_column_privilege(r.oid, 'core.norm_status', 'code', 'SELECT')
           AND has_column_privilege(r.oid, 'core.norm_status', 'is_open', 'SELECT'))
UNION ALL
SELECT 'PUBLIC'
WHERE has_any_column_privilege('public', 'core.ticket', 'UPDATE')
  AND NOT (has_column_privilege('public', 'core.norm_status', 'code', 'SELECT')
           AND has_column_privilege('public', 'core.norm_status', 'is_open', 'SELECT'))
ORDER BY 1;
```

1. `core.queue_ticket_rebuild()` is replaced (one transaction, `lock_timeout` 5 s, no table locked). The daily rollup counts a ticket
   in `open_backlog_count` on the days before its first end time only while it is *counted*: its status is open
   (`core.norm_status.is_open`) or it has a `resolved_at` or `closed_at`. A status-only change (nothing but `norm_status`,
   `source_status`, `resolved_at`, `closed_at` changed) now takes the cheap path (the earlier of today and its resolved and
   closed days) only when that state is the same before and after; any other status-only change queues the rebuild from the
   ticket's first day, like any other change. So an open ticket closed with no time, a closed ticket whose time is filled in
   or cleared, an open ticket whose only time is cleared as it closes, and a reopen all reach back to the opened day; a
   `source_status`-only change, or an open to open `norm_status` move, on a long-open ticket with no times queues only today
   (no churn). At b0002 these queued only today and the built days older than `CEM_ROLLUP_LOOKBACK_DAYS` kept the old
   answer. Rebuild queue rows queued before b0003 are not corrected; if tickets changed status while the old function was live,
   queue a full rebuild (`ticket_all_day`, the `INSERT` in "Daily rollups").
2. `ticket_chain_identity_idx` on `core.ticket (source_identity_id, opened_at DESC, ticket_id DESC) WHERE chain_depth > 0`
   (the customer ticket page reads one identity's migrated tickets through it). It is built after the transaction commits, in
   autocommit, with `CREATE INDEX CONCURRENTLY` (no write is blocked; it waits for transactions older than its snapshot,
   database-wide, so run it in a quiet window; no session-level `SET`: behind a transaction-mode pooler consecutive statements can land on
   different backends). If it is interrupted, run the command again:
   an invalid leftover is dropped and rebuilt, and the version is stamped only when the index exists and is valid.

**Run one upgrader at a time.** A second `cem db upgrade` that starts while the first is building the index finds the first's
invalid, in-progress index and drops it; the outcome is not deterministic: either upgrader may fail its final check (below), or the index is built twice. Run the command again (it builds the
index once more); do not start two.

| Printed on stderr | Exit | What it means and what to do |
| --- | --- | --- |
| ``error: migration_error: 0003 is not complete: core.ticket_chain_identity_idx is missing or invalid; the version stays at b0002, run `cem db upgrade` again`` | 2 | The index build was interrupted, cancelled, or dropped by a second upgrader. The function change is committed. Run the command again. |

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
  db/             engine (pooler-safe engine), transaction (UTC/ISO/actor per transaction), extensions (optional), seeds (example pack)
  ingestion/      base, registry, runner, store, jobs, scheduler, scheduling, worker, session,
                  service, parity, parity_store, hashing, errors, sources/
  repositories/   SQL for customers, feeds, ingest
  summary/        rollup (daily summary tables)
  schemas/        Pydantic request and response models
  cli.py config.py logging.py main.py
migrations/
  sql/            numbered SQL migrations (0001 baseline: the whole schema, 0002 review fixes, 0003 ticket backlog trigger and chained-ticket index)
  versions/       Alembic revisions that apply them
  env.py
seeds/example/  the example seed pack (cem db seed example)
tests/
  unit/           no database
  integration/    needs CEM_TEST_DATABASE_URL
  schema/         SQL regression and smoke scripts (run_all.sh: the draft; run_migrated.sh: the migrated database)
scripts/        run/ (one script per process), webjobs/ (App Service)
docker/         the local PostgreSQL image
docs/superpowers/specs/   design documents and the schema draft
```
