# Cube semantic layer

YAML data models (`model/cubes/`) over the summary tables and question views the migrations create
(`migrations/sql/0001_baseline.sql`).

**The dlt feeds are not in these cubes yet.** The `salesforce` (`account`, `opportunity`,
`opportunity_line`, `product`) and `servicenow` (`ticket`, `alert`, `security_incident`, `mss_case`)
feeds ([docs/ingestion-dlt.md](../docs/ingestion-dlt.md)) land in `landing` only. Nothing promotes
them into `core` or `summary`, so `tickets`, `alerts`, `contracts` and `current_overage` show no data
for them. Only `feed_health` and `late_feed` report on their runs, once the feeds are registered.

**Not yet loaded by Cube.** The tests check the models against the schema text and (with a database)
compare each measure's SQL with its view. No Cube server has compiled or queried them; do that before
relying on them.

| Cube | Reads | Notes |
|---|---|---|
| `tickets` | `summary.v_ticket_daily_allocated` | daily activity, complete days only; `current_open_backlog` and `average_open_backlog_over_days_with_rows`, never a sum of backlog |
| `alerts` | `summary.v_alert_daily_allocated` | daily activity, complete days only |
| `contracts` | `core.v_contract` | contract status as of today |
| `current_overage` | `summary.v_current_overage` | latest complete snapshot only; always slice by `unit_code` |
| `feed_health`, `late_feed` | `landing.v_feed_health`, `landing.v_late_feed` | ingestion status |

Customer cuts use `customer_id` as the views resolve it. Ticket and alert counts are fractional where
an identity is allocated across customers.

`tickets` and `alerts` show only days that `summary.day_state` marks complete. A missing day is not a
zero day. A complete day whose rebuild failed keeps its earlier totals (possibly stale) until a retry succeeds. `average_open_backlog_over_days_with_rows` averages only the days that have rows: a day with
zero backlog and no row is not counted.

## Sums that mix units

Cube does not stop a query from adding unlike things. `sold_quantity`, `observed_quantity`,
`overage_quantity` and `overage_ratio` are only meaningful within one `unit_code`.
`last_success_rows_received` adds each feed's last successful run, whenever that was; rows of different
entities (accounts, tickets, alerts) are also added together by every feed row count.

## Running Cube Core

Self-host Cube Core with this directory mounted as its project directory (`/cube/conf` in the official
container image). All settings come from the environment; nothing is committed here.

| Variable | Value |
|---|---|
| `CUBEJS_DB_TYPE` | required, no default. The schema is written for PostgreSQL, so an operator would set `postgres` |
| `CUBEJS_DB_HOST`, `CUBEJS_DB_PORT`, `CUBEJS_DB_NAME` | the **read replica** |
| `CUBEJS_DB_USER`, `CUBEJS_DB_PASS` | the read-only role below |
| `CUBEJS_API_SECRET` | from your secret store |

Keep the session time zone UTC. `cube.js` also sets every query's `timezone` to `UTC`, whatever the
client asks for, because the rollup days are UTC days.

When deployed:

- Leave `CUBEJS_DEV_MODE` off (unset or `false`). Development mode relaxes authentication.
- Cube's cache and queue driver (`CUBEJS_CACHE_AND_QUEUE_DRIVER`) normally needs Cube Store in
  production; `memory` suits a single instance only. Check Cube's documentation for your version.
- The API is open to anyone holding a token signed with `CUBEJS_API_SECRET`, and such a token can read
  everything these cubes expose. Row rules and access control are infrastructure's call and are not set
  here; keep the secret and the network access tight.

## Read-only role

Run once on the primary (it replicates), then set a password through your secret tooling. The views
run with their owner's table privileges, with one exception that matters here: `core.v_contract` reads
through the SQL function `core.sold_line_offering_as_of`, which is not `SECURITY DEFINER`, so what the
function reads is checked against this role. The role therefore also needs `SELECT` on `core.sold_line`,
`core.deal`, `core.sku`, `core.v_sku_chain`, `core.sku_offering_map`, `core.offering` and
`core.unit_conversion`. **This widens what the role can read**: anyone using these credentials directly
can query those tables, although no model references them.

```sql
CREATE ROLE cem_cube LOGIN;
ALTER ROLE cem_cube SET default_transaction_read_only = on;
ALTER ROLE cem_cube SET plan_cache_mode = force_custom_plan;
ALTER ROLE cem_cube SET timezone = 'UTC';
GRANT USAGE ON SCHEMA core, summary, landing TO cem_cube;
GRANT SELECT ON
  summary.v_ticket_daily_allocated,
  summary.v_alert_daily_allocated,
  summary.v_current_overage,
  summary.day_state,
  summary.rebuild_queue,
  core.v_contract,
  core.sold_line,
  core.deal,
  core.sku,
  core.v_sku_chain,
  core.sku_offering_map,
  core.offering,
  core.unit_conversion,
  landing.v_feed_health,
  landing.v_late_feed
TO cem_cube;
```

## Caching

Pre-aggregations are off: `summary` already is the rollup. Cached results are refreshed when:

- tickets, alerts, current overage: `summary.day_state` shows a newer complete day or completion time, or
  `summary.rebuild_queue` gets a new row (identity links and allocations, customer hierarchy, sold lines,
  SKU mappings and the other changes the schema's triggers queue);
- contracts: a new rebuild request, or a new date.

Not covered, so Cube may serve cached results until something else changes the key:

- a new deal with no sold lines (for example a renewal just opened), and changes to a deal's type,
  `renews_deal_id` or `parent_deal_id`: the schema queues nothing for these;
- a queue row that commits after one with a higher `rebuild_id` was already seen.

Restart Cube to drop the cache. Feed health uses Cube's default time-based refresh.

## Tests

```
uv run pytest cube/tests -q
```

Static checks always run; they read the migration SQL as text. The equivalence tests need
`CEM_TEST_DATABASE_URL` (as `make test-integration` sets it): they migrate a throwaway database and
drop it afterwards. Without it they are skipped.
