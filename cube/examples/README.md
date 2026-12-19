# Cube examples

One JSON file per question: `{"title", "question", "params", "query"}`.

- `params` declares each parameter: `{"type": "integer" | "date" | "string", "description", "required"}`.
- `query` is a Cube REST query. A string that is exactly `"$name"` is replaced by that parameter's value
  (values inside a filter are sent as strings, which Cube expects). A filter that uses an optional
  parameter the caller left out is dropped.
- An optional `note` says how to read the result.

The CEM agent's totals tools are these files, so there is one source for every number (except `current_overage_by_offering`, which the agent leaves out until `summary.customer_offering_daily` is built). Dates are UTC days;
only days the rollup marked complete are counted.

| File | Question |
|---|---|
| `tickets_opened_per_week.json` | Tickets opened per week, optionally for one customer |
| `open_backlog_by_severity.json` | Open backlog now, by severity (`current_open_backlog`, never a sum over days) |
| `mean_resolve_time_per_month.json` | `sum_resolve_seconds` and `resolved_count` per month; the reader divides |
| `ticket_activity_by_source_system.json` | Tickets opened per week, one series per ticketing system |
| `alert_automation_funnel.json` | Alerts received and what became of them over a date range |
| `contract_status_counts.json` | Contracts per status |
| `current_overage_by_offering.json` | Observed above sold, per offering and `unit_code` (the CEM agent does not offer it yet: `customer_offering_daily` is not built, so it would return no rows) |
| `feed_health_totals.json` | Feed counts by health |

## REST API

Cube takes a JWT signed with `CUBEJS_API_SECRET` (HS256) in the `Authorization` header. Tickets opened per
week for 2026-10-01 to 2026-12-14, customer 42 (the file's `$` placeholders filled in):

```bash
curl -sG "$CUBE_URL/cubejs-api/v1/load" \
  -H "Authorization: $CUBE_TOKEN" \
  --data-urlencode 'query={
    "measures": ["tickets.opened_count"],
    "timeDimensions": [{"dimension": "tickets.activity_date", "granularity": "week",
                        "dateRange": ["2026-10-01", "2026-12-14"]}],
    "filters": [{"member": "tickets.customer_id", "operator": "equals", "values": ["42"]}],
    "order": {"tickets.activity_date": "asc"}
  }'
```

A `{"error": "Continue wait"}` answer means the query is still running: send the same request again.

## SQL API

The same questions through Cube's Postgres-compatible SQL API (every measure goes inside `MEASURE()`):

```sql
-- tickets opened per week
SELECT DATE_TRUNC('week', activity_date) AS week, MEASURE(opened_count)
FROM tickets
WHERE activity_date BETWEEN '2026-10-01' AND '2026-12-14' AND customer_id = 42
GROUP BY 1 ORDER BY 1;

-- current overage by offering and unit
SELECT offering_id, unit_code, MEASURE(sold_quantity), MEASURE(observed_quantity), MEASURE(overage_quantity)
FROM current_overage
WHERE overage_quantity > 0
GROUP BY 1, 2 ORDER BY 5 DESC;
```

Not run against a live Cube server: the models have not been compiled by one yet (see `../README.md`).
