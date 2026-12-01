# Calling someone else's API

A connector is done when it is wired like its siblings: registry entry, config schema, tests, docs. A transport class alone is not done. Read at least two existing connectors first and copy the layout.

## Scope

- Fetch the minimum entities and operations the task needs.
- **Allow-list fields at the boundary**: keep what you use, drop the rest (especially PII). A deny-list leaks every field the vendor adds later.
- Unknown enum values and extra fields are tolerated, never fatal.

## Retry matrix

| Condition | GET | Non-idempotent write |
|---|---|---|
| Connect failure before send (`ConnectError`, `ConnectTimeout`, `PoolTimeout`) | retry | retry (nothing was sent) |
| 429 | retry after `Retry-After` | retry (vendor refused it) |
| 408, 425 | retry | retry only if vendor documents it as not processed; else unknown |
| 5xx | retry | **unknown** |
| Read timeout / `ReadError` / `RemoteProtocolError` / `WriteError` / `WriteTimeout` | retry | **unknown** |
| 2xx with unreadable or malformed body | retry once, then fail | **unknown** |
| 401 | refresh token once, single-flight, if refreshable; a bare static token is not: stop, raise `AuthError` and alert, no refresh | same (rejected before processing, so one replay after refresh is safe) |
| 403, other 4xx | no retry; fail with typed error | no retry |
| 3xx | do not follow with credentials; fail | fail |
| Total deadline trips, or the task is cancelled mid-write | stop | **unknown** |

**Unknown** means: the write may have happened. Record intent before sending. Resolve by lookup (by your client reference or business id), or by the vendor's idempotency key. Never blind-retry.

No vendor key and no lookup: put your own reference in the body if the vendor stores one; otherwise raise a typed `UnknownOutcome` error and queue it for a human or reconciliation job.

## Backoff

- Full jitter (`sleep = random(0, min(cap, base * 2**attempt))`), a cap per sleep, and a cap on *total elapsed time* below the job lease.
- `Retry-After` is seconds or an HTTP-date. Ignore NaN, negative and garbage values. If it exceeds the remaining budget, stop and reschedule the job; do not sleep through it.
- Exactly one layer retries. SDK x client x worker retries multiply into storms. Do not share retry state between calls.

## Pagination safety

- The cursor key must be *present* in the response. Only an explicit null, or the vendor's documented end marker, ends the walk. A missing key is an error (silent partial sync otherwise).
- End by contract, not because a page was short or empty.
- Repeated cursor: error. Maximum page count: error when hit.
- A vendor-supplied URL (absolute `next`, a `Link` header, an operation `Location`) must match the configured scheme, host and port exactly; otherwise raise *before sending*. A client-level `Authorization` header goes to whatever host you call, so a hostile `next` would leak the token.
- A failed page means the run failed. The watermark does not move.

## Watermark (incremental sync)

Advance only after a complete pass **and** a durable commit of the data.

```
new_watermark = max(old, min(max_seen, request_start) - overlap)     # max(null, x) = x
```

| Case | Rule |
|---|---|
| First run (`old` is null) | Query without `updated_since`; the formula gives the mark |
| No items returned, or none with a usable `updated_at` | Keep `old` (stay null on a first run) |
| `request_start` | The vendor's `Date` header from the first request; an item dated in the future (clock skew, bad data) must not poison the mark, and bare `max(updated_at)` does |
| `Date` missing or unparseable | Local UTC clock minus a skew margin; log it. Never fall back to `max_seen` alone |
| Overlap | Must be > 0: it covers late commits and equal timestamps across a page boundary. Applied at store time only, so the query sends the stored value unchanged; applying it again drifts the mark back every run |
| Inclusive or exclusive `updated_since` | Does not matter given the overlap |
| Mark never goes backwards | The outer `max` |
| Missing or unparseable `updated_at` | Quarantine the record; it does not count toward `max_seen` |
| Record without an id | Fail the run, or hold the watermark below its position: it cannot be quarantined or re-fetched by id |
| Upsert by id | Ignore a record only if its `updated_at` is older than `min(stored.updated_at, stored request_start)`. A stored future date (2099) would otherwise reject every later correction. A null stored `request_start` (rows synced before this rule): accept the fetch |
| Sub-second precision | Round down, never up |
| Deletes | Not in `updated_since`: use tombstones, or a periodic full compare. A truncated or failed full pull never triggers deletes |
| Cursor expired | Restart from the watermark. If a full pass outlasts the cursor TTL it livelocks: narrow the window, or fail after N restarts |

## Generators

A paging generator also owes the caller quarantined records and the vendor-clock start. Expose them as a small result object (`quarantined`, `request_start`) readable only after exhaustion. A caller that stops early must not advance the watermark.

## Bad records

Quarantine the record with its id and the reason (no content) and keep going. Fail the run when the bad fraction over a rolling window of runs passes a threshold, judged only over a minimum sample (no division by zero; 1 of 1 is not a trend); also alert on the queue's depth and oldest age. Quarantined ids go to a **durable retry queue**; the watermark may advance past them only because of that queue. It re-fetches by id with backoff and a per-run cap, until the record parses, a 404 (deleted: write a tombstone and drop it), a human clears it, or N attempts dead-letter it. A vendor-wide shape change must be loud, not a pile of quarantined rows.

## Safety bounds

- Timeouts: connect, read, and a **total deadline**. The read timeout applies per chunk, so a slow drip never trips it.
- Stream the body and enforce a maximum size in bytes.
- httpx does not follow redirects by default; keep it that way, and never forward `Authorization` across hosts.
- Check `Content-Type` is JSON before parsing.
- Path segments: `quote(seg, safe="")` and reject `""`, `"."`, `".."`. Dots survive `quote`, and the server normalises them into a different path.
- https only. Validate the base URL in config.
- Token never in the URL, `repr`, exception message or log. Error text carries status and the vendor's request id only.
- Close only the clients you created.

## Tests

Use `httpx.MockTransport` with scrubbed recorded fixtures. Cases:
- Missing cursor key; repeated cursor; explicit null end.
- 429 with seconds, with an HTTP-date, with garbage.
- 5xx then success on GET; 5xx on write (called once, unknown outcome raised).
- Read timeout on write; unreadable 2xx on write.
- 401 once (refresh, replay), 401 twice (stop).
- Future-dated item, then its correction; same-timestamp items across a page boundary; first run; missing `Date`.
- Quarantined record is re-fetched, and a 404 on re-fetch becomes a tombstone; a record without an id; a batch with no usable dates; `next` link on another host is refused before sending.
- `..` in an id; oversized body; redirect with credentials.
