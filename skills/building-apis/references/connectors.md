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
- A failed page means the run failed. The watermark does not move.

## Watermark (incremental sync)

Advance only after a complete pass **and** a durable commit of the data.

```
new_watermark = max(old, min(max_seen, request_start) - overlap)
```

- `request_start`: the vendor-clock time, the vendor's `Date` response header from the first request. An item dated in the future (clock skew, bad data) must not poison the mark; bare `max(updated_at)` does.
- Overlap covers late commits and equal timestamps. The formula applies it at store time, so the query sends the stored value unchanged; applying it again at query time drifts the mark back every run. The outer `max` means the mark never goes backwards.
- No items returned: keep the old watermark.
- Inclusive or exclusive `updated_since` does not matter: the overlap covers it.
- Upsert by id and ignore any record whose `updated_at` is older than the stored one.
- Sub-second precision: round down, never up.
- Deletes do not appear in `updated_since`. Use tombstones if the vendor has them, or a periodic full compare. A truncated or failed full pull must never trigger deletes.
- Cursor expired: restart from the watermark.

## Generators

A paging generator also owes the caller quarantined records and the vendor-clock start. Expose them as a small result object (`quarantined`, `request_start`) readable only after exhaustion. A caller that stops early must not advance the watermark.

## Bad records

Quarantine the record with its id and the reason (no content), keep going, and fail the run if the bad fraction passes a threshold. A vendor-wide shape change must be loud, not a pile of quarantined rows.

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
- Future-dated item; same-timestamp items across a page boundary.
- `..` in an id; oversized body; redirect with credentials.
