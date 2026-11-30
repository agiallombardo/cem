# Server-side API rules

Contract table and the non-negotiables are in [SKILL.md](../SKILL.md). This file holds the choices and mechanics.

## Status choices (pick once per repo, write it down)

| Situation | Use |
|---|---|
| Malformed or invalid input (incl. bad cursor) | The repo's existing code. Greenfield: 400, with 422 reserved for key reuse. House 422-for-validation: then all invalid input is 422. Never mix. |
| State conflict (order already shipped) | 409 |
| Precondition failed (`If-Match` mismatch) | 412; 428 when the header is missing |
| Idempotency key reused with a different request | 422 |
| Same key still in flight | 409 + `Retry-After` |
| Other tenant's resource | 404, byte-identical to a missing one |
| Created thing IS the resource (a job resource that runs later is fine) | 201 + `Location` |
| Effect not done and no resource exists yet | 202 + `Location` of an operation resource |
| Body too large / wrong content type | 413 / 415 |
| Rate limited | 429 + `Retry-After` |
| Overloaded or shutting down | 503 + `Retry-After` |

Error body: RFC 9457 `application/problem+json` (`type`, `title`, `status`, `detail`, `instance`, plus extension members `code` and `request_id`), or the house envelope. Not both, and the same shape from framework-generated errors. Never put input or exception text in it.

## Idempotency store

```
idempotency(
  tenant_id, operation, key,            -- PRIMARY KEY
  request_hash,                          -- sha256 of canonical request
  state,                                 -- in_progress | done
  status, headers, body,                 -- the stored response
  created_at, lease_until, expires_at)   -- purge job deletes past expires_at
```

`operation` is the route with its path params (`POST /orders/42/pay`), so one key cannot cross operations.

**(a) Effect is DB-only: one transaction.**

```python
# conn: sqlite3 with row_factory=sqlite3.Row (run with 8 threads: one payment row, 422 for a different hash)
def create_payment(conn, tenant, key, req_hash, body):
    with conn:  # one transaction: row and effect commit or roll back together
        conn.execute("BEGIN IMMEDIATE")  # SQLite; on Postgres omit, the unique index serialises
        n = conn.execute(
            "INSERT INTO idempotency (tenant_id, operation, key, request_hash, state, created_at, expires_at) "
            "VALUES (?, 'POST /payments', ?, ?, 'in_progress', datetime('now'), datetime('now', '+7 days')) "
            "ON CONFLICT DO NOTHING", (tenant, key, req_hash)).rowcount
        if n == 0:  # someone claimed it: read what they stored
            row = conn.execute("SELECT request_hash, state, status, headers, body FROM idempotency "
                               "WHERE tenant_id=? AND operation='POST /payments' AND key=?",
                               (tenant, key)).fetchone()
            if row["request_hash"] != req_hash:
                return error(422, "idempotency_key_reused")
            return replay(row)  # same status, body, Location
        resp = do_effect(conn, tenant, body)  # inserts the payment row; raises on business failure (409), so `with conn` rolls the claim back
        conn.execute("UPDATE idempotency SET state='done', status=?, headers=?, body=? "
                     "WHERE tenant_id=? AND operation='POST /payments' AND key=?",
                     (resp.status, resp.headers_json, resp.body, tenant, key))
        return resp
```

On Postgres the second concurrent inserter blocks on the unique index until the first commits, then sees the row and replays. `rowcount` is 0 when the insert was skipped. With SQLite, `BEGIN IMMEDIATE` takes the write lock first so two writers cannot both pass the check. Authenticate and authorize before this function, so a replay never leaks another caller's response.

**(b) External effect (provider call).**
1. Transaction 1: claim the row (`in_progress`, `lease_until` = now + max call time), commit.
2. Call the provider with a key *derived* from yours (e.g. `hash(tenant, operation, key)`), outside any transaction or lock.
3. Transaction 2: store the result, `done`.
4. Crash between 1 and 3: a row `in_progress` past its lease is resolved by **lookup** at the provider (or the provider's idempotency key), never re-executed blind.
5. Duplicate while `in_progress` and within lease: 409 + `Retry-After`.

## Order of evaluation

authenticate -> rate limit -> authorize -> validate -> idempotency -> effect.

Why: validating before authorizing lets an anonymous caller probe field rules and existence; idempotency before authorization replays a response to the wrong principal. Framework specifics (what runs first in FastAPI) are in [fastapi.md](fastapi.md).

## Pagination, filter, sort

- Allow-list sortable and filterable columns; each has an index. Anything else is invalid input.
- NULL sort values need a defined position (`NULLS LAST`) and a cursor that can encode them.
- Mixed sort directions need a row-value comparison written per direction; test it.
- Cursor carries the *full precision* of the sort key (microseconds), plus the tiebreaker id and a hash of sort + filters.
- Mutable sort key (`updated_at`): a row that changes mid-walk can be skipped or repeated. Say so, or sort by an immutable key (`created_at`, id).
- Totals are opt-in and may be estimated; `COUNT(*)` on every page is a timeout later.
- `limit` above max: reject (invalid input) or clamp. Choose one, document it.
- Bulk reads belong in an export job (202 + operation), not an unbounded list.

## Concurrency and caching

- Strong ETag (hash of the stored representation or version). `If-Match` on writes; `If-None-Match` for 304 on reads.
- Tenant data: `Cache-Control: private` or `no-store`, and `Vary` on anything that changes the body (`Authorization`, `Accept`).
- State machines: model transitions as explicit action routes or a guarded status field. `UPDATE orders SET status='shipped' WHERE id=? AND status='paid'`, then check `rowcount`; 0 means 409. Never read, decide in code, then write.

## Long-running and bulk

- 202 + `Location: /operations/{id}`; the resource reports `state`, progress, result link, error. Support polling and cancel. Creating the operation is itself idempotent (key).
- Bulk: cap item count. Choose atomic (all or nothing) or per-item results; 207 is discouraged because clients ignore the item statuses. Idempotency is per item.

## Credentials and perimeter

- **On-behalf-of identity:** if callers pass an end-user header (actor), it is only as trustworthy as the calling app. Restrict it by scope, store both app and actor, validate the actor. Log denied auth too (see logging-best-practices).
- **API keys:** at least 128 random bits, a readable prefix for identification, store only a hash, show once, several active per account for rotation, scopes, expiry, last-used time. Compare as bytes in constant time. Header only, never URL.
- **JWT:** pin the algorithm, verify `iss`, `aud`, `exp`.
- **CORS:** no wildcard origin with credentials.
- **Rate limits:** per principal, not only per IP; unauthenticated traffic needs an IP limit before authentication; weight heavy routes by cost; always `Retry-After`.
- **SSRF** (caller-supplied URLs): allow-list schemes, resolve the host, reject private/loopback/link-local, connect to the checked IP, no redirects. Re-check at each use, not only at registration.
- **Money bound:** a field-level maximum amount, so sums and int64 cannot overflow.
- **Mass assignment:** separate input and output models; the input model lists only writable fields.
- **Timeouts:** server deadline per request, DB statement timeout, propagate the remaining budget to outbound calls.
- **Health:** liveness (process up) is separate from readiness (dependencies reachable). **Shutdown:** stop accepting, finish in-flight, then exit.
