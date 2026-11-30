# Server-side API rules

Contract table and the non-negotiables are in [SKILL.md](../SKILL.md). This file holds the choices and mechanics.

## Status choices (pick once per repo, write it down)

| Situation | Use |
|---|---|
| Malformed or invalid input (incl. bad cursor) | The repo's code; greenfield 400, with 422 reserved for key reuse ([SKILL.md](../SKILL.md) Errors). Never mix. |
| State conflict (order already shipped) | 409 |
| Precondition failed (`If-Match` mismatch) | 412; 428 when the header is missing |
| Idempotency key reused with a different request | 422 |
| Same key still in flight (or outcome `unknown`) | 409 + `Retry-After` |
| Other tenant's resource | 404, identical to a missing one apart from `request_id` |
| Created thing IS the resource (a job resource that runs later is fine) | 201 + `Location` |
| Effect not done and no resource exists yet | 202 + `Location` of an operation resource |
| Body too large / wrong content type | 413 / 415 |
| Rate limited | 429 + `Retry-After` |
| Overloaded or shutting down | 503 + `Retry-After` |

Error body: RFC 9457 `application/problem+json` (`type`, `title`, `status`, `detail`, `instance`, plus extension members `code` and `request_id`), or the house envelope. Not both, and the same shape from framework-generated errors. Never put input or exception text in it.

## Idempotency store

```
idempotency(
  scope, operation, key,                 -- PRIMARY KEY
  request_hash,                          -- sha256 of canonical request
  state, owner,                          -- in_progress | done | failed | unknown; owner = random token of the executor
  status, headers, body,                 -- the stored result
  created_at, lease_until, expires_at)
-- indexes: (expires_at); partial (lease_until) WHERE state IN ('in_progress','unknown')
```

- `scope`: the principal when ownership is per user, else the tenant. On replay also check the stored resource is visible to the current caller.
- `operation`: the *logical* operation plus resource ids (`orders.pay:42`), not the URL or version, so a caller who upgrades `/v1` to `/v2` and resends the key hits the same row. Store the result version-neutral and render it in the caller's version on replay.
- Purge only `done` and `failed` rows past `expires_at`, in bounded batches. Unresolved rows (`in_progress`, `unknown`) are never purged: alert on them, and finish recovery inside the provider's own key retention (often 24 h), or a late retry double-charges.

**(a) Effect is DB-only: one transaction.**

```python
# conn: sqlite3 with row_factory=sqlite3.Row (run with 8 threads: one payment row, 422 for a different hash)
def create_payment(conn, scope, key, req_hash, body):
    with conn:  # one transaction: row and effect commit or roll back together
        conn.execute("BEGIN IMMEDIATE")  # SQLite; on Postgres omit, the unique index serialises
        n = conn.execute(
            "INSERT INTO idempotency (scope, operation, key, request_hash, state, created_at, expires_at) "
            "VALUES (?, 'payments.create', ?, ?, 'in_progress', datetime('now'), datetime('now', '+7 days')) "
            "ON CONFLICT DO NOTHING", (scope, key, req_hash)).rowcount
        if n == 0:  # someone claimed it: read what they stored
            row = conn.execute("SELECT request_hash, state, status, headers, body FROM idempotency "
                               "WHERE scope=? AND operation='payments.create' AND key=?", (scope, key)).fetchone()
            if row["request_hash"] != req_hash:
                return error(422, "idempotency_key_reused")
            return replay(row)  # stored result, rendered in the caller's version
        resp = do_effect(conn, scope, body)  # raises on business failure (409), so `with conn` rolls the claim back
        conn.execute("UPDATE idempotency SET state='done', status=?, headers=?, body=? "
                     "WHERE scope=? AND operation='payments.create' AND key=?",
                     (resp.status, resp.headers_json, resp.body, scope, key))
        return resp
```

SQLite-specific: `?`, `datetime('now')`, `BEGIN IMMEDIATE`, `with conn`. On Postgres use `%s`, `now()`, `with conn.transaction():` (psycopg3's `with conn` closes the connection), and:
- The second concurrent inserter blocks on the unique index until the first commits, pinning a connection for the effect's duration: set a short `lock_timeout` and map only that error to 409 + `Retry-After`.
- Under READ COMMITTED it then sees the row and replays. Under REPEATABLE READ or SERIALIZABLE it fails with 40001: retry the transaction.
- Authenticate and authorize before this function, so a replay never leaks another caller's response.

**(b) External effect (provider call).**
1. Transaction 1: claim the row (`in_progress`, `owner` = fresh token, `lease_until` = now + longer than the call timeout), commit.
2. Call the provider with a key *derived* from yours (`hash(scope, operation, key)`), outside any transaction or lock.
3. Transaction 2, fenced: `UPDATE ... SET state='done', ... WHERE <pk> AND owner=? AND state='in_progress'`. Rowcount 0 means the lease was taken over: do not overwrite; re-read and replay what is stored.
4. Outcomes: success is `done`. A *definite* failure (connect error, a documented decline) is recorded as `failed` with its error result, or the row is deleted when nothing could have been sent. A timeout, 5xx or crash is `unknown`: keep the row.
5. Duplicate while `in_progress` or `unknown` and within lease: 409 + `Retry-After`.
6. Past the lease: take over atomically, `UPDATE ... SET owner=?, lease_until=? WHERE <pk> AND state IN ('in_progress','unknown') AND lease_until < now`. Rowcount 1 wins and runs recovery; 0 means another retry won: 409.
7. Recovery resolves by **lookup** at the provider (or its idempotency key), never a blind re-execute. "Not found" does not prove the original is not still in flight: re-send only with the same derived key, so the provider dedupes. A provider with neither lookup nor key leaves the row `unknown` for a human.

## Order of evaluation

authenticate -> rate limit -> authorize -> validate -> idempotency -> effect.

Why: validating before authorizing lets an anonymous caller probe field rules and existence; idempotency before authorization replays a response to the wrong principal. Framework specifics (what runs first in FastAPI) are in [fastapi.md](fastapi.md).

## Pagination, filter, sort

- Allow-list sortable and filterable columns; anything else is invalid input. Every supported filter+sort has a composite index `(tenant_id, <equality filters>, <sort column>, id)` matching direction and NULLS order, and the keyset predicate is a row-value comparison.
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
- State machines: model transitions as explicit action routes or a guarded status field. `UPDATE orders SET status='shipped' WHERE tenant_id=? AND id=? AND status='paid'`, then check `rowcount`. On 0, re-read within the tenant scope: absent is 404, already in the target state is 200 (a retried transition is a no-op), anything else is 409. Never read, decide in code, then write.

## Long-running and bulk

- 202 + `Location: /operations/{id}`; the resource reports `state`, progress, result link, error. Support polling and cancel. Creating the operation is itself idempotent (key).
- Bulk: cap item count. Choose atomic (all or nothing) or per-item results; 207 is discouraged because clients ignore the item statuses. Idempotency is per item.

## Credentials and perimeter

- **On-behalf-of identity:** if callers pass an end-user header (actor), it is only as trustworthy as the calling app. Restrict it by scope, store both app and actor, validate the actor. Log denied auth too (see logging-best-practices).
- **API keys:** at least 128 random bits, a readable prefix for identification, store only a hash, show once, several active per account for rotation, scopes, expiry, last-used time. Compare as bytes in constant time. Header only, never URL.
- **JWT:** pin the algorithm, verify `iss`, `aud`, `exp`.
- **CORS:** exact-match origin allow-list; never reflect `Origin` or use a match-all regex (a reflected origin with credentials is the hole); no wildcard with credentials.
- **CSRF:** cookie-authenticated APIs need `SameSite` plus an `Origin` check, a CSRF token or a custom header on every unsafe method, body-less ones (`POST /x/cancel`) included. Bearer or API-key headers are not ambient.
- **Rate limits:** per principal, not only per IP; unauthenticated traffic needs an IP limit before authentication (trust `X-Forwarded-For` only from known proxies); weight heavy routes by cost; always `Retry-After`.
- **SSRF** (caller-supplied URLs): https and allowed ports only; resolve the host and check *every* address; allow only globally routable unicast (reject private, loopback, link-local, CGNAT `100.64/10`, multicast, reserved; unwrap IPv4-mapped, NAT64 and 6to4 first); connect to the checked IP but keep the hostname for SNI and certificate verification; no redirects. Re-check at each use, not only at registration.
- **Money bound:** a field-level maximum amount, so sums and int64 cannot overflow.
- **Mass assignment:** separate input and output models; the input model lists only writable fields.
- **Timeouts:** server deadline per request, DB statement timeout, propagate the remaining budget to outbound calls.
- **Health:** liveness (process up) is separate from readiness (dependencies reachable). **Shutdown:** stop accepting, finish in-flight, then exit.
