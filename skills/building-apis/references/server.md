# Server-side API rules

The contract table and non-negotiables are in [SKILL.md](../SKILL.md); this file holds choices and mechanics.

## Status choices (pick once per repo, write it down)

| Situation | Use |
|---|---|
| Malformed or invalid input (incl. bad cursor) | The repo's code; greenfield 400, 422 only for key reuse ([SKILL.md](../SKILL.md) Errors). Never mix. |
| State conflict (order already shipped) | 409 |
| Precondition failed (`If-Match` mismatch) | 412; 428 when the header is missing |
| Idempotency key reused with a different request | 422 |
| Same key in flight, `unknown` or `parked` | 409 + `Retry-After` |
| Other tenant's resource | 404, identical to a missing one apart from `request_id` |
| Created thing IS the resource (a job resource that runs later is fine) | 201 + `Location` |
| Effect not done, no resource yet | 202 + `Location` of an operation resource |
| Body too large / wrong content type | 413 / 415 |
| Rate limited, overloaded or shutting down | 429, or 503, + `Retry-After` |

Error body: RFC 9457 `application/problem+json` (`type`, `title`, `status`, `detail`, `instance`, plus extension members `code` and `request_id`) or the house envelope, never both, and the same from framework errors. No input or exception text in it.

## Idempotency store

```sql
-- schema
CREATE TABLE idempotency (
  tenant_id TEXT NOT NULL, principal TEXT NOT NULL DEFAULT '', operation TEXT NOT NULL, key TEXT NOT NULL,
  request_hash TEXT NOT NULL, state TEXT NOT NULL,  -- in_progress | done | failed | unknown | parked
  owner TEXT, status INT, headers TEXT, body TEXT, lease_until INT, expires_at INT NOT NULL,
  PRIMARY KEY (tenant_id, principal, operation, key));
CREATE INDEX idem_expiry ON idempotency (expires_at) WHERE state IN ('done', 'failed');
CREATE INDEX idem_lease ON idempotency (lease_until) WHERE state IN ('in_progress', 'unknown');
```

- **Scope**: always the tenant (a constant if single-tenant), plus the `principal` when ownership is per user (else `''`), plus the *logical* operation and resource ids (`orders.pay:42`, not URL or version), plus the key. A caller moving from `/v1` to `/v2` hits the same row; the result is stored version-neutral, rendered per caller version.
- Authenticate and authorize before the store. Pass `tenant` to `do_effect` separately, never from the row or body. Before replaying, check in code that the stored resource is visible to this caller; otherwise 404.
- `request_hash`: sha256 of the canonical request *after* the version transform, in the current internal version without newly added defaults, so a `/v1` retry resent in the `/v2` shape matches.
- Provider key: `sha256(json.dumps([tenant, principal, operation, key]))` (a JSON array has no ambiguous delimiter).
- Purge only `done` and `failed` rows past `expires_at`, in bounded batches. Never purge `in_progress`, `unknown` or `parked`: alert on them, and finish recovery inside the provider's key retention (often 24 h), or a late retry double-charges.

**(a) Effect is DB-only: one transaction.**

```python
# conn: sqlite3, row_factory=sqlite3.Row (8 threads: one payment row; a different hash gives 422)
def create_payment(conn, tenant, principal, key, req_hash, body):
    pk = (tenant, principal, key)
    with conn:  # one transaction: row and effect commit or roll back together
        conn.execute("BEGIN IMMEDIATE")  # SQLite only
        n = conn.execute(
            "INSERT INTO idempotency (tenant_id, principal, operation, key, request_hash, state, expires_at) "
            "VALUES (?, ?, 'payments.create', ?, ?, 'in_progress', CAST(strftime('%s','now') AS INT) + 604800) "
            "ON CONFLICT DO NOTHING", (*pk, req_hash)).rowcount
        if n == 0:  # claimed already: read what is stored
            row = conn.execute("SELECT request_hash, status, headers, body FROM idempotency WHERE tenant_id=? AND principal=? "
                               "AND operation='payments.create' AND key=?", pk).fetchone()
            if row["request_hash"] != req_hash:
                return error(422, "idempotency_key_reused")
            if not visible(conn, tenant, principal, row):  # must be this caller's resource
                return error(404, "not_found")
            return replay(row)  # rendered in the caller's version
        resp = do_effect(conn, tenant, body)  # raises on a business failure (409): `with conn` rolls the claim back
        conn.execute("UPDATE idempotency SET state='done', status=?, headers=?, body=? WHERE tenant_id=? AND principal=? "
                     "AND operation='payments.create' AND key=?", (resp.status, resp.headers_json, resp.body, *pk))
        return resp
```

On Postgres use `%s`, `extract(epoch from now())`, no `BEGIN IMMEDIATE`, `with conn.transaction():` (psycopg3's `with conn` closes the connection), and:
- A concurrent inserter blocks on the unique index for the effect's duration, pinning a connection: `SET LOCAL lock_timeout = '2s'`, and map only that error (55P03) to 409 + `Retry-After`. READ COMMITTED then replays; REPEATABLE READ or SERIALIZABLE fails with 40001: retry.

**(b) External effect (provider call).** Statements (run unchanged in SQLite; `:now` is epoch seconds, `:me` a random token per executor):

```sql
-- claim: rowcount 1 owns the key; 0: read
INSERT INTO idempotency (tenant_id, principal, operation, key, request_hash, state, owner, lease_until, expires_at)
VALUES (:t, :p, :op, :k, :hash, 'in_progress', :me, :now + :lease, :now + :retention) ON CONFLICT DO NOTHING;
-- read
SELECT request_hash, state, owner, status, headers, body, lease_until FROM idempotency
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k;
-- takeover: past the lease only; rowcount 1 owns the key
UPDATE idempotency SET state='in_progress', owner=:me, lease_until=:now + :lease
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND state IN ('in_progress', 'unknown') AND lease_until < :now;
-- finish: fenced (failed, unknown, parked use the same WHERE with another SET)
UPDATE idempotency SET state='done', status=:s, headers=:h, body=:b
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND owner=:me AND state='in_progress';
-- forget: fenced; nothing was sent
DELETE FROM idempotency
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND owner=:me AND state='in_progress';
```

1. Claim and commit, with `lease_until` longer than the call timeout. On rowcount 0, **read**: a different `request_hash` is 422 (checked first); `done` or `failed` replays; `in_progress` or `unknown` within the lease, or `parked`, is 409 + `Retry-After`; past the lease, takeover.
2. Call the provider with the derived key, outside any transaction or lock.
3. **Every** later transition is `WHERE <pk> AND owner=:me AND state='in_progress'`: `done`, `failed` (a definite decline, with its error), `unknown` (timeout, 5xx, crash: keep the row), `parked`, and the delete after a connect failure. Rowcount 0 means the lease was taken over: touch nothing, re-read and replay what is stored.
4. Takeover sets `state='in_progress'` and the new `owner`, so the new owner's fenced writes match; rowcount 0: another retry won, 409.
5. Recovery resolves by **lookup** at the provider or its key, never a blind re-execute. "Not found" does not prove the original is not in flight: re-send only with the same derived key. No lookup and no key: `parked` for a human, who sets `done` or `failed`.

## Order of evaluation

authenticate -> rate limit -> authorize -> validate -> idempotency -> effect.

Validating before authorizing lets an anonymous caller probe field rules and existence; idempotency before authorization replays a response to the wrong principal. FastAPI's order: [fastapi.md](fastapi.md).

## Pagination, filter, sort

- Allow-list sortable and filterable columns and offer only enumerated filter+sort combinations; anything else is invalid input. Each has a composite index `(tenant_id, <equality filters>, <sort column>, id)` matching direction and NULLS order; an optional filter needs one index with it and one without. Check each with `EXPLAIN`.
- Keyset predicate: row-value `(sort, id) > (?, ?)` on Postgres and SQLite. On MySQL, or with mixed sort directions, write the expanded form per direction (`sort > ? OR (sort = ? AND id > ?)`) and test it.
- NULL sort values need a defined position (`NULLS LAST`) the cursor can encode. The cursor carries the sort key at *full precision* (microseconds), the tiebreaker id and a hash of sort + filters.
- Mutable sort key (`updated_at`): a row that changes mid-walk can be skipped or repeated. Say so, or sort by an immutable key.
- Totals are opt-in and may be estimated (`COUNT(*)` per page times out later). `limit` above max: reject or clamp, documented. Bulk reads belong in an export job (202 + operation).

## Concurrency and caching

- Strong ETag (hash of the stored representation or version); `If-Match` on writes, `If-None-Match` for 304 on reads.
- Tenant data: `Cache-Control: private` or `no-store`; `Vary` on anything that changes the body (`Authorization`, `Accept`).
- State machines: explicit action routes or a guarded status field: `UPDATE orders SET status='shipped' WHERE tenant_id=? AND id=? AND status='paid'`, then check `rowcount`. On 0, re-read within the tenant scope: absent is 404; the target state, or a later state reachable only through it, is 200 (a retried transition is a no-op); anything else is 409. No read-decide-write in code.

## Long-running and bulk

- 202 + `Location: /operations/{id}`; the resource reports `state`, progress, result link, error; polling and cancel. Creating the operation is itself idempotent (key).
- Bulk: cap item count; atomic or per-item results (207 is discouraged: clients ignore item statuses); idempotency per item.

## Credentials and perimeter

- **On-behalf-of identity:** an actor header is only as trustworthy as the calling app: restrict it by scope, store app and actor, validate the actor. Log denied auth too (see logging-best-practices).
- **API keys:** at least 128 random bits, a readable prefix, only a hash stored, shown once, several active per account for rotation, scopes, expiry, last-used time. Compare as bytes in constant time. Header only, never URL.
- **JWT:** pin the algorithm; verify `iss`, `aud`, `exp`.
- **CORS:** exact-match origin allow-list; never reflect `Origin` or use a match-all regex (reflection with credentials is the hole); no wildcard with credentials.
- **CSRF:** cookie-authenticated APIs need `SameSite` plus an `Origin` check, a CSRF token or a custom header on every unsafe method, body-less ones (`POST /x/cancel`) included. Bearer and API-key headers are not ambient.
- **Rate limits:** per principal, not only per IP; unauthenticated traffic gets an IP limit before authentication (trust `X-Forwarded-For` only from known proxies); weight heavy routes; always `Retry-After`.
- **SSRF** (caller-supplied URLs): https and allowed ports only; check *every* resolved address; allow only globally routable unicast (reject private, loopback, link-local, CGNAT `100.64/10`, multicast, reserved; unwrap IPv4-mapped, NAT64, 6to4 first); connect to the checked IP, keeping the hostname for SNI and certificate checks; no redirects; re-check at each use.
- **Money bound:** a maximum per amount field, so sums and int64 cannot overflow.
- **Mass assignment:** separate input and output models; the input lists only writable fields.
- **Timeouts:** per-request deadline, DB statement timeout, remaining budget passed outbound. Liveness is separate from readiness; on shutdown stop accepting, finish in-flight, exit.
