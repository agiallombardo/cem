# Server-side API rules

Contract table and rules: [SKILL.md](../SKILL.md); this file holds choices and mechanics.

## Status choices (pick once per repo, write it down)

| Situation | Use |
|---|---|
| Malformed or invalid input (incl. bad cursor) | The repo's code; greenfield 400, 422 only for key reuse ([SKILL.md](../SKILL.md) Errors). Never mix. |
| State conflict (order already shipped) | 409 |
| Precondition failed (`If-Match` mismatch) | 412; 428 when the header is missing |
| Idempotency key reused with a different request | 422 |
| Same key in flight, `unknown`, `parked` | 409 + `Retry-After` |
| Created thing IS the resource (a later job: fine) | 201 + `Location` |
| Effect not done, no resource yet | 202 + `Location` of an operation resource |
| Body too large / wrong content type | 413 / 415 |
| Rate limited, overloaded or shutting down | 429, or 503, + `Retry-After` |

Error body: RFC 9457 `application/problem+json` (`type`, `title`, `status`, `detail`, `instance`, extensions `code`, `request_id`) or the house envelope, never both, also from framework errors; no input or exception text.

## Idempotency store

```sql
-- schema
CREATE TABLE idempotency (
  tenant_id TEXT NOT NULL, principal TEXT NOT NULL DEFAULT '', operation TEXT NOT NULL, key TEXT NOT NULL,
  request_hash TEXT NOT NULL, state TEXT NOT NULL,  -- in_progress | done | failed | unknown | parked
  owner TEXT, attempts INT NOT NULL DEFAULT 1, status INT, headers TEXT, body TEXT, lease_until INT, expires_at INT NOT NULL,
  PRIMARY KEY (tenant_id, principal, operation, key));
CREATE INDEX idem_expiry ON idempotency (expires_at) WHERE state IN ('done', 'failed');
CREATE INDEX idem_open ON idempotency (lease_until) WHERE state IN ('in_progress', 'unknown', 'parked');
-- open: alerts; recovery adds `AND state IN ('in_progress', 'unknown') AND lease_until < :now`
SELECT tenant_id, principal, operation, key, state, lease_until FROM idempotency WHERE state IN ('in_progress', 'unknown', 'parked');
```

- **Scope**: as SKILL.md (`principal` is `''` unless ownership is per user); the operation is logical (`orders.pay:42`, not URL or version), so `/v1` and `/v2` share a row, stored version-neutral and rendered per caller version.
- Authenticate and authorize before the store. Pass `tenant` and `principal` (from the credential) to `do_effect`. Before replaying, check the stored resource is visible to this caller; otherwise 404.
- `request_hash`: sha256 of the request as sent (canonical JSON: sorted keys, no whitespace), never the defaulted or re-serialised model; behind version transforms hash after the transform; no body hashes as null; a binary body hashes its bytes; multipart/form hashes the canonical parts sorted by name, keeping the sent order within a name (name, filename, content type, value or the file's sha256), never the raw multipart bytes (the boundary is random per request); use an HMAC with a stable server key if the body holds secrets.
- Provider key: `sha256(json.dumps([tenant, principal, operation, key]))`.
- Purge in bounded batches, only `done` and `failed` rows past `expires_at`. Never purge `in_progress`, `unknown` or `parked`: alert on them and finish recovery inside the provider's key retention (often 24 h), or a late retry double-charges.

**(a) Effect is DB-only: one transaction.**

```python
# conn: sqlite3, row_factory=sqlite3.Row
def create_payment(conn, tenant, principal, key, req_hash, body):
    pk = (tenant, principal, key)
    with conn:  # one transaction: row and effect commit or roll back together
        conn.execute("BEGIN IMMEDIATE")  # SQLite only
        n = conn.execute(
            "INSERT INTO idempotency (tenant_id, principal, operation, key, request_hash, state, expires_at) "
            "VALUES (?, ?, 'payments.create', ?, ?, 'in_progress', CAST(strftime('%s','now') AS INT) + 604800) "
            "ON CONFLICT DO NOTHING", (*pk, req_hash)).rowcount
        if n == 0:  # claimed already
            row = conn.execute("SELECT request_hash, status, headers, body FROM idempotency WHERE tenant_id=? AND principal=? "
                               "AND operation='payments.create' AND key=?", pk).fetchone()
            if row["request_hash"] != req_hash:
                return error(422, "idempotency_key_reused")
            if not visible(conn, tenant, principal, row):
                return error(404, "not_found")
            return replay(row)
        resp = do_effect(conn, tenant, principal, body)  # raises on a business failure (409): `with conn` rolls the claim back
        conn.execute("UPDATE idempotency SET state='done', status=?, headers=?, body=? WHERE tenant_id=? AND principal=? "
                     "AND operation='payments.create' AND key=?", (resp.status, resp.headers_json, resp.body, *pk))
        return resp
```

SQLite: `BEGIN IMMEDIATE` needs the default connection mode (`autocommit=False`, 3.12, has begun a transaction and raises). On Postgres use `%s`, `extract(epoch from now())`, no `BEGIN IMMEDIATE`, `with conn.transaction():` (psycopg3's `with conn` closes it), and:
- A concurrent inserter blocks on the unique index for the effect's duration: `SET LOCAL lock_timeout = '2s'`, map only 55P03 to 409 + `Retry-After`. READ COMMITTED then replays, or finds no row if a purge ran in between (claim again, bounded); REPEATABLE READ or SERIALIZABLE fails with 40001: retry.

**(b) External effect (provider call).** Statements (run unchanged in SQLite; `:now` is epoch seconds from the *database* clock, as host skew allows early takeover; `:me` a random token per executor):

```sql
-- claim: rowcount 1 owns the key; 0: read
INSERT INTO idempotency (tenant_id, principal, operation, key, request_hash, state, owner, lease_until, expires_at)
VALUES (:t, :p, :op, :k, :hash, 'in_progress', :me, :now + :lease, :now + :retention) ON CONFLICT DO NOTHING;
-- read
SELECT request_hash, state, owner, attempts, status, headers, body, lease_until FROM idempotency
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k;
-- takeover: past the lease only; rowcount 1 owns the key
UPDATE idempotency SET state='in_progress', owner=:me, attempts=attempts + 1, lease_until=:now + :lease
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND state IN ('in_progress', 'unknown') AND lease_until < :now;
-- finish: fenced (failed, unknown, parked: same WHERE, other SET; done and failed restart retention)
UPDATE idempotency SET state='done', status=:s, headers=:h, body=:b, expires_at=:now + :retention
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND owner=:me AND state='in_progress';
-- forget: fenced, first executor only; nothing was executed
DELETE FROM idempotency
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND owner=:me AND state='in_progress' AND attempts=1;
-- resolve: a human settles a parked row
UPDATE idempotency SET state=:s2, status=:s, headers=:h, body=:b, expires_at=:now + :retention
 WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND state='parked';
```

1. Claim and commit, with `lease_until` longer than the call timeout. On rowcount 0, **read**: no row: claim again, bounded. A different `request_hash` is 422 (first); `done` or `failed` replays; `in_progress` or `unknown` within the lease, or `parked`, is 409 + `Retry-After`; past the lease, takeover.
2. Call the provider with the derived key, outside any transaction or lock.
3. **Every** later transition is `WHERE <pk> AND owner=:me AND state='in_progress'`: `done`, `failed` (a definite decline), `unknown` (timeout, 5xx, crash: keep the row), `parked`, or the delete. Decide by the last outcome, if definite: `done` or `failed` is stored as such (with no provider key, a decline after a could-have-executed attempt is `unknown`; a 409 "key in progress", or any 4xx that is not the original request's own result, is not a decline). Otherwise, if attempts=1 and every attempt of this executor ended in a definite non-execution (connect failure, or a 401/429 refusal): delete. Otherwise `unknown`, or `parked` as step 5 says. Could have executed: timeout, 5xx, unreadable 2xx, crash; an internal retry after such an attempt counts as that attempt. Rowcount 0 from `forget`: re-read the owner; still mine: `unknown`; else as for any other rowcount 0. Any other rowcount 0: the lease was taken over; touch nothing, re-read and apply step 1, but replay only `done` or `failed`, else 409 + `Retry-After`; no row is 409, never a new claim (this executor may have sent).
4. Takeover sets `in_progress`, the new `owner`, `attempts + 1`; rowcount 0: another retry won, 409.
5. Recovery resolves by **lookup** at the provider or its key, never a blind re-execute. "Not found" does not prove the original is not in flight: re-send only with the same derived key. No lookup and no key, or a lookup but no key still "not found" after the provider's settle window: `parked` for a human.

## Order of evaluation

authenticate -> rate limit -> authorize -> validate -> idempotency -> effect.

Validating first lets an anonymous caller probe field rules; idempotency before authorization replays to the wrong principal. FastAPI parses the JSON body before dependencies, so an unparseable body gets 400 (`{` raises `RequestValidationError`: 422 by default, 400 through the example's handler) before 401: it discloses nothing and the body cap bounds its cost; if policy demands 401 first, authenticate in ASGI middleware. Parseable bodies get authentication first ([fastapi.md](fastapi.md)).

## Pagination, filter, sort

- Allow-list sortable and filterable columns, offering only enumerated filter+sort combinations; anything else is invalid input. Each has a composite index `(tenant_id, <equality filters>, <sort column>, id)` matching direction and NULLS order (optional filter: one index with it, one without). Check each with `EXPLAIN`.
- Keyset predicate: row-value `(sort, id) > (?, ?)` on Postgres and SQLite, one direction. On MySQL or with mixed directions use the expanded form with a redundant range bound; `EXPLAIN` must show the sort column in the index condition, not only `tenant_id`:

```sql
-- keyset_index
CREATE INDEX items_ks ON items (tenant_id, sort, id DESC);
-- keyset: sort ascending, id descending
SELECT id FROM items WHERE tenant_id=:t AND sort >= :s AND (sort > :s OR (sort = :s AND id < :id)) ORDER BY sort, id DESC LIMIT 50;
```

- Low-cardinality sort (status), mixed directions: the tie group is scanned and `EXPLAIN` does not show it. Use two seeks, or one direction:

```sql
-- keyset_low
SELECT id, sort FROM (SELECT id, sort FROM items WHERE tenant_id=:t AND sort=:s AND id<:id ORDER BY id DESC LIMIT 50) AS a
UNION ALL SELECT id, sort FROM (SELECT id, sort FROM items WHERE tenant_id=:t AND sort>:s ORDER BY sort, id DESC LIMIT 50) AS b
ORDER BY sort, id DESC LIMIT 50;
```

- NULL sort values need a position the cursor can encode: `NULLS LAST` is Postgres-only; elsewhere use a NOT NULL key. The cursor carries the sort key at *full precision*, the tiebreaker id and a hash of list + sort (+ filters when the position depends on them; a pure (sort key, id) position is valid under any filter, so rejecting a filter change is optional).
- A mutable sort key skips or repeats rows changed mid-walk: say so, or use an immutable key. Totals are opt-in, estimable. `limit` above max: reject or clamp, documented. Bulk reads: export job.

## Concurrency and caching

- Strong ETag (hash of the stored representation, or its `version`); `If-Match` on writes, `If-None-Match` for 304.
- Tenant data: `Cache-Control: private` or `no-store`; `Vary` on what changes the body.
- State machines: explicit action routes or a guarded status field: `UPDATE orders SET status='shipped' WHERE tenant_id=? AND id=? AND status='paid'`, then check `rowcount`. On 0, re-read within the tenant: absent is 404; the target state, or a later one reachable only through it, is 200 (a retried transition is a no-op); else 409. No read-decide-write in code.

## Long-running and bulk

- 202 + `Location: /operations/{id}` reporting `state`, progress, result link, error; polling, cancel. Creating it is idempotent (key).
- Bulk: cap item count; atomic or per-item results (207 discouraged); idempotency per item.

## Credentials and perimeter

- **On-behalf-of identity:** an actor header is only as trustworthy as the calling app: restrict by scope, store app and actor, validate the actor; log denied auth.
- **API keys:** at least 128 random bits, a readable prefix, only a hash stored, shown once, several active per account (rotation), scopes, expiry, last-used time. Compare as bytes in constant time; header only, never URL.
- **JWT:** pin the algorithm; verify `iss`, `aud`, `exp`.
- **CORS:** exact-match origin allow-list; never reflect `Origin` or match-all regex; no wildcard with credentials.
- **CSRF:** cookie-authenticated APIs need `SameSite` plus an `Origin` check, a CSRF token or a custom header on every unsafe method. Bearer and API-key headers are not ambient.
- **Rate limits:** per principal, not only per IP; unauthenticated traffic gets an IP limit first (trust `X-Forwarded-For` only from known proxies); weight heavy routes; send `Retry-After`.
- **SSRF** (caller-supplied URLs): https and allowed ports only; check *every* resolved address; allow only globally routable unicast (reject private, loopback, link-local, CGNAT `100.64/10`, multicast, reserved; unwrap IPv4-mapped, NAT64, 6to4 first); connect to the checked IP, keeping the hostname for SNI and certificate checks; no redirects; re-check each use.
- **Money bound:** a maximum per amount (sums and int64 must not overflow). **Mass assignment:** separate input and output models; input lists only writable fields.
- **Timeouts:** per-request deadline, DB statement timeout, remaining budget passed outbound. Liveness is not readiness; on shutdown stop accepting, finish in-flight.
