---
name: building-apis
description: Use when designing, building, reviewing, documenting or changing an HTTP, REST or GraphQL API, endpoint or OpenAPI spec; when integrating a third-party API or writing a client, SDK, connector or provider; or when the task involves pagination, idempotency keys, error format, versioning, deprecation, breaking changes, rate limits, webhooks, API keys or tenant isolation, or FastAPI services. Also for symptoms - duplicate charges after retries, client breaks after deploy, list endpoint times out, missed or forged webhooks, sync misses records. Not for schema design (database-architect) or log content (logging-best-practices).
---

# Building APIs

## Overview

An API is a promise to callers you cannot redeploy. Every observable behaviour becomes contract, including the accidents.

Principle: **decide the contract explicitly, make unsafe retries impossible, never change what a live caller sees without opt-in.**

## 1. Pick the mode, then read the reference

| Task | Read first |
|---|---|
| Build or extend a server | [server.md](references/server.md), plus [fastapi.md](references/fastapi.md) if FastAPI |
| Call someone else's API (client, SDK, connector, sync) | [connectors.md](references/connectors.md) |
| Change a live API (fix, rename, cap, tighten, new required field) | [evolution.md](references/evolution.md) |
| Send or receive webhooks | [webhooks.md](references/webhooks.md) |
| GraphQL | [graphql.md](references/graphql.md) |
| Document an API | §6 below |

Modes combine (a live-endpoint bug fix is server + evolution). Read it before coding.

## 2. Before writing (all modes)

- Read two existing endpoints or connectors in the repo, newest pattern first. Copy layout, error body, pagination, auth, test style and registration. A file not wired in (registry, config schema, docs, tests) is not done.
- House convention beats this skill on style (casing, envelope, error body, path prefix); this skill beats it on safety (authz, idempotency, data loss, secrets). On a safety conflict, flag it; never silently diverge.
- Ask about scale, callers and retry behaviour; write down assumptions.

## 3. Contract table (required before implementation)

One row per endpoint. Columns, each forcing an answer: who may call (role plus tenant/ownership check), retry rule (what a client does after a timeout), concurrency rule (two writers at once), page/size bound (max rows, max body), success (status, body, headers), errors (every code the route can return), side effects (what else changes, who is told). No blank cells; write "n/a - why".

| Method + path | Who may call | Retry rule | Concurrency rule | Page / size bound | Success | Errors | Side effects |
|---|---|---|---|---|---|---|---|
| POST /payments | `payments:write`, tenant from key, order must be the caller's | `Idempotency-Key` required (400 if missing), same key replays | order row locked to reserve balance, committed before the charge | body 64 KB | 201, `Payment`, `Location` | 400, 401, 403, 404, 409 (order not payable), 413, 422 (key reused), 429, 500 | card charge after commit, `payment.created` event |

Connector equivalent: call | idempotent? | retry on | give up after | what "unknown" does | size/time bounds | fields kept.

## 4. Rules

Rules apply by predicate:

| If | Then |
|---|---|
| Single tenant | Tenant rules n/a; per-resource permission checks still apply |
| Route guarded by state (pause, cancel, void: `UPDATE ... WHERE status=...`, a repeat is a 200 no-op) | No `If-Match`, no `Idempotency-Key`; record `x-idempotent: <reason>` on the POST, or `x-concurrency: <reason>` on a PUT/PATCH (§7) |
| Read-only API | No idempotency |
| Internal tool, under ~5 known callers | Rate limit may sit at the gateway |

**Live endpoints:** every rule below that would reject or alter a currently accepted request or response (required headers, 428, unknown-field rejection, strictness, caps, error shape) goes through [evolution.md](references/evolution.md), which wins. The one exception: a change that stops an exploitable hole or a wrong money/data effect ships to everyone, whether it rejects a request or changes a response (leaked field, cross-tenant rows, error detail, over-refund, missing ownership check, SSRF or path-traversal input, mass assignment: ignore the field). Requiring keys or `If-Match`, JSON-number, unknown-field or format strictness for style alone is never an exception.

Rules tagged ★ are the ones most often missed.

**Retries ★.**
- A POST whose duplicate costs something *requires* `Idempotency-Key`; missing means 400. Optional means the one client that forgets double-charges. NEW endpoints only; on a live one accept the key now, require it in the next version. Non-blank, at most 128 characters.
- Claim the key by a unique constraint in the same transaction as the effect. Scope: always the tenant (a constant if single-tenant), plus the principal when ownership is per user; + logical operation (version-independent, so `/v1` and `/v2` share a slot) + resource ids + key.
- Same key, different request: 422. Same key and request: replay the stored result, rendered in the caller's version (status, body, `Location`). Authorize before replaying. Failures before any effect are not stored; a 409 from live DB state rolls the claim back with it.
- Hash the request as sent (canonical JSON: sorted keys, no whitespace), never the defaulted or re-serialised model; behind version transforms hash after the transform.
- Retention longer than the longest retry path, with a purge job that never deletes unresolved rows.
- Every outbound effect has three outcomes: success, failure, **unknown**. A timeout, 5xx or unreadable 2xx on a write is unknown. Record intent first, resolve by lookup or the provider's idempotency key, never retry blindly. Never hold a DB transaction or lock across the network call.

**Lost updates ★.** Read-modify-write resources expose an ETag (or `version`). New endpoints: updates require `If-Match` (412 on mismatch, 428 if absent). Or write "last write wins - why" in the contract table.

**Authorization.**
- Tenant id (and principal, if ownership is per user) comes from the credential only, never body, path or query.
- Every query is filtered by it: children, cursors, idempotency rows, exports, jobs.
- Another tenant's resource returns 404, identical to a missing one apart from `request_id`.
- Write a two-tenant test for every route.

**Lists ★.** Every list is bounded, child collections included. Cursor: opaque, unique tiebreaker, bound to the list and sort (a cursor from another list or sort is invalid input), and to the filters too when the position depends on them (a pure (sort key, id) position is valid under any filter of the same list and sort, so rejecting a filter change there is optional); a position, not a security token. `next_cursor` is always present, null at the end.

**Money and time ★.** Decimal string or integer minor units, plus a currency from a real ISO 4217 list (`ZZZ` must fail). Reject JSON numbers for decimal amounts. Times are RFC 3339 with offset; reject naive times, do not assume UTC.

**Input ★.**
- Reject unknown fields on writes, and whitespace-only required strings.
- Cap body, string and array sizes.
- Reject NUL, NaN, Infinity and lone surrogates (`"\ud800"` is legal JSON but crashes the DB driver or encoder: 500).
- PATCH distinguishes null from absent.

**Errors ★.**
- One shape on *every* path, including framework 404/405/413/422/500: same members, declared `required`, everywhere; optional extension members (e.g. `errors[]`) allowed.
- Invalid input gets the repo's existing code. Greenfield: 400 for anything wrong with the request (malformed, invalid, bad cursor); 422 only for idempotency key reuse. If the house uses 422 for validation (FastAPI default, cursor included), then everything invalid is 422.
- Keep framework error headers: `Allow` on 405, `WWW-Authenticate` on 401.
- Stable machine `code` and a `request_id`. Never echo input or exception text.
- Never map a whole exception class to "503, safe to retry" (sqlite `OperationalError` is a missing column as often as a lock): match the specific transient condition; log the rest, return 500.

**OpenAPI is contract ★.** The generated spec declares security, response models and every error. A spec with empty response schemas and no security scheme fails review. Run the lint (§7).

**Live API ★.** Additive or opt-in only (the §4 exception aside). Never truncate, default-cap, re-map or null a field existing callers read. A timing-out bare-array list is fixed by making it work or adding an opt-in, not by silently capping (a Link header goes unread): a mirroring caller reads the missing rows as deleted.

**Upstream data is untrusted ★.**
- Validate shape. A *missing* `next_cursor` is not an *explicit null*; treating it as end-of-data is a silent partial sync.
- Bound size. Never put response bodies or tokens in exception text.
- Encode path segments and reject `.` and `..`: `quote()` leaves dots, and URL normalisation climbs the path.

Assumed known (do them): plural nouns, status codes, keyset pagination, integer minor units, retry per the connectors.md matrix.

## 5. Common mistakes

| Thought | Reality |
|---|---|
| "The key is optional, document it" | The client that skips it double-charges. Require it. |
| "404 vs 403 doesn't matter" | 403 confirms the resource exists in another tenant. |
| "One writer / SQLite, so no lost update" | Two requests interleave at the application layer regardless. |
| "Dedupe identical requests within 60 s" | Two legitimate equal refunds collapse into one. Use a key or business identifier. Coalescing into an existing *active* job by business identity is fine; a retry after it finishes needs the key. |
| "A Sunset header means we can remove it" | The date is a notice, not permission. Remove at zero traffic or a contracted date. |
| "The vendor will never send that" | Missing keys, nulls, new enum values, 200-with-error-body happen. |

## 6. Documentation

For client developers. Include: auth (get and rotate a key, header name); a runnable `curl` per endpoint with its response; every error code and whether to retry it; the pagination loop; the retry and idempotency recipe; limits (rate, size, page); and a **compatibility promise**: clients must ignore unknown fields and tolerate new enum values; what counts as breaking; the notice period.

Generate the reference from the spec.

## 7. Verify (run it, don't read it)

Per mode: **server** lint, then the probes. **Connector, webhooks, GraphQL**: the Tests list in [connectors.md](references/connectors.md) (`httpx.MockTransport`), [webhooks.md](references/webhooks.md), [graphql.md](references/graphql.md). **Live API** also `oasdiff breaking old.json new.json`; for every operation secured in **old.json or new.json** (if the old spec declares none, the protected routes from the code), except ones removed on purpose, announced as public, or whose security in old.json (new.json for a new operation) already includes `{}`; an operation whose security gained `{}` or became `[]` is a failure unless announced: no credential gives 401; for each scope required in old.json (or the old code): a credential holding every scope except that one, and except any that implies it or satisfies another alternative, gives 403 (scopes from the code or contract table when the spec has none). Run `oasdiff changelog old.json new.json` and treat any `api-security-*`/`api-global-security-*` entry as a failure unless deliberately announced.

Lint the generated spec (`<skill-dir>` holds this SKILL.md):

```
python3 -I <skill-dir>/scripts/openapi_lint.py openapi.json --strict
```

- New API: zero findings, or an `x-lint-ignore` with a reason.
- Live API: never change the wire format to turn the lint green; record each legacy finding as `x-lint-ignore: {"<rule>": "<reason>"}`.
- `x-lint-ignore` goes on the node the finding is reported at (`--help` lists them); one that suppresses nothing is a warning. A repeat-safe POST carries `x-idempotent: "<reason>"`; a PUT/PATCH guarded by state or deliberately last-write-wins carries `x-concurrency: "<reason>"`.
- FastAPI spellings: `@app.post(..., openapi_extra={"x-idempotent": "...", "x-lint-ignore": {...}})`; document root: set the key on the `app.openapi()` dict.
- The lint checks structure only (security, responses, bare arrays, refs, retry and precondition declarations, operationIds; not `webhooks` or `callbacks`). It does **not** check money types, list bounds, cursors, error-shape uniformity or aware times; the probes below must.

Input: 3.0 or 3.1 JSON (YAML without aliases if PyYAML is installed). FastAPI dump (`<app>` is the FastAPI object, not an ASGI wrapper): `python -c "import json, <module>; print(json.dumps(<module>.<app>.openapi()))" > openapi.json`.

Turn this list into tests. Authorization, tenant, concurrency (concurrent state changes; identical requests with the same key), money/data-effect and crash (500) probes apply to every endpoint, live included: a failure is a hole (evolution.md, Security and safety fixes). Strictness and shape probes (JSON numbers, fractional minor-unit amounts, naive time, unknown field, content type, caps, cursor strictness, error shape, required key) and any other probe assert legacy behaviour on a live endpoint:
- Two tenants x every route; viewer role x every write; no credential x every secured route: 401.
- Same key twice; same key, different body; 8 concurrent identical requests; concurrent state changes (overpay, double-ship).
- Page through with equal sort keys and inserts mid-walk; tampered, empty and foreign cursors; every list capped and paginated.
- A JSON number for a decimal amount, a fractional minor-unit amount and a naive time are rejected.
- `NaN`, `1e400`, a 400-digit number, NUL, `"\ud800"`, a 1 MB string, an unknown field, wrong content type.
- Non-ASCII API key header (`hmac.compare_digest` on `str` raises `TypeError`; compare bytes).
- Every error status returns the same required members, framework 404/405/413/422/500 included; a timeout on an outbound write calls the provider once.
