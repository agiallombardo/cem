---
name: building-apis
description: Use when designing, building, reviewing, documenting or changing an HTTP, REST or GraphQL API, endpoint or OpenAPI spec; when integrating a third-party API or writing a client, SDK, connector or provider; or when the task involves pagination, idempotency keys, error format, versioning, deprecation, breaking changes, rate limits, webhooks, API keys or tenant isolation, or FastAPI services. Also for symptoms - duplicate charges after retries, client breaks after deploy, list endpoint times out, missed or forged webhooks, sync misses records. Not for schema design (database-architect) or log content (logging-best-practices).
---

# Building APIs

## Overview

An API is a promise to callers you cannot redeploy. Every observable behaviour becomes contract, including the accidents.

Principle: **decide the contract explicitly, make unsafe retries impossible, never change what a live caller sees without their opt-in.**

## 1. Pick the mode, then read the reference

| Task | Read first |
|---|---|
| Build or extend a server | [server.md](references/server.md), plus [fastapi.md](references/fastapi.md) if FastAPI |
| Call someone else's API (client, SDK, connector, sync) | [connectors.md](references/connectors.md) |
| Change a live API (fix, rename, cap, tighten, new required field) | [evolution.md](references/evolution.md) |
| Send or receive webhooks | [webhooks.md](references/webhooks.md) |
| GraphQL | [graphql.md](references/graphql.md) |
| Document an API | §6 below |

Modes combine (a bug fix on a live endpoint is server + evolution). Read the reference before writing code.

## 2. Before writing (all modes)

- Read at least two existing endpoints or connectors in the repo, newest pattern first. Copy layout, error body, pagination, auth, test style and registration. A file not wired in (registry, config schema, docs, tests) is not done.
- House convention beats this skill on style (casing, envelope, error body, path prefix). This skill beats house convention on safety (authz, idempotency, data loss, secrets). On a safety conflict, flag it; do not silently diverge.
- Ask about scale, callers and retry behaviour; write down any assumption.

## 3. Contract table (required before implementation)

One row per endpoint. Columns, each forcing an answer: who may call (role plus tenant/ownership check), retry rule (what a client does after a timeout), concurrency rule (two writers at once), page/size bound (max rows, max body), success (status, body, headers), errors (every code the route can return), side effects (what else changes, who is told). No blank cells; write "n/a - why".

| Method + path | Who may call | Retry rule | Concurrency rule | Page / size bound | Success | Errors | Side effects |
|---|---|---|---|---|---|---|---|
| POST /payments | `payments:write`, tenant from key, order must be the caller's | `Idempotency-Key` required (400 if missing), same key replays | order row locked to reserve balance, committed before the charge | body 64 KB | 201, `Payment`, `Location` | 400, 401, 403, 404, 409 (order not payable), 413, 422 (key reused), 429, 500 | card charge after commit, `payment.created` event |

Connector equivalent (for clients): call | idempotent? | retry on | give up after | what "unknown" does | size/time bounds | fields kept.

## 4. Rules

Rules apply by predicate:

| If | Then |
|---|---|
| Single tenant | Tenant rules n/a; the per-resource permission check still applies |
| Route guarded by state (pause, cancel, void: `UPDATE ... WHERE status=...`, a repeat is a 200 no-op) | No `If-Match`, no `Idempotency-Key`; record `x-idempotent: <reason>` on the POST, or `x-concurrency: <reason>` on a PUT/PATCH (§7) |
| Read-only API | No idempotency |
| Internal tool, under ~5 known callers | Rate limit may sit at the gateway |

**Live endpoints:** every rule below that would reject or alter a currently accepted request or response (required headers, 428, unknown-field rejection, strictness, caps, error shape) goes through [evolution.md](references/evolution.md), which wins. The one exception: a change that stops an exploitable hole or a wrong money/data effect ships to everyone, whether it rejects a request or changes a response (leaked field, cross-tenant rows, error detail, over-refund, missing ownership check, SSRF or path-traversal input, mass assignment: ignore the field). Requiring keys or `If-Match`, JSON-number, unknown-field or format strictness for style alone is never an exception.

Rules tagged ★ are the ones most often missed.

**Retries ★.**
- A POST whose duplicate costs something *requires* `Idempotency-Key`; missing means 400. Optional means the one client that forgets double-charges. NEW endpoints only; on a live one accept the key now, require it in the next version. Non-blank, at most 128 characters.
- Claim the key by a unique constraint in the same transaction as the effect. Scope: always the tenant (a constant if single-tenant), plus the principal when ownership is per user; + logical operation (version-independent, so `/v1` and `/v2` share a slot) + resource ids + key.
- Same key, different request: 422. Same key and request: replay the stored result, rendered in the caller's version (status, body, `Location`). Authorize before replaying. Failures before any effect are not stored; a 409 from live DB state rolls the claim back with it.
- Hash the canonical *request* after the version transform, not the defaulted model: a new default, or a retry resent in the new version's shape, must not mismatch.
- Retention longer than the longest retry path, with a purge job that never deletes unresolved rows.
- Every outbound effect has three outcomes: success, failure, **unknown**. A timeout, 5xx or unreadable 2xx on a write is unknown. Record intent first, resolve by lookup or the provider's idempotency key, never retry blindly. Never hold a DB transaction or lock across the network call.

**Lost updates ★.** Read-modify-write resources expose an ETag (or `version`). New endpoints: updates require `If-Match` (412 on mismatch, 428 if absent). Or write "last write wins - why" in the contract table.

**Authorization.**
- Tenant id (and principal, if ownership is per user) comes from the credential only, never body, path or query.
- Every query is filtered by it: children, cursors, idempotency rows, exports, jobs.
- Another tenant's resource returns 404, identical to a missing one apart from `request_id`.
- Write a two-tenant test for every route.

**Lists ★.** Every list is bounded, child collections included. Cursor: opaque, unique tiebreaker, bound to sort *and* filters (mismatch is invalid input), a position and not a security token. `next_cursor` is always present, null at the end.

**Money and time ★.** Decimal string or integer minor units, plus a currency validated against a real ISO 4217 list (`ZZZ` must fail). Reject JSON numbers for decimal amounts. Times are RFC 3339 with offset; reject naive times, do not assume UTC.

**Input ★.**
- Reject unknown fields on writes, and whitespace-only required strings.
- Cap body size, string length and array length.
- Reject NUL, NaN, Infinity and lone surrogates (`"\ud800"` is a legal JSON escape that crashes the DB driver or encoder: 500).
- PATCH distinguishes null from absent.

**Errors ★.**
- One shape on *every* path, including framework 404/405/413/422/500: same members, declared `required`, everywhere; optional extension members (e.g. `errors[]`) allowed.
- Invalid input gets the repo's existing code. Greenfield: 400 for anything wrong with the request (malformed, invalid, bad cursor); 422 only for idempotency key reuse. If the house uses 422 for validation (FastAPI default, cursor included), then everything invalid is 422.
- Keep headers framework errors carry: `Allow` on 405, `WWW-Authenticate` on 401.
- Stable machine `code` and a `request_id`. Never echo input or exception text.
- Never map a whole exception class to "503, safe to retry" (sqlite `OperationalError` is a missing column as often as a lock): match the specific transient condition; log the rest, return 500.

**OpenAPI is contract ★.** The generated spec declares security, response models and every error. A spec with empty response schemas and no security scheme fails review. Run the lint (§7).

**Live API ★.** Additive or opt-in only (the §4 exception aside). Never truncate, default-cap, re-map or null a field existing callers read. A timing-out bare-array list is fixed by making it work or adding an opt-in, not by silently capping (a Link header goes unread): a caller that mirrors the list reads the missing rows as deleted.

**Upstream data is untrusted ★.**
- Validate shape. A *missing* `next_cursor` is not an *explicit null*; treating it as end-of-data is a silent partial sync.
- Bound size. Never put response bodies or tokens in exception text.
- Encode path segments and reject `.` and `..`: `quote()` leaves dots, and URL normalisation climbs the path.

Assumed known (do them): plural nouns, status codes, keyset pagination, integer minor units, retry only idempotent GETs, no retry on 401.

## 5. Common mistakes

| Thought | Reality |
|---|---|
| "The key is optional, document it" | The client that skips it double-charges. Require it. |
| "404 vs 403 doesn't matter" | 403 confirms the resource exists in another tenant. |
| "One writer / SQLite, so no lost update" | Two requests interleave at the application layer regardless. |
| "Dedupe identical requests within 60 s" | Two legitimate equal refunds collapse into one. Use a key or business identifier. Coalescing into an existing *active* job by business identity is fine; a retry after it finishes needs the key. |
| "A Sunset header means we can remove it" | The date is a notice, not permission. Remove at zero traffic or a contracted date. |
| "The vendor will never send that" | Missing keys, nulls, new enum values and 200-with-error-body happen. |

## 6. Documentation

For client developers. Include: auth (get and rotate a key, header name); one runnable `curl` per endpoint with its response; every error code and whether to retry it; the pagination loop; the retry and idempotency recipe; limits (rate, size, page); and a **compatibility promise**: clients must ignore unknown fields and tolerate new enum values; what counts as breaking; the notice period.

Generate the reference from the spec.

## 7. Verify (run it, don't read it)

Per mode: **server** lint, then the probes below. **Connector, webhooks, GraphQL** the Tests list in [connectors.md](references/connectors.md) (`httpx.MockTransport`), [webhooks.md](references/webhooks.md), [graphql.md](references/graphql.md). **Live API** also the baseline lint and `oasdiff breaking old.json new.json`.

Lint the generated spec. `<skill-dir>` is the directory holding this SKILL.md:

```
python3 -I <skill-dir>/scripts/openapi_lint.py openapi.json --strict
```

- New API: zero findings, or an `x-lint-ignore` with a reason.
- Live API: never change the wire format to turn the lint green. `--baseline <spec of the released build>` skips a finding that spec already has (same rule, path and detail: a renamed model looks new; unresolved refs, bad methods and bad security are never skipped; a secured operation made public is an ERROR). Record accepted findings as `x-lint-ignore: {"<rule>": "<reason>"}`.
- `x-lint-ignore` goes on the node the finding is reported at: operation, path item, property, component schema or document root (`--help` lists what each honours); one that suppresses nothing is a warning. A repeat-safe POST carries `x-idempotent: "<reason>"`; a PUT/PATCH guarded by state or deliberately last-write-wins carries `x-concurrency: "<reason>"`.
- FastAPI spellings: `@app.post(..., openapi_extra={"x-idempotent": "...", "x-lint-ignore": {...}})`; property `Field(json_schema_extra={"x-lint-ignore": {...}})`; model `ConfigDict(json_schema_extra=...)`; document root: set the key on the `app.openapi()` dict.

Input: 3.0 or 3.1 JSON (YAML without aliases if PyYAML is installed). FastAPI dump (`<app>` is the FastAPI object, not an ASGI wrapper): `python -c "import json, <module>; print(json.dumps(<module>.<app>.openapi()))" > openapi.json`.

Then turn this probe list into tests:
- Two tenants x every route; viewer role x every write.
- Same key twice; same key with a different body; 8 concurrent identical requests; concurrent state changes (overpay, double-ship).
- Page through with equal sort keys and inserts mid-walk; tampered, empty and foreign cursors.
- `NaN`, `1e400`, a 400-digit number, NUL, `"\ud800"`, a 1 MB string, an unknown field, wrong content type.
- Non-ASCII API key header (`hmac.compare_digest` on `str` raises `TypeError`; compare bytes).
- Every error status returns the same shape; a timeout on an outbound write calls the provider once.
