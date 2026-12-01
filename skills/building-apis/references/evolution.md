# Changing a live API

Rule: additive or opt-in. A caller you cannot redeploy sees no change until it asks. This file wins over every rule elsewhere that would reject or alter something a live endpoint accepts today. The only exception is a fix that stops an exploitable hole or a wrong money/data effect, whether it rejects a request or changes a response ([below](#security-and-safety-fixes)).

## Compatibility table

| Change | Safe? | Safe route |
|---|---|---|
| Add response field | Yes, if clients ignore unknown fields. No for strict decoders, or a client echoing the GET body into a strict PUT. | State the promise in docs; accept and ignore it on round-trip writes; version it for strict clients |
| New enum value in a response | No for closed enums | Opt-in via version; map for legacy only if the playbook's test passes |
| New optional request field | Only if absent means "keep the stored value" (PUT included: a legacy GET-modify-PUT must not reset it) | Deploy acceptance everywhere before documenting it; a rolled-back build must accept it |
| Make a field required | No, unless it stops an exploitable hole | Accept as optional now, measure who omits it, require only per version |
| Require `If-Match` (428) | No | Emit the ETag now, honour `If-Match` when sent, require it per version |
| Reject unknown request fields | No; a privileged one (`is_admin`) is ignored for everyone | Log who sends them, warn in a header, enforce per version |
| Tighten validation | No, unless the request would cause a wrong effect or is exploitable | Warn first (log who would fail), enforce per version |
| Loosen validation | Mostly; callers may rely on the rejection | Check access logs |
| Change a field's type | No | New field alongside |
| Rename | No | Add new, keep old, deprecate (dual-write rule under Rollback) |
| Return null where it was non-null | No | New field or version |
| Change a default value or default sort | No | New param (`sort=`); keep the old default |
| Add pagination or a cap to an unbounded list | No | See playbook below |
| Change idempotency scope, operation name or request hash | No | Dual-read and dual-claim old and new slots for one full retention; keep the old provider-key derivation for existing rows; switch after the old slots drain |
| Add `?limit=` to an existing route | Yes, if absent = legacy behaviour | If the body shape differs by mode, add a route (one shape per route) |
| Fix a wrong money or data effect (refund above balance now 409) | Breaks callers | Ship to everyone like a security fix; announce |
| Change a status code (200 -> 4xx, 403 -> 404) | No | Per-version, or the exception below |
| Change the error shape | No | Add members; remove only leaked detail (stack, SQL), the exception |
| Tighten auth (policy) | No | Announce; grandfather by credential. Closing a hole: see below |
| Lower a rate limit or max page size | No | Per-caller notice and measurement |
| Remove or make optional a response field or endpoint | No | Keep it until usage is zero (step 5), unless it leaks (the exception); a field that may now be absent is a new version |
| Change webhook payload | No | Pin payload version per endpoint |
| Change ID format or length | No | Callers store and parse them; new format for new resources only |

## Method

1. **Inventory callers** from access logs by credential: who uses the old field or path, how often.
2. **Expand:** add the new behaviour next to the old.
3. **Opt-in:** version header, path, or a per-caller pin recorded at first use or key creation; one mechanism per API. Idempotency keys are scoped by logical operation, not version ([SKILL.md](../SKILL.md)). Versions are transforms at the edge over one core, not forked handlers.
4. **Migrate** callers and measure per caller.
5. **Contract** only when usage is zero, or on a contractual date with brownouts first (scheduled short outages that reveal who still depends on it).

A sunset date alone does not authorise removal. Mobile and unmanaged clients cannot be forced to update: the old version lives until its traffic is gone.

Signalling (does not replace steps 1-5):
- `Deprecation: @1767225600` (RFC 9745; `@` + unix seconds)
- `Sunset: Thu, 31 Dec 2026 23:59:59 GMT` (RFC 8594; HTTP-date)
- `Link: <https://docs.example.com/migrate>; rel="deprecation"`, and `rel="sunset"`

## Playbooks

**Add an enum value (e.g. `on_hold` order state).** Closed-enum clients break. An opt-in version returns the new value. Legacy callers get a mapped value only if their *client action* is equally safe (mapping to `pending` may make a client ship or charge). If none is, keep legacy-visible objects out of the new state.

**Money float to exact.** Add a sibling (`amount_decimal` string, or `amount_minor` + `currency`); keep the float untouched for legacy. Follow the dual-write rule under Rollback. A non-USD object must not appear to legacy callers as USD or null: gate its creation or show it only to opted-in tenants. Never convert silently.

**Unbounded list that times out.** Keep the complete result for legacy callers and make it work: stream a keyset walk, serve a precomputed export, or raise the timeout, with a per-caller concurrency limit. Add a paginated route or opt-in `?limit=`. No silent cap. If infrastructure cannot serve the full list, fail loudly with a typed 503, or a documented 4xx agreed with the caller, never 200 with partial data.

**200 to 4xx / new required field.** Accept as optional, measure who omits it, warn in logs and a response header, enforce only on the new version.

**403 to 404 (security fix).** Ship to everyone: a leak outweighs compatibility. Same body as a missing resource, similar timing. Check mobile apps and SDKs. Announce.

**Refunds gain an idempotency key.** Accept the key now; require it in a later version. Until then, keyless protection is a *balance cap under a row lock* plus an optional unique business reference, not a time-window dedupe. Call the provider with a derived key outside the lock; a pending refund row reserves the balance.

## Security and safety fixes

Only a change that stops an exploitable hole or a wrong money/data effect may break callers, whether it rejects a request or changes a response: a refund above the balance, a missing ownership check, another tenant's rows, a leaked field or error detail. Ship to everyone, smallest blast radius, announce; a temporary per-caller exception only if the fix permits. Never grandfather a credential past a hole it can exploit.

On style or strictness alone these are never exceptions, even under "money" or "retries": requiring `Idempotency-Key` or `If-Match`, rejecting JSON numbers or unknown fields, stricter formats. They go through the table (accept now, require per version). If the input is exploitable (SSRF URL, `../`, CRLF, mass assignment) the exception applies: reject it, or ignore the field.

## Rollback

- Old and new code run together during a deploy. Data written by new code must be readable by old, and data written by *old* code valid for new: old instances do not fill the sibling `amount_minor`, the new enum or the renamed field.
- Dual-write both fields, or derive one from the other on read. Backfill before exposing it. When a request sends both: on create (nothing stored) disagreeing values are rejected for callers that opted in; on update compare each with the stored value, the changed field wins and both changed and disagreeing is rejected for them. For legacy callers the old field wins and the sibling is ignored (a legacy GET-modify-PUT echoes both). Write down read precedence.
- Put behaviour behind flags. A flag cannot undo rows already in the new state: name the point of no return (the DB contract step comes last; after it, forward-fix only) and what rollback does with those rows ([zero-downtime-migrations.md](../../database-architect/references/zero-downtime-migrations.md)).
- Contract tests: replay recorded legacy requests on the new build.
- Diff the spec: `oasdiff breaking old.json new.json`. For every operation secured in **old.json or new.json** (if the old spec declares none, the protected routes from the code), except ones removed on purpose, announced as public, or whose security in old.json (new.json for a new operation) already includes `{}`; an operation whose security gained `{}` or became `[]` is a failure unless announced: no credential gives 401; for each scope required in old.json (or the old code): a credential holding every scope except that one, and except any that implies it or satisfies another alternative, gives 403 (scopes from the code or contract table when the spec has none). Run `oasdiff changelog old.json new.json` and treat any `api-security-*`/`api-global-security-*` entry as a failure unless deliberately announced. Record legacy lint findings as `x-lint-ignore`, with a reason.

## Plan output (one per item)

| Field | Content |
|---|---|
| Ship now | exact wire change |
| Legacy caller sees | |
| Opt-in caller sees | |
| Proof safe | the test or log query |
| Later + exit criterion | |
| Rollback | |
