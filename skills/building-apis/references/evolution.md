# Changing a live API

Rule: additive or opt-in. A caller you cannot redeploy must see no change until it asks for one.

## Compatibility table

| Change | Safe? | Safe route |
|---|---|---|
| Add response field | Yes, if clients ignore unknown fields. No for strict decoders. | State the promise in docs; add behind a version for strict clients |
| New enum value in a response | No for closed enums | Opt-in via version; map for legacy only if the playbook's test passes |
| New optional request field | Yes | - |
| Make a field required | No | Accept as optional now, measure who omits it, require only for callers on the new version |
| Tighten validation | No | Warn first (log who would fail), enforce per version |
| Loosen validation | Mostly. Callers may rely on the rejection. | Check access logs |
| Change a field's type | No | New field alongside |
| Rename | No | Add new, keep old, deprecate |
| Return null where it was non-null | No | New field or version |
| Change a default value | No | New param; keep old default |
| Change default sort | No | `sort=` param; keep old default |
| Add pagination or a cap to an unbounded list | No | See playbook below |
| Add a response header | Yes (additive) | - |
| Add `?limit=` to an existing route | Yes, if absent = legacy behaviour | If the body shape differs between modes, add a new route: shape must not depend on a param when SDKs are generated |
| Safety-bug fix for money or data (refund above balance now 409) | Breaks callers | Ship to everyone like a security fix; announce |
| Change a status code (200 -> 4xx, 403 -> 404) | No | Per-version, or security exception below |
| Change the error shape | No | Add members; never remove |
| Tighten auth | No | Announce; grandfather by credential |
| Lower a rate limit | No | Per-caller notice and measurement |
| Change webhook payload | No | Pin payload version per endpoint |
| Change ID format or length | No | Callers store and parse them; new IDs only for new resources |

## Method

1. **Inventory callers** from access logs, grouped by credential: who uses the old field or path, how often.
2. **Expand:** add the new behaviour next to the old.
3. **Opt-in:** version header, path, or a per-caller pin recorded at first use or key creation. One pinning mechanism per API. Version differences are transforms at the edge over one core, not forked handlers.
4. **Migrate** callers and measure per caller.
5. **Contract** only when usage is zero, or on a contractual date with brownouts first (scheduled short outages that reveal who still depends on it).

A sunset date alone does not authorise removal. Mobile and unmanaged clients cannot be forced to update: the old version lives until its traffic is gone.

Signalling:
- `Deprecation: @1767225600` (RFC 9745; a structured date, `@` + unix seconds)
- `Sunset: Thu, 31 Dec 2026 23:59:59 GMT` (RFC 8594; HTTP-date)
- `Link: <https://docs.example.com/migrate>; rel="deprecation"`, and `rel="sunset"`

These tell callers. They do not remove the need for steps 1-5.

## Playbooks

**Add an enum value (e.g. `on_hold` order state).** Old clients with closed enums break. Opt-in version returns the new value. Legacy callers get a mapped value only if their *client action* is equally safe: mapping to `pending` may make a client ship or charge, so ask what the client does with each value. If no value is safe, do not put legacy-visible objects into the new state.

**Money float to exact.** Add a sibling (`amount_decimal` string, or `amount_minor` + `currency`); keep the float untouched for legacy. A non-USD object must not appear to legacy callers as USD, nor as null: gate creation of such objects, or show them only to tenants that opted in. Never convert silently.

**Unbounded list that times out.** Keep the complete result for legacy callers and make it work: stream from a server-side keyset walk, serve a precomputed export, or raise the timeout, with a per-caller concurrency limit. Add a new paginated route, or `?limit=` as opt-in. No silent cap. If infrastructure truly cannot serve the full list, fail loudly with a typed error (413 or 503-style), agreed with the affected caller, rather than 200 with partial data.

**200 to 4xx / new required field.** Accept as optional, measure who omits it. Warn in logs and a response header first; enforce only for callers on the new version.

**403 to 404 (security fix).** Ship to everyone: a leak outweighs compatibility. Check how mobile apps and SDKs handle the code. Same body as a real missing resource, comparable timing. Announce.

**Refunds gain an idempotency key.** Accept the key now; require it in a later version. Until then, keyless protection is a *balance cap under a row lock* plus an optional unique business reference. Not a time-window dedupe. Call the provider with a derived key outside the lock; a pending refund row reserves the balance.

## Security and safety fixes

Security fixes and safety-bug fixes for money or data may break callers. Ship to everyone, smallest blast radius, announce, and offer a temporary per-caller exception only if the fix permits it.

## Rollback

- Old and new code run at the same time during a deploy. Data written by new code must be readable by old.
- Put behaviour behind flags.
- Contract tests: replay recorded legacy requests against the new build.
- Diff the spec: `oasdiff breaking old.json new.json`.

## Plan output (one per item)

| Field | Content |
|---|---|
| Ship now | exact wire change |
| Legacy caller sees | |
| Opt-in caller sees | |
| Proof safe | the test or log query |
| Later + exit criterion | |
| Rollback | |
