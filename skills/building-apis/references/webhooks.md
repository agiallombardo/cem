# Webhooks

Delivery is at-least-once and unordered. Design both sides for duplicates and for events that never arrive.

## Sending

- **Transactional outbox:** write the event row in the same transaction as the state change; a worker delivers it. Never send from inside the request.
- Event `id` is stable across redeliveries. Include the resource `version` so receivers can ignore older events or refetch.
- **Thin payloads:** event type, ids, version. Receivers fetch current state with the API.
- **Signature** (Standard Webhooks style): headers `webhook-id`, `webhook-timestamp`, `webhook-signature`. HMAC-SHA256 over `id.timestamp.rawbody` with a per-endpoint secret. The `id` is stable across redeliveries; `webhook-timestamp` and the signature are computed **per delivery attempt** (retries and replays included), or every retry after the receiver's tolerance is rejected and the endpoint gets disabled. Store signing secrets encrypted, not hashed: you must read them back.
  Rotation: send several signatures (space-separated) so either secret verifies, for a bounded overlap.
- Receiver must answer 2xx fast. Delivery timeout about 10 s.
- Retry with exponential backoff over days, then dead-letter, then disable the endpoint and notify the owner. Provide a replay endpoint.
- **Events list endpoint** for backfill, paged by a **commit-safe position**. A bare auto-increment id or `since` timestamp skips rows that committed late (a lower id commits after a higher one was read). Assign the sequence when the outbox row is *published*; that is commit-safe only with a single publisher (or under a lock). Otherwise stop the read at a lag horizon behind the oldest open transaction.
- **SSRF** on the subscriber URL: https and allowed ports only; validate at registration *and* at each delivery (DNS rebinding changes the answer) with the allow rule in [server.md](server.md) (globally routable unicast only, every resolved address, connect to the checked IP with the hostname kept for SNI), no redirects.
- One queue per subscriber, so a slow endpoint cannot starve the rest.
- Payload version pinned per endpoint ([evolution.md](evolution.md)).
- Only the receiver's verification stops forgeries. A leaked secret is revoked at once, with no overlap: the old one stays valid at receivers otherwise. Tell the partner.

## Receiving

1. Cap the raw body size, then verify the signature over the **raw bytes**, before parsing. Re-serialised JSON will not match. A missing or empty secret fails closed. A bad signature is 401 and nothing is stored.
2. Compare in constant time (`hmac.compare_digest` on bytes).
3. Reject timestamps older or newer than a tolerance (5 minutes). The timestamp must be covered by the signature; the sender re-signs per attempt, so late retries pass.
4. Deduplicate with a unique constraint on (endpoint, event id) in the **same transaction** as the effect or the enqueue, so one sender cannot burn another tenant's ids. The id must come from signed content; if the vendor does not sign it, dedupe on a hash of the signed body or a business id. Keep dedupe rows longer than the sender's retry and replay horizon. A duplicate gets 2xx.
5. The tenant comes from the endpoint or secret that verified, never from the payload.
6. Acknowledge (2xx) only after the work is durably enqueued. Do the slow work afterwards.
7. Unknown event types: 2xx and ignore (log it). A 4xx counts as failure at most senders and can get you disabled.
8. Treat the payload as a hint. Refetch from the API when state matters.
9. Run a periodic reconcile (list since your last good point) for events that never arrived.

## Tests

Tampered body; empty secret; stale timestamp; a retry signed afresh after 10 minutes; same event id twice concurrently, and on two endpoints; unknown type; secret rotation with two signatures, and a leaked secret revoked with no overlap; oversized body; receiver down for hours then back (order and duplicates).
