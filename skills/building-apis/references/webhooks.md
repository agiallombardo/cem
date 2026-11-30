# Webhooks

Delivery is at-least-once and unordered. Design both sides for duplicates and for events that never arrive.

## Sending

- **Transactional outbox:** write the event row in the same transaction as the state change; a worker delivers it. Never send from inside the request.
- Event `id` is stable across redeliveries. Include the resource `version` so receivers can ignore older events or refetch.
- **Thin payloads:** event type, ids, version. Receivers fetch current state with the API.
- **Signature** (Standard Webhooks style): headers `webhook-id`, `webhook-timestamp`, `webhook-signature`. HMAC-SHA256 over `id.timestamp.rawbody` with a per-endpoint secret. During rotation send several signatures (space-separated) so either secret verifies.
- Receiver must answer 2xx fast. Delivery timeout about 10 s.
- Retry with exponential backoff over days, then dead-letter, then disable the endpoint and notify the owner. Provide a replay endpoint.
- **Events list endpoint** for backfill, paged by a **commit-safe position**. A bare auto-increment id or `since` timestamp skips rows that committed late (a lower id commits after a higher one was read). Assign the sequence when the outbox row is *published*; that is commit-safe only with a single publisher (or under a lock). Otherwise stop the read at a lag horizon behind the oldest open transaction.
- **SSRF** on the subscriber URL: validate at registration *and* at each delivery (DNS rebinding changes the answer), connect to the checked IP, no redirects.
- One queue per subscriber, so a slow endpoint cannot starve the rest.
- Payload version pinned per endpoint ([evolution.md](evolution.md)).
- Only the receiver's verification stops forgeries. If a secret leaks: rotate it, and tell the partner.

## Receiving

1. Verify the signature over the **raw bytes**, before parsing. Re-serialised JSON will not match.
2. Compare in constant time (`hmac.compare_digest` on bytes).
3. Reject timestamps older or newer than a tolerance (5 minutes).
4. Deduplicate by event id with a unique constraint in the **same transaction** as the effect or the enqueue.
5. Acknowledge (2xx) only after the work is durably enqueued. Do the slow work afterwards.
6. Unknown event types: 2xx and ignore (log it). A 4xx counts as failure at most senders and can get you disabled.
7. Treat the payload as a hint. Refetch from the API when state matters.
8. Run a periodic reconcile (list since your last good point) for events that never arrived.

## Tests

Tampered body; stale timestamp; same event id twice concurrently; unknown type; secret rotation with two signatures; receiver down for hours then back (order and duplicates).
