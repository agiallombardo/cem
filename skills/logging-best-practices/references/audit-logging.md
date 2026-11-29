# Security & Compliance Audit Logging

Audit logs are evidence. Their job is to answer **who did what, to which resource, when, from where, and with what result**, and to be trustworthy in a dispute or an investigation. Design them separately from debug/operational logs.

## Events to capture

| Category | Events |
|---|---|
| Authentication | Login success **and failure**, logout, MFA challenge/result, session create/expire/revoke, password change/reset, API key or token issued/revoked |
| Authorization | Access granted/denied, role/permission change, privilege escalation (sudo, impersonation, "act as"), sharing/ACL changes, policy evaluation results |
| Data access | Reads of sensitive records, create/update/delete, purges, bulk export/download, classification changes |
| Administrative | Config changes (with old → new value, secrets excluded), user/group management, startup/shutdown, backup/restore, firewall/network rule changes |
| System | Key/certificate rotation, provisioning/deprovisioning, scheduled job results, integration/webhook registration, audit-pipeline gaps |
| Security signals | Brute-force/lockout, suspicious location/device, rate-limit trips, input validation attacks, tamper alerts |

Always log failed attempts — they're usually the most important events.

## Event shape

Immutable record, using the same flat snake_case convention as ops events. This compliance-default form carries origin encrypted in the record:

```json
{
  "timestamp": "2026-11-28T14:03:22.418Z",
  "event_id": "01KB4W3F4JM8N3P5R6S7T9VAXZ",
  "tenant_id": "t_acme",
  "category": "authorization",
  "action": "role_change",
  "outcome": "success",
  "severity": "high",
  "actor_id": "u_123",
  "actor_type": "user",
  "actor_tenant_id": "t_acme",
  "session_id": "sess_7f3a",
  "impersonated_user_id": null,
  "target_type": "user",
  "target_id": "u_456",
  "changes": [{"field": "role", "old": "member", "new": "admin"}],
  "reason": "ticket OPS-812",
  "service": "accounts-api",
  "request_id": "req_91c2",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "origin_enc": "<ciphertext of {source_ip, user_agent, geo}>",
  "origin_key_id": "k_2026q4"
}
```

Alternative for systems with **no integrity requirement**: drop `origin_*` from the record and use an expiring side record, keyed by `event_id`, in a normal deletable store with its own TTL:

```json
{"event_id": "01KB4W3F4JM8N3P5R6S7T9VAXZ", "source_ip": "203.0.113.7", "user_agent": "Mozilla/5.0 …", "geo": "DE", "expires_at": "<event time + longest retention required for origin data>"}
```

| Field | Values |
|---|---|
| `outcome` | The shared enum defined in SKILL.md §1 (`success`, `client_error`, `declined`, `denied`, `cancelled`, `failure`) |
| `severity` | `low`, `medium`, `high`, `critical` |
| `session_id` | Opaque session handle, **never** the cookie or token value |
| `event_id` | Unique (full ULID or UUIDv7); used for dedup and to join the side record |
| `tenant_id` | Tenant the action affects; **required** in multi-tenant systems so tenant-facing exports can filter server-side |
| `actor_tenant_id` | Actor's tenant: `platform` exactly when `actor_type` is `platform_staff` (the two must agree), the owning tenant for a `service`, and null for `anonymous` |
| `actor_id` | The authenticated human or service (null only for `anonymous`). When acting as someone else, `impersonated_user_id` holds the subject |
| `actor_type` | `user`, `service`, `platform_staff`, `anonymous` (unauthenticated, e.g. a failed login) |
| `category` | `authentication`, `authorization`, `data_access`, `administrative`, `system`, `security_signal` |
| `changes` | Array of `{field, old, new}`, never a map keyed by field name (dynamic keys explode SIEM mappings). For PII fields, omit `old`/`new`: `{field: "email"}` records that it changed |

- Normalize to a standard schema when feeding a SIEM: **OCSF**, **CEF**, or **ECS**. Pick one and map consistently.
- Timestamps are UTC RFC 3339; use a unified actor identity across services.
- **Only when a data-minimization or erasure law (GDPR etc.) applies to origin fields** do you need the encrypted-origin or side-record designs. Under HIPAA alone, with no such law, keep origin in plaintext under the stream's retention.
- **IP, user-agent, and geo are personal data**, and WORM storage can't expire individual fields. Keep them in the side record above, or encrypt them inside the immutable record under a rotating key whose destruction acts as the expiry.
- **But origin is often required audit content.** PCI DSS 10.2.2 requires the event origin, and 10.5.1 requires 12 months of retention; NIST AU-3 requires the event source. Set the side-record TTL to at least the longest applicable retention for origin fields; under GDPR, document the basis: usually legitimate interest (Art. 6(1)(f)) with a balancing test for standards such as PCI DSS and SOC 2, which bind you through contracts the data subject isn't party to (so Art. 6(1)(b) doesn't fit); legal obligation (Art. 6(1)(c)) only where EU or member-state law mandates the retention. Expire them earlier only where no framework applies. For compliance-scoped audit, **default to the encrypted-in-record option**, because a deletable side store is also editable. The side record suits systems with no integrity requirement.
- The actor is an **opaque server-assigned ID**, not an email. For failed logins where no account resolves, **prefer logging nothing identifying**: record `actor_id: null` plus source, which is enough for brute-force detection. If you must correlate attempts, use a **keyed HMAC** of the normalized identifier, kept in the side record or encrypted in-record (never in plaintext in WORM storage), and rotate the key on a schedule so destroying old keys de-links old records. Never use a plain hash: users type passwords into the username field.
- Never include passwords, tokens, secret values, or full sensitive records. For config changes involving secrets, log "secret X rotated", not the value.
- `changes` holds old → new values only for **non-sensitive** fields. For PII fields, record only *which* fields changed (`{field: "email"}` with no values).

## Immutable logs vs. GDPR erasure

Write-once storage can't honor an erasure request, so keep erasable data out of it:
- Reference data subjects by opaque ID. Keep the ID → person mapping in a normal, deletable store. Deleting the mapping de-links the audit trail without rewriting it.
- Alternatively, encrypt per-subject fields with a per-subject key and delete the key (crypto-shredding).
- Personal data that must expire (IP, user-agent, geo, identifier pseudonyms) lives in the side record, or encrypted under a destroyable key in the immutable record. Never put it in WORM storage in plaintext.
- Document the retention basis: legitimate interest for most standards, and legal obligation only for EU or member-state law.
- A keyed HMAC is pseudonymised data. To you, as key holder, it remains personal data (Art. 4(5), Recital 26). CJEU C-413/23 P (2025) held that it may not be personal data for a recipient who cannot re-identify. Don't rely on that for your own stores.

## Scale it to the obligation

Without a compliance framework or contract, a separate never-sampled audit logger/category with a defined retention is enough, **as long as its path is non-lossy**: no non-blocking stdout drivers, no agent rate caps or sampling on the audit tag, and no rotation that can outrun shipping. If you can't guarantee that, write audit events to a DB table or an outbox. Add WORM storage, hash chains, off-host anchors, and the outbox when your control set, auditor, or contract specifically calls for them. SOC 2 is control-defined: append-only storage, restricted and audited access, and gap alerting usually suffice, and hash chains are rarely mandated. Note that a single hash chain serializes writers. Under concurrency, chain per partition or sign batches.

## Integrity and storage

- **Separate stream** from application logs (own logger/category, own sink). Never sampled, never level-filtered away.
- **Write-once / append-only** central storage: object-lock buckets (WORM), append-only tables, a SIEM with immutability. Ship off-host promptly so a compromised host can't rewrite history.
- **Tamper evidence**: hash-chain entries (`hash = H(prev_hash ‖ seq ‖ canonical(entry))`, using a canonical serialization such as RFC 8785 JCS and a monotonic sequence number) or sign batches, and **anchor the chain head off-host** (separate account/system). Checksums stored next to the logs on the same host prove nothing.
- Encrypt in transit (TLS to the collector) and at rest.
- **Restrict and audit access** to the audit store itself; admins of the audited system should not be able to delete audit data.
- Durable delivery: disk-backed queues with retry at the shipper; alert on forwarding gaps (no events from a source for N minutes).

## Retention (minimums commonly cited — confirm against your own legal/compliance requirements)

| Framework | Retention |
|---|---|
| PCI DSS (Req. 10) | ≥ 1 year, last 3 months immediately available |
| SOC 2 | Policy-defined; 1 year is typical, longer often recommended |
| HIPAA | Documentation 6 years; audit controls policy-defined, 6 years common |
| NIST 800-53 (AU-11) | Organization-defined |
| FedRAMP Rev 5 (AU-11) | Rev 5 baseline: ≥ 90 days online, then offline per NARA, with the parameter "a time period in compliance with M-21-31" (12 months active + 18 months cold for in-scope log categories). The 2026 FedRAMP Rev 5 control-guidance page does not list AU-11. Confirm with the sponsoring agency |
| ISO 27001 | Policy-defined |
| GDPR | No longer than necessary; minimize personal data in logs. Health data is special-category (Art. 9) |

Tier it: hot/searchable for recent months, compressed cold/archive for the remainder. **Test restores** from archive periodically.

## Alerting

Alert in real time on: brute-force patterns, logins from unusual locations, privilege escalation, bulk exports, admin actions outside change windows, anomalous service-account activity, **and the audit pipeline going quiet**.

## Sources to include

OS auth logs, application audit events, cloud provider control-plane audit trails, database audit logs, Kubernetes API audit, network/firewall, WAF/CDN, VPN/identity provider.

## Implementation notes

- Emit audit events through a small dedicated API (`audit.record(ctx, category, action, target, outcome, …)`; actor, tenant, and source come from `ctx`) so callers can't forget fields. Validate required fields.
- A decorator/middleware approach works for "every call to X is audited", but record **real outcome** (don't hardcode success) and handle unauthenticated actors explicitly.
- Audit writes for critical actions may need to be **synchronous or transactional** with the action (outbox pattern) — losing them is a compliance failure, unlike debug logs.
  - **Outbox**: write the audit row in the *same DB transaction* as the change; a relay ships it to the audit store. Either both happen or neither does.
  - If the audit store is separate and the write fails, **fail closed only where policy says an unaudited action is worse than unavailability**: privilege grants, bulk export, disabling or deleting audit configuration. Abort or roll back the change in those cases. Everything else retries from a durable local queue and alerts. **Never fail closed on authentication**, or an audit-store outage becomes a login outage. Never drop the record silently.
- Don't route audit events through a best-effort async ops appender (e.g. Logback `AsyncAppender`'s default discards INFO and below when the queue is 80% full).
- Capture the old value before changing it (`SELECT … FOR UPDATE`, or `UPDATE … RETURNING` the prior value) so each `changes[].old → new` is accurate.
- **Severity, not level**: in the audit stream, importance lives in the `severity` field (low for routine success, medium for denials and failed logins, high/critical for detected attacks, privilege escalation, and tamper alerts). In the ops mirror, SKILL.md §2 applies (denials are INFO). Alert on *rates and patterns* (N failures per actor/IP per window), not on every single failure.
