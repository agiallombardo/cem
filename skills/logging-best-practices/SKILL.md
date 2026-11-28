---
name: logging-best-practices
description: Use when adding, reviewing, or fixing logging in any language, service, library, or CLI — choosing log levels, structured/JSON log format, log fields, correlation/request/trace IDs, wide events or canonical log lines, error and exception logging, redacting secrets/PII, log injection, replacing print/console.log, application security/compliance audit-log events (SOC 2, HIPAA, PCI DSS, GDPR — not audit-history table schema), log sampling, health-check noise, rotation and retention, async logging, or designing and sizing log pipelines (ELK/EFK, Loki, Fluent Bit, Vector, SIEM). Also when logs are noisy, unsearchable, missing on crash, leaking credentials, or can't answer "what happened to this request?".
---

# Logging Best Practices

## Overview

A log is a **query you will run later, under pressure, about a question you haven't thought of yet.** Write logs for that query, not for the moment you're coding.

Core principle: **emit structured, correlated, context-rich events at operation boundaries; never log secrets; never let logging break or block the thing it observes.**

Language-agnostic. References:
- [language-notes.md](references/language-notes.md) — per-language libraries, context mechanisms, traps
- [redaction.md](references/redaction.md) — redaction filters, secret leaks from dependencies/APM, canary tests
- [audit-logging.md](references/audit-logging.md) — security/compliance audit trails, retention, GDPR
- [distributed-pipelines.md](references/distributed-pipelines.md) — multi-service pipelines, volume, sizing

## 0. What kind of code, and how much?

| Code | Rules |
|---|---|
| **Service / app** | Everything below. |
| **Library / SDK** | Log only through the ecosystem facade or an injected logger. **Never** configure handlers, levels, formats, or global state; never install process-level crash handlers. Default to DEBUG or quieter. Return/raise errors instead of logging them. Never log caller-supplied values that could be secrets. |
| **CLI tool** | Results a user or pipe consumes are **program output, not logging**, and stay on stdout. Diagnostics go to **stderr**, human-readable by default; JSON only via an explicit flag/env (`--log-format=json`). TTY detection only toggles color. Verbosity via `-v`/`-q`. Human mode must still render fields (`key=value`). §3 means one summary event per command, and the stdout result doesn't count as that event. §4 applies only across processes; the §9 canary applies if the CLI handles secrets. Pagination cursors and similar metadata that a script consumes are **results**: put them in the stdout payload (e.g. a JSON envelope), not on stderr among log lines. |
| **CLI that launches daemons** (`serve`, `worker`, `scheduler` subcommands) | Each daemon subcommand is a **service** and follows the service rules: JSON by default, its own `service` name (`app-worker`, `app-scheduler`), `started`/`stopped` events with instance and version, and crashes reported as a structured FATAL event (with frames) before exit, never a bare text line or a rich traceback. Interactive subcommands keep the CLI rules. |
| **Browser / mobile client** | Out of scope here, except: no PII, batched and rate-limited shipping, and keep the client event time plus a server `received_at`. |

Scale the setup to the deployment:

| Situation | Enough |
|---|---|
| Single-process service or daemon, low volume | Structured lines to stdout/journald; size-based rotation if writing files. (CLIs: see above, stderr and human-readable) |
| Containers / serverless | JSON to stdout/stderr; the platform collects and rotates |
| Several services or hosts | Add propagated trace/request IDs and a central store |
| High volume, many sinks | Agent → durable buffer/bus → index + archive ([distributed-pipelines](references/distributed-pipelines.md)) |
| Security-relevant actions | Separate audit stream; heavier controls only when a framework/contract requires them ([audit-logging](references/audit-logging.md)) |

Numeric questions (p99, error rate) belong to **metrics**. Logs explain *why*; metrics tell you *that*.

## 1. Structure

- Emit **one-line JSON** (or the platform's native structured format) with a **constant message plus key/value fields**. Never build messages by concatenation or interpolation.
  - ❌ `log("user " + id + " failed to pay " + amount)`
  - ✅ `log.error("payment failed", {user_id, amount_minor, currency, provider, error_code})`
  - Placeholder APIs (Python `%s`, SLF4J `{}`) are *lazy but not structured*: the value ends up inside the message text. Use the library's field mechanism (see language notes).
- **One logging configuration**, set up once at startup. No ad-hoc `print`/`console.log` in service code. Audit events go through a dedicated audit API (§8).
- **One naming convention**, enforced everywhere: flat snake_case, or OTel dotted names. Examples in this skill use flat snake_case (`error_code`, `actor_id`). If you choose dotted, translate all of them.
- **Units in names**: `duration_ms`, `size_bytes`, and `amount_minor` plus `currency` (not `amount_cents`: JPY has no minor unit, BHD has 3).

### Fields

| Always | When applicable |
|---|---|
| `timestamp`: RFC 3339 **UTC**, event time; ms or finer recommended | `trace_id`, `span_id` (when tracing; W3C Trace Context / OTel) |
| `level` | `request_id` (when there are requests), propagated across hops |
| `message` (constant-ish) | `event_id` (when shipping at-least-once, for dedup) |
| `service`, `version`/`commit`, `environment` | `host`/`instance`, `region` |

`outcome` uses one enum, shared with audit events: `success`, `client_error`, `declined`, `denied`, `cancelled`, `failure`, `unknown` (the initial value; it must never survive to emit). Map domain statuses onto it and keep the domain value in its own field (`job_status`). For example: paused or released → `cancelled` with a `reason`; lease lost or stopped by shutdown → `cancelled`; retried, then exhausted → `failure`.

Contextual: `user_id` (opaque server ID, not email), `tenant_id`, `operation`, `outcome`, `duration_ms`, `status_code`, `error_type`/`error_code`/`error_message`, `retry_count`, `route` (the **template** `/users/:id`, not the raw path, which carries PII and tokens), business IDs (`order_id`), feature flags.

### Untrusted input (log injection)

- Values from outside (headers, params, bodies, usernames, filenames, exception text that echoes input) are **untrusted**. Put them only in **field values, never in the message or format string**.
- Use an encoder that **escapes control characters** (CR, LF, ESC). Raw text or pretty formatters let attackers forge lines.
- **Never build field names from input.**
- **Cap sizes**: e.g. 1–4 KB per string field, and keep events **under ~16 KB in containers**, because Docker and containerd split longer stdout lines into fragments unless the collector reassembles them. Truncate stacks per the rule in §5.

## 2. Levels

| Level | Meaning | Production |
|---|---|---|
| `DEBUG`/`TRACE` | Developer diagnostics | Off. If sampled on, **only your own namespaces, never root** |
| `INFO` | Normal significant events: request done, state change, job finished, config/deploy | On |
| `WARN` | Unexpected but handled; degraded; retry succeeded; near a limit | On |
| `ERROR` | The operation failed because of *your* system or a dependency | On, alert by rate |
| `FATAL` | Process cannot continue | On, page |

- The level reflects **impact on the operation**, not how worried you are.
- **A 4xx you *return* is not an error.** Validation failures, client 4xx, declines, insufficient funds, and permission denials are INFO (WARN if notable), with an `outcome` class and reason code. Track their rates as metrics.
- **A 4xx you *receive* from a dependency is usually your bug** (bad request, expired credential): ERROR, unless it's a documented business outcome (a card decline, an expected not-found).
- Levels are set **per environment and per module via config**: dev = DEBUG and pretty; staging and prod = INFO and JSON. Keep **third-party HTTP, SDK, and ORM loggers at WARN outside dev**, because at DEBUG they log headers, bodies, and SQL parameters.
- Wide-event teams often use only `info` and `error`. That's fine; pick one model and document it.

## 3. Wide events: instrument operations, not lines

Prefer **one context-rich outcome event per operation per service** (a.k.a. canonical log line) over scattered `"starting"`/`"done"` lines:

1. At the **boundary** (HTTP handler, RPC, queue consumer, cron job, CLI command, startup), create the event and start a monotonic timer. **Work that detaches from its caller** (fire-and-forget tasks, scheduled or queued jobs) is its own boundary. Fan-out joined within the operation aggregates into the parent event (`subtask_count`, `subtask_failures`, `max_subtask_ms`). **Units with their own lifecycle are their own boundary** even when the caller joins them (e.g. jobs gathered concurrently but each with its own lease, retries, and stored status): one event per unit, plus a parent summary (`job_count`, `job_failures`). **Queue messages that carry their own trace context are each their own boundary**, even in a batch listener: emit one event per message with `topic`, `partition`, `offset`, and `delivery_attempt`, and use span links for any batch-level event.
2. **Enrich** with allowlisted scalar fields as work proceeds.
3. **Emit once in `finally`/defer**, on success and on failure.
4. **Long-running or crash-prone work** (jobs, streams, websockets, operations longer than a few seconds): also emit a small synchronous `operation started` event with the same IDs, plus optional progress events. A `started` with no `completed` is the crash signal, because SIGKILL or OOM never runs `finally`.

```text
# pseudocode: one wrapper per boundary, usually middleware
event = {operation: "checkout", request_id, trace_id, user_id, plan, outcome: "unknown", ...env}
timer = start_monotonic_timer()
try:
    result = handler(event)                       # handler adds chosen fields
    event.status_code = result.status
    event.outcome = classify_status(result.status) # 2xx success; 401/403 denied; 402 declined;
                                                   # other 4xx client_error; 5xx failure
                                                   # non-HTTP boundary: success if no error raised
except err:                                       # the broadest throwable: BaseException, Throwable,
                                                  # recover(); include cancellation
    try:                                          # classification must not mask err
        event.status_code = status_for(err)
        event.outcome = classify_error(err)       # denied | declined | client_error | cancelled | failure
    except: event.outcome = "failure"; event.classification_failed = True
    # a 4xx *received* from a dependency is failure, unless it maps to a
    # documented business outcome (card decline → declined, expected not-found
    # → client_error, or success when it's a normal branch)
    event.error_type = type_name(err); event.error_code = code_of(err)
    event.error_message = sanitize_truncate(err.message)
    if event.outcome == "failure": event.error_stack = truncate_stack(err)
    raise
finally:
    if event.outcome == "unknown": event.outcome = "failure"  # e.g. an uncaught panic
    event.duration_ms = timer.elapsed_ms()        # convert units explicitly
    level = ERROR if event.outcome == "failure" else INFO
    try: logger.log(level, "operation completed", fields=event)
    except: count_logging_failure()               # logging never masks err or crashes
```

- Middleware owns timing, status, classification, and emission. Handlers only add business context.
- **Allowlisted scalar fields only.** `event.user = user` is an object dump; serialize through an explicit `to_log_fields()`. The allowlist **excludes the §6 avoid-by-default list** unless a documented need exists. "Might need it later" is not a need.
- **High-cardinality** fields (user_id, order_id) belong in the event body, not index labels.
- **Business context** turns "checkout failed" into "a premium customer's $2,499 checkout failed at the provider."
- Start with the 3 most critical operations. Check that they answer real questions, then widen.
- **Health checks, probes, and metrics scrapes**: exclude them from the middleware, or sample heavily. Log only health *changes*. 50 pods with liveness and readiness probes every 5 s is ~1.7M useless events a day.
- Point-in-time logs are still fine for non-request events: startup, config loaded, migrations, breaker state changes.

## 4. Correlation

- **Generate an ID at the edge** if none arrives. Accept an incoming `traceparent`/`X-Request-Id` **only after validating** format (UUID, W3C traceparent), length, and charset; replace invalid IDs. After validation, continue the trace from internal callers. At a public edge, start a new trace (optionally linked). Echo the validated ID in responses.
- **Propagate** on every outbound call, message, and job.
- Bind context once with the runtime's mechanism (MDC, child loggers, contextvars, async-local storage). **Clear it** at the end of the unit of work.
- If OTel tracing is in use, use its IDs rather than a parallel scheme.
- Multi-tenant: `tenant_id` on every event. Tenant-facing log search or export filters by tenant **server-side**.

## 5. Errors

- Record `error_type`, a stable `error_code`, a sanitized `error_message`, the stack, and the **cause chain**.
- **Log once, where handled.** Either handle-and-log, or wrap-and-rethrow; never both at every layer. With wide events, "handled" means **attached to the event**: inner code wraps and returns, and the boundary records it.
- **Exception text is unsafe by default**: it can contain input, secrets, SQL, or URLs with tokens. `sanitize_truncate` means an **allowlist**: keep the message only for exception types you raise yourself or explicitly mark safe. For anything else, record `error_type`, `error_code` (dependency code, SQLSTATE, HTTP status), and frames, plus a fixed reason string. Strip URL query strings and userinfo from anything you do keep, and truncate.
- **Stack truncation**: truncate each cause *separately* (never by position in the rendered string). Keep the N frames nearest the throw site, which are the first N in Java, .NET, Node, and Go but the **last** N in Python. Keep every cause's type and message, and cap the number of causes while always keeping the outermost (what the handler saw) and the innermost (the root). Java prints the root cause last; Python prints it first.
- **Client responses** get a generic message plus the `request_id`. Never stack traces or provider internals.
- **Never swallow silently.** Each empty catch or ignored error does one of: log at WARN (DEBUG in libraries), attach a field to the current wide event, or carry a comment explaining why the error is expected (cache miss, EOF, cancelled context).
- Be specific through **fields**, not interpolation: `log.error("card charge failed", {error_code: "provider_timeout", retry_count: 3})`, not "Error occurred".
- **Crashes** (apps only): install unhandled-exception handlers, write FATAL and crash-path lines **synchronously** (bypassing the async queue), and flush on graceful shutdown. SIGKILL and the OOM killer allow no flush.

## 6. Secrets and PII

**Never log**: passwords, API keys, tokens (bearer, session, refresh, JWT), private keys, credentialed connection strings, PAN/CVV/track data, government IDs, raw auth headers and cookies, OTP/MFA codes.

**Avoid by default**: emails, names, phones, IPs, full request/response bodies, raw user content and LLM prompts, full URLs with query strings, and **health data and patient or record identifiers** (PHI; GDPR special-category).

- **Prevention beats redaction**: don't hand secrets to the logger.
- Identify credentials by a **server-assigned key ID or token ID**. **Never hash passwords, PINs, OTPs, or other low-entropy values into logs**: they're brute-forceable.
- For a stable pseudonym of an identifier, use a **keyed HMAC** with the key outside the log system. It's stable within one key period; rotating the key on a schedule de-links older records. To you as key holder it is still **personal data** (GDPR Art. 4(5), Recital 26), not anonymous.
- Cards: `card_last4`, brand, and the provider's payment-method ID (`payment_method_id`) are fine. So are amount, currency, and outcome. Never the PaymentIntent `client_secret`.
- **Dependencies leak too**: third-party DEBUG loggers, error trackers (Sentry PII and body capture), APM and OTel auto-instrumentation (headers, SQL literals), and traceback local variables. Audit their defaults.
- Add a recursive, depth-bounded, **fail-closed** redaction filter as **defense in depth** (key matching and mechanics in [redaction.md](references/redaction.md)), plus a **secret canary test** (§9). A filter that throws must never let the raw record through.
- Sensitive logs need access control, encryption, retention limits, and audited access.

## 7. Performance and safety

This section covers **operational** logs. Audit events are never best-effort (§8).

- **Never block or crash the request path.** Use async handlers with a **bounded** queue; on overflow, drop or sample and **count the drops**. Check library defaults: several *block* when full (Logback `neverBlock=false`, Log4j2's Default policy).
- **stdout can block too**: a stalled container log driver blocks writers. Docker's default mode is `blocking`. `mode=non-blocking` with `max-buffer-size` avoids that, but it **drops silently** when full, and your app can't count those drops. Never use lossy stdout settings for a container whose stdout carries audit events; give audit its own durable sink instead.
- Guard expensive arguments with `isEnabled(level)`: lazy formatting doesn't stop argument evaluation.
- **Sample at emit time, after the outcome is known.** Keep all errors, slow requests, critical operations (payments, mutations), and flagged users or tenants. Sample the rest, recording `sample_rate`. Head sampling can't "keep all errors"; use tail sampling at the collector for whole traces. **Never sample audit events.**
- **Logs are not the system of record.** Payment and mutation outcomes live in the DB or ledger (use an outbox for downstream feeds). Their wide events are unsampled but still best-effort context.
- Rate-limit repeated messages. No logging in hot loops; log a summary instead.
- Bounded storage: rotation, or stdout in containers. **Retention**: keep a short hot window (days to weeks) for ops logs, with limits matched to the PII they contain. Compliance retention applies to audit streams ([distributed-pipelines](references/distributed-pipelines.md), [audit-logging](references/audit-logging.md)).
- Monitor the logging system itself: volume, drop rate, ship lag.

## 8. Audit logs are a different product

Security events (auth, authorization decisions, privileged actions, sensitive data access, permission and config changes) answer **who did what, to what, when, from where, with what result**.

- **Separate stream through a dedicated audit API**, not the best-effort ops logger. Never sampled; never silently dropped.
- **Regulated data access** (patient records, PHI, financial records): the ops mirror carries only `audit_event_id`, never the subject or record ID.
- **DB-native audit counts** when it meets the same bar. A trigger-written audit table (actor set per transaction) or a "row is the history" design satisfies §8 for the changes it captures, if the actor is always set, history is never overwritten or cleared, and the table is access-restricted. Logs still need what the database can't see: authentication and authorization **failures** (401/403 never reach a write), sensitive reads, actions that change no row, and a `request_id` on each audit row to join it to the ops event.
- **Both, not either**: the audit record is the evidence. The request's wide event (its "ops mirror") carries `audit_event_id`, and the two join on `request_id`. Audit importance lives in a `severity` field; §2 levels apply to the ops mirror.
- Audited functions read the **actor and source from `ctx`** (`SetRole(ctx, target_user_id, role)`), so every call site supplies who and where.
- Tamper evidence, WORM storage, GDPR-safe design, failure semantics, and retention: [audit-logging.md](references/audit-logging.md).

## 9. Test your logging

- Capture logs in tests. Assert the outcome event and its required fields on success **and** failure paths.
- **Secret canary**: follow the procedure in [redaction.md](references/redaction.md#secret-canary-test), covering success and failure paths, loggers at DEBUG, and error tracking on. Run at least one case **through the real server process**: in-process test clients bypass the server's access logger, which is a common leak.
- Assert errors appear once, at the expected level, and that the exempt identifiers listed in redaction.md survive redaction.

## Review checklist

1. Structured, shared config, one naming convention, units in names? Deploy context (version/commit) present?
2. Untrusted input only in field values (escaped, capped)? Incoming IDs validated? No field names from input?
3. Levels match impact (a returned 4xx is not ERROR; a received 4xx usually is)? Third-party loggers kept at WARN?
4. One outcome event per boundary (detached work is its own; fan-out aggregates into the parent), emitted on failure, with `started` events for long work? No object dumps? Probes excluded?
5. Trace/request ID propagated downstream? Events sorted by event time, not arrival?
6. Any secret or PII in fields, URLs, headers, exception text, plain hashes, stack locals, or error-tracker/APM capture?
7. Errors logged once, with code, cause chain, and root-preserving truncation?
8. Can logging block (queue policy, stdout driver), grow unbounded, or throw into the caller?
9. Hot-loop logging, or expensive arguments built when the level is off?
10. Security-relevant action → audit event (actor, action, target, result, source) through the audit sink?
11. Library: no logging configuration. CLI: results on stdout, diagnostics on stderr.
12. Can the logs answer the question that motivated them? (Write the query.) Is there a canary test?
