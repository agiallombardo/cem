# Redaction and Secret Leaks

Redaction is the **backstop**. The primary control is never handing secrets to the logger: allowlisted fields, no object dumps. Every new field name or nested path is another chance for a filter to miss.

## Key matching

A tested reference implementation with 56 cases lives at [scripts/redact_keys.py](../scripts/redact_keys.py). Port `sensitive(path)` into your filter and keep its test cases.

**Normalize the key path into segments.** Use the full path (parent keys plus the key), so `{card: {number}}` gives `card number`, and drop array indices (`headers[0].value`). Split each key on `_ . -`, whitespace, and camelCase/PascalCase boundaries, **then** lowercase. Lowercasing first would destroy the camelCase boundaries. Acronym runs stay together: `X-Api-Key` → `x api key`, `privateKey` → `private key`, `XMLHttpRequest` → `xml http request`. Phrases always match whole consecutive segments, never substrings, so `pan` doesn't match `span_id` and `tax id` doesn't match `syntax_id`.

Then apply, in order:

1. **Always-sensitive** → redact, no exceptions. Segments `ssn`, `national`, `passport`, `government`, `iban`, `dob`, `mrn`, or phrases `tax id`, `tax number`, `routing number`, `account number`, `social security`, `date of birth`, `birth date`, `medical record`, `card number`, `cc number`. (`tax_rate`, `tax_amount_minor`, and `routing_key` pass.)
2. **Sensitive noun anywhere** → redact, **unless the last segment is a safe suffix**.
   - Nouns: `password`, `passwd`, `pwd`, `passphrase`, `pass`, `secret`, `token`, `jwt`, `bearer`, `authorization`, `auth`, `cookie`, `session`, `sessionid`, `sid`, `signature`, `credential(s)`, `dsn`, `pan`, `cvv`, `cvc`, `otp`, `pin`, `apikey`.
   - Phrases: `api key`, `access key`, `secret key`, `private key`, `signing key`, `encryption key`, `client secret`, `connection string`, `auth code`, `authorization code`, `verification code`, `mfa code`, `recovery code`.
   - Safe suffixes: `id`, `ids`, `type`, `kind`, `count`, `length`, `provider`, `method`, `brand`, `last4`, `at`, `version`, `policy`, `present`, `enabled`, `required`, `ttl`, `status`, `scope(s)`.
   - So `password_hash`, `private_key_pem`, `secret_key_base`, `otp_code`, and `provider_token` redact, while `token_id`, `api_key_id`, `session_id`/`sessionId`, `auth_method`, and `refresh_token_expires_at` pass. Note that `hash` is not a safe suffix: password hashes are brute-forceable.
3. **Otherwise pass.**

**Plurals** fold onto the singular noun (`api_keys`, `secrets`, `passwords`, `refresh_tokens`, `cookies` redact). The exception is usage counters that end in `tokens` (`input_tokens`, `max_tokens`, `total_tokens`), which pass.

**URL-valued keys** (last segment `url`, `uri`, `endpoint`, `href`, `link`, e.g. `database_url`, `redis_uri`, `webhook_endpoint`): don't redact by key, but always parse the value and strip userinfo and query string (next section). A DSN like `postgresql://user:pass@host/db` is the classic leak.

Name payment tokens `payment_method_id` or `provider_token_id`. Never log a PaymentIntent `client_secret`.

**A sensitive key redacts its whole value**, including subtrees and arrays. A node is judged by its own path, so `{session: {id: …}}` is redacted whole at `session`, even though a flat `session_id` passes. That errs toward safety. For pair lists (`{name, value}` or `{key, value}`: HTTP headers, params, HAR or Postman entries), match the `name`/`key` and redact the `value`.

**An innocuous name doesn't make the value safe.** Check that `session_id` is a non-secret handle. Express `req.sessionID`, for example, is the live session's store key, carried inside the signed cookie (`s:<id>.<sig>`), so treat it as session material and don't log it.

**Typed languages**: prefer secret wrapper types whose `Debug`/`ToString` print `[REDACTED]` (Rust `secrecy::SecretString`, a newtype, or a .NET or Java value type). They redact at the source wherever the value travels, which a key filter can't do for flat span fields.

## Filter mechanics

- **Recursive and bounded.** Walk nested objects, arrays, header lists, and multi-value maps, with a max depth (e.g. 8) and cycle detection. Past the limit, replace the value with `"[TRUNCATED]"`.
- **Fail closed and never raise.** On any internal error, emit a placeholder (`redaction_failed: true`, logger name, level) instead of the raw record. Python: set `logging.raiseExceptions = False` in production, because `Handler.handleError` otherwise prints the unredacted `msg`/`args` to stderr. That flag doesn't cover filters: an exception in a `Filter` always propagates to the caller, so wrap the redaction filter's body in try/except and fail closed.
- **URL values**: parse them and redact query parameters and userinfo (`https://user:pass@…`), whatever the key name. Always do this for URL-valued keys, and for any string value that parses as a URL.
- **Value patterns** (last resort, strings only; the Luhn check is **mandatory in payment code**, optional elsewhere): JWTs (`eyJ…\.…\.…`), `Bearer …`, PEM blocks, and well-known prefixes (`sk_live_`/`rk_live_`, `AKIA`/`ASIA` key IDs, `gh[pousr]_`/`github_pat_`, `xox[abcdeprs]-`/`xoxe.`, `xapp-`, `xwfp-`). Luhn-valid 13–19-digit strings catch card numbers, but don't apply that check to numeric fields such as epoch-ms timestamps and IDs, because it hits about 10% of them. Type card fields as strings, so a PAN never travels as a JSON number that skips the check.
- Replace values with `"[REDACTED]"`. Never delete the key, so readers can see that something was present.

## Leaks that bypass your logger

| Source | Default risk | Mitigation |
|---|---|---|
| Third-party loggers at DEBUG (HTTP clients, cloud SDKs, ORMs) | Headers, bodies, SQL bind parameters | Keep them at WARN outside dev; enable DEBUG only for your own namespaces |
| Error trackers (e.g. Sentry) | SDK 3.x sends headers, cookies, bodies, query params, DB query data, user identity (`user_info`, including IP where an integration sets it), and stack-frame variables by default (sensitive header values are scrubbed). SDK 2.x still captures bodies and local variables by default | Set capture options explicitly for your SDK version. Sentry < 3: `send_default_pii=False`, `max_request_body_size="never"`, `include_local_variables=False`. Sentry 3.x: set `data_collection` explicitly with `user_info`, `cookies`, `http_headers`, `http_bodies`, `url_query_params`, `database_query_data`, GraphQL/gen-AI inputs, and `stack_frame_variables` off. `send_default_pii` is ignored once `data_collection` is set. Add a `before_send` scrubber |
| APM / OTel auto-instrumentation | `db.query.text` (formerly `db.statement`) with literals, captured HTTP headers, URLs with query strings | Verify query text is sanitized (literals → `?`); keep `db.query.parameter.*` off; configure a header allowlist |
| Traceback local variables | Secrets in locals | Disable locals capture in prod (loguru `diagnose=False`, rich tracebacks, tracker frame variables) |
| Exception messages | Echoed input, connection strings | Log structured codes; sanitize and truncate messages |

## Secret canary test

1. Seed requests with recognizable fake secrets: a password, bearer token, session cookie **and the bare session ID**, API key, card number `4242…`, an email, and a national ID.
2. Exercise the success path, the validation-failure path, and a dependency-failure path (ideally one whose error message echoes input). Put canaries in a header, a query string, and the body.
3. Include at least one run **through the real server process** (e.g. uvicorn, gunicorn, Kestrel), not only an in-process test client, which skips the server's own access logger.
4. Run with your loggers at DEBUG and with error tracking or APM pointed at a capture sink.
5. Assert that no canary string appears anywhere in the captured output, and that the pass cases in `scripts/redact_keys.py` (`span_id`, `token_id`, `card_last4`…) survive.
