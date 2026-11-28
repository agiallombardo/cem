"""Reference implementation of the key-matching rules in references/redaction.md.

Port `sensitive(path)` into your redaction filter; run this file to check the rules:
    python3 scripts/redact_keys.py
"""
import re

ALWAYS = {"ssn", "passport", "national", "government", "iban", "dob", "mrn"}
ALWAYS_PHRASES = [("tax", "id"), ("tax", "number"), ("routing", "number"), ("account", "number"),
                  ("social", "security"), ("date", "of", "birth"), ("birth", "date"),
                  ("medical", "record"), ("card", "number"), ("cc", "number")]
NOUNS = {"password", "passwd", "pwd", "passphrase", "pass", "secret", "token", "jwt", "bearer",
         "authorization", "auth", "cookie", "session", "sessionid", "sid", "signature", "credential",
         "credentials", "dsn", "pan", "cvv", "cvc", "otp", "pin", "apikey"}
PHRASES = [("api", "key"), ("access", "key"), ("secret", "key"), ("private", "key"), ("signing", "key"),
           ("encryption", "key"), ("client", "secret"), ("connection", "string"), ("auth", "code"),
           ("authorization", "code"), ("verification", "code"), ("mfa", "code"), ("recovery", "code")]
SAFE_LAST = {"id", "ids", "type", "kind", "count", "length", "provider", "method", "brand", "last4",
             "at", "version", "policy", "present", "enabled", "required", "ttl", "status", "scope", "scopes"}
# LLM/usage counters that end in "tokens" but hold numbers, not credentials.
SAFE_PHRASES = [(w, "tokens") for w in ("input", "output", "total", "max", "prompt", "completion",
                                         "cached", "reasoning", "used", "remaining")]
URL_LAST = {"url", "urls", "uri", "uris", "endpoint", "href", "link"}


def singular(seg):
    """Fold simple plurals (api_keys, secrets, refresh_tokens) onto the singular noun."""
    known = NOUNS | SAFE_LAST | ALWAYS | {w for p in PHRASES + ALWAYS_PHRASES for w in p}
    if seg.endswith("s") and seg[:-1] in known:  # cookies -> cookie, keys -> key
        return seg[:-1]
    if len(seg) > 3 and seg.endswith("ies"):
        return seg[:-3] + "y"
    if len(seg) > 3 and seg.endswith("s") and not seg.endswith("ss"):
        return seg[:-1]
    return seg


def segments(path):
    out = []
    for key in path:
        if isinstance(key, int):  # array index: dropped
            continue
        for part in re.split(r"[_.\-\s]+", key):
            # split camel/Pascal; acronym runs stay together (XMLHttp -> XML Http)
            out += [w.lower() for w in re.findall(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+[a-z]*", part)]
    return out


def has_phrase(segs, phrases):
    return any(tuple(segs[i:i + len(p)]) == p for p in phrases for i in range(len(segs) - len(p) + 1))


def sensitive(path):
    raw = segments(path)
    if not raw:
        return False
    if has_phrase(raw, SAFE_PHRASES):
        return False
    s = [singular(x) for x in raw]
    if ALWAYS & set(s) or has_phrase(s, ALWAYS_PHRASES):
        return True
    if NOUNS & set(s) or has_phrase(s, PHRASES):
        return s[-1] not in SAFE_LAST
    return False


def scrub_as_url(path):
    """Keys whose values are URLs: parse the value and strip userinfo and query, whatever else matches."""
    s = segments(path)
    return bool(s) and s[-1] in URL_LAST


CASES = {
    # must redact
    ("api_key",): True, ("X-Api-Key",): True, ("privateKey",): True, ("PrivateKey",): True,
    ("access_token",): True, ("AccessToken",): True, ("clientSecret",): True, ("client_secret",): True,
    ("card", "number"): True, ("tax_id",): True, ("national_id",): True, ("session",): True,
    ("password_hash",): True, ("password_confirmation",): True, ("private_key_pem",): True,
    ("secret_key_base",): True, ("api_key_value",): True, ("otp_code",): True, ("mfa_code",): True,
    ("passphrase",): True, ("auth",): True, ("verification_code",): True, ("date_of_birth",): True,
    ("social_security_number",): True, ("medical_record_number",): True, ("mrn",): True,
    ("connectionString",): True, ("provider_token",): True, ("refreshToken",): True,
    ("headers", 0, "Authorization"): True, ("sessionid",): True,
    ("api_keys",): True, ("CEM_API_KEYS",): True, ("secrets",): True, ("passwords",): True,
    ("refresh_tokens",): True, ("cookies",): True, ("credentials",): True, ("private_keys",): True,
    # must pass
    ("api_key_id",): False, ("access_key_id",): False, ("token_id",): False, ("card_last4",): False,
    ("span_id",): False, ("tax_rate",): False, ("tax_amount_minor",): False, ("routing_key",): False,
    ("auth_method",): False, ("auth_provider",): False, ("session_id",): False, ("sessionId",): False,
    ("refresh_token_expires_at",): False, ("token_type",): False, ("token_count",): False,
    ("input_tokens",): False, ("provider_token_id",): False, ("payment_method_id",): False,
    ("card_brand",): False, ("syntax_id",): False, ("error_code",): False, ("status_code",): False,
    ("XMLHttpRequest",): False, ("trace_id",): False, ("user_id",): False,
    ("output_tokens",): False, ("max_tokens",): False, ("total_tokens",): False, ("api_key_ids",): False,
    ("address",): False, ("status",): False, ("access",): False, ("process",): False, ("class",): False,
    ("database_url",): False,  # not redacted by key; value scrubbed by scrub_as_url
}

URL_CASES = {("database_url",): True, ("redis_uri",): True, ("webhook_endpoint",): True,
             ("callback_url",): True, ("url_count",): False, ("user_id",): False}

fails = [(p, exp) for p, exp in CASES.items() if sensitive(p) != exp]
fails += [(p, exp) for p, exp in URL_CASES.items() if scrub_as_url(p) != exp]
for p, exp in fails:
    print("FAIL", p, "expected", "redact" if exp else "pass", "segments", segments(p))
total = len(CASES) + len(URL_CASES)
print(f"{total - len(fails)}/{total} pass")
