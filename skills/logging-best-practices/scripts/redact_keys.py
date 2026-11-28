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
    s = segments(path)
    if not s:
        return False
    if ALWAYS & set(s) or has_phrase(s, ALWAYS_PHRASES):
        return True
    if NOUNS & set(s) or has_phrase(s, PHRASES):
        return s[-1] not in SAFE_LAST
    return False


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
    # must pass
    ("api_key_id",): False, ("access_key_id",): False, ("token_id",): False, ("card_last4",): False,
    ("span_id",): False, ("tax_rate",): False, ("tax_amount_minor",): False, ("routing_key",): False,
    ("auth_method",): False, ("auth_provider",): False, ("session_id",): False, ("sessionId",): False,
    ("refresh_token_expires_at",): False, ("token_type",): False, ("token_count",): False,
    ("input_tokens",): False, ("provider_token_id",): False, ("payment_method_id",): False,
    ("card_brand",): False, ("syntax_id",): False, ("error_code",): False, ("status_code",): False,
    ("XMLHttpRequest",): False, ("trace_id",): False, ("user_id",): False,
}

fails = [(p, exp) for p, exp in CASES.items() if sensitive(p) != exp]
for p, exp in fails:
    print("FAIL", p, "expected", "redact" if exp else "pass", "segments", segments(p))
print(f"{len(CASES) - len(fails)}/{len(CASES)} pass")
