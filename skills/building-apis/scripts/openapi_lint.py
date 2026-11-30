#!/usr/bin/env python3
"""Lint an OpenAPI 3.0 or 3.1 document for API-design pitfalls.

Usage: python3 -I openapi_lint.py <spec.json|spec.yaml|-> [--strict] [--baseline OLD_SPEC] [-h|--help]
  --strict    any WARN also fails (exit 1)
  --baseline  for LIVE APIs: a finding is skipped (counted as "baseline") when OLD_SPEC has a finding with the same
              level, rule, context and message; a baselined post-not-retryable also covers idempotency-optional on the
              same operation. Renamed paths, models or parameters look new. unresolved-ref, bad-method, bad-security and
              unknown-security are never skipped; a secured operation that became public is ERROR security-removed.
              Never change the wire format to pass.
Input: JSON (BOM/UTF-16 ok; duplicate keys rejected), YAML if PyYAML is importable (aliases rejected: convert to JSON),
  '-' = stdin. Local $refs only; `webhooks` get the $ref check only.

Output: one line per finding, `LEVEL rule CONTEXT: message`, then
  `E errors, W warnings, S suppressed, B baseline; N operations checked`.
CONTEXT forms: `METHOD /path` | `METHOD /path param NAME` | `ANY /path` (path item) | `document` |
  `schema NAME.prop` (component) | `schema METHOD /path#requestBody.prop` or `#response 200.prop` (inline schema).
Levels: ERROR breaks clients or hides a hole; WARN is a design smell (fails only with --strict).
Exit: 0 clean | 1 any ERROR (or any WARN with --strict) | 2 unreadable, unsupported `openapi`, zero operations,
  bad baseline, usage, or an internal failure (one line on stderr).

Rules (ERROR): no-security unknown-security bad-security security-removed no-success-response no-response-schema
  missing-error bare-array money-float duplicate-operation-id unresolved-ref bad-method
Rules (WARN): error-shape list-unbounded list-no-cursor post-not-retryable idempotency-optional no-precondition
  naive-datetime verb-path key-in-query bad-ignore

error-shape compares each error body by its top-level type and its required member names (all property names when
none is `required`); nested members and member types are not compared.

Suppress with `x-lint-ignore: {"<rule>": "<reason>"}` on the node the finding is reported at:
  operation or path item   every operation rule, verb-path, and money-float/naive-datetime for the inline schemas
  property or component    money-float, naive-datetime
  document root            error-shape (an operation may also carry error-shape: its error bodies are not compared)
unresolved-ref, bad-method and bad-ignore cannot be suppressed. An ignore that is malformed, names an unknown rule,
has an empty reason or suppressed nothing gives WARN bad-ignore.
FastAPI spellings: operation `@app.post(..., openapi_extra={"x-lint-ignore": {...}})`; property
  `Field(json_schema_extra={"x-lint-ignore": {...}})`; component `model_config = ConfigDict(json_schema_extra={...})`;
  root: set the key on the dict after `spec = app.openapi()`.
Excuses: `x-idempotent: "<reason>"` on a POST (a repeat is safe) satisfies post-not-retryable only;
  `x-concurrency: "<reason>"` on a PUT/PATCH (state-guarded, or last write wins) satisfies no-precondition.
"""
import json
import re
import sys
from urllib.parse import unquote

METHODS = ("get", "put", "post", "delete", "patch", "head", "options", "trace")
PATH_KEYS = {"summary", "description", "servers", "parameters"}
OP_RULES = {"no-security", "unknown-security", "bad-security", "security-removed", "key-in-query", "no-success-response",
            "no-response-schema", "missing-error", "bare-array", "list-unbounded", "list-no-cursor", "post-not-retryable",
            "idempotency-optional", "no-precondition", "duplicate-operation-id", "verb-path", "money-float",
            "naive-datetime", "error-shape"}
NOSUPPRESS = {"unresolved-ref", "bad-method", "bad-ignore"}
RULES = OP_RULES | NOSUPPRESS
NEVER_BASELINED = {"unresolved-ref", "bad-method", "bad-security", "unknown-security"}
WHERE = {"error-shape": "document root or operation", "verb-path": "path item or operation",
         "money-float": "property, component, operation or path item", "naive-datetime": "property, component, operation or path item"}
SKIP = {"example", "examples", "default", "enum", "const"}  # values that are data, not schema
NAMEMAPS = {"properties", "$defs", "definitions", "responses", "headers"}  # keys are names, not keywords
LIST_KEYS = {"items", "data", "results", "records", "edges", "nodes", "values"}
CURSOR_MARKERS = {"cursor", "hasmore", "pageinfo", "endcursor"}  # plus anything starting with "next"
LIMITS = {"limit", "page_size", "per_page", "pageSize", "perPage", "first", "size", "max_results", "maxResults", "take"}
CURSORS = {"cursor", "page_token", "pageToken", "after", "starting_after", "page", "offset", "skip", "page_number",
           "pageNumber", "next_token", "nextToken", "before", "marker"}
STRONG = {"amount", "price", "subtotal"}
WEAK = {"total", "tax", "discount", "balance", "cost", "fee"}
UNITS = {"count", "pages", "items", "rate", "pct", "percent", "ratio", "score", "hours", "minutes", "seconds", "ms", "days",
         "km", "miles", "weight", "kg", "size", "bytes", "factor", "index"}
VERB = re.compile(r"^(?i:get|list|create|update|delete|fetch|add|remove)(?![a-z0-9])")
VERB_OK = {"add-on", "add-ons", "update-policies"}
VERSION_KEYS = {"version", "etag", "revision", "row_version"}
SCHEME_NEEDS = {"apiKey": ("in", "name"), "http": ("scheme",), "oauth2": ("flows",), "openIdConnect": ("openIdConnectUrl",),
                "mutualTLS": ()}
ANNOTATIONS = {"title", "description", "example", "examples", "$comment", "deprecated", "default", "readOnly",
               "writeOnly", "externalDocs", "nullable"}
COMPOSE = ("allOf", "anyOf", "oneOf")
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z0-9]+")
NAIVE = re.compile(r"(_at|[a-z0-9]At)$")
UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
ROOT, IS31, ANCHORS, USED = None, False, {}, set()


def d(x):
    return x if isinstance(x, dict) else {}


def lst(x):
    return x if isinstance(x, list) else []


def words(s):
    return [w.lower() for w in WORD.findall(str(s))]


def esc(s):
    """Escape control characters and lone surrogates so a name cannot forge output lines."""
    return UNSAFE.sub(lambda m: "\\u%04x" % ord(m.group()), str(s))


def tn(x):
    return type(x).__name__


def dicts(x, names=False):
    """Every (dict, is_name_map) in the tree, except the values of example/default/enum/const/x-* keys."""
    if isinstance(x, dict):
        yield x, names
        for k, v in x.items():
            if names or not (k in SKIP or str(k).startswith("x-")):
                yield from dicts(v, not names and k in NAMEMAPS)
    elif isinstance(x, list):
        for v in x:
            yield from dicts(v)


def lookup(ref):
    """Resolve a local JSON pointer ('#/a~1b/%20c') or, in 3.1, an $anchor ('#name'); None otherwise."""
    if not isinstance(ref, str) or not ref.startswith("#"):
        return None
    if ref[1:2] not in ("", "/"):
        return ANCHORS.get(ref[1:])
    node = ROOT
    for part in ([] if ref == "#" else ref[2:].split("/")):
        part = unquote(part).replace("~1", "/").replace("~0", "~")
        if isinstance(node, dict):
            node = node.get(part)
        elif isinstance(node, list) and part.isascii() and part.isdigit() and len(part) < 9 and int(part) < len(node):
            node = node[int(part)]
        else:
            return None
    return node


def res(node):
    """Follow a $ref chain; None when dangling, remote or cyclic."""
    seen = set()
    while isinstance(node, dict) and isinstance(node.get("$ref"), str):
        if id(node) in seen:
            return None
        seen.add(id(node))
        node = lookup(node["$ref"])
    return node


def parts(s, keys=COMPOSE):
    """Every schema dict reachable from s through $ref and the composition keywords (3.1: $ref siblings count too)."""
    out, seen, stack = [], set(), [s]
    while stack:
        n = stack.pop()
        while isinstance(n, dict) and isinstance(n.get("$ref"), str):
            if id(n) in seen:
                n = None
                break
            seen.add(id(n))
            if IS31 and len(n) > 1:
                stack.append({k: v for k, v in n.items() if k != "$ref"})
            n = lookup(n["$ref"])
        if isinstance(n, dict) and id(n) not in seen:
            seen.add(id(n))
            out.append(n)
            for k in keys:
                stack.extend(lst(n.get(k)))
    return out


def alts(s):
    """The alternatives of a schema (anyOf/oneOf), each as the nodes merged by $ref/allOf."""
    return [parts(a, ("allOf",)) for a in parts(s, ("anyOf", "oneOf"))]


def own_types(n):
    t = n.get("type")
    return {t} if isinstance(t, str) else {x for x in lst(t) if isinstance(x, str)}


def tset(s):
    return set().union(*(own_types(n) for n in parts(s)))


def leaf_types(s, depth=3):
    """Types through composition, array items and additionalProperties (list[float], dict[str, float] count as number)."""
    out, cur = set(), [s]
    for _ in range(depth):
        nxt = []
        for x in cur:
            for n in parts(x):
                out |= own_types(n)
                nxt += [n[k] for k in ("items", "additionalProperties") if k in n]
        cur = nxt
    return out


def props_of(ps):
    m = {}
    for n in ps:
        for k, v in d(n.get("properties")).items():
            m.setdefault(str(k), v)
    return m


def is_json(mt):
    mt = str(mt).split(";")[0].strip().lower()
    return mt in ("application/json", "*/*", "application/*") or mt.endswith("+json")


def json_schemas(resp):
    for mt, m in d(d(res(resp)).get("content")).items():
        if is_json(mt):
            yield d(res(m)).get("schema")


def schema_state(raw):
    """'empty' (missing, true or {}), 'ok', or 'skip' (dangling ref or junk)."""
    r = res(raw) if raw is not None else {}
    if r is True or (isinstance(r, dict) and not any(k not in ANNOTATIONS and not str(k).startswith("x-") for k in r)):
        return "empty"
    return "ok" if isinstance(r, dict) else "skip"


def reason(node, rule):
    """The x-lint-ignore object of node when it validly ignores rule, else None."""
    ig = d(node).get("x-lint-ignore")
    r = d(ig).get(rule)
    return ig if isinstance(r, str) and r.strip() else None


class Out:
    def __init__(self):
        self.items, self.suppressed, self._seen = [], 0, set()

    def add(self, level, rule, ctx, msg, *nodes):
        """nodes: the dicts whose x-lint-ignore may suppress this finding."""
        hit = [ig for ig in (reason(n, rule) for n in nodes) if ig is not None]
        USED.update((id(ig), rule) for ig in hit)
        if (rule, ctx, msg) not in self._seen:
            self._seen.add((rule, ctx, msg))
            if hit:
                self.suppressed += 1
            else:
                self.items.append((level, rule, ctx, msg))


def money_level(name):
    """ERROR for a strong money word anywhere, WARN for a weak one as the last word; a unit word exempts."""
    ws = words(name)
    forms = [{w, w[:-1] if w.endswith("s") else w, w[:-2] if w.endswith("es") else w} for w in ws]
    if any(f & UNITS for f in forms):
        return None
    if any(f & STRONG for f in forms):
        return "ERROR"
    return "WARN" if forms and forms[-1] & WEAK else None


def check_prop(name, p, ctx, out, nodes, listy=False):
    lvl = money_level(name)
    if lvl and not (listy and words(name) == ["total"]) and "number" in leaf_types(p):
        out.add(lvl, "money-float", ctx, "%s is a float; use integer minor units or a decimal string"
                % ("monetary value" if lvl == "ERROR" else "possible monetary value"), *nodes)
    if NAIVE.search(name) and any("string" in {t for n in ns for t in own_types(n)} and not any(n.get("format") == "date-time" for n in ns)
                                  for ns in alts(p)):
        out.add("WARN", "naive-datetime", ctx, "timestamp string lacks format: date-time (use RFC 3339 with offset)", *nodes)


def walk(n, loc, out, nodes, seen):
    """Property rules over a schema tree. $refs are followed unless they name a top-level component (walked directly)."""
    if not isinstance(n, dict):
        return
    ref = n.get("$ref")
    if isinstance(ref, str) and not re.fullmatch(r"#/components/schemas/[^/]+", ref):
        t = lookup(ref)
        if isinstance(t, dict) and id(t) not in seen:
            seen.add(id(t))
            walk(t, ref[2:] or "#", out, nodes + (t,), seen)
    props = d(n.get("properties"))
    listy = any(str(k) in LIST_KEYS and "array" in tset(v) for k, v in props.items())
    for name, p in props.items():
        ploc = "%s.%s" % (loc, name)
        if isinstance(p, dict):
            check_prop(str(name), p, "schema " + ploc, out, nodes + (p,), listy)
        walk(p, ploc, out, nodes + ((p,) if isinstance(p, dict) else ()), seen)
    walk(n.get("items"), loc + "[]", out, nodes, seen)
    walk(n.get("additionalProperties"), loc + ".*", out, nodes, seen)
    for k in COMPOSE:
        for m in lst(n.get(k)):
            walk(m, loc, out, nodes, seen)


def merged_params(item, op):
    m = {}
    for src in (item, op):
        for p in lst(src.get("parameters")):
            p = d(res(p))
            if isinstance(p.get("name"), str) and isinstance(p.get("in"), str):
                m[(p["in"], p["name"])] = p
    return list(m.values())


def has_code(codes, prefix, *exact):
    return any(c in ("DEFAULT", prefix + "XX") or c in exact for c in codes)


def ends_in_param(path):
    return re.search(r"\{[^{}]+\}$", path.rstrip("/")) is not None


def is_list(s, path):
    ps = parts(s)
    if any("array" in own_types(n) for n in ps):
        return True
    props = props_of(ps)
    arrays = [k for k, v in props.items() if "array" in tset(v)]
    norm = [re.sub(r"[_-]", "", k).lower() for k in props]
    cursorish = any(k.startswith("next") or k in CURSOR_MARKERS for k in norm)
    if ends_in_param(path):
        return bool(arrays) and cursorish
    return any(k in LIST_KEYS for k in arrays) or (bool(arrays) and cursorish)


def bounded(schema):
    """Limit is bounded only if every numeric alternative has a maximum (or a numeric enum) and none is a string."""
    def num(n):
        en = n.get("enum")
        return bool(own_types(n) & {"integer", "number"}) or (isinstance(en, list) and bool(en) and all(type(x) in (int, float) for x in en))

    def cap(n):
        en = n.get("enum")
        return any(type(n.get(k)) in (int, float) for k in ("maximum", "exclusiveMaximum")) or (isinstance(en, list) and bool(en) and num(n))

    def string(n):
        return "string" in own_types(n) or any(isinstance(x, str) for x in lst(n.get("enum")))
    a = alts(schema)
    nums = [ns for ns in a if any(num(n) for n in ns)]
    return bool(nums) and not any(string(n) for ns in a for n in ns) and all(any(cap(n) for n in ns) for ns in nums)


def is_secured(op, doc):
    sec = doc.get("security") if op.get("security") is None else op["security"]
    return isinstance(sec, list) and bool(sec) and not any(r == {} for r in sec)


def scheme_problem(sc):
    t = sc.get("type")
    if t not in SCHEME_NEEDS:
        return "type must be one of %s" % "|".join(SCHEME_NEEDS)
    missing = [k for k in SCHEME_NEEDS[t] if not sc.get(k)]
    if missing:
        return "%s scheme needs %s" % (t, ", ".join(missing))
    return "apiKey `in` must be header, query or cookie" if t == "apiKey" and sc["in"] not in ("header", "query", "cookie") else ""


def err_key(raw):
    """Flat error-body key: top-level type, then the required member names (else all property names)."""
    ps = parts(raw)
    req = sorted({x for n in ps for x in lst(n.get("required")) if isinstance(x, str)})
    return ("/".join(sorted(tset(raw))) or "any", tuple(req or sorted(props_of(ps))))


def check_op(method, path, item, op, doc, out, shapes, ids, bsec, sec_map, seen):
    ctx = "%s %s" % (method.upper(), path)
    nodes = (op, item)
    add = lambda lvl, rule, msg, c=ctx: out.add(lvl, rule, c, msg, *nodes)  # noqa: E731
    params = merged_params(item, op)
    qnames = {p["name"] for p in params if p["in"] == "query"}
    hdrs = {p["name"].lower(): p for p in params if p["in"] == "header"}
    schemes = d(d(doc.get("components")).get("securitySchemes"))

    for p in params:
        if money_level(p["name"]):
            for s in [p.get("schema")] + [d(res(m)).get("schema") for m in d(p.get("content")).values()]:
                if "number" in leaf_types(s):
                    add(money_level(p["name"]), "money-float", "monetary parameter is a float; use integer minor units or a decimal string",
                        "%s param %s" % (ctx, p["name"]))
                    break

    sec = doc.get("security") if op.get("security") is None else op["security"]
    secured = sec_map[ctx] = is_secured(op, doc)
    if sec is None:
        add("ERROR", "no-security", "no effective security: add `security` or an explicit `security: []` for public")
    elif not isinstance(sec, list):
        add("ERROR", "bad-security", "security must be a list of requirement objects, not %s" % tn(sec))
    else:
        for r in sec:
            if not isinstance(r, dict):
                add("ERROR", "bad-security", "security requirement must be an object, not %s" % tn(r))
            for name, scopes in d(r).items():
                name = str(name)
                if not isinstance(scopes, list):
                    add("ERROR", "bad-security", "security requirement %r: scopes must be a list, not %s" % (name, tn(scopes)))
                if name not in schemes:
                    add("ERROR", "unknown-security", "security scheme %r is not in components.securitySchemes" % name)
                    continue
                sc = d(res(schemes[name]))
                bad = scheme_problem(sc)
                if bad:
                    add("ERROR", "bad-security", "security scheme %r is invalid: %s" % (name, bad))
                elif sc["type"] == "apiKey" and sc["in"] == "query":
                    add("WARN", "key-in-query", "API key scheme %r travels in the URL (logged, cached); use a header" % name)
    if bsec.get(ctx) and not secured:
        add("ERROR", "security-removed", "operation was secured in the baseline and is now public or anonymous-optional")

    resps = {str(k).strip().upper(): v for k, v in d(op.get("responses")).items()}
    ok = [c for c in resps if re.fullmatch(r"[23](\d\d|XX)", c)]
    if not ok and "DEFAULT" in resps:
        ok = ["DEFAULT"]  # `default` is the only response: it is the success response, not an error shape
    errs = [c for c in resps if c not in ok]
    if not ok:
        add("ERROR", "no-success-response", "no 2xx/3xx response (or `default`) documented")
    get_schemas = []
    for c in ok:
        rr = res(resps[c])
        if rr is None or c[0] == "3" or c in ("204", "205") or method == "head":
            continue
        content = d(rr).get("content")
        located = c in ("201", "202") and any(str(h).lower() == "location" for h in d(d(rr).get("headers")))
        if (not isinstance(content, dict) or not content) and not located:
            add("ERROR", "no-response-schema", "response %s has no content" % c)
        for s in json_schemas(rr):
            st = schema_state(s)
            if st == "empty":
                add("ERROR", "no-response-schema", "response %s JSON media type has no schema" % c)
            elif st == "ok":
                get_schemas.append(s)

    if secured and not has_code(errs, "4", "401"):
        add("ERROR", "missing-error", "secured operation documents no 401")
    if (any(p["in"] == "path" for p in params) or re.search(r"\{[^{}]+\}", path)) and not has_code(errs, "4", "404"):
        add("ERROR", "missing-error", "operation has path parameters but documents no 404")
    if op.get("requestBody") is not None and not has_code(errs, "4", "400", "422"):
        add("ERROR", "missing-error", "operation has a requestBody but documents neither 400 nor 422")

    for c in errs:
        if re.fullmatch(r"[45]\d\d|[45]XX|DEFAULT", c):
            for raw in json_schemas(resps[c]):
                if schema_state(raw) == "ok":
                    shapes.append((err_key(raw), ctx, op))

    if method == "get":
        for s in get_schemas:
            if any("array" in own_types(n) for n in parts(s)):
                add("ERROR", "bare-array", "top-level array response cannot grow; wrap in an object")
        if any(is_list(s, path) for s in get_schemas):
            q = {p["name"]: p for p in params if p["in"] == "query"}
            if not any(n in LIMITS and bounded(q[n].get("schema")) for n in q):
                add("WARN", "list-unbounded", "list has no limit-style query param with a maximum")
            if not CURSORS & qnames:
                add("WARN", "list-no-cursor", "list has no cursor/page/offset query param")
    x, conc = op.get("x-idempotent"), op.get("x-concurrency")
    if method == "post":
        if "idempotency-key" not in hdrs:
            if not (isinstance(x, str) and x.strip()):
                add("WARN", "post-not-retryable", "POST has no Idempotency-Key header and no x-idempotent reason")
        elif hdrs["idempotency-key"].get("required") is not True:
            add("WARN", "idempotency-optional", "Idempotency-Key is optional: the client that omits it double-charges (live API: evolution.md)")
    if method in ("put", "patch") and "if-match" not in hdrs and not (isinstance(conc, str) and conc.strip()):
        names = set()
        for s in json_schemas(op.get("requestBody")):
            names |= set(props_of(parts(s)))
        if not VERSION_KEYS & names:
            add("WARN", "no-precondition", "no If-Match header, no version/etag/revision/row_version body property and no x-concurrency reason")

    oid = op.get("operationId")
    if isinstance(oid, str):
        if oid in ids:
            add("ERROR", "duplicate-operation-id", "operationId %r also used by %s" % (oid, ids[oid]))
        ids.setdefault(oid, ctx)
    for where, node in [("requestBody", op.get("requestBody"))] + [("response " + c, r) for c, r in resps.items()]:
        for mt, m in d(d(res(node)).get("content")).items():
            walk(d(res(m)).get("schema"), "%s %s#%s" % (method.upper(), path, where), out, nodes, seen)


def path_item(raw):
    """A path item with its $ref (if any) merged under the sibling keys."""
    base = d(res(raw)) if "$ref" in raw else {}
    return {**base, **{k: v for k, v in raw.items() if k != "$ref"}}


def subtrees(doc):
    """(context, node) for the parts of the document: each operation, each path item's other keys, each component."""
    for p, raw in d(doc.get("paths")).items():
        item = {} if not isinstance(raw, dict) else raw
        yield "ANY %s" % p, {k: v for k, v in item.items() if k not in METHODS}
        for m in METHODS:
            yield "%s %s" % (m.upper(), p), item.get(m)
    for sec, m in d(doc.get("components")).items():
        for name, v in d(m).items():
            yield "%s %s" % ("schema" if sec == "schemas" else sec, name), v
    yield "document", {k: v for k, v in d(doc).items() if k not in ("paths", "components")}


def check_refs_and_ignores(doc, out):
    for ctx, node in subtrees(doc):
        for n, names in dicts(node):
            if names:
                continue
            if "$ref" in n:
                ref = n["$ref"]
                if not isinstance(ref, str):
                    out.add("ERROR", "unresolved-ref", ctx, "$ref must be a string, not %s" % tn(ref))
                elif lookup(ref) is None:
                    out.add("ERROR", "unresolved-ref", ctx, "$ref %r is remote, dangling or an unknown anchor: nothing behind it "
                            "was checked (bundle the spec)" % ref[:80])
            if "x-lint-ignore" in n:
                ig = n["x-lint-ignore"]
                bad = lambda m: out.add("WARN", "bad-ignore", ctx, m)  # noqa: E731
                if not isinstance(ig, dict):
                    bad("x-lint-ignore must be an object {rule: reason}, not %s" % tn(ig))
                for rule, why in d(ig).items():
                    rule = str(rule)
                    if rule not in RULES:
                        bad("x-lint-ignore names unknown rule %r" % rule)
                    elif not (isinstance(why, str) and why.strip()):
                        bad("x-lint-ignore rule %r needs a non-empty reason string" % rule)
                    elif (id(ig), rule) not in USED:
                        bad("x-lint-ignore rule %r suppressed nothing here (unused); honoured at: %s"
                            % (rule, "nowhere, it cannot be suppressed" if rule in NOSUPPRESS else WHERE.get(rule, "operation or path item")))


def lint(doc, bsec=None):
    """Return (findings, suppressed, operations_checked, {op context: secured}); findings are (level, rule, context, message)."""
    global ROOT, IS31, ANCHORS, USED
    ROOT, USED, ANCHORS = doc, set(), {}
    IS31 = str(d(doc).get("openapi", "")).startswith("3.1")
    if IS31:
        for n, names in dicts(doc):
            if not names and isinstance(n.get("$anchor"), str):
                ANCHORS.setdefault(n["$anchor"], n)
    out, shapes, ids, sec_map, seen, nops = Out(), [], {}, {}, set(), 0
    for path, raw in d(doc.get("paths")).items():
        path, c = str(path), "ANY " + str(path)
        if not isinstance(raw, dict):
            out.add("ERROR", "bad-method", c, "path item must be an object, not %s" % tn(raw))
            continue
        item, ops = path_item(raw), []
        for k, v in item.items():
            if k in METHODS and isinstance(v, dict):
                ops.append((k, v))
            elif k in METHODS:
                out.add("ERROR", "bad-method", c, "operation %r must be an object, not %s: it is not checked" % (k, tn(v)))
            elif k not in PATH_KEYS and not str(k).startswith("x-"):
                out.add("ERROR", "bad-method", c, "path item key %r is not a lowercase HTTP method: whatever it holds is not checked" % str(k))
        if any(VERB.match(s) and s.lower() not in VERB_OK for s in path.split("/") if s and not s.startswith("{")):
            out.add("WARN", "verb-path", c, "path segment starts with a verb; model resources, let the method be the verb",
                    item, *(o for _, o in ops))
        nops += len(ops)
        for m, op in ops:
            check_op(m, path, item, op, doc, out, shapes, ids, bsec or {}, sec_map, seen)
    for name, s in d(d(doc.get("components")).get("schemas")).items():
        walk(s, str(name), out, (s,) if isinstance(s, dict) else (), seen)
    keys = {k for k, _, _ in shapes}
    if len(keys) > 1:  # an operation's error-shape ignore drops its bodies from the comparison
        for _, _, op in shapes:
            ig = reason(op, "error-shape")
            if ig is not None:
                USED.add((id(ig), "error-shape"))
        kept = {k for k, _, op in shapes if reason(op, "error-shape") is None}
        first = {}
        for k, c, _ in shapes:
            first.setdefault(k, c)
        desc = ["%s{%s} (e.g. %s)" % (k[0], ",".join(k[1]), c) for k, c in first.items()]
        fa = " HTTPValidationError is FastAPI's default 422 body." if ("object", ("detail",)) in keys else ""
        if len(kept) > 1:
            out.add("WARN", "error-shape", "document", "%d distinct error bodies (type + required members): %s.%s"
                    % (len(keys), "; ".join(desc[:4]), fa), doc)
        else:
            out.suppressed += 1
    check_refs_and_ignores(doc, out)
    return out.items, out.suppressed, nops, sec_map


class Reject(Exception):
    """The input is rejected on purpose (message in args[0])."""


def read_doc(arg):
    """Return (document, error message)."""
    try:
        raw = sys.stdin.buffer.read() if arg == "-" else open(arg, "rb").read()
    except OSError as e:
        return None, "cannot read %s: %s" % (arg, e)
    try:
        text = raw.decode("utf-16") if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return None, "%s is not UTF-8 or UTF-16 text" % arg
    if not text.strip():
        return None, "%s is empty" % arg

    def pairs(kv):
        o = {}
        for k, v in kv:
            if k in o:
                raise Reject("duplicate JSON key %r: the last value would win silently" % k)
            o[k] = v
        return o
    try:
        return json.loads(text, object_pairs_hook=pairs), ""
    except Reject as e:
        return None, e.args[0]
    except ValueError as e:
        jerr = str(e)
    try:
        import yaml
    except ImportError:
        return None, "input is not valid JSON (%s); PyYAML is not installed (python -I ignores user site-packages), so YAML was not tried" % jerr

    class NoAliases(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                raise Reject("YAML aliases not supported; convert to JSON")
            return super().compose_node(parent, index)
    try:
        return yaml.load(text, NoAliases), ""  # noqa: S506 - SafeLoader subclass
    except Reject as e:
        return None, e.args[0]
    except Exception as e:  # noqa: BLE001 - any parser failure is just "unreadable"
        return None, "input is neither valid JSON (%s) nor valid YAML (%s)" % (jerr, type(e).__name__)


def load_openapi(arg):
    doc, err = read_doc(arg)
    if not err:
        v = d(doc).get("openapi")
        if not isinstance(v, str) or not re.fullmatch(r"3\.[01](\.\d+)?(-[\w.-]+)?", v):
            err = "%s: unsupported or missing `openapi`; need the string 3.0.x or 3.1.x" % arg
    return doc, err


def run(argv):
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        return 0
    strict, spec, base, i = False, None, None, 0
    usage = "usage: openapi_lint.py <spec.json|-> [--strict] [--baseline OLD_SPEC]  (-h for help)"
    while i < len(argv):
        a = argv[i]
        if a == "--strict":
            strict = True
        elif a == "--baseline" and i + 1 < len(argv):
            i += 1
            base = argv[i]
        elif a.startswith("--baseline=") and len(a) > 11:
            base = a[11:]
        elif (a.startswith("-") and a != "-") or spec is not None:
            print(usage, file=sys.stderr)
            return 2
        else:
            spec = a
        i += 1
    if spec is None:
        print(usage, file=sys.stderr)
        return 2
    doc, err = load_openapi(spec)
    if err:
        print(esc(err), file=sys.stderr)
        return 2
    known, covered, bsec = set(), set(), {}
    if base is not None:
        bdoc, err = load_openapi(base)
        if err:
            print(esc("baseline: " + err), file=sys.stderr)
            return 2
        bfind, _, bops, bsec = lint(bdoc)
        if bops == 0:
            print("baseline has no operations under `paths`", file=sys.stderr)
            return 2
        known = {f for f in bfind if f[1] not in NEVER_BASELINED}  # findings are unique, so a set is a multiset
        covered = {f[2] for f in bfind if f[1] == "post-not-retryable"}
    findings, suppressed, nops, _ = lint(doc, bsec)
    shown = []
    for f in findings:
        if f in known:
            continue
        if not (f[1] == "idempotency-optional" and f[2] in covered):
            shown.append(f)
    for level, rule, ctx, msg in shown:
        print(esc("%s %s %s: %s" % (level, rule, ctx, msg)))
    e = sum(1 for f in shown if f[0] == "ERROR")
    w = len(shown) - e
    print("%d errors, %d warnings, %d suppressed, %d baseline; %d operations checked"
          % (e, w, suppressed, len(findings) - len(shown), nops))
    if nops == 0:
        print("no operations found under `paths`: nothing was checked", file=sys.stderr)
        return 2
    return 1 if e or (strict and w) else 0


def main(argv):
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="backslashreplace")
        except Exception:  # noqa: BLE001 - not a text stream: nothing to configure
            pass
    try:
        return run(argv)
    except RecursionError:
        print("document is nested too deeply to lint", file=sys.stderr)
        return 2
    except Exception as e:  # noqa: BLE001 - any bug: one line, exit 2
        print("internal error (%s): the document was not fully checked" % type(e).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
