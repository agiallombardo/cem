#!/usr/bin/env python3
"""Lint an OpenAPI 3.x document for API-design pitfalls.

Usage: python3 -I openapi_lint.py <spec.json|spec.yaml|-> [--strict] [--baseline OLD_SPEC] [-h|--help]
  --strict    any WARN also fails (exit 1)
  --baseline  for LIVE APIs: findings whose (rule, context) also occur in OLD_SPEC are not reported
              (counted as "baseline"), so the gate sees only new findings; never change the wire format to pass.
Input: JSON (BOM/UTF-16 ok), YAML if PyYAML is importable, '-' = stdin. Local $refs only; 'webhooks' is not checked.

Output: one line per finding, `LEVEL rule CONTEXT: message`, then
  `E errors, W warnings, S suppressed, B baseline; N operations checked`.
CONTEXT forms: `METHOD /path` | `METHOD /path param NAME` | `ANY /path` (path item) | `document` |
  `schema NAME.prop` (component) | `schema METHOD /path#requestBody.prop` or `#response 200.prop` (inline schema).
Levels: ERROR breaks clients or hides a hole; WARN is a design smell (fails only with --strict).
Exit: 0 clean | 1 any ERROR (or any WARN with --strict) | 2 unreadable, not OpenAPI 3.x, zero operations,
  bad baseline, usage, or an internal failure (one line on stderr).

Rules (ERROR): no-security unknown-security bad-security no-success-response no-response-schema missing-error
  bare-array money-float duplicate-operation-id unresolved-ref bad-method
Rules (WARN): error-shape list-unbounded list-no-cursor post-not-retryable idempotency-optional no-precondition
  naive-datetime verb-path key-in-query bad-ignore

Suppress with `x-lint-ignore: {"<rule>": "<reason>"}`; a non-empty reason is required, a mistake gives WARN bad-ignore.
  document root     error-shape
  path item         every operation rule (and verb-path)
  operation         every operation rule, error-shape (drops that operation's error shapes), money-float and
                    naive-datetime for its inline schemas
  property          money-float, naive-datetime
  component schema  money-float, naive-datetime for all its properties
FastAPI spellings: operation `@app.post(..., openapi_extra={"x-lint-ignore": {...}})`; property
  `Field(json_schema_extra={"x-lint-ignore": {...}})`; component `model_config = ConfigDict(json_schema_extra={...})`;
  root: set the key on the dict after `spec = app.openapi()` (FastAPI() has no parameter for it).
`x-idempotent: "<reason>"` on an operation (`openapi_extra={"x-idempotent": "..."}`) satisfies post-not-retryable and
  no-precondition: a POST that is safe to repeat, or a state-guarded PUT/PATCH.
"""
import json
import re
import sys
from urllib.parse import unquote

METHODS = ("get", "put", "post", "delete", "patch", "head", "options", "trace")
PATH_KEYS = {"$ref", "summary", "description", "servers", "parameters"}
PROP_RULES = {"money-float", "naive-datetime"}
OP_RULES = PROP_RULES | {"no-security", "unknown-security", "bad-security", "key-in-query", "no-success-response",
                         "no-response-schema", "missing-error", "bare-array", "list-unbounded", "list-no-cursor",
                         "post-not-retryable", "idempotency-optional", "no-precondition", "duplicate-operation-id",
                         "verb-path", "error-shape"}
RULES = OP_RULES | {"unresolved-ref", "bad-method", "bad-ignore"}
HONOURED = {"root": {"error-shape"}, "path": OP_RULES - {"error-shape"}, "op": OP_RULES,
            "prop": PROP_RULES, "comp": PROP_RULES}
LEVEL_NAME = {"root": "document root", "path": "path item", "op": "operation", "prop": "property",
              "comp": "component schema"}
LIST_KEYS = {"items", "data", "results", "records", "edges", "nodes", "values"}
MARKERS = {"next", "nextcursor", "cursor", "hasmore", "total", "totalcount", "nextpagetoken", "nexttoken",
           "nexturl", "nextpage", "endcursor", "pageinfo", "count"}
LIMITS = {"limit", "page_size", "per_page", "pageSize", "perPage", "first", "size", "max_results", "maxResults", "take"}
CURSORS = {"cursor", "page_token", "pageToken", "after", "starting_after", "page", "offset", "skip", "page_number",
           "pageNumber", "next_token", "nextToken", "before", "marker"}
MONEY = {"amount", "price", "balance", "cost", "fee", "subtotal", "total", "tax", "discount"}
VERB_PATH = re.compile(r"^(?i:get|list|create|update|delete|fetch|add|remove)([A-Z_]|-(?!(ons|policies)$)|$)")
VERSION_KEYS = {"version", "etag", "revision", "row_version"}
SCHEME_TYPES = ("apiKey", "http", "oauth2", "openIdConnect", "mutualTLS")
ANNOTATIONS = {"title", "description", "example", "examples", "$comment", "deprecated", "default", "readOnly",
               "writeOnly", "externalDocs", "nullable"}
COMPOSE = ("allOf", "anyOf", "oneOf")
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z0-9]+")
NAIVE = re.compile(r"(_at|[a-z0-9]At)$")
UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
_ROOT, _OUT, _CTX = None, None, "document"


def d(x):
    return x if isinstance(x, dict) else {}


def lst(x):
    return x if isinstance(x, list) else []


def words(s):
    return [w.lower() for w in WORD.findall(str(s))]


def esc(s):
    """Escape control characters and lone surrogates so a name cannot forge output lines."""
    return UNSAFE.sub(lambda m: "\\u%04x" % ord(m.group()), str(s))


def at(ctx):
    global _CTX
    _CTX = ctx


def lookup(ref):
    """Resolve a local JSON pointer ('#/a~1b/%20c'); None if remote, dangling or malformed."""
    if not isinstance(ref, str) or not ref.startswith("#"):
        return None
    if ref != "#" and not ref.startswith("#/"):
        return None
    node = _ROOT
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
    """Follow a $ref chain. None (and an unresolved-ref ERROR) when dangling, remote or cyclic."""
    seen = set()
    while isinstance(node, dict) and "$ref" in node:
        ref = node["$ref"]
        nxt = None if not isinstance(ref, str) or ref in seen else lookup(ref)
        seen.add(ref if isinstance(ref, str) else id(ref))
        if nxt is None:
            if _OUT is not None:
                _OUT.add("ERROR", "unresolved-ref", _CTX,
                         "$ref %s is remote, dangling or cyclic: nothing behind it was checked (bundle the spec)"
                         % repr(str(ref)[:80]))
            return None
        node = nxt
    return node


def parts(s):
    """Every schema dict reachable from s through $ref and allOf/anyOf/oneOf (iterative, cycle-guarded)."""
    out, seen, stack = [], set(), [s]
    while stack:
        n = res(stack.pop())
        if not isinstance(n, dict) or id(n) in seen:
            continue
        seen.add(id(n))
        out.append(n)
        for k in COMPOSE:
            stack.extend(lst(n.get(k)))
    return out


def own_types(n):
    t = n.get("type")
    return {t} if isinstance(t, str) else {x for x in lst(t) if isinstance(x, str)}


def tset(s):
    out = set()
    for n in parts(s):
        out |= own_types(n)
    return out


def leaf_types(s, depth=3):
    """Types through composition, also of array items (so list[float] counts as number)."""
    out, cur = set(), [s]
    for _ in range(depth):
        nxt = []
        for x in cur:
            for n in parts(x):
                t = own_types(n)
                out |= t
                if "array" in t and "items" in n:
                    nxt.append(n["items"])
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
    """(raw schema or None) for each JSON media type of a response/requestBody."""
    for mt, m in d(d(res(resp)).get("content")).items():
        if is_json(mt):
            yield d(res(m)).get("schema")


def schema_state(raw):
    """'empty' (missing, true or {}), 'ok', or 'skip' (dangling ref or junk)."""
    if raw is None:
        return "empty"
    r = res(raw)
    if r is True:
        return "empty"
    if isinstance(r, dict):
        return "empty" if not any(k not in ANNOTATIONS and not str(k).startswith("x-") for k in r) else "ok"
    return "skip"


def mtype(p):
    """Type key of a member: nested named $ref compared by pointer (not expanded), else the type set."""
    while isinstance(p, dict) and len(lst(p.get("allOf"))) == 1 and not ({"type", "properties", "$ref"} & set(p)):
        p = p["allOf"][0]
    if isinstance(p, dict) and isinstance(p.get("$ref"), str):
        return "ref:" + p["$ref"]
    t = set()
    for n in parts(p):
        t |= own_types(n)
    return "/".join(sorted(t)) or "any"


def req_key(raw):
    """Required members (name, type) of an error schema, through $ref/allOf; extension members are ignored."""
    ps = parts(raw)
    props = props_of(ps)
    names = {x for n in ps for x in lst(n.get("required")) if isinstance(x, str)}
    return tuple(sorted((x, mtype(props.get(x))) for x in names))


def describe(key):
    return "{" + ",".join(name for name, _ in key) + "}"


class Out:
    def __init__(self):
        self.items, self.suppressed, self._seen = [], 0, set()

    @staticmethod
    def ignored(node, rule, level):
        r = d(d(node).get("x-lint-ignore")).get(rule)
        return rule in HONOURED[level] and isinstance(r, str) and bool(r.strip())

    def add(self, level, rule, ctx, msg, *nodes):
        """nodes: (node, level) pairs whose x-lint-ignore may suppress this finding."""
        if any(self.ignored(n, rule, lv) for n, lv in nodes):
            self.suppressed += 1
            return
        if (rule, ctx, msg) not in self._seen:
            self._seen.add((rule, ctx, msg))
            self.items.append((level, rule, ctx, msg))

    def bad_ignores(self, node, ctx, level):
        if not isinstance(node, dict) or "x-lint-ignore" not in node:
            return
        ig, valid = node["x-lint-ignore"], ", ".join(sorted(HONOURED[level]))
        bad = lambda m: self.add("WARN", "bad-ignore", ctx, m)  # noqa: E731
        if not isinstance(ig, dict):
            return bad("x-lint-ignore must be an object {rule: reason}; valid rules on a %s: %s" % (LEVEL_NAME[level], valid))
        for rule, reason in ig.items():
            if rule not in RULES:
                bad("x-lint-ignore names unknown rule %r; valid on a %s: %s" % (str(rule), LEVEL_NAME[level], valid))
            elif rule not in HONOURED[level]:
                bad("x-lint-ignore rule %r is not honoured on a %s; valid here: %s" % (str(rule), LEVEL_NAME[level], valid))
            elif not (isinstance(reason, str) and reason.strip()):
                bad("x-lint-ignore rule %r needs a non-empty reason string" % str(rule))


def money_name(name):
    forms = set()
    for w in words(name):
        forms |= {w, w[:-1] if w.endswith("s") else w, w[:-2] if w.endswith("es") else w}
    return bool(MONEY & forms)


def check_prop(name, p, ctx, out, nodes):
    if "number" in leaf_types(p) and money_name(name):
        out.add("ERROR", "money-float", ctx, "monetary value is a float; use integer minor units or a decimal string", *nodes)
    if NAIVE.search(name):
        ps = parts(p)
        split = any(n.get("format") == "date-time" and "string" not in own_types(n) for n in ps)
        if not split and any("string" in own_types(n) and n.get("format") != "date-time" for n in ps):
            out.add("WARN", "naive-datetime", ctx, "timestamp string lacks format: date-time (use RFC 3339 with offset)", *nodes)


def walk(node, loc, out, nodes=()):
    """Property rules over an inline schema tree (iterative; does not follow $ref: components are walked directly)."""
    stack, seen = [(node, loc)], set()
    while stack:
        n, here = stack.pop()
        if not isinstance(n, dict) or "$ref" in n or id(n) in seen:
            continue
        seen.add(id(n))
        for name, p in d(n.get("properties")).items():
            name, ploc = str(name), "%s.%s" % (here, name)
            if isinstance(p, dict):
                out.bad_ignores(p, "schema " + ploc, "prop")
                check_prop(name, p, "schema " + ploc, out, nodes + ((p, "prop"),))
            stack.append((p, ploc))
        stack.append((n.get("items"), here + "[]"))
        stack.append((n.get("additionalProperties"), here + ".*"))
        for k in COMPOSE:
            stack.extend((m, here) for m in lst(n.get(k)))


def merged_params(item, op):
    m = {}
    for src in (item, op):
        for p in lst(src.get("parameters")):
            p = d(res(p))
            if isinstance(p.get("name"), str) and isinstance(p.get("in"), str):
                m[(p["in"], p["name"].lower() if p["in"] == "header" else p["name"])] = p
    return list(m.values())


def has_code(codes, prefix, *exact):
    return any(c in ("DEFAULT", prefix + "XX") or c in exact for c in codes)


def ends_in_param(path):
    return re.search(r"\{[^}]+\}$", path) is not None


def is_list(s, path):
    ps = parts(s)
    if any("array" in own_types(n) for n in ps):
        return not ends_in_param(path)
    props = props_of(ps)
    arrays = [k for k, v in props.items() if "array" in tset(v)]
    marker = any(re.sub(r"[_-]", "", k).lower() in MARKERS for k in props)
    if ends_in_param(path) and not marker:
        return False
    return any(k in LIST_KEYS for k in arrays) or (len(arrays) == 1 and marker)


def bounded(schema):
    for n in parts(schema):
        for k in ("maximum", "exclusiveMaximum"):
            v = n.get(k)
            if v is not None and v is not False and v is not True:
                return True
        if n.get("enum"):
            return True
    return False


def check_op(method, path, item, op, doc, out, shapes, ids, memo):
    ctx = "%s %s" % (method.upper(), path)
    at(ctx)
    out.bad_ignores(op, ctx, "op")
    nodes = ((op, "op"), (item, "path"))
    add = lambda lvl, rule, msg, c=ctx: out.add(lvl, rule, c, msg, *nodes)  # noqa: E731
    params = merged_params(item, op)
    qnames = {p["name"] for p in params if p["in"] == "query"}
    hdrs = {p["name"].lower(): p for p in params if p["in"] == "header"}
    schemes = d(d(doc.get("components")).get("securitySchemes"))

    for p in params:
        if "number" in leaf_types(p.get("schema")) and money_name(p["name"]):
            add("ERROR", "money-float", "monetary parameter is a float; use integer minor units or a decimal string",
                "%s param %s" % (ctx, p["name"]))

    sec = op["security"] if op.get("security") is not None else doc.get("security")
    secured = False
    if sec is None:
        add("ERROR", "no-security", "no effective security: add `security` or an explicit `security: []` for public")
    elif not isinstance(sec, list):
        add("ERROR", "bad-security", "security must be a list of requirement objects")
    else:
        for r in sec:
            if not isinstance(r, dict):
                add("ERROR", "bad-security", "security requirement %s is not an object" % repr(str(r)[:40]))
                continue
            for name in r:
                if name not in schemes:
                    add("ERROR", "unknown-security", "security scheme %r is not in components.securitySchemes" % str(name))
                    continue
                sc = d(res(schemes[name]))
                if sc.get("type") not in SCHEME_TYPES:
                    add("ERROR", "bad-security", "security scheme %r must be an object with type %s" % (str(name), "|".join(SCHEME_TYPES)))
                elif sc["type"] == "apiKey" and sc.get("in") == "query":
                    add("WARN", "key-in-query", "API key scheme %r travels in the URL (logged, cached); use a header" % str(name))
        secured = bool(sec) and not any(r == {} for r in sec)

    resps = {str(k).strip().upper(): v for k, v in d(op.get("responses")).items()}
    ok = [c for c in resps if re.fullmatch(r"[23](\d\d|XX)", c)]
    if not ok and "DEFAULT" not in resps:
        add("ERROR", "no-success-response", "no 2xx/3xx response documented")
    get_schemas = []
    for c in ok:
        rr = res(resps[c])
        if rr is None or not c.startswith("2") or c in ("204", "205") or method == "head":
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

    if secured and not has_code(resps, "4", "401"):
        add("ERROR", "missing-error", "secured operation documents no 401")
    if (any(p["in"] == "path" for p in params) or re.search(r"\{[^}]+\}", path)) and not has_code(resps, "4", "404"):
        add("ERROR", "missing-error", "operation has path parameters but documents no 404")
    if op.get("requestBody") is not None and not has_code(resps, "4", "400", "422"):
        add("ERROR", "missing-error", "operation has a requestBody but documents neither 400 nor 422")

    for c, r in resps.items():
        if re.fullmatch(r"[45]\d\d|[45]XX|DEFAULT", c):
            for raw in json_schemas(r):
                if schema_state(raw) != "ok":
                    continue
                if out.ignored(op, "error-shape", "op"):
                    out.suppressed += 1
                    continue
                key = memo.setdefault(id(raw), req_key(raw))
                ref = d(raw).get("$ref")
                shapes.setdefault(key, (describe(key), ctx, ref.rsplit("/", 1)[-1] if isinstance(ref, str) else ""))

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
    x = op.get("x-idempotent")
    reason = isinstance(x, str) and bool(x.strip())
    if method == "post":
        if "idempotency-key" not in hdrs:
            if not reason:
                add("WARN", "post-not-retryable", "POST has no Idempotency-Key header and no x-idempotent reason")
        elif hdrs["idempotency-key"].get("required") is not True and not reason:
            add("WARN", "idempotency-optional", "Idempotency-Key is optional: the client that omits it double-charges (live API: evolution.md)")
    if method in ("put", "patch") and "if-match" not in hdrs and not reason:
        props = set()
        for s in json_schemas(op.get("requestBody")):
            props |= set(props_of(parts(s)))
        if not VERSION_KEYS & props:
            add("WARN", "no-precondition", "no If-Match header and no version/etag/revision/row_version body property")

    oid = op.get("operationId")
    if isinstance(oid, str):
        if oid in ids:
            add("ERROR", "duplicate-operation-id", "operationId %r also used by %s" % (oid, ids[oid]))
        ids.setdefault(oid, ctx)
    for where, node in [("requestBody", op.get("requestBody"))] + [("response " + c, r) for c, r in resps.items()]:
        for mt, m in d(d(res(node)).get("content")).items():
            walk(d(res(m)).get("schema"), "%s %s#%s" % (method.upper(), path, where), out, nodes)


def path_item(raw):
    """A path item with its $ref (if any) merged under the sibling keys."""
    if not isinstance(raw, dict):
        return {}
    base = d(res(raw)) if "$ref" in raw else {}
    return {**base, **{k: v for k, v in raw.items() if k != "$ref"}}


def lint(doc):
    """Return (findings, suppressed_count, operations_checked); findings are (level, rule, context, message)."""
    global _ROOT, _OUT
    _ROOT, out, shapes, ids, memo, nops = doc, Out(), {}, {}, {}, 0
    _OUT = out
    try:
        at("document")
        out.bad_ignores(doc, "document", "root")
        for path, raw in d(doc.get("paths")).items():
            path = str(path)
            at("ANY " + path)
            item = path_item(raw)
            out.bad_ignores(item, "ANY " + path, "path")
            ops = [(m, item[m]) for m in METHODS if isinstance(item.get(m), dict)]
            for k in item:
                if isinstance(k, str) and k not in METHODS and k not in PATH_KEYS and not k.startswith("x-") \
                        and (k.lower() in METHODS or re.fullmatch(r"[A-Z]{3,8}", k)):
                    out.add("ERROR", "bad-method", "ANY " + path, "path item key %r is not a lowercase HTTP method; its operation is not checked" % k)
            if any(VERB_PATH.match(x) for x in path.split("/") if x and not x.startswith("{")):
                msg = "path segment starts with a verb; model resources, let the method be the verb"
                if out.ignored(item, "verb-path", "path") or (ops and all(out.ignored(o, "verb-path", "op") for _, o in ops)):
                    out.suppressed += 1
                else:
                    out.add("WARN", "verb-path", "ANY " + path, msg)
            nops += len(ops)
            for m, op in ops:
                check_op(m, path, item, op, doc, out, shapes, ids, memo)
        for name, s in d(d(doc.get("components")).get("schemas")).items():
            at("schema " + str(name))
            out.bad_ignores(s, "schema " + str(name), "comp")
            walk(s, str(name), out, ((s, "comp"),))
        if len(shapes) > 1:
            at("document")
            parts_ = ["%s (e.g. %s)" % (v[0], v[1]) for v in list(shapes.values())[:4]]
            fa = " HTTPValidationError is FastAPI's default error body." if any(v[2] == "HTTPValidationError" for v in shapes.values()) else ""
            out.add("WARN", "error-shape", "document", "%d distinct required-member sets across error responses: %s.%s"
                    % (len(shapes), "; ".join(parts_), fa), (doc, "root"))
    finally:
        _OUT = None
    return out.items, out.suppressed, nops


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
    try:
        return json.loads(text), ""
    except ValueError as e:
        jerr = str(e)
    try:
        import yaml
    except ImportError:
        return None, "input is not valid JSON (%s); PyYAML is not installed (python -I ignores user site-packages), so YAML was not tried" % jerr
    try:
        return yaml.safe_load(text), ""
    except Exception as e:  # noqa: BLE001 - any parser failure is just "unreadable"
        return None, "input is neither valid JSON (%s) nor valid YAML (%s)" % (jerr, type(e).__name__)


def load_openapi(arg):
    doc, err = read_doc(arg)
    if not err and (not isinstance(doc, dict) or not str(doc.get("openapi", "")).startswith("3.")):
        err = "%s is not an OpenAPI 3.x document (missing `openapi: 3.x`)" % arg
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
    bdoc = None
    if base is not None:
        bdoc, err = load_openapi(base)
        if err:
            print(esc("baseline: " + err), file=sys.stderr)
            return 2
    findings, suppressed, nops = lint(doc)
    known = set()
    if bdoc is not None:
        known = {(f[1], f[2]) for f in lint(bdoc)[0]}
    shown = [f for f in findings if (f[1], f[2]) not in known]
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
    except Exception as e:  # noqa: BLE001 - RecursionError, MemoryError-like or any bug: one line, exit 2
        print("internal error (%s): the document was not fully checked" % type(e).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
