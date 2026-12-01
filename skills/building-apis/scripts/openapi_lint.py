#!/usr/bin/env python3
"""Lint an OpenAPI 3.0 or 3.1 document for structural API-design pitfalls (deterministic rules only).

Usage: python3 -I openapi_lint.py <spec.json|spec.yaml|-> [--strict] [-h|--help]
  --strict  any WARN also fails (exit 1)
Input: JSON (BOM/UTF-16 ok) or YAML if PyYAML is importable ('-' = stdin). Duplicate keys and YAML aliases are rejected. Local
  $refs only. `webhooks` and `callbacks` are not checked. Live API: lint the spec, record legacy findings with x-lint-ignore.
Output: `LEVEL rule CONTEXT: message` per finding, then `E errors, W warnings, S suppressed; N operations checked`. Exit: 0 clean |
  1 any ERROR (or WARN with --strict) | 2 unreadable or unsupported input, zero operations, usage, closed stdout, internal failure.

ERROR: no-security unknown-security bad-security no-success-response no-response-schema missing-error bare-array
  duplicate-operation-id unresolved-ref bad-method
WARN: key-in-query post-not-retryable idempotency-optional no-precondition bad-ignore
NOT checked, so a clean lint proves nothing about them (prove them by tests, SKILL.md section 7): money types, list bounds and
cursors, error-shape uniformity, aware times.
unresolved-ref fails closed: every reachable $ref (also one that resolves into an x-* or other unscanned place) must be local
and resolve; a $ref inside a content/responses/... name map, or to a non-object where an object is needed, is an error. `x-*` keys are
extensions only in `paths`, an operation's `responses` and `components`; in every other name map (headers, content, schemes...) they are names.
bad-method: an unknown path-item key, an operation carrying $ref, or an operation, parameter, requestBody, scheme or
`parameters` that is not an object (list).

Suppress with `x-lint-ignore: {"<rule>": "<reason>"}` on the operation or path item (any operation rule), on the response or
security scheme it concerns, or at the document root (duplicate-operation-id). unresolved-ref, bad-method and bad-ignore cannot be
suppressed; a malformed, unknown, reasonless or unused ignore is WARN bad-ignore. Excuses: `x-idempotent: "<reason>"` on a POST
(repeat-safe) covers post-not-retryable and idempotency-optional; `x-concurrency: "<reason>"` on a PUT/PATCH (state-guarded or
last write wins) covers no-precondition.
"""
import argparse, json, os, re, sys  # noqa: E401
from urllib.parse import unquote

METHODS = ("get", "put", "post", "delete", "patch", "head", "options", "trace")
PATH_KEYS = {"summary", "description", "servers", "parameters"}
E, W = "ERROR", "WARN"
NOSUPPRESS = {"unresolved-ref", "bad-method", "bad-ignore"}
RULES = NOSUPPRESS | {"no-security", "unknown-security", "bad-security", "key-in-query", "no-success-response", "no-response-schema", "missing-error",
                      "bare-array", "post-not-retryable", "idempotency-optional", "no-precondition", "duplicate-operation-id"}
DATA = {"example", "default", "enum", "const"}  # values that are data, not schema
NAMEMAPS = {"properties", "patternProperties", "$defs", "definitions", "responses", "headers", "content", "links", "encoding", "paths", "components"}
PROPS = {"properties", "patternProperties", "$defs", "definitions", "schemas"}  # name maps whose values are schemas: a `$ref` key is a name there
VERSION_KEYS = {"version", "etag", "revision", "row_version"}
SCHEME_NEEDS = {"apiKey": ("in", "name"), "http": ("scheme",), "oauth2": ("flows",), "openIdConnect": ("openIdConnectUrl",), "mutualTLS": ()}
ANNOTATIONS = {"title", "description", "example", "examples", "default", "deprecated", "$comment", "nullable", "readOnly", "writeOnly", "externalDocs", "xml", "$anchor", "$id", "$schema", "$defs", "definitions"}
COMPOSE = ("allOf", "anyOf", "oneOf")
UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
MISSING = object()
ROOT, ANCHORS, USED, RES, ARR, STATE, V31 = None, {}, set(), {}, {}, {}, False

d = lambda x: x if isinstance(x, dict) else {}  # noqa: E731
lst = lambda x: x if isinstance(x, list) else []  # noqa: E731
tn = lambda x: type(x).__name__  # noqa: E731
esc = lambda s: UNSAFE.sub(lambda m: "\\u%04x" % ord(m.group()), str(s))  # noqa: E731 - a name cannot forge output lines

def lookup(ref):  # Resolve a local JSON pointer ('#/a~1b/%20c') or, in 3.1, an $anchor ('#name'); MISSING otherwise.
    if not isinstance(ref, str) or not ref.startswith("#"): return MISSING  # noqa: E701
    if ref[1:2] not in ("", "/"): return ANCHORS.get(ref[1:], MISSING)  # noqa: E701
    node = ROOT
    for part in ([] if ref == "#" else ref[2:].split("/")):
        part = unquote(part).replace("~1", "/").replace("~0", "~")
        if isinstance(node, dict): node = node.get(part, MISSING)  # noqa: E701
        elif isinstance(node, list) and part.isascii() and part.isdigit() and len(part) < 9 and int(part) < len(node): node = node[int(part)]  # noqa: E701
        else: return MISSING  # noqa: E701
    return node
def res(node):  # Follow a pure $ref chain to its end (memoised by id); MISSING when it is dangling, remote, non-string or cyclic.
    chain, seen = [], set()
    while isinstance(node, dict) and "$ref" in node:
        if id(node) in RES: node = RES[id(node)]; break  # noqa: E701,E702
        if id(node) in seen or not isinstance(node["$ref"], str): node = MISSING; break  # noqa: E701,E702
        seen.add(id(node)); chain.append(node)  # noqa: E702
        node = lookup(node["$ref"])
    RES.update((id(c), node) for c in chain)
    return node

def reach(s):  # s and every schema reachable through $ref/allOf/anyOf/oneOf, once each (visited set).
    seen, todo = set(), [s]
    while todo:
        x = todo.pop()
        if isinstance(x, dict) and id(x) not in seen:
            seen.add(id(x))
            pure = "$ref" in x and not V31  # in 3.0 the siblings of a $ref are ignored
            if not pure: yield x  # noqa: E701
            todo += ([lookup(x["$ref"])] if isinstance(x.get("$ref"), str) else []) + ([] if pure else [b for k in COMPOSE for b in lst(x.get(k))])
def is_array(s):  # cached per schema; a lone $ref (any $ref in 3.0) is its target: one hop, so the siblings of later hops still count
    t = lookup(s["$ref"]) if isinstance(s, dict) and "$ref" in s and (not V31 or len(s) == 1) else s
    if id(t) not in ARR: ARR[id(t)] = t is not MISSING and any(x.get("type") == "array" or (isinstance(x.get("type"), list) and "array" in x["type"]) for x in reach(t))  # noqa: E701
    return ARR[id(t)]
def dangling(r, ctx, n):  # Report a $ref that does not resolve, once per node (the point of use and `scan` may both see it).
    if id(n) not in r.dang:
        r.dang.add(id(n))
        r.add(E, "unresolved-ref", ctx, "$ref %s is dangling, remote, cyclic or not a string: nothing behind it was checked (bundle the spec)"
              % (repr(n["$ref"][:80]) if isinstance(n["$ref"], str) else tn(n["$ref"])))
def media_schemas(resp, r, ctx):  # The schema of each JSON media type (None when absent); False for a media type that is not an object.
    for mt, m in d(resp.get("content")).items():
        mt = str(mt).split(";")[0].strip().lower()
        if mt in ("application/json", "*/*", "application/*") or mt.endswith("+json"):
            x = res(m)
            if x is MISSING: dangling(r, ctx, m)  # noqa: E701
            else: yield x.get("schema") if isinstance(x, dict) else False  # noqa: E701

def schema_state(raw):  # 'bad' (false, a string...), 'ok' (something constrains it), 'skip' (dangling ref) or 'empty'; only the top, $ref hops and allOf can be bad.
    if raw is None: return "empty"  # noqa: E701
    top = lookup(raw["$ref"]) if isinstance(raw, dict) and "$ref" in raw and (not V31 or len(raw) == 1) else raw  # a lone $ref is its target
    if id(top) not in STATE:
        seen, todo, flags = set(), [(top, 1)], set()  # (schema, strict: reached over $ref/allOf only)
        while todo:  # every schema reached over $ref/allOf/anyOf/oneOf must hold only annotations, $ref and composition (3.0: a $ref hides its siblings)
            x, strict = todo.pop()
            if x is MISSING: flags.add("skip")  # noqa: E701
            elif not isinstance(x, dict) and x is not True: flags.add("bad" if strict else "")  # noqa: E701
            elif isinstance(x, dict) and (id(x), strict) not in seen:
                seen.add((id(x), strict))
                if "$ref" in x: todo.append((lookup(x["$ref"]), strict)); flags.add("skip") if res(x) is MISSING else 0  # noqa: E701,E702
                if "$ref" in x and not V31: continue  # noqa: E701
                if not all(k in ANNOTATIONS or k == "$ref" or str(k).startswith("x-") or (k in COMPOSE and isinstance(x[k], list)) for k in x): flags.add("ok")  # noqa: E701
                todo += [(b, strict and k == "allOf") for k in COMPOSE for b in lst(x.get(k))]
        STATE[id(top)] = next((f for f in ("bad", "ok", "skip") if f in flags), "empty")
    return STATE[id(top)]
def reason(node, rule):  # The x-lint-ignore object of node when it validly ignores rule, else None.
    ig = d(node).get("x-lint-ignore")
    return ig if isinstance(d(ig).get(rule), str) and d(ig)[rule].strip() else None

class Run:
    def __init__(self): self.items, self.sup, self.shown, self.ids, self.dang = [], set(), set(), {}, set()  # noqa: E701
    def add(self, level, rule, ctx, msg, *nodes, extra=""):
        """nodes: the dicts whose x-lint-ignore may suppress this finding."""
        hit = [ig for ig in (reason(n, rule) for n in nodes) if ig is not None]
        USED.update((id(ig), rule) for ig in hit)
        k = (rule, ctx, msg)
        if hit: self.sup.add(k)  # noqa: E701
        elif k not in self.shown:  # the same finding reached through a branch that ignores nothing is still shown
            self.shown.add(k)
            self.items.append((level, rule, ctx, msg, extra))
def getobj(node, r, ctx, what, rule="bad-method"):  # The object behind node (and its $refs), or None after reporting. A dangling chain is reported by `scan`.
    x = res(node)
    if x is MISSING: dangling(r, ctx, node)  # noqa: E701
    elif not isinstance(x, dict):
        isref = isinstance(node, dict)
        r.add(E, "unresolved-ref" if isref else rule, ctx, "%s is %s, not an object%s" % (what, tn(x), ": its $ref target" if isref else ""))
    return x if isinstance(x, dict) else None
def merged_params(item, op, r, ctx):
    ps = []
    for src in (item, op):
        if src.get("parameters") is not None and not isinstance(src["parameters"], list): r.add(E, "bad-method", ctx, "parameters must be a list, not %s" % tn(src["parameters"]))  # noqa: E701
        ps += [getobj(p, r, ctx, "parameter") for p in lst(src.get("parameters"))]
    return list({(p["in"], p["name"].lower() if p["in"] == "header" else p["name"]): p for p in ps
                 if p and isinstance(p.get("name"), str) and isinstance(p.get("in"), str)}.values())
def scheme_problem(sc):
    t = sc.get("type")
    if not isinstance(t, str) or t not in SCHEME_NEEDS:
        return "type must be one of %s" % "|".join(SCHEME_NEEDS)
    for k in SCHEME_NEEDS[t]:
        if not (isinstance(sc.get(k), dict) if k == "flows" else isinstance(sc.get(k), str) and sc[k]):
            return "%s scheme needs %s%s" % (t, k, " (an object, may be empty)" if k == "flows" else "")
    return "apiKey `in` must be header, query or cookie" if t == "apiKey" and sc["in"] not in ("header", "query", "cookie") else ""
def check_security(sec, schemes, r, ctx, add):
    if sec is None: add(E, "no-security", "no effective security: add `security` or an explicit `security: []` for public")  # noqa: E701
    elif not isinstance(sec, list): add(E, "bad-security", "security must be a list of requirement objects, not %s" % tn(sec))  # noqa: E701
    for req in lst(sec):
        if not isinstance(req, dict): add(E, "bad-security", "security requirement must be an object, not %s" % tn(req))  # noqa: E701
        for name, scopes in d(req).items():
            name = str(name)
            if not isinstance(scopes, list): add(E, "bad-security", "security requirement %r: scopes must be a list, not %s" % (name, tn(scopes)))  # noqa: E701
            sc = getobj(schemes[name], r, "components/securitySchemes/" + name, "security scheme %r" % name) if name in schemes else None
            bad = scheme_problem(sc) if sc is not None else None
            if name not in schemes: add(E, "unknown-security", "security scheme %r is not in components.securitySchemes" % name)  # noqa: E701
            elif bad: add(E, "bad-security", "security scheme %r is invalid: %s" % (name, bad), sc, schemes[name])  # noqa: E701
            elif bad is not None and sc["type"] == "apiKey" and sc["in"] == "query":
                add(W, "key-in-query", "API key scheme %r travels in the URL (logged, cached); use a header" % name, sc, schemes[name])

def check_op(method, path, item, op, doc, r):
    ctx = "%s %s" % (method.upper(), path)
    add = lambda lvl, rule, msg, *more: r.add(lvl, rule, ctx, msg, op, item, *more)  # noqa: E731
    params = merged_params(item, op, r, ctx)
    hdrs = {p["name"].lower(): p for p in params if p["in"] == "header"}
    sec = doc.get("security") if op.get("security") is None else op["security"]
    secured = isinstance(sec, list) and bool(sec) and not any(x == {} for x in sec)
    check_security(sec, d(d(doc.get("components")).get("securitySchemes")), r, ctx, add)
    resps = {str(k).strip().upper(): v for k, v in d(op.get("responses")).items() if not str(k).lower().startswith("x-")}
    ok = [c for c in resps if re.fullmatch(r"[23](\d\d|XX)", c)] or (["DEFAULT"] if "DEFAULT" in resps else [])  # default alone = success
    errs = [c for c in resps if c not in ok]
    if not ok: add(E, "no-success-response", "no 2xx/3xx response (or `default`) documented")  # noqa: E701
    for c, v in resps.items():
        rr = getobj(v, r, ctx, "response " + c, "no-response-schema")
        if rr is None: continue  # noqa: E701
        success = c in ok and c[0] != "3" and c not in ("204", "205") and method != "head"
        located = c in ("201", "202") and any(str(h).lower() == "location" and isinstance(hv, dict) for h, hv in d(rr.get("headers")).items())
        if success and not located and not (isinstance(rr.get("content"), dict) and rr["content"]): add(E, "no-response-schema", "response %s has no content" % c, rr, v)  # noqa: E701
        for s in media_schemas(rr, r, ctx):
            st = schema_state(s)
            if st == "bad":
                add(E, "no-response-schema", "response %s media type or schema is not an object or true" % c, rr, v)
            elif st == "empty" and success:
                add(E, "no-response-schema", "response %s JSON media type has no schema" % c, rr, v)
            elif st == "ok" and success and method == "get" and is_array(s):
                add(E, "bare-array", "top-level array response cannot grow; wrap in an object")
    has_code = lambda *exact: any(c in ("DEFAULT", "4XX") or c in exact for c in errs)  # noqa: E731
    if secured and not has_code("401"): add(E, "missing-error", "secured operation documents no 401")  # noqa: E701
    if (any(p["in"] == "path" for p in params) or re.search(r"\{[^{}]+\}", path)) and not has_code("404"): add(E, "missing-error", "operation has path parameters but documents no 404")  # noqa: E701
    rb = getobj(op["requestBody"], r, ctx, "requestBody") if op.get("requestBody") is not None else None
    if op.get("requestBody") is not None and not has_code("400", "422"): add(E, "missing-error", "operation has a requestBody but documents neither 400 nor 422")  # noqa: E701
    excuse = lambda k: isinstance(op.get(k), str) and op[k].strip()  # noqa: E731
    if method == "post":
        key = hdrs.get("idempotency-key")
        if not excuse("x-idempotent") and key is None: add(W, "post-not-retryable", "POST has no Idempotency-Key header and no x-idempotent reason")  # noqa: E701
        elif not excuse("x-idempotent") and key.get("required") is not True: add(W, "idempotency-optional", "Idempotency-Key is optional: the client that omits it double-charges (live API: evolution.md)")  # noqa: E701
    if method in ("put", "patch") and "if-match" not in hdrs and not excuse("x-concurrency"):
        if not VERSION_KEYS & {k for s in media_schemas(rb or {}, r, ctx) for x in reach(s) for k in d(x.get("properties"))}:
            add(W, "no-precondition", "no If-Match header, no version/etag/revision/row_version body property and no x-concurrency reason")
    if isinstance(op.get("operationId"), str):
        r.ids.setdefault(op["operationId"], []).append(ctx)
def path_item(raw, r, ctx):  # A path item with the siblings of every $ref hop merged (the outer wins); None when it is not an object.
    item, node, seen, last = {}, raw, set(), raw
    while True:
        if not isinstance(node, dict):
            if node is MISSING: dangling(r, ctx, last)  # noqa: E701
            else: r.add(E, "bad-method" if node is raw else "unresolved-ref", ctx, "path item is %s, not an object" % tn(node))  # noqa: E701
            return None
        item.update({k: v for k, v in node.items() if k != "$ref" and k not in item})
        if "$ref" not in node: return item  # noqa: E701
        if not isinstance(node["$ref"], str) or id(node) in seen: return dangling(r, ctx, node)  # noqa: E701
        seen.add(id(node)); last = node  # noqa: E702
        node = lookup(node["$ref"])

def scan(doc, r):
    """Every reachable $ref must resolve (data positions, x-*, webhooks and callbacks are not walked, but a $ref that resolves into
    such a place makes the target walked too). Returns the (context, x-lint-ignore) pairs found."""
    found, seen, todo = [], {}, [("document", doc, None)]  # (context, node, name of the map whose keys are names, or None)
    while todo:
        ctx, n, names = todo.pop()
        if isinstance(n, list):
            todo += [(ctx, v, None) for v in n]
        if not isinstance(n, dict) or id(n) in seen:
            continue
        seen[id(n)] = n  # keeps the filtered copies alive: a freed id must not be reused
        if names is None:
            if "x-lint-ignore" in n: found.append((ctx, n["x-lint-ignore"]))  # noqa: E701
            if "$ref" in n and (not isinstance(n["$ref"], str) or res(n) is MISSING): dangling(r, ctx, n)  # noqa: E701
            elif "$ref" in n: todo.append((n["$ref"], lookup(n["$ref"]), None))  # noqa: E701
        for k, v in n.items():
            k = str(k)
            sub = k if ctx == "document" else k.upper() + ctx[3:] if ctx[:4] == "ANY " and k in METHODS else ctx  # keeps the method
            if names is None:
                if k.startswith("x-") or k in DATA or k in ("webhooks", "callbacks") or (k == "parameters" and isinstance(v, dict) and ("operationId" in n or "operationRef" in n)):  # a Link's are data
                    continue
                if k == "examples":  # a map of Example Objects (their `value` is data); in 3.1 schemas a list of data
                    todo += [(ctx, {a: b for a, b in e.items() if a not in ("value", "externalValue")}, None) for e in d(v).values() if isinstance(e, dict)]
                    continue
                todo.append((sub, v, k if k in NAMEMAPS and isinstance(v, dict) else None))
                continue
            if names not in PROPS and k == "$ref" and isinstance(v, str):
                r.add(E, "unresolved-ref", ctx, "a $ref string directly inside the %s map: it is a name there, so nothing behind it was checked" % names)
            ext = names in ("paths", "components") or (names == "responses" and ctx != "components/responses")  # where x-* is an extension
            if names not in PROPS and (ext and k.startswith("x-") or k == "$ref") or (names == "components" and k == "callbacks"):
                continue
            if names in ("examples", "links") and isinstance(v, dict): v = {a: b for a, b in v.items() if a not in (("value", "externalValue") if names == "examples" else ("parameters",))}  # a Link's are data  # noqa: E701
            sub = "ANY " + k if names == "paths" else "components/" + k if names == "components" else ctx + "/" + k
            todo.append((sub, v, k if names == "components" and isinstance(v, dict) else None))
    return found
def check_ignores(found, r):
    for ctx, ig in found:
        probs = [] if isinstance(ig, dict) else ["x-lint-ignore must be an object {rule: reason}, not %s" % tn(ig)]
        for rule, why in d(ig).items():
            rule = str(rule)
            if rule not in RULES: probs.append("x-lint-ignore names unknown rule %r" % rule)  # noqa: E701
            elif not (isinstance(why, str) and why.strip()): probs.append("x-lint-ignore rule %r needs a non-empty reason string" % rule)  # noqa: E701
            elif (id(ig), rule) not in USED: probs.append("x-lint-ignore rule %r suppressed nothing here (unused)%s" % (rule, "; it cannot be suppressed" if rule in NOSUPPRESS else ""))  # noqa: E701
        for m in probs: r.add(W, "bad-ignore", ctx, m)  # noqa: E701

def lint(doc):
    """(findings, suppressed count, operations); a finding is (level, rule, context, message, extra)."""
    global ROOT, ANCHORS, USED, RES, ARR, STATE, V31
    ROOT, USED, ANCHORS, RES, ARR, STATE = doc, set(), {}, {}, {}, {}
    V31 = str(d(doc).get("openapi", "")).startswith("3.1")
    todo = [(doc, None)] if V31 else []  # (node, name of the map whose keys are names, as in `scan`)
    while todo:  # document order, first anchor wins; data and extensions are not schemas
        n, names = todo.pop()
        if isinstance(n, dict) and names is None and isinstance(n.get("$anchor"), str): ANCHORS.setdefault(n["$anchor"], n)  # noqa: E701
        todo += reversed([(v, k if (names is None and k in NAMEMAPS or names == "components") and isinstance(v, dict) else None) for k, v in d(n).items()
                          if not (names is None and (k in DATA or k == "examples") or names == "components" and k == "examples" or names in (None, "paths", "components") and str(k).startswith("x-"))] + [(v, None) for v in lst(n)])
    r, nops = Run(), 0
    for path, raw in d(doc.get("paths")).items():
        path, c = str(path), "ANY " + str(path)
        item = {} if path.startswith("x-") else path_item(raw, r, c)
        for k, v in (item or {}).items():
            if k in METHODS and not isinstance(v, dict): r.add(E, "bad-method", c, "operation %r is %s, not an object" % (k, tn(v)))  # noqa: E701
            elif k in METHODS:
                if "$ref" in v: r.add(E, "bad-method", c, "operation %r carries $ref: OpenAPI has none there and generators ignore it" % k)  # noqa: E701
                nops += 1
                check_op(k, path, item, v, doc, r)
            elif k not in PATH_KEYS and not str(k).startswith("x-"):
                r.add(E, "bad-method", c, "path item key %r is not a lowercase HTTP method: whatever it holds is not checked" % str(k))
    found = scan(doc, r)
    for oid, cs in r.ids.items():  # one finding per id, at the root: stable when operations are added or reordered
        if len(cs) > 1: r.add(E, "duplicate-operation-id", "document", "operationId %r is not unique" % oid, doc, extra=" (%s)" % ", ".join(cs[:3]))  # noqa: E701
    check_ignores(found, r)
    return r.items, len(r.sup - r.shown), nops

class Reject(Exception): pass  # noqa: E701 - the input is rejected on purpose (message in args[0])
def pairs(kv, kind):  # a mapping from key/value pairs; a duplicate key is rejected, not last-wins
    o = {}
    for k, v in kv:
        if k in o:
            raise Reject("duplicate %s key %r: the last value would win silently" % (kind, k))
        o[k] = v
    return o

def read_doc(arg):  # Return (document, error message).
    try:
        raw = sys.stdin.buffer.read() if arg == "-" else open(arg, "rb").read()
        text = raw.decode("utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig")
    except (OSError, UnicodeDecodeError) as e:
        return None, "cannot read %s as UTF-8 or UTF-16 text: %s" % (arg, type(e).__name__)
    try:
        return json.loads(text, object_pairs_hook=lambda kv: pairs(kv, "JSON")), ""
    except Reject as e:
        return None, e.args[0]
    except ValueError as e:
        jerr = str(e)
    try:
        import yaml
    except ImportError:
        return None, "input is not valid JSON (%s); PyYAML is not installed (python -I ignores user site-packages), so YAML was not tried" % jerr
    class Strict(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                raise Reject("YAML aliases not supported; convert to JSON")
            return super().compose_node(parent, index)
        def construct_mapping(self, node, deep=False):
            self.flatten_mapping(node)  # `401:` is the string "401", as in JSON
            return pairs(((str(self.construct_object(kn, deep=True)), self.construct_object(vn, deep=deep)) for kn, vn in node.value), "YAML")
    try:
        return yaml.load(text, Strict), ""  # noqa: S506 - SafeLoader subclass
    except Reject as e:
        return None, e.args[0]
    except Exception as e:  # noqa: BLE001 - any parser failure is just "unreadable"
        return None, "input is neither valid JSON (%s) nor valid YAML (%s)" % (jerr, type(e).__name__)

def run(argv):
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        return 0
    ap = argparse.ArgumentParser(add_help=False, allow_abbrev=False, usage="openapi_lint.py <spec.json|-> [--strict]  (-h for help)")
    ap.add_argument("spec")
    ap.add_argument("--strict", action="store_true")
    a = ap.parse_args(argv)  # a usage error exits 2
    doc, err = read_doc(a.spec)
    v = d(doc).get("openapi")
    if not err and not (isinstance(v, str) and re.fullmatch(r"3\.[01](\.\d+)?(-[\w.-]+)?", v)):
        err = "%s: unsupported or missing `openapi`; need the string 3.0.x or 3.1.x" % a.spec
    if err: return print(esc(err), file=sys.stderr) or 2  # noqa: E701
    findings, suppressed, nops = lint(doc)
    for level, rule, ctx, msg, extra in findings:
        print(esc("%s %s %s: %s%s" % (level, rule, ctx, msg, extra)))
    e = sum(1 for f in findings if f[0] == E)
    print("%d errors, %d warnings, %d suppressed; %d operations checked" % (e, len(findings) - e, suppressed, nops))
    if nops == 0: return print("no operations found under `paths`: nothing was checked", file=sys.stderr) or 2  # noqa: E701
    return 1 if e or (a.strict and len(findings) > e) else 0

def main(argv):
    try:
        for stream in (sys.stdout, sys.stderr):
            getattr(stream, "reconfigure", lambda **kw: None)(errors="backslashreplace")
        code = run(argv)
        sys.stdout.flush()
        return code
    except BrokenPipeError:  # the reader went away (`| head`): exit quietly, without a flush error at shutdown
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 2
    except Exception as e:  # noqa: BLE001 - too deep, or any bug: one line, exit 2
        print("document is nested too deeply to lint" if isinstance(e, RecursionError) else "internal error (%s): not fully checked" % type(e).__name__, file=sys.stderr)
        return 2

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
