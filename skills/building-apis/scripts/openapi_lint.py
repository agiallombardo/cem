#!/usr/bin/env python3
"""Lint an OpenAPI 3.0 or 3.1 document for API-design pitfalls.

Usage: python3 -I openapi_lint.py <spec.json|spec.yaml|-> [--strict] [--baseline OLD_SPEC] [-h|--help]
  --strict    any WARN also fails (exit 1)
  --baseline  for LIVE APIs: skip a finding OLD_SPEC already has (same rule, path with {names} ignored, same detail: the missing
              code, scheme, shape or operationId). A POST without Idempotency-Key in OLD_SPEC also covers idempotency-optional (and
              its now-unused post-not-retryable ignore). Never skipped: unresolved-ref, bad-method, bad-security, unknown-security;
              secured in OLD_SPEC and public now is ERROR security-removed.
Input: JSON (BOM/UTF-16 ok) or YAML if PyYAML is importable ('-' = stdin). Duplicate keys and YAML aliases are rejected. Local
  $refs only; `webhooks` and `callbacks` are not checked.
Output: `LEVEL rule CONTEXT: message` per finding, then `E errors, W warnings, S suppressed, B baseline; N operations checked`.
ERROR breaks clients or hides a hole; WARN is a design smell. Exit: 0 clean | 1 any ERROR (or WARN with --strict) | 2 unreadable or
unsupported input, zero operations, bad baseline, usage, closed stdout, internal failure.

ERROR: no-security unknown-security bad-security security-removed no-success-response no-response-schema missing-error bare-array
  duplicate-operation-id unresolved-ref bad-method
WARN: money-float error-shape list-unbounded list-no-cursor post-not-retryable idempotency-optional no-precondition naive-datetime
  key-in-query too-complex bad-ignore
unresolved-ref fails closed: a $ref that is dangling, remote, not a string or cyclic, or a path item, operation, response, parameter,
requestBody or securityScheme $ref whose target is not an object. bad-method: an unknown path-item key, or an operation, parameter,
requestBody or scheme that is not an object. error-shape: one finding per distinct body shape (type plus sorted member:type of the
required members, else all members; nested members not compared) when two or more differ.

Suppress with `x-lint-ignore: {"<rule>": "<reason>"}` where the finding is reported: operation or path item (every operation rule;
money-float and naive-datetime for its inline schemas), property or component (those two), document root (error-shape, too-complex,
duplicate-operation-id; an operation may also carry error-shape: its bodies are then not compared). unresolved-ref, bad-method and bad-ignore cannot be
suppressed; a malformed, unknown, reasonless or unused ignore is WARN bad-ignore (FastAPI spellings: SKILL.md). Excuses: `x-idempotent: "<reason>"` on a POST (repeat-safe) covers post-not-retryable and idempotency-optional; `x-concurrency:
"<reason>"` on a PUT/PATCH (state-guarded or last write wins) covers no-precondition.
"""
import argparse
import itertools
import json
import os
import re
import sys
from urllib.parse import unquote

METHODS = ("get", "put", "post", "delete", "patch", "head", "options", "trace")
PATH_KEYS = {"summary", "description", "servers", "parameters"}
E, W = "ERROR", "WARN"
OP_RULES = {"no-security", "unknown-security", "bad-security", "security-removed", "key-in-query", "no-success-response", "no-response-schema",
            "missing-error", "bare-array", "list-unbounded", "list-no-cursor", "post-not-retryable", "idempotency-optional", "no-precondition",
            "duplicate-operation-id", "money-float", "naive-datetime", "error-shape", "too-complex"}
NOSUPPRESS = {"unresolved-ref", "bad-method", "bad-ignore"}
RULES = OP_RULES | NOSUPPRESS
NEVER_BASELINED = {"unresolved-ref", "bad-method", "bad-security", "unknown-security"}
SKIP = {"example", "default", "enum", "const"}  # values that are data, not schema
NAMEMAPS = {"properties", "patternProperties", "$defs", "definitions", "responses", "headers", "content", "links", "encoding", "callbacks"}
LIST_KEYS = {"items", "data", "results", "records", "edges", "nodes", "values"}
CURSOR_MARKERS = {"next", "nextcursor", "nextpage", "nexttoken", "nextpagetoken", "nexturl", "nextlink", "cursor", "hasmore", "pageinfo", "endcursor"}
LIMITS = {"limit", "page_size", "per_page", "pageSize", "perPage", "first", "size", "max_results", "maxResults", "take"}
CURSORS = {"cursor", "page_token", "pageToken", "after", "starting_after", "page", "offset", "skip", "page_number", "pageNumber", "next_token", "nextToken", "before", "marker"}
MONEY = {"amount", "price", "subtotal", "balance", "cost", "fee", "total", "tax", "discount"}
UNITS = {"rate", "pct", "percent", "ratio", "count", "page", "index", "score", "factor", "hour", "minute", "second", "day", "km", "mile", "kg", "weight", "unit"}
VERSION_KEYS = {"version", "etag", "revision", "row_version"}
SCHEME_NEEDS = {"apiKey": ("in", "name"), "http": ("scheme",), "oauth2": ("flows",), "openIdConnect": ("openIdConnectUrl",), "mutualTLS": ()}
ANNOTATIONS = {"title", "description", "example", "examples", "$comment", "deprecated", "default", "readOnly", "writeOnly", "externalDocs", "nullable", "xml"}
COMPOSE = ("allOf", "anyOf", "oneOf")
SCHEMA_ONE = ("items", "additionalProperties", "additionalItems", "contains", "not", "if", "then", "else", "propertyNames")
SCHEMA_LIST, SCHEMA_MAP = ("prefixItems", "allOf", "anyOf", "oneOf"), ("patternProperties", "$defs", "definitions")
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z0-9]+")
NAIVE = re.compile(r"(_at|[a-z0-9]At)$")
UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
MISSING, CAP = object(), 256
ROOT, IS31, ANCHORS, USED, COMP, MEMO, COMPLEX = None, False, {}, set(), set(), {}, []


d = lambda x: x if isinstance(x, dict) else {}  # noqa: E731
lst = lambda x: x if isinstance(x, list) else []  # noqa: E731
tn = lambda x: type(x).__name__  # noqa: E731
norm = lambda ctx: re.sub(r"\{[^{}]*\}", "{}", ctx)  # noqa: E731 - renaming a path parameter does not change the URL
esc = lambda s: UNSAFE.sub(lambda m: "\\u%04x" % ord(m.group()), str(s))  # noqa: E731 - a name cannot forge output lines
words = lambda s: [re.sub(r"\d+$", "", w.lower()) for w in WORD.findall(str(s))]  # noqa: E731

def dicts(x, kind="n"):  # (dict, is_name_map) for every dict except example/default/enum/const/x-* values. kind: n | names | exmap | ex (Example Object).
    if isinstance(x, dict):
        yield x, kind in ("names", "exmap")
        for k, v in x.items():
            if kind in ("n", "ex"):
                if str(k).startswith("x-") or k in SKIP or (kind == "ex" and k in ("value", "externalValue")):
                    continue
                if k == "examples" and not isinstance(v, dict):
                    continue
                nk = "exmap" if k == "examples" else "names" if k in NAMEMAPS else "n"
            else:
                nk = "ex" if kind == "exmap" else "n"
            yield from dicts(v, nk)
    elif isinstance(x, list):
        for v in x:
            yield from dicts(v)

def lookup(ref):  # Resolve a local JSON pointer ('#/a~1b/%20c') or, in 3.1, an $anchor ('#name'); MISSING otherwise.
    if not isinstance(ref, str) or not ref.startswith("#"):
        return MISSING
    if ref[1:2] not in ("", "/"):
        return ANCHORS.get(ref[1:], MISSING)
    node = ROOT
    for part in ([] if ref == "#" else ref[2:].split("/")):
        part = unquote(part).replace("~1", "/").replace("~0", "~")
        if isinstance(node, dict):
            node = node.get(part, MISSING)
        elif isinstance(node, list) and part.isascii() and part.isdigit() and len(part) < 9 and int(part) < len(node):
            node = node[int(part)]
        else:
            return MISSING
    return node

def res(node):  # Follow a pure $ref chain to its end; MISSING when it is dangling, remote, non-string or cyclic.
    seen = set()
    while isinstance(node, dict) and "$ref" in node:
        if id(node) in seen or not isinstance(node["$ref"], str):
            return MISSING
        seen.add(id(node))
        node = lookup(node["$ref"])
    return node

def merge(a, b):
    out = dict(a)
    for k, v in b.items():
        if k == "properties" and isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = {**v, **out[k]}
        elif k == "required" and isinstance(v, list) and isinstance(out.get(k), list):
            out[k] = out[k] + [x for x in v if x not in out[k]]
        else:
            out.setdefault(k, v)
    return out

def flat(s, seen=()):
    """Flat alternatives of s as merged keyword dicts: $ref expanded (3.1: with siblings), allOf merged, anyOf/oneOf members at any
    nesting each one alternative, parent keywords merged in. Cycle-guarded, memoised, capped at CAP (beyond: too-complex)."""
    if not isinstance(s, dict) or id(s) in seen:
        return [{}]
    if id(s) in MEMO:
        return MEMO[id(s)]
    seen += (id(s),)
    ref = s.get("$ref")
    out, parts = [{} if isinstance(ref, str) and not IS31 else {k: v for k, v in s.items() if k not in COMPOSE + ("$ref",)}], []
    if isinstance(ref, str) and lookup(ref) is not MISSING:
        parts.append(flat(lookup(ref), seen))
    parts += [flat(a, seen) for a in lst(s.get("allOf"))]
    for k in ("anyOf", "oneOf"):
        if isinstance(s.get(k), list):
            done, alts = set(), []
            for a in s[k]:
                if id(res(a)) not in done:  # the same target listed twice is one alternative
                    done.add(id(res(a)))
                    alts += flat(a, seen)
            parts.append(alts)
    for p in parts:
        if len(out) * len(p) > CAP:
            COMPLEX.append(1)
        out = list(itertools.islice((merge(x, y) for x in out for y in p), CAP))
    MEMO[id(s)] = out
    return out

def types(a):
    t = a.get("type")
    return ({t} if isinstance(t, str) else {x for x in lst(t) if isinstance(x, str)}) or ({"object"} if "properties" in a else set())

def tset(s):
    return set().union(*(types(a) for a in flat(s)))

def props(s):
    m = {}
    for a in flat(s):
        for k, v in d(a.get("properties")).items():
            m.setdefault(str(k), v)
    return m

def leaf(s, depth=3, seen=None):  # Types through composition, array items and additionalProperties (list[float], dict[str, float] count as number).
    seen, out = set() if seen is None else seen, set()
    for a in flat(s):
        out |= types(a)
        for sub in ([a.get("items"), a.get("additionalProperties")] + lst(a.get("prefixItems"))) if depth else ():
            if isinstance(sub, dict) and id(sub) not in seen:
                seen.add(id(sub))
                out |= leaf(sub, depth - 1, seen)
    return out

def money(name):  # Any word is a money word and the last is no measure (`tax_rate`, `total_hours`) unless it follows `per`. Digits, plurals ignored.
    ws = [w for w in words(name) if w]
    forms = [{w, w[:-1] if w.endswith("s") else w, w[:-2] if w.endswith("es") else w} for w in ws]
    if not any(f & MONEY for f in forms):
        return False
    return not (forms[-1] & UNITS and not (len(ws) > 1 and ws[-2] == "per"))

def is_json(mt):
    mt = str(mt).split(";")[0].strip().lower()
    return mt in ("application/json", "*/*", "application/*") or mt.endswith("+json")

def media_schemas(resp):
    for mt, m in d(resp.get("content")).items():
        if is_json(mt) and isinstance(res(m), dict):
            yield res(m).get("schema")

def schema_state(raw):  # 'empty' (missing, true, {} or annotations only), 'bad' (false, a string...), 'skip' (dangling ref) or 'ok'.
    r = res(raw) if raw is not None else {}
    if r is MISSING or r is False or not isinstance(r, (dict, bool)):
        return "skip" if r is MISSING else "bad"
    return "empty" if r is True or not any(k not in ANNOTATIONS and not str(k).startswith("x-") for a in flat(raw) for k in a) else "ok"

def reason(node, rule):  # The x-lint-ignore object of node when it validly ignores rule, else None.
    ig = d(node).get("x-lint-ignore")
    r = d(ig).get(rule)
    return ig if isinstance(r, str) and r.strip() else None

class Run:
    def __init__(self, bsec):
        self.items, self.sup, self.shown, self.bsec, self.shapes, self.ids, self.secmap, self.nokey, self.seen = [], set(), set(), bsec, [], {}, {}, set(), set()
    def add(self, level, rule, ctx, msg, *nodes, detail=None, extra=""):
        """nodes: the dicts whose x-lint-ignore may suppress this finding; detail: the stable part, for --baseline."""
        hit = [ig for ig in (reason(n, rule) for n in nodes) if ig is not None]
        USED.update((id(ig), rule) for ig in hit)
        k = (rule, ctx, msg)
        if hit:
            self.sup.add(k)
        elif k not in self.shown:  # the same finding reached through a branch that ignores nothing is still shown
            self.shown.add(k)
            self.items.append((level, rule, ctx, msg, msg if detail is None else detail, extra))

def getobj(node, r, ctx, what, rule="bad-method"):  # The object behind node (and its $refs), or None after reporting. A dangling chain is reported by `scan`.
    x = res(node)
    if isinstance(x, dict):
        return x
    if x is not MISSING:
        isref = isinstance(node, dict)
        r.add(E, "unresolved-ref" if isref else rule, ctx, "%s is %s, not an object%s" % (what, tn(x), ": its $ref target" if isref else ""))
    return None

def walk(n, loc, r, nodes):
    """Property rules over a schema tree. A $ref outside `components` is walked once under its own pointer, without the caller's
    ignore nodes; one inside belongs to that component's own walk."""
    if not isinstance(n, dict):
        return
    ref = n.get("$ref")
    t = lookup(ref)
    if isinstance(t, dict) and id(t) not in COMP and id(t) not in r.seen:
        r.seen.add(id(t))
        walk(t, ref[2:] if ref.startswith("#/") else ref[1:], r, (t,))
    for name, p in d(n.get("properties")).items():
        sub = nodes + ((p,) if isinstance(p, dict) else ())
        if isinstance(p, dict) and money(name) and "number" in leaf(p):
            r.add(W, "money-float", "schema %s.%s" % (loc, name), "possible monetary value is a float; use integer minor units or a decimal string", *sub)
        if isinstance(p, dict) and NAIVE.search(str(name)) and any("string" in types(a) and a.get("format") != "date-time" for a in flat(p)):
            r.add(W, "naive-datetime", "schema %s.%s" % (loc, name), "timestamp string lacks format: date-time (use RFC 3339 with offset)", *sub)
        walk(p, "%s.%s" % (loc, name), r, sub)
    for k in SCHEMA_ONE:
        walk(n.get(k), loc + ("[]" if k == "items" else ".*" if k == "additionalProperties" else ""), r, nodes)
    for m in [x for k in SCHEMA_LIST for x in lst(n.get(k))] + [x for k in SCHEMA_MAP for x in d(n.get(k)).values()]:
        walk(m, loc, r, nodes)

def param_schema(p):
    return p["schema"] if "schema" in p else next((d(res(m)).get("schema") for m in d(p.get("content")).values()), None)

def merged_params(item, op, r, ctx):
    ps = [getobj(p, r, ctx, "parameter") for src in (item, op) for p in lst(src.get("parameters"))]
    return list({(p["in"], p["name"].lower() if p["in"] == "header" else p["name"]): p for p in ps
                 if p and isinstance(p.get("name"), str) and isinstance(p.get("in"), str)}.values())

def is_list(s, path):
    if any("array" in types(a) for a in flat(s)):
        return True
    pm = props(s)
    arrays = [k for k, v in pm.items() if "array" in tset(v)]
    names = {re.sub(r"[_-]", "", k).lower() for k in pm}
    cursor = bool(arrays) and bool(names & CURSOR_MARKERS)
    if re.search(r"\{[^{}]+\}$", path.rstrip("/")):  # an item path: only a cursor marker makes it a list
        return cursor
    return cursor or any(k in LIST_KEYS for k in arrays) or (len(arrays) == 1 and bool(names & {"total", "totalcount", "count"}))

def bounded(s):  # Every numeric alternative has maximum/exclusiveMaximum/enum/const; a string one only a digits-only enum.
    seen = False
    for a in flat(s):
        t, en = types(a), a.get("enum")
        if "string" in t:
            if not (isinstance(en, list) and en and all(isinstance(x, str) and x.isascii() and x.isdigit() for x in en)):
                return False
        elif t & {"integer", "number"} or not t:
            if not (any(type(a.get(k)) in (int, float) for k in ("maximum", "exclusiveMaximum")) or "const" in a
                    or (isinstance(en, list) and en and all(type(x) in (int, float) for x in en))):
                return False
        else:
            continue
        seen = True
    return seen

def scheme_problem(sc):
    t = sc.get("type")
    if not isinstance(t, str) or t not in SCHEME_NEEDS:
        return "type must be one of %s" % "|".join(SCHEME_NEEDS)
    for k in SCHEME_NEEDS[t]:
        v = sc.get(k)
        if not (isinstance(v, dict) if k == "flows" else isinstance(v, str) and v):
            return "%s scheme needs %s%s" % (t, k, " (an object, may be empty)" if k == "flows" else "")
    return "apiKey `in` must be header, query or cookie" if t == "apiKey" and sc["in"] not in ("header", "query", "cookie") else ""

def shape(raw):  # (top-level type, ((member, shallow type set), ...)) over the required members, else all members.
    req = sorted({x for a in flat(raw) for x in lst(a.get("required")) if isinstance(x, str)})
    pm = props(raw)
    kind = lambda m: "|".join(sorted(tset(pm.get(m)))) or "any"  # noqa: E731
    return "/".join(sorted(tset(raw))) or "any", tuple((m, kind(m)) for m in (req or sorted(pm)))

def check_op(method, path, item, op, doc, r):
    ctx = "%s %s" % (method.upper(), path)
    nodes = (op, item)
    add = lambda lvl, rule, msg, **kw: r.add(lvl, rule, ctx, msg, *nodes, **kw)  # noqa: E731
    params = merged_params(item, op, r, ctx)
    hdrs = {p["name"].lower(): p for p in params if p["in"] == "header"}
    schemes = d(d(doc.get("components")).get("securitySchemes"))
    for p in params:
        if money(p["name"]) and "number" in leaf(param_schema(p)):
            r.add(W, "money-float", "%s param %s" % (ctx, p["name"]), "monetary parameter is a float; use integer minor units or a decimal string", *nodes)
    sec = doc.get("security") if op.get("security") is None else op["security"]
    secured = isinstance(sec, list) and bool(sec) and not any(x == {} for x in sec)
    n = norm(ctx)
    r.secmap[n] = r.secmap.get(n, True) and secured
    if sec is None:
        add(E, "no-security", "no effective security: add `security` or an explicit `security: []` for public")
    elif not isinstance(sec, list):
        add(E, "bad-security", "security must be a list of requirement objects, not %s" % tn(sec))
    else:
        for req in sec:
            if not isinstance(req, dict):
                add(E, "bad-security", "security requirement must be an object, not %s" % tn(req))
            for name, scopes in d(req).items():
                name = str(name)
                if not isinstance(scopes, list):
                    add(E, "bad-security", "security requirement %r: scopes must be a list, not %s" % (name, tn(scopes)))
                if name not in schemes:
                    add(E, "unknown-security", "security scheme %r is not in components.securitySchemes" % name, detail=name)
                    continue
                sc = getobj(schemes[name], r, ctx, "security scheme %r" % name)
                bad = scheme_problem(sc) if sc is not None else None
                if bad is None:
                    continue
                if bad:
                    add(E, "bad-security", "security scheme %r is invalid: %s" % (name, bad), detail="%s: %s" % (name, bad))
                elif sc["type"] == "apiKey" and sc["in"] == "query":
                    add(W, "key-in-query", "API key scheme %r travels in the URL (logged, cached); use a header" % name)
    if r.bsec.get(n) and not secured:
        add(E, "security-removed", "operation was secured in the baseline and is now public or anonymous-optional")
    resps = {str(k).strip().upper(): v for k, v in d(op.get("responses")).items()}
    ok = [c for c in resps if re.fullmatch(r"[23](\d\d|XX)", c)] or (["DEFAULT"] if "DEFAULT" in resps else [])  # default alone = success
    errs = [c for c in resps if c not in ok]
    if not ok:
        add(E, "no-success-response", "no 2xx/3xx response (or `default`) documented")
    get_schemas = []
    for c, v in resps.items():
        rr = getobj(v, r, ctx, "response " + c, "no-response-schema")
        if rr is None:
            continue
        success = c in ok and c[0] != "3" and c not in ("204", "205") and method != "head"
        located = c in ("201", "202") and any(str(h).lower() == "location" for h in d(rr.get("headers")))
        if success and not located and not (isinstance(rr.get("content"), dict) and rr["content"]):
            add(E, "no-response-schema", "response %s has no content" % c)
        for s in media_schemas(rr):
            st = schema_state(s)
            if st == "bad":
                add(E, "no-response-schema", "response %s schema is not an object or true" % c)
            elif st == "empty" and success:
                add(E, "no-response-schema", "response %s JSON media type has no schema" % c)
            elif st == "ok" and success:
                get_schemas.append(s)
            elif st == "ok" and re.fullmatch(r"[45]\d\d|[45]XX|DEFAULT", c):
                r.shapes.append((shape(s), ctx, op))
    has_code = lambda *exact: any(c in ("DEFAULT", "4XX") or c in exact for c in errs)  # noqa: E731
    if secured and not has_code("401"):
        add(E, "missing-error", "secured operation documents no 401", detail="401")
    if (any(p["in"] == "path" for p in params) or re.search(r"\{[^{}]+\}", path)) and not has_code("404"):
        add(E, "missing-error", "operation has path parameters but documents no 404", detail="404")
    rb = getobj(op["requestBody"], r, ctx, "requestBody") if op.get("requestBody") is not None else None
    if op.get("requestBody") is not None and not has_code("400", "422"):
        add(E, "missing-error", "operation has a requestBody but documents neither 400 nor 422", detail="400/422")
    if method == "get":
        if any("array" in types(a) for s in get_schemas for a in flat(s)):
            add(E, "bare-array", "top-level array response cannot grow; wrap in an object")
        if any(is_list(s, path) for s in get_schemas):
            q = {p["name"]: p for p in params if p["in"] == "query"}
            if not any(k in LIMITS and bounded(param_schema(q[k])) for k in q):
                add(W, "list-unbounded", "list has no limit-style query param with a maximum")
            if not CURSORS & set(q):
                add(W, "list-no-cursor", "list has no cursor/page/offset query param")
    excuse = lambda k: isinstance(op.get(k), str) and op[k].strip()  # noqa: E731
    if method == "post":
        if "idempotency-key" not in hdrs:
            r.nokey.add(n)
            if not excuse("x-idempotent"):
                add(W, "post-not-retryable", "POST has no Idempotency-Key header and no x-idempotent reason")
        elif hdrs["idempotency-key"].get("required") is not True and not excuse("x-idempotent"):
            add(W, "idempotency-optional", "Idempotency-Key is optional: the client that omits it double-charges (live API: evolution.md)")
    if method in ("put", "patch") and "if-match" not in hdrs and not excuse("x-concurrency"):
        if not VERSION_KEYS & {k for s in media_schemas(rb or {}) for k in props(s)}:
            add(W, "no-precondition", "no If-Match header, no version/etag/revision/row_version body property and no x-concurrency reason")
    if isinstance(op.get("operationId"), str):
        r.ids.setdefault(op["operationId"], []).append(ctx)

def path_item(raw, r, ctx):  # A path item with the siblings of every $ref hop merged (the outer wins); None when it is not an object.
    item, node, seen = {}, raw, set()
    while True:
        if not isinstance(node, dict):
            if node is not MISSING:
                r.add(E, "bad-method" if node is raw else "unresolved-ref", ctx, "path item is %s, not an object" % tn(node))
            return None
        for k, v in node.items():
            if k != "$ref":
                item.setdefault(k, v)
        if "$ref" not in node:
            return item
        if not isinstance(node["$ref"], str) or id(node) in seen:
            return None  # reported by `scan`
        seen.add(id(node))
        node = lookup(node["$ref"])

def subtrees(doc, r):  # (context, node, ignore nodes) for each operation, each path item's other keys, each component, the document.
    for p, raw in d(doc.get("paths")).items():
        if str(p).startswith("x-"):
            continue
        item = path_item(raw, r, "ANY " + str(p)) or {}
        yield "ANY %s" % p, {k: v for k, v in d(raw).items() if k not in METHODS}, ()
        for m in METHODS:
            if isinstance(item.get(m), dict) and id(item[m]) not in COMP:
                yield "%s %s" % (m.upper(), p), item[m], (item[m], item)
    for sec, m in d(doc.get("components")).items():
        for name, v in ({} if str(sec).startswith("x-") else d(m)).items():
            yield "%s %s" % ("schema" if sec == "schemas" else sec, name), v, (v,)
    yield "document", {k: v for k, v in d(doc).items() if k not in ("paths", "components")}, ()

def scan(doc, r):  # $ref checks everywhere and property rules over every schema position; returns the x-lint-ignore objects found.
    found = []
    for ctx, node, nodes in subtrees(doc, r):
        label = ctx[7:] if ctx.startswith("schema ") else ctx
        if ctx.startswith("schema "):
            walk(node, label, r, nodes)
        for n, names in dicts(node, "ex" if ctx.startswith("examples ") else "n"):
            if names:
                continue
            if "$ref" in n and (not isinstance(n["$ref"], str) or res(n) is MISSING):
                r.add(E, "unresolved-ref", ctx, "$ref %s is dangling, remote, cyclic or not a string: nothing behind it was checked "
                      "(bundle the spec)" % (repr(n["$ref"][:80]) if isinstance(n["$ref"], str) else tn(n["$ref"])))
            if "schema" in n and not ctx.startswith("schema "):
                walk(n["schema"], label, r, nodes)
            if "x-lint-ignore" in n:
                found.append((ctx, n["x-lint-ignore"]))
    return found

def check_ignores(found, r):
    for ctx, ig in found:
        bad = lambda m: r.add(W, "bad-ignore", ctx, m)  # noqa: E731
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
                    % (rule, "nowhere, it cannot be suppressed" if rule in NOSUPPRESS else "see --help"))


def lint(doc, bsec=None):
    """(findings, suppressed, operations, {op: secured}, {POSTs without Idempotency-Key}); a finding is (level, rule, context, message, detail, extra)."""
    global ROOT, IS31, ANCHORS, USED, COMP, MEMO, COMPLEX
    ROOT, USED, MEMO, COMPLEX = doc, set(), {}, []
    IS31 = str(d(doc).get("openapi", "")).startswith("3.1")
    COMP = {id(n) for n, _ in dicts(d(doc.get("components")))}
    ANCHORS = {n["$anchor"]: n for n, names in reversed(list(dicts(doc))) if IS31 and not names and isinstance(n.get("$anchor"), str)}
    r, nops = Run(bsec or {}), 0
    for path, raw in d(doc.get("paths")).items():
        path, c = str(path), "ANY " + str(path)
        item = {} if path.startswith("x-") else path_item(raw, r, c)
        for k, v in (item or {}).items():
            if k in METHODS:
                op = getobj(v, r, c, "operation %r" % k)
                if op is not None:
                    nops += 1
                    check_op(k, path, item, op, doc, r)
            elif k not in PATH_KEYS and not str(k).startswith("x-"):
                r.add(E, "bad-method", c, "path item key %r is not a lowercase HTTP method: whatever it holds is not checked" % str(k))
    found = scan(doc, r)
    keys = {k for k, _, _ in r.shapes}
    if len(keys) > 1:  # an operation's error-shape ignore drops its bodies from the comparison
        kept = {}
        for k, c, op in r.shapes:
            ig = reason(op, "error-shape")
            if ig is None:
                kept.setdefault(k, c)
            else:
                USED.add((id(ig), "error-shape"))
        if len(kept) > 1:
            for k, c in kept.items():
                s = "%s{%s}" % (k[0], ",".join("%s:%s" % m for m in k[1]))
                r.add(W, "error-shape", "document", "error body shape differs from another: " + s, doc, detail=s, extra=" (e.g. %s)" % c)
    for oid, cs in r.ids.items():  # one finding per id, at the root: stable when operations are added or reordered
        if len(cs) > 1:
            r.add(E, "duplicate-operation-id", "document", "operationId %r is not unique" % oid, doc, detail=oid, extra=" (%s)" % ", ".join(cs[:3]))
    if COMPLEX:
        r.add(W, "too-complex", "document", "a schema has more than %d alternatives: only the first were checked" % CAP, doc)
    check_ignores(found, r)
    return r.items, len(r.sup - r.shown), nops, r.secmap, r.nokey

class Reject(Exception): pass  # noqa: E701 - the input is rejected on purpose (message in args[0])

def read_doc(arg):  # Return (document, error message).
    try:
        raw = sys.stdin.buffer.read() if arg == "-" else open(arg, "rb").read()
        text = raw.decode("utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig")
    except (OSError, UnicodeDecodeError) as e:
        return None, "cannot read %s as UTF-8 or UTF-16 text: %s" % (arg, type(e).__name__)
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
    class Strict(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                raise Reject("YAML aliases not supported; convert to JSON")
            return super().compose_node(parent, index)
        def construct_mapping(self, node, deep=False):
            self.flatten_mapping(node)
            out = {}
            for kn, vn in node.value:
                k = str(self.construct_object(kn, deep=True))  # `401:` is the string "401", as in JSON
                if k in out:
                    raise Reject("duplicate YAML key %r: the last value would win silently" % k)
                out[k] = self.construct_object(vn, deep=deep)
            return out
    try:
        return yaml.load(text, Strict), ""  # noqa: S506 - SafeLoader subclass
    except Reject as e:
        return None, e.args[0]
    except Exception as e:  # noqa: BLE001 - any parser failure is just "unreadable"
        return None, "input is neither valid JSON (%s) nor valid YAML (%s)" % (jerr, type(e).__name__)

def load_openapi(arg):
    doc, err = read_doc(arg)
    v = d(doc).get("openapi")
    if not err and not (isinstance(v, str) and re.fullmatch(r"3\.[01](\.\d+)?(-[\w.-]+)?", v)):
        err = "%s: unsupported or missing `openapi`; need the string 3.0.x or 3.1.x" % arg
    return doc, err

def run(argv):
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        return 0
    ap = argparse.ArgumentParser(add_help=False, allow_abbrev=False, usage="openapi_lint.py <spec.json|-> [--strict] [--baseline OLD_SPEC]  (-h for help)")
    ap.add_argument("spec")
    ap.add_argument("--strict", action="store_true")
    ap.add_argument("--baseline")
    a = ap.parse_args(argv)  # a usage error exits 2
    spec, base, strict = a.spec, a.baseline, a.strict
    doc, err = load_openapi(spec)
    if err:
        print(esc(err), file=sys.stderr)
        return 2
    known, nokey, bsec = set(), set(), {}
    if base is not None:
        bdoc, err = load_openapi(base)
        if err:
            print(esc("baseline: " + err), file=sys.stderr)
            return 2
        bfind, _, bops, bsec, nokey = lint(bdoc)
        if bops == 0:
            print("baseline has no operations under `paths`", file=sys.stderr)
            return 2
        known = {(f[1], norm(f[2]), f[4]) for f in bfind if f[1] not in NEVER_BASELINED}
    findings, suppressed, nops, _, _ = lint(doc, bsec)
    shown = [f for f in findings if (f[1], norm(f[2]), f[4]) not in known
             and not (norm(f[2]) in nokey and (f[1] == "idempotency-optional" or "rule 'post-not-retryable' suppressed nothing" in f[3]))]
    for level, rule, ctx, msg, _, extra in shown:
        print(esc("%s %s %s: %s%s" % (level, rule, ctx, msg, extra)))
    e = sum(1 for f in shown if f[0] == E)
    print("%d errors, %d warnings, %d suppressed, %d baseline; %d operations checked"
          % (e, len(shown) - e, suppressed, len(findings) - len(shown), nops))
    if nops == 0:
        print("no operations found under `paths`: nothing was checked", file=sys.stderr)
        return 2
    return 1 if e or (strict and len(shown) > e) else 0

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
