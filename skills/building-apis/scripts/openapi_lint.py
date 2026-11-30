#!/usr/bin/env python3
"""Lint an OpenAPI 3.x document for API-design pitfalls.

Usage: python3 -I openapi_lint.py <spec.json|-> [--strict]
Output: `LEVEL rule METHOD /path: message` per finding, then a summary line.
Exit: 0 no ERROR | 1 any ERROR (or any WARN with --strict) | 2 unreadable/not OpenAPI 3.x/usage.
JSON always; YAML if PyYAML is importable. Local $refs only; 'webhooks' is not checked.
"""
import json
import re
import sys
from urllib.parse import unquote

METHODS = ("get", "put", "post", "delete", "patch", "head", "options", "trace")
RULES = {"no-security", "unknown-security", "no-success-response", "no-response-schema", "missing-error",
         "error-shape", "bare-array", "list-unbounded", "list-no-cursor", "post-not-retryable",
         "no-precondition", "money-float", "naive-datetime", "duplicate-operation-id", "verb-path"}
LIST_KEYS = {"items", "data", "results", "records", "edges", "nodes", "values"}
LIMITS = {"limit", "page_size", "per_page", "pageSize", "perPage", "first", "size", "max_results"}
CURSORS = {"cursor", "page_token", "pageToken", "after", "starting_after", "page", "offset"}
MONEY = {"amount", "price", "balance", "cost", "fee", "subtotal"}
VERBS = {"get", "list", "create", "update", "delete", "fetch", "add", "remove"}
VERSION_KEYS = {"version", "etag", "revision", "row_version"}
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z0-9]+")
NAIVE = re.compile(r"(_at|[a-z0-9]At)$")
_ROOT = None


def d(x):
    return x if isinstance(x, dict) else {}


def lst(x):
    return x if isinstance(x, list) else []


def words(s):
    return [w.lower() for w in WORD.findall(str(s))]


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
        elif isinstance(node, list) and part.isdigit() and int(part) < len(node):
            node = node[int(part)]
        else:
            return None
    return node


def res(node):
    """Follow a $ref chain; None when dangling, remote or cyclic."""
    seen = set()
    while isinstance(node, dict) and "$ref" in node:
        ref = node["$ref"]
        if not isinstance(ref, str) or ref in seen:
            return None
        seen.add(ref)
        node = lookup(ref)
    return node


def tset(s):
    s = d(s)
    t = s.get("type")
    out = {t} if isinstance(t, str) else {x for x in lst(t) if isinstance(x, str)}
    for k in ("anyOf", "oneOf"):
        for m in lst(s.get(k)):
            out |= tset(m)
    return out


def is_json(mt):
    mt = str(mt).split(";")[0].strip().lower()
    return mt == "application/json" or mt.endswith("+json")


def json_schemas(resp):
    """(raw schema or None) for each JSON media type of a response/requestBody."""
    for mt, m in d(d(res(resp)).get("content")).items():
        if is_json(mt):
            yield d(res(m)).get("schema")


def shape(n, stack=()):
    """Structural, $ref-resolved, annotation-free form of a schema (JSON-able)."""
    if isinstance(n, dict) and "$ref" in n:
        ref = n["$ref"]
        if not isinstance(ref, str) or ref in stack:
            return "<cycle>"
        t = lookup(ref)
        return "<unresolved>" if t is None else shape(t, stack + (ref,))
    if not isinstance(n, dict):
        return n if isinstance(n, bool) else "<invalid>"
    o = {}
    if tset({"type": n.get("type")}):
        o["type"] = sorted(tset({"type": n.get("type")}))
    if isinstance(n.get("properties"), dict):
        o["properties"] = {str(k): shape(v, stack) for k, v in n["properties"].items()}
    if "items" in n:
        o["items"] = shape(n["items"], stack)
    if "additionalProperties" in n:
        o["additionalProperties"] = shape(n["additionalProperties"], stack)
    if isinstance(n.get("required"), list):
        o["required"] = sorted(str(x) for x in n["required"])
    for k in ("allOf", "anyOf", "oneOf"):
        if isinstance(n.get(k), list):
            o[k] = sorted(json.dumps(shape(m, stack), sort_keys=True) for m in n[k])
    return o


def describe(sh):
    if not isinstance(sh, dict):
        return str(sh)
    return "/".join(sh.get("type", [])) + "{" + ",".join(sorted(sh.get("properties", {}))) + "}"


class Out:
    def __init__(self):
        self.items, self.suppressed, self._seen = [], 0, set()

    @staticmethod
    def ignored(node, rule):
        r = d(d(node).get("x-lint-ignore")).get(rule)
        return isinstance(r, str) and bool(r.strip())

    def add(self, level, rule, ctx, msg, *nodes):
        if any(self.ignored(n, rule) for n in nodes):
            self.suppressed += 1
            return
        if (rule, ctx, msg) not in self._seen:
            self._seen.add((rule, ctx, msg))
            self.items.append((level, rule, ctx, msg))

    def bad_ignores(self, node, ctx):
        for rule in d(d(node).get("x-lint-ignore")):
            if rule not in RULES:
                self.add("WARN", "bad-ignore", ctx, "x-lint-ignore names unknown rule %r" % str(rule))


def walk(node, loc, out, op=None):
    """Property rules over an inline schema tree (does not follow $ref; components are walked directly)."""
    if not isinstance(node, dict) or "$ref" in node:
        return
    for name, p in d(node.get("properties")).items():
        name, here = str(name), "%s.%s" % (loc, name)
        p_ = d(p)
        if p_ and "$ref" not in p_:
            ctx, t = "schema " + here, tset(p_)
            out.bad_ignores(p_, ctx)
            if "number" in t and MONEY & set(words(name)):
                out.add("ERROR", "money-float", ctx, "monetary property is a float; use integer minor units or a decimal string", p_, op)
            if "string" in t and NAIVE.search(name) and p_.get("format") != "date-time":
                out.add("WARN", "naive-datetime", ctx, "timestamp string lacks format: date-time (use RFC 3339 with offset)", p_, op)
        walk(p, here, out, op)
    walk(node.get("items"), loc + "[]", out, op)
    walk(node.get("additionalProperties"), loc + ".*", out, op)
    for k in ("allOf", "anyOf", "oneOf"):
        for m in lst(node.get(k)):
            walk(m, loc, out, op)


def merged_params(item, op):
    m = {}
    for src in (item, op):
        for p in lst(src.get("parameters")):
            p = d(res(p))
            if isinstance(p.get("name"), str) and isinstance(p.get("in"), str):
                m[(p["in"], p["name"].lower() if p["in"] == "header" else p["name"])] = p
    return list(m.values())


def has_code(codes, prefix, *exact):
    return any(c in ("default", prefix + "XX") or c in exact for c in codes)


def list_shape(s):
    s = d(res(s))
    if "array" in tset(s):
        return True
    return any("array" in tset(res(d(s.get("properties")).get(k))) for k in LIST_KEYS)


def check_op(method, path, item, op, doc, out, shapes, ids):
    ctx, M = "%s %s" % (method.upper(), path), method.upper()
    out.bad_ignores(op, ctx)
    add = lambda lvl, rule, msg: out.add(lvl, rule, ctx, msg, op)  # noqa: E731
    params = merged_params(item, op)
    qnames = {p["name"] for p in params if p["in"] == "query"}
    schemes = d(d(doc.get("components")).get("securitySchemes"))

    sec = op["security"] if op.get("security") is not None else doc.get("security")
    secured = False
    if not isinstance(sec, list):
        add("ERROR", "no-security", "no effective security: add `security` or an explicit `security: []` for public")
    else:
        secured = bool(sec) and not any(r == {} for r in sec)
        for r in sec:
            for name in d(r):
                if name not in schemes:
                    add("ERROR", "unknown-security", "security scheme %r is not in components.securitySchemes" % str(name))

    resps = {str(k): v for k, v in d(op.get("responses")).items()}
    ok = [c for c in resps if re.fullmatch(r"[23](\d\d|XX)", c, re.I)]
    if not ok:
        add("ERROR", "no-success-response", "no 2xx/3xx response documented")
    get_schemas = []
    for c in ok:
        if not c.startswith("2") or c in ("204", "205") or method == "head":
            continue
        content = d(res(resps[c])).get("content")
        if not isinstance(content, dict) or not content:
            add("ERROR", "no-response-schema", "response %s has no content" % c)
        for s in json_schemas(resps[c]):
            if s is None or s == {}:
                add("ERROR", "no-response-schema", "response %s JSON media type has no schema" % c)
            else:
                get_schemas.append(s)

    if secured and not has_code(resps, "4", "401"):
        add("ERROR", "missing-error", "secured operation documents no 401")
    if (any(p["in"] == "path" for p in params) or re.search(r"\{[^}]+\}", path)) and not has_code(resps, "4", "404"):
        add("ERROR", "missing-error", "operation has path parameters but documents no 404")
    if op.get("requestBody") is not None and not has_code(resps, "4", "400", "422"):
        add("ERROR", "missing-error", "operation has a requestBody but documents neither 400 nor 422")

    for c, r in resps.items():
        if re.fullmatch(r"[45]\d\d|[45]XX|default", c, re.I):
            for raw in json_schemas(r):
                key = json.dumps(shape(raw), sort_keys=True)
                ref = d(raw).get("$ref")
                shapes.setdefault(key, (describe(shape(raw)), ctx, ref.rsplit("/", 1)[-1] if isinstance(ref, str) else ""))

    if method == "get":
        for s in get_schemas:
            if "array" in tset(res(s)):
                add("ERROR", "bare-array", "top-level array response cannot grow; wrap in an object")
        if any(list_shape(s) for s in get_schemas):
            q = {p["name"]: p for p in params if p["in"] == "query"}
            if not any(n in LIMITS and (d(res(q[n].get("schema"))).get("maximum") is not None
                                        or d(res(q[n].get("schema"))).get("exclusiveMaximum") not in (None, False))
                       for n in q):
                add("WARN", "list-unbounded", "list has no limit-style query param with a maximum")
            if not CURSORS & qnames:
                add("WARN", "list-no-cursor", "list has no cursor/page/offset query param")
    hdrs = {p["name"].lower() for p in params if p["in"] == "header"}
    if method == "post" and "idempotency-key" not in hdrs:
        x = op.get("x-idempotent")
        if not (isinstance(x, str) and x.strip()):
            add("WARN", "post-not-retryable", "POST has no Idempotency-Key header and no x-idempotent reason")
    if method in ("put", "patch") and "if-match" not in hdrs:
        props = set()
        for s in json_schemas(op.get("requestBody")):
            s = d(res(s))
            props |= set(map(str, d(s.get("properties"))))
            for m in lst(s.get("allOf")):
                props |= set(map(str, d(d(res(m)).get("properties"))))
        if not VERSION_KEYS & props:
            add("WARN", "no-precondition", "no If-Match header and no version/etag/revision/row_version body property")

    oid = op.get("operationId")
    if isinstance(oid, str):
        if oid in ids:
            add("ERROR", "duplicate-operation-id", "operationId %r also used by %s" % (oid, ids[oid]))
        ids.setdefault(oid, ctx)
    for where, node in [("requestBody", op.get("requestBody"))] + [("response " + c, r) for c, r in resps.items()]:
        for mt, m in d(d(res(node)).get("content")).items():
            walk(d(res(m)).get("schema"), "%s %s#%s" % (M, path, where), out, op)


def lint(doc):
    """Return (findings, suppressed_count); findings are (level, rule, context, message)."""
    global _ROOT
    _ROOT = doc
    out, shapes, ids = Out(), {}, {}
    for path, item in d(doc.get("paths")).items():
        path, item = str(path), d(res(item))
        ops = [(m, item[m]) for m in METHODS if isinstance(item.get(m), dict)]
        if any((words(x) or [""])[0] in VERBS for x in path.split("/") if x and not x.startswith("{")):
            msg = "path segment starts with a verb; model resources, let the method be the verb"
            if ops and all(out.ignored(o, "verb-path") for _, o in ops):
                out.suppressed += 1
            else:
                out.add("WARN", "verb-path", "ANY " + path, msg, item)
        for m, op in ops:
            check_op(m, path, item, op, doc, out, shapes, ids)
    for name, s in d(d(doc.get("components")).get("schemas")).items():
        walk(s, str(name), out)
    if len(shapes) > 1:
        parts = ["%s (e.g. %s)" % (v[0], v[1]) for v in list(shapes.values())[:4]]
        fa = " HTTPValidationError is FastAPI's default error body." if any(v[2] == "HTTPValidationError" for v in shapes.values()) else ""
        out.add("WARN", "error-shape", "document", "%d distinct error shapes: %s.%s" % (len(shapes), "; ".join(parts), fa))
    return out.items, out.suppressed


def load(arg):
    """Return (document, error message)."""
    try:
        text = sys.stdin.read() if arg == "-" else open(arg, encoding="utf-8").read()
    except (OSError, UnicodeDecodeError) as e:
        return None, "cannot read %s: %s" % (arg, e)
    try:
        return json.loads(text), ""
    except ValueError:
        pass
    try:
        import yaml
    except ImportError:
        return None, "input is not valid JSON, and PyYAML is not installed so YAML cannot be read (pip install pyyaml)"
    try:
        return yaml.safe_load(text), ""
    except Exception as e:  # noqa: BLE001 - any parser failure is just "unreadable"
        return None, "cannot parse %s as JSON or YAML: %s" % (arg, type(e).__name__)


def main(argv):
    args = [a for a in argv if a != "--strict"]
    strict = len(args) != len(argv)
    if len(args) != 1 or (args[0].startswith("-") and args[0] != "-"):
        print("usage: openapi_lint.py <spec.json|-> [--strict]", file=sys.stderr)
        return 2
    doc, err = load(args[0])
    if err:
        print(err, file=sys.stderr)
        return 2
    if not isinstance(doc, dict) or not str(doc.get("openapi", "")).startswith("3."):
        print("not an OpenAPI 3.x document (missing `openapi: 3.x`)", file=sys.stderr)
        return 2
    findings, suppressed = lint(doc)
    for level, rule, ctx, msg in findings:
        print("%s %s %s: %s" % (level, rule, ctx, msg))
    e = sum(1 for f in findings if f[0] == "ERROR")
    w = len(findings) - e
    print("%d errors, %d warnings, %d suppressed" % (e, w, suppressed))
    return 1 if e or (strict and w) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
