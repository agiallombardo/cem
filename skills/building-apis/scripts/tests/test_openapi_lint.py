import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "openapi_lint.py"
sys.path.insert(0, str(SCRIPT.parent))
import openapi_lint as L  # noqa: E402


def js(schema):
    return {"description": "ok", "content": {"application/json": {"schema": schema}}}


OBJ = {"type": "object", "properties": {"id": {"type": "string"}}}
ERR = {"type": "object", "properties": {"detail": {"type": "string"}}}


def get_op(**kw):
    op = {"security": [{"k": []}], "responses": {"200": js(OBJ), "401": {"description": "no"}}}
    op.update(kw)
    return op


def spec(paths=None, schemas=None, **extra):
    s = {"openapi": "3.0.3", "info": {"title": "t", "version": "1"},
         "paths": paths if paths is not None else {"/widgets": {"get": get_op()}},
         "components": {"securitySchemes": {"k": {"type": "apiKey", "in": "header", "name": "x"}},
                        "schemas": schemas or {}}}
    s.update(extra)
    return s


def run(s):
    return L.lint(s)[0]


def hits(s, rule):
    return [f for f in run(s) if f[1] == rule]


def one(method, op, path="/widgets"):
    return spec({path: {method: op}})


def test_clean_spec_has_no_findings():
    assert run(spec()) == []


# --- security
def test_no_security():
    op = get_op(); del op["security"]
    assert len(hits(one("get", op), "no-security")) == 1
    assert hits(one("get", op) | {"security": [{"k": []}]}, "no-security") == []


@pytest.mark.parametrize("sec", [[], [{}], [{"k": []}, {}]])
def test_public_security_is_fine(sec):
    op = get_op(security=sec)
    assert hits(one("get", op), "no-security") == []
    assert hits(one("get", op), "missing-error") == []  # public: no 401 needed


def test_unknown_security():
    assert len(hits(one("get", get_op(security=[{"nope": []}])), "unknown-security")) == 1
    assert hits(one("get", get_op()), "unknown-security") == []


# --- responses
def test_no_success_response():
    op = get_op(responses={"404": {"description": "x"}, "401": {"description": "x"}})
    assert len(hits(one("get", op), "no-success-response")) == 1
    for code in ("200", "301", "2XX"):
        op = get_op(responses={code: js(OBJ), "401": {"description": "x"}})
        assert hits(one("get", op), "no-success-response") == []


def test_no_response_schema():
    r401 = {"401": {"description": "x"}}
    for resp in ({"description": "x"}, js({}), {"content": {"application/problem+json": {}}}):
        assert len(hits(one("get", get_op(responses={"200": resp, **r401})), "no-response-schema")) == 1
    ok = {"200": {"content": {"text/csv": {}}}, **r401}
    assert hits(one("get", get_op(responses=ok)), "no-response-schema") == []
    assert hits(one("get", get_op(responses={"204": {"description": "x"}, **r401})), "no-response-schema") == []
    assert hits(one("head", get_op(responses={"200": {"description": "x"}, **r401})), "no-response-schema") == []


def test_missing_error_groups():
    op = {"security": [{"k": []}], "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
          "requestBody": {"content": {"application/json": {"schema": OBJ}}},
          "responses": {"200": js(OBJ)}}
    assert len(hits(one("put", op, "/w/{id}"), "missing-error")) == 3
    op["responses"].update({"401": {"description": "x"}, "404": {"description": "x"}, "422": {"description": "x"}})
    assert hits(one("put", op, "/w/{id}"), "missing-error") == []
    for code in ("default", "4XX"):
        op["responses"] = {"200": js(OBJ), code: {"description": "x"}}
        assert hits(one("put", op, "/w/{id}"), "missing-error") == []


def test_path_level_params_count_for_404():
    s = spec({"/w/{id}": {"parameters": [{"name": "id", "in": "path", "required": True}], "get": get_op()}})
    assert len(hits(s, "missing-error")) == 1


def test_error_shape():
    def sp(shape2):
        e1 = {"401": js(ERR)}
        e2 = {"401": js(shape2)}
        return spec({"/a": {"get": get_op(responses={"200": js(OBJ), **e1})},
                     "/b": {"get": get_op(responses={"200": js(OBJ), **e2})}})
    assert hits(sp(ERR), "error-shape") == []
    s = sp({"$ref": "#/components/schemas/HTTPValidationError"})
    s["components"]["schemas"]["HTTPValidationError"] = {"type": "object", "properties": {"detail": {"type": "array", "items": {"type": "string"}}}}
    f = hits(s, "error-shape")
    assert len(f) == 1 and "HTTPValidationError" in f[0][3] and "GET /b" in f[0][3]
    s2 = sp({"$ref": "#/components/schemas/E"})
    s2["components"]["schemas"]["E"] = ERR  # same shape via $ref
    assert hits(s2, "error-shape") == []


# --- lists
def lst_op(schema, params=()):
    return get_op(parameters=list(params), responses={"200": js(schema), "401": {"description": "x"}})


def q(name, **sch):
    return {"name": name, "in": "query", "schema": {"type": "integer", **sch}}


def test_bare_array():
    arr = {"type": "array", "items": OBJ}
    assert len(hits(one("get", lst_op(arr)), "bare-array")) == 1
    assert hits(one("get", lst_op({"type": "object", "properties": {"items": arr}})), "bare-array") == []
    assert hits(one("post", lst_op(arr) | {"security": [{"k": []}]}), "bare-array") == []


def test_list_unbounded_and_no_cursor():
    wrapped = {"type": "object", "properties": {"items": {"type": "array", "items": OBJ}}}
    f = one("get", lst_op(wrapped))
    assert len(hits(f, "list-unbounded")) == 1 and len(hits(f, "list-no-cursor")) == 1
    good = one("get", lst_op(wrapped, [q("limit", maximum=100), q("cursor")]))
    assert hits(good, "list-unbounded") == [] and hits(good, "list-no-cursor") == []
    assert len(hits(one("get", lst_op(wrapped, [q("limit"), q("cursor")])), "list-unbounded")) == 1
    assert hits(one("get", lst_op(wrapped, [q("per_page", exclusiveMaximum=50)])), "list-unbounded") == []
    assert hits(one("get", lst_op(OBJ)), "list-unbounded") == []


def test_post_not_retryable():
    op = get_op()
    assert len(hits(one("post", op), "post-not-retryable")) == 1
    h = {"name": "idempotency-key", "in": "header"}
    assert hits(one("post", get_op(parameters=[h])), "post-not-retryable") == []
    assert hits(one("post", get_op(**{"x-idempotent": "natural key"})), "post-not-retryable") == []
    assert len(hits(one("post", get_op(**{"x-idempotent": ""})), "post-not-retryable")) == 1
    assert hits(one("put", op), "post-not-retryable") == []


def test_no_precondition():
    assert len(hits(one("patch", get_op()), "no-precondition")) == 1
    assert hits(one("patch", get_op(parameters=[{"name": "If-Match", "in": "header"}])), "no-precondition") == []
    body = {"content": {"application/json": {"schema": {"type": "object", "properties": {"row_version": {"type": "integer"}}}}}}
    assert hits(one("put", get_op(requestBody=body)), "no-precondition") == []
    assert hits(one("post", get_op()), "no-precondition") == []


# --- schema rules
def test_money_float():
    inv = {"type": "object", "properties": {"amount": {"type": "number"}, "totalPrice": {"type": ["number", "null"]},
                                            "fee_pct": {"anyOf": [{"type": "number"}]}, "cost": {"type": "integer"},
                                            "description": {"type": "number"}}}
    f = hits(spec(schemas={"Invoice": inv}), "money-float")
    ctxs = sorted(x[2] for x in f)
    assert ctxs == ["schema Invoice.amount", "schema Invoice.fee_pct", "schema Invoice.totalPrice"]


def test_money_float_nested_and_inline():
    s = spec(schemas={"B": {"type": "object", "properties": {"lines": {"type": "array", "items": {"type": "object", "properties": {"balance": {"type": "number"}}}}}}})
    assert len(hits(s, "money-float")) == 1
    body = {"content": {"application/json": {"schema": {"allOf": [{"properties": {"subtotal": {"type": "number"}}}]}}}}
    assert len(hits(one("post", get_op(requestBody=body)), "money-float")) == 1


def test_naive_datetime():
    sch = {"type": "object", "properties": {"created_at": {"type": "string"}, "updatedAt": {"type": "string", "format": "date"},
                                            "ok_at": {"type": "string", "format": "date-time"}, "format": {"type": "string"},
                                            "flat": {"type": "string"}, "seen_at": {"type": "integer"}}}
    ctxs = sorted(x[2] for x in hits(spec(schemas={"E": sch}), "naive-datetime"))
    assert ctxs == ["schema E.created_at", "schema E.updatedAt"]


def test_duplicate_operation_id():
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}})
    assert len(hits(s, "duplicate-operation-id")) == 1
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="y")}})
    assert hits(s, "duplicate-operation-id") == []


def test_verb_path():
    assert len(hits(spec({"/getUsers": {"get": get_op()}}), "verb-path")) == 1
    assert len(hits(spec({"/v1/create-user/{id}": {"get": get_op()}}), "verb-path")) == 1
    assert len(hits(spec({"/v1/create_user": {"get": get_op()}}), "verb-path")) == 1
    assert hits(spec({"/users/{getId}": {"get": get_op()}}), "verb-path") == []
    assert hits(spec({"/gettysburg": {"get": get_op()}}), "verb-path") == []


# --- suppression
def test_suppression():
    op = get_op(operationId="a")
    del op["security"]
    op["x-lint-ignore"] = {"no-security": "internal"}
    findings, supp = L.lint(one("get", op))
    assert [f for f in findings if f[1] == "no-security"] == [] and supp == 1
    for bad in ("", "  ", 5, None):
        op["x-lint-ignore"] = {"no-security": bad}
        assert len(hits(one("get", op), "no-security")) == 1
    op["x-lint-ignore"] = {"no-such-rule": "why"}
    assert len(hits(one("get", op), "bad-ignore")) == 1


def test_property_suppression():
    sch = {"type": "object", "properties": {"amount": {"type": "number", "x-lint-ignore": {"money-float": "legacy"}}}}
    findings, supp = L.lint(spec(schemas={"I": sch}))
    assert [f for f in findings if f[1] == "money-float"] == [] and supp == 1


# --- robustness
def test_webhooks_ignored():
    s = spec(webhooks={"x": {"post": {"responses": {}}}})
    assert run(s) == []


def test_refs_and_escapes():
    s = spec({"/a~b/{id}": {"$ref": "#/components/pathItems/P"}},
             components={"securitySchemes": {"k": {}},
                         "pathItems": {"P": {"get": {"$ref": "#/x"}, "post": get_op(operationId="p")}},
                         "parameters": {"Id": {"name": "id", "in": "path"}},
                         "responses": {"R": js({"$ref": "#/components/schemas/Loop"})},
                         "schemas": {"Loop": {"$ref": "#/components/schemas/Loop"},
                                     "A": {"$ref": "#/components/schemas/B"}, "B": {"$ref": "#/components/schemas/A"},
                                     "S p": {"type": "object", "properties": {"amount": {"type": "string"}}}}})
    run(s)
    op = get_op(parameters=[{"$ref": "#/components/parameters/Id"}, {"$ref": "https://x/y"}, {"$ref": "#/nope"}],
                requestBody={"$ref": "#/components/requestBodies/Missing"},
                responses={"200": {"$ref": "#/components/responses/R"}, "401": {"$ref": "#/components/schemas/S%20p"},
                           "404": {"$ref": "#/components/schemas/A"}, "400": {"$ref": "http://r/x"}})
    f = run(spec({"/w/{id}": {"put": op}}, components={"securitySchemes": {"k": {}}, "schemas": {"S p": ERR, "A": {"$ref": "#/components/schemas/B"}, "B": {"$ref": "#/components/schemas/A"}}, "responses": {"R": js({"$ref": "#/components/schemas/Loop"}), }}))
    assert isinstance(f, list)


def test_pointer_escapes():
    L._ROOT = {"a/b": {"c~d": {"v": 1}}, "l": [10, 20]}
    assert L.lookup("#/a~1b/c~0d") == {"v": 1}
    assert L.lookup("#/l/1") == 20
    assert L.lookup("#/l/9") is None and L.lookup("#/zz") is None and L.lookup("http://x#/a") is None


GARBAGE = [None, 1, "s", [], {}, True, False, [None], {"a": None}, 3.5]


@pytest.mark.parametrize("junk", GARBAGE)
def test_wrong_types_everywhere_never_raise(junk):
    base = spec({"/w/{id}": {"parameters": junk, "get": get_op(), "put": get_op(operationId="p")}},
                schemas={"I": {"type": "object", "properties": {"amount": {"type": "number"}}}})

    def mutate(node):
        if isinstance(node, dict):
            for k in list(node):
                saved = node[k]
                node[k] = copy.deepcopy(junk)
                yield
                node[k] = saved
                yield from mutate(saved)
        elif isinstance(node, list):
            for i in range(len(node)):
                saved = node[i]
                node[i] = copy.deepcopy(junk)
                yield
                node[i] = saved
                yield from mutate(saved)
    for _ in mutate(base):
        if isinstance(base, dict) and isinstance(base.get("openapi"), str):
            L.lint(base)


def test_boolean_and_31_schemas():
    s = spec(one("get", get_op(responses={"200": js(True), "401": {"description": "x"}}))["paths"],
             schemas={"T": True, "U": {"type": ["number", "null"], "properties": True}})
    s["openapi"] = "3.1.0"
    run(s)
    s = spec(one("get", get_op(responses={"200": js(False)}))["paths"])
    run(s)


# --- CLI
def cli(args, stdin=None):
    return subprocess.run([sys.executable, "-I", str(SCRIPT), *args], input=stdin, capture_output=True, text=True)


def test_cli_exit_codes_and_output(tmp_path):
    good, bad, warn = tmp_path / "g.json", tmp_path / "b.json", tmp_path / "w.json"
    good.write_text(json.dumps(spec()))
    op = get_op(); del op["security"]
    bad.write_text(json.dumps(one("get", op)))
    warn.write_text(json.dumps(one("post", get_op())))
    r = cli([str(good)])
    assert r.returncode == 0 and "0 errors, 0 warnings, 0 suppressed" in r.stdout
    r = cli([str(bad)])
    assert r.returncode == 1 and r.stdout.startswith("ERROR no-security GET /widgets: ")
    assert cli([str(warn)]).returncode == 0
    assert cli([str(warn), "--strict"]).returncode == 1
    r = cli(["-"], stdin=json.dumps(spec()))
    assert r.returncode == 0


def test_cli_usage_and_bad_input(tmp_path):
    assert cli([]).returncode == 2
    assert cli([str(tmp_path / "missing.json")]).returncode == 2
    p = tmp_path / "x.json"
    p.write_text("not json: [")
    r = cli([str(p)])
    assert r.returncode == 2 and r.stderr and "Traceback" not in r.stderr
    p.write_text(json.dumps({"swagger": "2.0"}))
    assert cli([str(p)]).returncode == 2
    p.write_text("[1]")
    assert cli([str(p)]).returncode == 2
    assert cli([str(p), "--bogus"]).returncode == 2
