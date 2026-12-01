import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "openapi_lint.py"
sys.path.insert(0, str(SCRIPT.parent))
sys.dont_write_bytecode = True
import openapi_lint as L  # noqa: E402

E, W = "ERROR", "WARN"


def js(schema, **kw):
    return {"description": "ok", "content": {"application/json": {"schema": schema}}, **kw}


OBJ = {"type": "object", "properties": {"id": {"type": "string"}}}
R401, DESC = {"401": {"description": "no"}}, {"description": "x"}
IDEM = {"x-idempotent": "n"}


def ref(name):
    return {"$ref": "#/components/schemas/" + name}


def get_op(**kw):
    return {"security": [{"k": []}], "responses": {"200": js(OBJ), **R401}, **kw}


def spec(paths=None, schemas=None, **extra):
    s = {"openapi": "3.0.3", "info": {"title": "t", "version": "1"}, "paths": paths if paths is not None else {"/widgets": {"get": get_op()}},
         "components": {"securitySchemes": {"k": {"type": "apiKey", "in": "header", "name": "x"}}, "schemas": schemas or {}}}
    s.update(extra)
    return s


def run(s):
    return L.lint(s)[0]


def pairs(s):
    return sorted((f[0], f[1]) for f in run(s))


def one(method, op, path="/widgets", **kw):
    return spec({path: {method: op}}, **kw)


def post(**kw):
    return one("post", get_op(responses={"201": js(OBJ), **R401}, **kw))


def both_orders(paths, schemas=None, **extra):
    """The same document with its paths in either order must lint identically."""
    fwd, rev = spec(paths, schemas, **extra), spec(dict(reversed(list(paths.items()))), schemas, **extra)
    assert pairs(fwd) == pairs(rev)
    return pairs(fwd)


def cli(tmp_path, capsys, doc, *args, raw=None, name="s.json"):
    p = tmp_path / name
    p.write_bytes(raw) if raw is not None else p.write_text(json.dumps(doc))
    code = L.main([str(p), *args])
    cap = capsys.readouterr()
    return code, cap.out, cap.err


def test_clean_spec_has_no_findings():
    assert run(spec()) == []


# --- security: no-security, bad-security, unknown-security, key-in-query
def test_no_security_and_null_falls_back_to_document_security():
    op = get_op()
    del op["security"]
    assert pairs(one("get", op)) == [(E, "no-security")]
    assert pairs(one("get", op) | {"security": [{"k": []}]}) == []
    assert pairs(one("get", get_op(security=None)) | {"security": [{"k": []}]}) == []
    assert pairs(one("get", get_op(security=[])) | {"security": [{"k": []}]}) == []  # [] is an explicit "public"


@pytest.mark.parametrize("sec", [[], [{}], [{"k": []}, {}]])
def test_public_security_needs_no_401(sec):
    assert pairs(one("get", get_op(security=sec, responses={"200": js(OBJ)}))) == []
    assert pairs(one("get", get_op(security=[{"k": []}], responses={"200": js(OBJ)}))) == [(E, "missing-error")]


def test_unknown_security():
    assert pairs(one("get", get_op(security=[{"nope": []}]))) == [(E, "unknown-security")]
    assert pairs(one("get", get_op(security=[{"k": []}, {"nope": []}]))) == [(E, "unknown-security")]


def test_bad_security():
    for bad, text in (("k", "list"), ([None], "NoneType"), (["k"], "str"), ([{"k": "x"}], "scopes must be a list")):
        got = [f for f in run(one("get", get_op(security=bad))) if f[1] == "bad-security"]
        assert got and got[0][0] == E and text in got[0][3], (bad, got)
    for scheme in ({}, {"type": "bogus"}, {"type": ["apiKey"]}, {"type": "apiKey", "name": "x"}, {"type": "apiKey", "in": "header"},
                   {"type": "apiKey", "in": "body", "name": "x"}, {"type": "http"}, {"type": "http", "scheme": 5}, {"type": "oauth2"},
                   {"type": "oauth2", "flows": []}, {"type": "openIdConnect"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = scheme
        assert pairs(s) == [(E, "bad-security")], scheme
    for scheme in (None, "x"):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = scheme
        assert pairs(s) == [(E, "bad-method")], scheme
    for good in ({"type": "apiKey", "in": "cookie", "name": "c"}, {"type": "http", "scheme": "bearer"}, {"type": "oauth2", "flows": {}},
                 {"type": "oauth2", "flows": {"implicit": {}}}, {"type": "openIdConnect", "openIdConnectUrl": "https://x"}, {"type": "mutualTLS"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = good
        assert pairs(s) == [], good


def test_key_in_query_also_through_a_ref():
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"type": "apiKey", "in": "query", "name": "key"}
    assert pairs(s) == [(W, "key-in-query")]
    s["components"]["securitySchemes"] = {"k": {"$ref": "#/components/securitySchemes/real"}, "real": {"type": "apiKey", "in": "query", "name": "key"}}
    assert pairs(s) == [(W, "key-in-query")]
    s["components"]["securitySchemes"]["real"]["in"] = "header"
    assert pairs(s) == []


# --- responses: no-success-response, no-response-schema, missing-error
def test_no_success_response_and_codes():
    assert pairs(one("get", get_op(responses={"404": DESC, **R401}))) == [(E, "no-success-response")]
    assert pairs(one("get", get_op(responses={"x-note": "s", **R401}))) == [(E, "no-success-response")]  # x-* is not a response
    for code in ("200", "301", "2XX", "2xx"):
        assert pairs(one("get", get_op(responses={code: js(OBJ), **R401}))) == []


def test_default_only_response_is_the_success_response_and_is_checked():
    assert pairs(one("get", get_op(responses={"default": js(OBJ)}))) == [(E, "missing-error")]
    for bad in (DESC, js({}), {"content": {"application/json": {}}}):
        assert (E, "no-response-schema") in pairs(one("get", get_op(responses={"default": bad})))
    assert (E, "bare-array") in pairs(one("get", get_op(responses={"default": js({"type": "array", "items": {}})})))


@pytest.mark.parametrize("resp", [{"description": "x"}, js({}), {"content": {"application/problem+json": {}}}, js(True), js({"title": "t"}),
                                  js({"description": "d", "example": {"a": 1}, "deprecated": True, "$comment": "c", "default": 1, "examples": [1]}),
                                  js({"x-foo": 1}), {"content": {"*/*": {}}}, js(ref("Empty")), js({"$ref": "#/components/schemas/Empty", "description": "x"}),
                                  js(ref("Chain")), {"content": {"application/json": {"example": {"a": 1}}}}])
def test_no_response_schema(resp):
    assert pairs(one("get", get_op(responses={"200": resp, **R401}), schemas={"Empty": {}, "Chain": ref("Empty")})) == [(E, "no-response-schema")]


def lint_schema(schema, version="3.0.3", schemas=None):
    s = one("get", get_op(responses={"200": js(schema), **R401}), schemas={"Empty": {}, "Any": {"nullable": True}, "Full": OBJ, "F": False, **(schemas or {})})
    return pairs(s | {"openapi": version})


@pytest.mark.parametrize("schema", [{"allOf": [{}]}, {"allOf": [True]}, {"anyOf": [{}]}, {"anyOf": [True]}, {"anyOf": []}, {"allOf": []}, {"nullable": True},
                                    {"readOnly": True}, {"writeOnly": True}, {"externalDocs": {"url": "x"}}, {"xml": {"name": "a"}},
                                    {"allOf": [ref("Empty")], "description": "d"}, {"anyOf": [{}, {"description": "y"}]}, ref("Any"), {"$ref": "#/components/schemas/Any", "nullable": True},
                                    {"allOf": [ref("Self")]}, ref("Self")])
@pytest.mark.parametrize("version", ["3.0.3", "3.1.0"])
def test_schemas_that_constrain_nothing_are_empty(schema, version):
    assert lint_schema(schema, version, {"Self": {"allOf": [ref("Self")]}}) == [(E, "no-response-schema")]


def test_schema_state_directions_and_3x_siblings():
    for v in ("3.0.3", "3.1.0"):
        assert lint_schema({"allOf": [{}, {"type": "object"}]}, v) == [] and lint_schema({"oneOf": [{"type": "string"}, {}]}, v) == []
        assert (E, "no-response-schema") in lint_schema(ref("F"), v) and (E, "no-response-schema") in lint_schema({"allOf": [False]}, v)
    assert lint_schema({"$ref": "#/components/schemas/Empty", "type": "object"}) == [(E, "no-response-schema")]  # 3.0: siblings of $ref are ignored
    assert lint_schema({"$ref": "#/components/schemas/Empty", "type": "object"}, "3.1.0") == []
    alias = {"A": {"$ref": "#/components/schemas/Empty", "type": "object", "properties": {"a": {"type": "string"}}}}
    assert lint_schema(ref("A"), "3.1.0", alias) == []  # real siblings at the second hop
    for v, want in (("3.0.3", [(W, "no-precondition")]), ("3.1.0", [])):
        rb = {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/V", "properties": {"version": {}}}}}}
        put = one("put", get_op(responses={"200": js(OBJ), "400": DESC, **R401}, requestBody=rb), "/w", schemas={"V": {}}) | {"openapi": v}
        assert pairs(put) == want, v
    arr = {"$ref": "#/components/schemas/Full", "type": "array", "items": {}}
    assert lint_schema(arr) == [] and lint_schema(arr, "3.1.0") == [(E, "bare-array")]


def test_non_empty_schemas_are_not_empty():
    for schema in ({"type": "object"}, {"anyOf": [{}, {"type": "string"}]}, {"type": "string"}, OBJ, ref("Full"), {"nullable": True, "type": "object"},
                   {"allOf": [ref("Full")], "description": "d"}, {"$ref": "#/components/schemas/Alias"}):
        assert pairs(one("get", get_op(responses={"200": js(schema), **R401}), schemas={"Full": OBJ, "Alias": {"$ref": "#/components/schemas/Full", "description": "d"}})) == [], schema
    s = one("get", get_op(responses={"200": js({"$ref": "#/components/schemas/Empty", "type": "object", "properties": {"a": {"type": "string"}}}), **R401}),
            schemas={"Empty": {}}) | {"openapi": "3.1.0"}
    assert pairs(s) == []  # a $ref with real siblings is not a pure ref


@pytest.mark.parametrize("resp", [None, "x", [], 5, js(False), js("x"), js(5), js([]), {"content": {"application/json": None}},
                                  {"content": {"application/json": "x"}}, {"content": {"application/json": []}}, {"content": {"application/json": False}},
                                  {"content": {"application/json": 1}}, {"content": {"application/json": {"schema": "x"}}}])
def test_null_and_junk_responses_are_errors(resp):
    for code in ("200", "404"):
        assert (E, "no-response-schema") in pairs(one("get", get_op(responses={"200": js(OBJ), **R401, code: resp}))), (resp, code)


def test_body_less_successes():
    for resp in ({"content": {"text/csv": {}}}, {"description": "x", "content": {"text/csv": {"schema": {"type": "string"}}}}):
        assert pairs(one("get", get_op(responses={"200": resp, **R401}))) == []
    for code in ("204", "205", "304"):
        assert pairs(one("get", get_op(responses={code: DESC, **R401}))) == []
    assert pairs(one("head", get_op(responses={"200": DESC, **R401}))) == []


def test_location_header_needs_no_content():
    resp = {"description": "x", "headers": {"Location": {"schema": {"type": "string"}}}}
    p = lambda r: one("post", get_op(responses={**r, **R401, "400": DESC}, **IDEM))  # noqa: E731
    for code in ("201", "202"):
        assert pairs(p({code: resp})) == [] and pairs(p({code: {"headers": {"location": {}}}})) == []
    assert pairs(p({"200": resp})) == [(E, "no-response-schema")] == pairs(p({"201": DESC}))


def test_missing_error_groups():
    op = {"security": [{"k": []}], "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
          "requestBody": {"content": {"application/json": {"schema": OBJ}}}, "x-idempotent": "n", "responses": {"200": js(OBJ)}}
    f = [x for x in run(one("put", op, "/w/{id}")) if x[1] == "missing-error"]
    assert sorted((x[0], x[3].split(" documents")[0].split(" has")[0]) for x in f) == [(E, "operation"), (E, "operation"), (E, "secured operation")]
    op["responses"].update({"401": DESC, "404": DESC, "422": DESC})
    assert pairs(one("put", op, "/w/{id}")) == [(W, "no-precondition")]
    for code in ("default", "4XX", "4xx"):
        op["responses"] = {"200": js(OBJ), code: DESC}
        assert (E, "missing-error") not in pairs(one("put", op, "/w/{id}"))
    op["responses"] = {"200": js(OBJ), "401": DESC, "404": DESC, "400": DESC}
    assert pairs(one("put", op, "/w/{id}")) == [(W, "no-precondition")]
    assert pairs(one("get", get_op(responses={"200": js(OBJ), "401": DESC}), "/w/{id}")) == [(E, "missing-error")]  # path parameter, no 404


def test_missing_error_for_ref_request_body_and_path_level_params():
    s = spec({"/w": {"post": get_op(requestBody={"$ref": "#/components/requestBodies/B"}, **IDEM)}},
             components={"securitySchemes": {"k": {"type": "http", "scheme": "basic"}}, "requestBodies": {"B": {"content": {"application/json": {"schema": OBJ}}}}})
    assert pairs(s) == [(E, "missing-error")]
    assert pairs(spec({"/w/{id}": {"parameters": [{"name": "id", "in": "path", "required": True}], "get": get_op()}})) == [(E, "missing-error")]


# --- bare-array
ARR = {"type": "array", "items": OBJ}


@pytest.mark.parametrize("schema", [ARR, ref("L"), {"anyOf": [ref("L"), {"type": "null"}]}, {"allOf": [ref("L")]}, {"oneOf": [{"type": "string"}, ARR]},
                                    {"type": ["array", "null"]}, {"allOf": [{"anyOf": [{"oneOf": [ref("L")]}]}]}, {"$ref": "#/components/schemas/L", "type": "object"},
                                    ref("Cyc"), ref("Chain")])
def test_bare_array_is_an_error(schema):
    s = one("get", get_op(responses={"200": js(schema), **R401}), schemas={"L": ARR, "Cyc": {"anyOf": [ref("Cyc"), ARR]}, "Chain": ref("L")})
    assert pairs(s) == [(E, "bare-array")]


@pytest.mark.parametrize("schema", [OBJ, {"type": "object", "properties": {"items": ARR}}, {"anyOf": [OBJ, {"type": "null"}]}, ref("O"), {"type": "string"},
                                    ref("Cyc"), {"type": "object", "additionalProperties": ARR}, {"not": ARR}])
def test_non_arrays_are_not_bare_arrays(schema):
    assert pairs(one("get", get_op(responses={"200": js(schema), **R401}), schemas={"O": OBJ, "Cyc": {"anyOf": [ref("Cyc"), OBJ]}})) == []


def test_bare_array_only_on_get_success():
    assert pairs(one("post", get_op(responses={"201": js(ARR), "400": DESC, **R401}, **IDEM))) == []
    assert pairs(one("get", get_op(responses={"200": js(OBJ), "400": js(ARR), **R401}))) == []  # an error body is not the list
    assert pairs(one("get", get_op(responses={"200": js(ARR), **R401}))) == [(E, "bare-array")]


# --- post-not-retryable, idempotency-optional, no-precondition
def test_post_rules():
    key = lambda **kw: {"name": "Idempotency-Key", "in": "header", **kw}  # noqa: E731
    assert pairs(post()) == [(W, "post-not-retryable")]
    assert pairs(post(parameters=[key(required=True)])) == []
    assert pairs(post(parameters=[{"name": "idempotency-key", "in": "header", "required": True}])) == []  # header names are case-insensitive
    assert pairs(post(parameters=[key()])) == [(W, "idempotency-optional")]
    assert pairs(post(parameters=[key(required="true")])) == [(W, "idempotency-optional")]
    assert pairs(post(parameters=[{"$ref": "#/components/parameters/K"}]) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"],
                                                                                      "parameters": {"K": key(required=True)}}}) == []
    assert pairs(post(**{"x-idempotent": "state guarded"})) == []
    assert pairs(post(parameters=[key()], **{"x-idempotent": "state guarded"})) == []  # a repeat is safe: an optional key is fine
    assert pairs(post(**{"x-idempotent": " "})) == [(W, "post-not-retryable")]
    assert pairs(post(**{"x-idempotent": True})) == [(W, "post-not-retryable")]
    assert pairs(one("put", get_op(responses={"200": js(OBJ), "400": DESC, **R401}, **{"x-concurrency": "x"}))) == []  # only a POST needs a key


def test_header_parameters_merge_case_insensitively_and_the_operation_wins():
    key = lambda name, req: {"name": name, "in": "header", "required": req}  # noqa: E731
    s = spec({"/p": {"parameters": [key("Idempotency-Key", False)], "post": get_op(responses={"201": js(OBJ), **R401}, parameters=[key("idempotency-key", True)])}})
    assert pairs(s) == []
    s = spec({"/p": {"parameters": [key("Idempotency-Key", True)], "post": get_op(responses={"201": js(OBJ), **R401})}})
    assert pairs(s) == []  # a path-level key counts
    merged = lambda a, b: len(L.merged_params({"parameters": [a]}, {"parameters": [b]}, L.Run(), "x"))  # noqa: E731
    assert merged(key("X-Key", True), key("x-key", False)) == 1 and merged({"name": "Q", "in": "query"}, {"name": "q", "in": "query"}) == 2


def body(**p):
    return {"content": {"application/json": {"schema": {"type": "object", "properties": p}}}}


def test_put_patch_preconditions():
    put = lambda **kw: one("put", get_op(responses={"200": js(OBJ), "400": DESC, **R401}, **kw), "/w")  # noqa: E731
    assert pairs(put(requestBody=body(a={"type": "string"}))) == [(W, "no-precondition")]
    assert pairs(put()) == [(W, "no-precondition")]  # no body at all
    for k in ("version", "etag", "revision", "row_version"):
        assert pairs(put(requestBody=body(**{k: {"type": "string"}}))) == []
    assert pairs(put(parameters=[{"name": "If-Match", "in": "header", "required": True}])) == []
    assert pairs(put(**{"x-concurrency": "last write wins"})) == []
    assert pairs(put(**{"x-concurrency": " "})) == [(W, "no-precondition")]
    assert pairs(one("patch", get_op(responses={"200": js(OBJ), "400": DESC, **R401}), "/w")) == [(W, "no-precondition")]
    assert pairs(one("delete", get_op(responses={"200": js(OBJ), **R401}), "/w")) == []  # only PUT and PATCH


def test_version_property_found_through_refs_and_compositions():
    ver = {"type": "object", "properties": {"version": {"type": "integer"}}}
    for schema in (ref("V"), {"allOf": [OBJ, ref("V")]}, {"anyOf": [OBJ, ref("V")]}, {"oneOf": [OBJ, {"allOf": [ref("V")]}]}, ref("Chain"),
                   {"$ref": "#/components/schemas/V", "type": "object"}, {"allOf": [ref("Cyc"), ref("V")]}):
        op = get_op(responses={"200": js(OBJ), "400": DESC, **R401}, requestBody={"content": {"application/json": {"schema": schema}}})
        assert pairs(one("put", op, "/w", schemas={"V": ver, "Chain": ref("V"), "Cyc": {"allOf": [ref("Cyc")]}})) == [], schema
    op = get_op(responses={"200": js(OBJ), "400": DESC, **R401}, requestBody={"content": {"application/json": {"schema": {"allOf": [ref("Cyc"), OBJ]}}}})
    assert pairs(one("put", op, "/w", schemas={"Cyc": {"allOf": [ref("Cyc")]}})) == [(W, "no-precondition")]  # a cycle neither hangs nor finds one
    op["requestBody"] = {"$ref": "#/components/requestBodies/B"}
    s = one("put", op, "/w") | {"components": {"securitySchemes": spec()["components"]["securitySchemes"], "requestBodies": {"B": body(version={"type": "string"})}}}
    assert pairs(s) == []


def test_discriminator_inheritance_lints_the_same_in_both_path_orders():
    pet = {"oneOf": [ref("Cat"), ref("Dog")], "properties": {"kind": {"type": "string"}}}
    schemas = {"Pet": pet, "Cat": {"allOf": [ref("Pet"), {"type": "object", "properties": {"version": {"type": "integer"}}}]}, "Dog": {"allOf": [ref("Pet")]}}
    paths = {"/p": {"get": get_op(responses={"200": js(ref("Pet")), **R401})},
             "/c": {"put": get_op(responses={"200": js(ref("Cat")), "400": DESC, **R401}, requestBody={"content": {"application/json": {"schema": ref("Cat")}}})}}
    for version in ("3.0.3", "3.1.0"):
        assert both_orders(paths, schemas, openapi=version) == []
    schemas["Cat"] = {"allOf": [ref("Pet")]}  # no version property anywhere: found whatever the order
    assert both_orders(paths, schemas) == [(W, "no-precondition")]


# --- duplicate-operation-id
def test_duplicate_operation_ids_are_one_finding_per_id_at_the_root():
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}, "/c": {"get": get_op(operationId="y")}})
    f = [x for x in run(s) if x[1] == "duplicate-operation-id"]
    assert [(x[0], x[2]) for x in f] == [(E, "document")]
    assert pairs(s | {"x-lint-ignore": {"duplicate-operation-id": "generated"}}) == []
    assert both_orders({"/b": {"get": get_op(operationId="x")}, "/a": {"get": get_op(operationId="x")}}) == [(E, "duplicate-operation-id")]
    assert pairs(spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="y")}, "/c": {"get": get_op()}, "/d": {"get": get_op()}})) == []
    assert pairs(spec({"/a": {"get": get_op(operationId=5)}, "/b": {"get": get_op(operationId=5)}})) == []  # not a string: no id


# --- unresolved-ref and bad-method fail closed
def bad_ref(**kw):
    return spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/components/schemas/Nope"}), **R401})}, **kw})


@pytest.mark.parametrize("make", [
    lambda: spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "#/components/schemas/Nope"}}}}, **IDEM)}}),
    lambda: spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "models.yaml#/Order"}}}}, **IDEM)}}),
    lambda: spec(schemas={"A": {"allOf": [{"$ref": "#/components/schemas/Nope"}]}}),
    lambda: spec(schemas={"A": {"type": "object", "additionalProperties": {"$ref": "#/components/schemas/Nope"}}}),
    lambda: spec(schemas={"A": {"type": "object", "properties": {"p": {"$ref": "#/nope"}}}}),
    lambda: spec(schemas={"A": {"type": "array", "prefixItems": [{"$ref": "#/nope"}]}}),
    lambda: spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/components/responses/Nope"}, **R401})}}),
    lambda: spec({"/a": {"$ref": "#/nope"}, "/b": {"get": get_op()}}), lambda: spec({"/a": {"$ref": "./a.yaml"}, "/b": {"get": get_op()}}),
    lambda: spec({"/a": {"get": get_op()}}, schemas={"A": {"$ref": 5}}),
    lambda: spec({"/a": {"get": get_op(parameters=[{"$ref": "#/components/parameters/Nope"}])}}),
    lambda: spec({"/a": {"get": get_op(security=[{"k": []}], responses={"200": js(OBJ), "401": {"$ref": "#/nope"}})}}),
    lambda: spec({"/a": {"get": get_op(responses={"200": {"description": "x", "headers": {"h": {"$ref": "#/nope"}}}, **R401})}}),
    lambda: spec({"/a": {"get": get_op()}}, schemas={"A": ref("B"), "B": ref("A")}),  # a cycle of pure refs
    lambda: spec({"/a": {"get": get_op()}}, schemas={"A": {"$ref": "#/components/schemas/A"}}),
    lambda: spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/components/responses/R"}, **R401})}}) | {"components": {
        "securitySchemes": spec()["components"]["securitySchemes"], "responses": {"R": {"$ref": "#/components/responses/R"}}}},
    lambda: spec({"/a": {"get": get_op()}}) | {"x-top": {"a": 1}, "info": {"title": "t", "version": "1", "contact": {"$ref": "#/nope"}}},
    lambda: spec({"/a": {"get": get_op()}}, tags=[{"name": "t", "externalDocs": {"$ref": "other.json"}}]),
])
def test_dangling_remote_cyclic_and_malformed_refs_are_errors_everywhere(make):
    s = make()
    assert (E, "unresolved-ref") in pairs(s)
    s["paths"] = dict(reversed(list(s["paths"].items())))
    assert (E, "unresolved-ref") in pairs(s)


def test_a_ref_to_the_document_itself_resolves():
    assert pairs(spec({"/a": {"get": get_op()}}, schemas={"A": {"$ref": "#"}})) == []


def test_recursive_schemas_are_not_cyclic_refs():
    tree = {"type": "object", "properties": {"children": {"type": "array", "items": ref("Node")}}}
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js(ref("Node")), **R401})}}, schemas={"Node": tree})) == []
    assert pairs(spec({"/a": {"get": get_op()}}, schemas={"A": {"allOf": [ref("A")]}, "B": {"anyOf": [ref("B"), ref("A")]}})) == []


@pytest.mark.parametrize("make", [
    lambda: spec({"/a": {"put": {"$ref": "#/x-o/O"}}}) | {"x-o": {"O": get_op(responses={"200": {"$ref": "#/nope"}}, requestBody={"$ref": "r.yaml"})}},
    lambda: spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/x-r/R"}, **R401})}}) | {"x-r": {"R": {"description": "x", "content": {"application/json": {
        "schema": {"$ref": "other.yaml#/X"}}}}}},
    lambda: spec({"/a": {"$ref": "#/x-p/A"}}) | {"x-p": {"A": {"parameters": [{"$ref": "p.yaml"}], "get": get_op()}}},
    lambda: spec({"/a": {"get": get_op(parameters=[{"$ref": "#/x-q/P"}])}}) | {"x-q": {"P": {"name": "n", "in": "query", "schema": {"$ref": "#/nope"}}}},
    lambda: spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/x-m/O"}), **R401})}}) | {"x-m": {"O": {"type": "object", "properties": {"p": {"$ref": "#/nope"}}}}},
    lambda: spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/components/x-m/O"}), **R401})}}) | {"components": {
        "securitySchemes": spec()["components"]["securitySchemes"], "x-m": {"O": {"type": "object", "properties": {"p": {"$ref": "#/nope"}}}}}},
    lambda: spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/x-m/A"}), **R401})}}) | {"x-m": {"A": {"$ref": "#/x-m/B"}, "B": {"$ref": "#/x-m/C"}, "C": {"$ref": "#/nope"}}},
])
def test_refs_that_resolve_into_extension_places_are_scanned_too(make):
    s = make()
    assert (E, "unresolved-ref") in pairs(s)
    s["paths"] = dict(reversed(list(s["paths"].items())))
    assert (E, "unresolved-ref") in pairs(s)


def test_an_operation_carrying_a_ref_is_a_bad_method():
    for target in ("#/x-o/O", "#/paths/~1ok/get"):
        s = spec({"/ok": {"get": get_op()}, "/a": {"post": {"$ref": target, "security": []}}}) | {"x-o": {"O": get_op()}}
        assert (E, "bad-method") in pairs(s), target


def test_a_ref_string_directly_inside_a_name_map_is_an_error_but_not_in_properties():
    for key in ("content", "responses"):
        op = get_op()
        if key == "content":
            op["responses"]["200"] = {"description": "x", "content": {"$ref": "r.yaml"}}
        else:
            op["responses"] = {"$ref": "r.yaml"}
        assert (E, "unresolved-ref") in pairs(one("get", op)), key
    s = spec(schemas={"A": {"type": "object", "properties": {"$ref": "not-a-ref"}, "$defs": {"$ref": "x"}}})
    assert pairs(s) == []
    s = spec(schemas={"A": {"type": "object", "properties": {"$ref": {"type": "string"}, "example": {"$ref": "#/nope"}}}})
    assert pairs(s) == [(E, "unresolved-ref")]  # a property named $ref is a name; its siblings are still schemas
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op()}}) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"], "responses": {"$ref": "x"}}})


def test_refs_that_do_not_resolve_to_objects():
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"$ref": "#/info/title"}, "/b": {"get": get_op()}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/info/title"}, **R401})}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(parameters=[{"$ref": "#/info/title"}])}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(requestBody={"$ref": "#/info/title"})}}))
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/info/title"}
    assert (E, "unresolved-ref") in pairs(s)


def test_bad_methods():
    assert pairs(spec({"/a": {"get": None}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": None, "/b": {"get": get_op()}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": {"get": get_op(parameters=[5])}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": {"get": get_op(requestBody=5)}})) == [(E, "bad-method"), (E, "missing-error")]
    assert pairs(spec({"/a": {"get": get_op(), "purge": {}}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": {"get": get_op(), "GET": get_op()}})) == [(E, "bad-method")]  # `GET` is not a method key
    assert pairs(spec({"/a": {"get": get_op(), "post ": get_op()}})) == [(E, "bad-method")]
    for name in ("summary", "description", "servers", "x-extra"):
        assert pairs(spec({"/a": {"get": get_op(), name: {}}})) == [], name


@pytest.mark.parametrize("params", [{"name": "n"}, "x", {}])
def test_parameters_that_are_not_a_list_are_bad_methods(params):
    assert pairs(spec({"/a": {"get": get_op(parameters=params)}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": {"parameters": params, "get": get_op()}})) == [(E, "bad-method")]


def test_path_item_refs_merge_siblings_at_every_hop():
    s = spec({"/a": {"$ref": "#/x-items/A"}}) | {"x-items": {"A": {"$ref": "#/x-items/B", "get": get_op()}, "B": {"post": {"responses": {"200": js(OBJ)}}}}}
    assert pairs(s) == sorted([(E, "no-security"), (W, "post-not-retryable")])
    s = spec({"/a": {"$ref": "#/x/I", "get": get_op(security=None, responses={"200": js(OBJ)})}}) | {"x": {"I": {"get": get_op()}}}
    assert pairs(s) == [(E, "no-security")]  # the outer sibling wins over the target's operation
    s = spec({"/a": {"$ref": "#/components/pathItems/P"}}) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"], "pathItems": {"P": {"get": get_op()}}}}
    assert pairs(s) == [] and L.lint(s)[2] == 1


def test_extensions_webhooks_callbacks_and_example_data_are_not_scanned():
    s = spec({"x-internal": {"foo": 1}, "x-str": "s", "/a": {"get": get_op(**{"x-data": {"$ref": "#/nope"}}), "x-more": {"$ref": "#/nope"}}})
    s["components"]["x-vendor"] = {"a": {"$ref": "#/nope"}}
    s["components"]["schemas"]["S"] = {"type": "object", "default": {"$ref": "#/x"}, "enum": [{"$ref": "#/x"}], "const": {"$ref": "#/x"}, "x-data": {"$ref": "#/y"},
                                       "example": {"$ref": "#/x"}, "examples": [{"$ref": "#/x"}]}
    s["components"]["examples"] = {"E": {"value": {"$ref": "#/data"}, "externalValue": "https://x"}, "F": {"value": 1}}
    s["webhooks"] = {"w": {"post": {"requestBody": {"$ref": "#/nope"}}}}
    s["paths"]["/a"]["get"]["callbacks"] = {"cb": {"{$request.body#/u}": {"post": {"requestBody": {"$ref": "#/nope"}}}}}
    s["paths"]["/a"]["get"]["responses"]["200"]["content"]["application/json"]["examples"] = {"e": {"value": {"$ref": "#/x"}}}
    assert pairs(s) == []
    s["components"]["examples"]["G"] = {"$ref": "#/components/examples/Nope"}  # an Example Object ref is a real ref
    assert pairs(s) == [(E, "unresolved-ref")]
    s["paths"]["/a"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["bad"] = {"$ref": "#/components/examples/Nope2"}
    assert pairs(s) == [(E, "unresolved-ref")] * 2


def test_anchors_resolve_in_31_only():
    s = spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#oney"}), **R401})}}) | {"$defs": {"O": {"$anchor": "oney", "type": "object"}}}
    assert pairs(s) == [(E, "unresolved-ref")]
    assert pairs(s | {"openapi": "3.1.0"}) == []
    s["paths"]["/a"]["get"]["responses"]["200"] = js({"$ref": "#nope"})
    assert pairs(s | {"openapi": "3.1.0"}) == [(E, "unresolved-ref")]


@pytest.mark.parametrize("ref_", ["#/paths/~1a/get/security/²", "#/" + "9" * 5000, "#/paths/\ud800", "#/paths/~1a/get/security/1", "#/info/title/x"])
def test_odd_pointers_do_not_resolve(ref_):
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": ref_}), **R401})}}))


def test_pointer_into_a_list_resolves():
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/paths/~1a/get/security/0"}), **R401})}})) == []
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/info"}), **R401})}})) == []
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/components/schemas/a%20b"}), **R401})}}, schemas={"a b": OBJ})) == []  # %-escapes decode
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/components/schemas/a b%2"}), **R401})}}, schemas={"a b": OBJ}))


def test_vendor_extensions_inside_an_operation_are_not_scanned():
    assert pairs(one("get", get_op(**{"x-data": {"$ref": "#/nope"}}))) == []
    assert pairs(spec(schemas={"A": {"type": "object", "x-vendor": {"$ref": "#/nope"}}})) == []


def test_findings_do_not_depend_on_path_order():
    paths = {"/a": {"get": get_op(responses={"200": js({"$ref": "#/x-m/O"}), **R401})}, "/b": {"get": get_op(responses={"200": js({"$ref": "#/x-m/O"}), **R401})}}
    assert both_orders(paths, x_m=1, **{"x-m": {"O": {"type": "object", "properties": {"p": {"$ref": "#/nope"}}}}}) == [(E, "unresolved-ref")]
    paths = {"/a": {"get": get_op()}, "/b": {"get": get_op(security=None, responses={"200": js(OBJ)})}, "/c": {"$ref": "#/nope"}}
    assert both_orders(paths) == [(E, "no-security"), (E, "unresolved-ref")]


# --- ignores
def float_op(**kw):
    return get_op(responses={"200": js(OBJ)}, **kw)  # missing-error 401


def test_ignores_at_operation_path_item_response_scheme_and_root():
    assert pairs(one("get", float_op(**{"x-lint-ignore": {"missing-error": "legacy"}}))) == []
    s = one("get", float_op())
    s["paths"]["/widgets"]["x-lint-ignore"] = {"missing-error": "legacy"}
    assert pairs(s) == [] and L.lint(s)[1] == 1
    s = one("get", get_op(responses={"200": {"$ref": "#/components/responses/R"}, **R401}))
    s["components"]["responses"] = {"R": {"description": "x", "x-lint-ignore": {"no-response-schema": "stream"}}}
    assert pairs(s) == []
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"type": "apiKey", "in": "query", "name": "k", "x-lint-ignore": {"key-in-query": "legacy clients"}}
    assert pairs(s) == []
    s["components"]["securitySchemes"]["k"]["in"] = "header"  # the ignore now suppresses nothing
    assert pairs(s) == [(W, "bad-ignore")]
    s = one("get", get_op(security=[{"k": []}], responses={"200": js(OBJ), **R401}, **{"x-lint-ignore": {"no-security": "n"}}))
    assert pairs(s) == [(W, "bad-ignore")]


def test_an_operation_ignore_does_not_cover_another_operation():
    s = spec({"/a": {"get": float_op(**{"x-lint-ignore": {"missing-error": "legacy"}})}, "/b": {"get": float_op()}})
    assert both_orders(s["paths"]) == [(E, "missing-error")]


def test_an_ignore_on_an_operation_under_components_path_items_is_honoured():
    s = spec({"/a": {"$ref": "#/components/pathItems/P"}}) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"],
                                                                           "pathItems": {"P": {"get": float_op(**{"x-lint-ignore": {"missing-error": "legacy"}})}}}}
    assert pairs(s) == [] and L.lint(s)[1] == 1


def test_bad_ignores():
    assert pairs(one("get", get_op(**{"x-lint-ignore": "x"}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"nope": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"missing-error": " "}}))) == [(W, "bad-ignore")] + [(E, "missing-error")][:0]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"missing-error": 5}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"unresolved-ref": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"bad-method": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"bad-ignore": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"missing-error": "unused"}}))) == [(W, "bad-ignore")]
    assert pairs(spec(schemas={"A": {"type": "object", "x-lint-ignore": {"missing-error": "nothing here"}}})) == [(W, "bad-ignore")]
    assert pairs(spec(schemas={"A": {"type": "object", "properties": {"x-lint-ignore": {"type": "string"}}}})) == []  # a property named so is no ignore
    assert pairs(spec({"/a": {"get": get_op()}}) | {"x-lint-ignore": {"duplicate-operation-id": "unused"}}) == [(W, "bad-ignore")]


def test_a_reasonless_ignore_does_not_suppress():
    f = pairs(one("get", float_op(**{"x-lint-ignore": {"missing-error": " "}})))
    assert f == [(E, "missing-error"), (W, "bad-ignore")]


# --- behaviours pinned by the mutation sweep
def test_cyclic_and_non_string_path_item_refs_are_errors_in_both_orders():
    for item in ({"$ref": "#/paths/~1a", "post": get_op()}, {"$ref": 5}, {"$ref": "#/paths/~1b"}):
        paths = {"/a": item, "/b": {"$ref": "#/paths/~1a"} if item.get("$ref") == "#/paths/~1b" else {"get": get_op()}}
        assert (E, "unresolved-ref") in both_orders(paths), item


def test_media_type_response_code_and_sibling_spellings():
    for mt in ("Application/JSON", "application/json; charset=utf-8", " application/json ", "application/vnd.x+json", "APPLICATION/*"):
        s = one("get", get_op(responses={"200": {"description": "x", "content": {mt: {"schema": {}}}}, **R401}))
        assert pairs(s) == [(E, "no-response-schema")], mt
    assert pairs(one("get", get_op(responses={" 200 ": js(OBJ), **R401}))) == []  # surrounding blanks are not a different code
    assert pairs(one("get", get_op(responses={"200": js(OBJ), "X-Note": "s", **R401}))) == []
    s = one("get", get_op(responses={"200": js({"$ref": "#/components/schemas/Empty", "x-foo": 1}), **R401}), schemas={"Empty": {}})
    assert pairs(s) == [(E, "no-response-schema")]  # an x-* sibling does not make a $ref impure


def test_ignores_that_cannot_work_say_so_and_blank_reasons_are_rejected():
    got = [f[3] for f in run(one("get", get_op(**{"x-lint-ignore": {"unresolved-ref": "x"}}))) if f[1] == "bad-ignore"]
    assert len(got) == 1 and "cannot be suppressed" in got[0]
    got = [f[3] for f in run(one("get", get_op(**{"x-lint-ignore": {"missing-error": "  "}}))) if f[1] == "bad-ignore"]
    assert len(got) == 1 and "non-empty reason" in got[0]


def test_strict_passes_a_clean_spec_and_fails_on_warn(tmp_path, capsys):
    assert cli(tmp_path, capsys, spec(), "--strict")[0] == 0
    assert cli(tmp_path, capsys, post(), "--strict")[0] == 1 and cli(tmp_path, capsys, post())[0] == 0


# --- CLI
def test_cli_exit_codes_and_output(tmp_path, capsys):
    code, out, _ = cli(tmp_path, capsys, spec())
    assert code == 0 and out.strip() == "0 errors, 0 warnings, 0 suppressed; 1 operations checked"
    op = get_op()
    del op["security"]
    code, out, _ = cli(tmp_path, capsys, one("get", op))
    assert code == 1 and out.splitlines()[0].startswith("ERROR no-security GET /widgets: ")
    warn = one("post", get_op(responses={"201": js(OBJ), **R401}))
    assert cli(tmp_path, capsys, warn)[0] == 0 and cli(tmp_path, capsys, warn, "--strict")[0] == 1
    assert cli(tmp_path, capsys, spec({}))[0] == 2 and cli(tmp_path, capsys, spec({"x-a": {}}))[0] == 2
    for bad in ({}, {"openapi": "3.2.0", "paths": {}}, {"openapi": 3, "paths": {}}, {"openapi": "2.0"}, [], "x", None):
        assert cli(tmp_path, capsys, bad)[0] == 2, bad
    assert L.main([str(tmp_path / "missing.json")]) == 2
    for argv in ([], ["a", "b"], ["a", "--nope"]):
        with pytest.raises(SystemExit) as ex:
            L.main(argv)
        assert ex.value.code == 2
    capsys.readouterr()
    assert L.main(["-h"]) == 0 and "Rules" not in capsys.readouterr().out.splitlines()[0]


def test_input_encodings_and_hostile_input(tmp_path, capsys):
    text = json.dumps(spec())
    assert cli(tmp_path, capsys, None, raw=b"\xef\xbb\xbf" + text.encode())[0] == 0
    assert cli(tmp_path, capsys, None, raw=text.encode("utf-16"))[0] == 0
    for raw in (b"", b"  ", b"\xff\xfe\x00", text.encode()[:-3], b"[" * 200000, b"1" * 5000):
        assert cli(tmp_path, capsys, None, raw=raw)[0] == 2, raw[:20]
    code, out, err = cli(tmp_path, capsys, one("get", get_op()) | {"paths": {"/a\nERROR x: y\ud800": {"get": get_op(security=[{"nope": []}])}}})
    assert code == 1 and all(line.startswith(("ERROR", "0 ", "1 ")) for line in out.splitlines()) and "\\u000a" in out and "\\ud800" in out
    deep = {"/a": {"get": get_op(responses={"200": js({"type": "object", "properties": {"a": {"$ref": "#/components/schemas/D"}}}), **R401})}}
    nested = {"type": "object"}
    for _ in range(1500):
        nested = {"type": "object", "properties": {"a": nested}}
    assert cli(tmp_path, capsys, spec(deep, schemas={"D": nested}))[0] in (0, 2)
    for ref_ in ("#/paths/~1a/get/security/²", "#/" + "9" * 5000, "#/paths/\ud800"):
        assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": ref_}), **R401})}}))


def test_duplicate_json_keys_are_rejected(tmp_path, capsys):
    raw = b'{"openapi": "3.0.3", "paths": {"/a": {"post": {}}, "/a": {"get": {}}}}'
    code, _, err = cli(tmp_path, capsys, None, raw=raw)
    assert code == 2 and "duplicate JSON key '/a'" in err


def test_stdin(tmp_path, capsys, monkeypatch):
    import io

    class In:
        buffer = io.BytesIO(json.dumps(spec()).encode())
    monkeypatch.setattr(sys, "stdin", In)
    assert L.main(["-"]) == 0


def test_closed_stdout_exits_2_quietly(tmp_path):
    p = tmp_path / "s.json"
    p.write_text(json.dumps(spec({"/a": {"get": get_op(security=[{"nope": []}])}})))
    r = subprocess.run(["bash", "-c", "python3 -I %s %s | true; echo ${PIPESTATUS[0]}" % (SCRIPT, p)], capture_output=True, text=True)
    assert r.stdout.strip() == "2" and r.stderr == "", r


def test_yaml(tmp_path, capsys):
    pytest.importorskip("yaml")
    y = "openapi: 3.0.3\ninfo: {title: t, version: '1'}\npaths:\n  /a:\n    get:\n      security: [{k: []}]\n      responses:\n        200: {description: x, content: {application/json: {schema: {type: object, properties: {id: {type: string}}}}}}\n        401: {description: no}\ncomponents: {securitySchemes: {k: {type: apiKey, in: header, name: x}}}\n"
    assert cli(tmp_path, capsys, None, raw=y.encode(), name="s.yaml")[0] == 0  # integer response keys are strings
    ptr = y.replace("200: {description: x, content: {application/json: {schema: {type: object, properties: {id: {type: string}}}}}}",
                    "200: {description: x, content: {application/json: {schema: {type: object}}}}\n        404: {$ref: '#/paths/~1a/get/responses/401'}")
    assert cli(tmp_path, capsys, None, raw=ptr.encode(), name="s.yaml")[0] == 0  # `#/paths/~1a/get/responses/401` resolves: the key is a string
    dup = y.replace("paths:\n  /a:", "paths:\n  /a:\n    post: {}\n  /a:", 1)
    code, _, err = cli(tmp_path, capsys, None, raw=dup.encode(), name="s.yaml")
    assert code == 2 and "duplicate YAML key" in err
    dup2 = y.replace("security: [{k: []}]", "security: []\n      security: [{k: []}]")
    assert cli(tmp_path, capsys, None, raw=dup2.encode(), name="s.yaml")[0] == 2
    alias = y.replace("{description: no}", "&n {description: no}") + "x-a: *n\n"
    code, _, err = cli(tmp_path, capsys, None, raw=alias.encode(), name="s.yaml")
    assert code == 2 and "aliases" in err
    bomb = "x: &a0 [x]\n" + "".join("l%d: &a%d [*a%d, *a%d]\n" % (i, i + 1, i, i) for i in range(40))
    assert cli(tmp_path, capsys, None, raw=bomb.encode(), name="s.yaml")[0] == 2
    assert cli(tmp_path, capsys, None, raw=b"a: [", name="s.yaml")[0] == 2




# --- `x-*` is an extension only in paths, an operation's responses and components; everywhere else it is a name
def with_name(where, value, name="x-n"):
    s = spec({"/a": {"get": get_op()}})
    op = s["paths"]["/a"]["get"]
    r200 = op["responses"]["200"]
    med = r200["content"]["application/json"]
    if where in ("properties", "patternProperties", "$defs", "definitions"):
        s["components"]["schemas"]["A"] = {"type": "object", where: {name: value}}
    elif where == "headers":
        r200["headers"] = {name: value}
    elif where == "content":
        r200["content"][name] = value
    elif where == "encoding":
        med["encoding"] = {name: value}
    elif where == "links":
        r200["links"] = {name: value}
    elif where == "scheme":  # a scheme named x-n that the operation really uses
        s["components"]["securitySchemes"][name] = value
        op["security"] = [{name: []}]
    else:  # components.<where>
        s["components"].setdefault(where, {})[name] = value
    return s


WHERES = ["properties", "patternProperties", "$defs", "definitions", "headers", "content", "encoding", "links", "scheme", "schemas", "responses", "parameters",
          "examples", "requestBodies", "headers", "securitySchemes", "links", "pathItems"]


@pytest.mark.parametrize("where", sorted(set(WHERES)))
@pytest.mark.parametrize("target", ["#/nope", "https://remote/x.json", "other.yaml#/X"])
def test_lowercase_x_names_in_every_name_map_are_scanned(where, target):
    assert (E, "unresolved-ref") in pairs(with_name(where, {"$ref": target}))
    assert (E, "unresolved-ref") in pairs(with_name(where, {"$ref": target}, "X-N"))  # the same with the capitals the old lint saw


def test_a_dangling_response_header_schema_under_a_lowercase_name_is_reported_and_bad_ignore_sees_a_scheme_named_x_k():
    s = with_name("headers", {"schema": {"$ref": "#/nope"}})
    assert (E, "unresolved-ref") in pairs(s)
    s = spec()
    s["components"]["securitySchemes"]["x-k"] = {"type": "apiKey", "in": "header", "name": "x", "x-lint-ignore": {"bogus": "r"}}
    assert pairs(s) == [(W, "bad-ignore")]


def test_extensions_stay_extensions_in_paths_operation_responses_and_components():
    s = spec({"x-p": {"$ref": "#/nope"}, "/a": {"get": get_op()}})
    s["paths"]["/a"]["get"]["responses"]["x-r"] = {"$ref": "#/nope"}
    s["components"]["x-c"] = {"$ref": "#/nope"}
    assert pairs(s) == []


def test_a_dangling_ref_at_the_point_of_use_is_reported_even_when_scan_does_not_walk_there():
    for make in (lambda: spec({"/a": {"get": get_op(security=[{"x-s": []}])}}, ) | {"components": {"securitySchemes": {"x-s": {"$ref": "#/nope"}}}},
                 lambda: spec({"/a": {"$ref": "#/x-gone/A"}}) | {"x-gone": {}},
                 lambda: spec({"/a": {"get": get_op(responses={"200": {"description": "d", "content": {"application/json": {"$ref": "#/x-gone/M"}}}, **R401})}})):
        got = [f for f in run(make()) if f[1] == "unresolved-ref"]
        assert len(got) == 1, got  # once, not once per route


def test_a_link_objects_parameters_are_data_not_nodes():
    s = with_name("links", {"operationId": "x", "parameters": {"id": {"$ref": "#/x"}}})
    assert pairs(s) == []


def test_unresolved_and_ignore_findings_name_the_method():
    s = spec({"/a": {"get": get_op(), "put": get_op(parameters=[{"name": "n", "in": "query", "schema": {"$ref": "#/nope"}}], **{"x-lint-ignore": {"no-security": "r"}}),
                     "post": get_op(parameters=[{"name": "n", "in": "query", "schema": {"$ref": "#/nope"}}], **IDEM)}})
    got = sorted((f[1], f[2]) for f in run(s))
    assert ("unresolved-ref", "PUT /a") in got and ("unresolved-ref", "POST /a") in got and ("bad-ignore", "PUT /a") in got, got


def test_the_first_anchor_wins_and_example_data_is_not_an_anchor_site():
    s = spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#L"}), **R401})}}) | {"openapi": "3.1.0"}
    s["components"]["schemas"]["Z"] = {"type": "object", "example": {"$anchor": "L", "type": "array"}, "$anchor": "L"}
    s["components"]["schemas"]["Zz"] = {"type": "array", "$anchor": "L"}
    assert pairs(s) == []  # the document-order first (an object) wins; the example's array does not count
    s["components"]["schemas"]["Z"] = {"type": "object", "example": {"$anchor": "L"}}
    assert pairs(s) == [(E, "bare-array")]  # only Zz is a site
    s["components"]["schemas"]["Zz"] = {"type": "object"}
    assert pairs(s) == [(E, "unresolved-ref")]  # an anchor inside an example is not one


def test_a_ignore_beside_a_response_ref_is_honoured_and_a_null_location_header_is_not_a_location():
    shared = {"description": "x"}
    s = spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/components/responses/R", "x-lint-ignore": {"no-response-schema": "legacy"}}, **R401})}})
    s["components"]["responses"] = {"R": shared}
    assert pairs(s) == []
    del s["paths"]["/a"]["get"]["responses"]["200"]["x-lint-ignore"]
    assert pairs(s) == [(E, "no-response-schema")]
    for hdrs, want in (({"Location": {"schema": {"type": "string"}}}, []), ({"Location": None}, [(E, "no-response-schema")])):
        assert pairs(one("post", get_op(responses={"201": {"description": "c", "headers": hdrs}, **R401}, **IDEM), "/w")) == want, hdrs


def test_long_ref_chains_and_shared_unions_lint_fast_and_correctly():
    n = 3000
    schemas = {"S%d" % i: ref("S%d" % (i + 1)) for i in range(n)} | {"S%d" % n: OBJ}
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js(ref("S0")), **R401})}}, schemas=schemas)) == []
    schemas["S%d" % n] = ref("S0")  # closes the chain into a cycle
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": js(ref("S0")), **R401})}}, schemas=schemas))
    union = {"U": {"anyOf": [{"type": "string"}] * 50 + [OBJ]}}
    paths = {"/g%d" % i: {"get": get_op(responses={"200": js(ref("U")), **R401})} for i in range(300)}
    assert pairs(spec(paths, schemas=union)) == []
    assert len(L.ARR) == 1  # one is_array answer per schema, not per operation


def resp_spec(schema, version="3.0.3", **kw):
    return spec({"/a": {"get": get_op(responses={"200": js(schema), **R401})}}, openapi=version, **kw)


def test_is_array_follows_every_hop_of_a_31_ref_chain_with_siblings():
    schemas = {"A": {"$ref": "#/components/schemas/B", "type": "array", "items": OBJ}, "B": {}}
    assert pairs(resp_spec(ref("A"), "3.1.0", schemas=schemas)) == [(E, "bare-array")]
    assert pairs(resp_spec({**ref("A"), "description": "d"}, "3.1.0", schemas=schemas)) == [(E, "bare-array")]


@pytest.mark.parametrize("version", ["3.0.3", "3.1.0"])
def test_a_false_or_junk_branch_matters_only_at_the_top_or_in_allof_and_not_by_order(version):
    ok = lambda schema: pairs(resp_spec(schema, version))  # noqa: E731
    assert ok({"anyOf": [OBJ, False]}) == ok({"anyOf": [False, OBJ]}) == []
    assert ok({"oneOf": [{"type": "array", "items": OBJ}, False]}) == ok({"oneOf": [False, {"type": "array", "items": OBJ}]}) == [(E, "bare-array")]
    assert ok({"anyOf": [OBJ, "junk"]}) == ok({"anyOf": ["junk", OBJ]}) == []
    assert ok({"allOf": [OBJ, False]}) == ok({"allOf": [False, OBJ]}) == [(E, "no-response-schema")]
    assert ok(False) == [(E, "no-response-schema")]


def test_an_anyof_that_is_not_a_list_still_constrains_and_identity_keywords_do_not():
    assert pairs(resp_spec({"anyOf": "x"})) == []  # a non-list composition keyword is not an annotation
    for empty in ({"$anchor": "a"}, {"$id": "x"}, {"$schema": "x"}, {"$defs": {"a": OBJ}}, {"definitions": {"a": OBJ}}):
        assert pairs(resp_spec(empty, "3.1.0")) == [(E, "no-response-schema")], empty


def test_anchors_are_found_under_names_and_not_under_data_or_extensions():
    anchor = {"$anchor": "L", "type": "object"}
    for where in ({"type": "object", "properties": {"default": anchor}}, {"type": "object", "properties": {"example": anchor, "enum": anchor}}):
        assert pairs(resp_spec({"$ref": "#L"}, "3.1.0", schemas={"S": where})) == [], where
    assert pairs(resp_spec({"$ref": "#L"}, "3.1.0", schemas={"default": anchor})) == []
    s = resp_spec(OBJ, "3.1.0", schemas={"X": {"$ref": "#L"}})
    s["paths"]["/a"]["get"]["responses"]["default"] = {"description": "d", "content": {"application/json": {"schema": anchor}}}
    assert pairs(s) == []  # the `default` response is a name
    s["paths"]["/a"]["get"]["x-data"] = {"s": anchor}
    s["paths"]["/a"]["get"]["responses"]["default"]["content"]["application/json"]["schema"] = OBJ
    assert pairs(s) == [(E, "unresolved-ref")]  # an anchor inside an extension is no site
    assert pairs(resp_spec({"$ref": "#E"}, "3.1.0", schemas={"S": {"examples": [{"$anchor": "E"}]}})) == [(E, "unresolved-ref")]


def test_an_operation_under_components_path_items_keeps_its_responses_extensions():
    ops = {"P": {"get": get_op(responses={"200": js(OBJ), **R401, "x-foo": {"$ref": "http://x/y"}})}}
    assert pairs(spec(openapi="3.1.0", components={"securitySchemes": spec()["components"]["securitySchemes"], "pathItems": ops})) == []
    s = spec(openapi="3.1.0")
    s["components"]["responses"] = {"x-foo": {"$ref": "http://x/y"}}
    assert pairs(s) == [(E, "unresolved-ref")]  # in components.responses an x- key is a name


def test_only_a_links_parameters_are_data():
    s = resp_spec({"dependentSchemas": {"parameters": {"$ref": "#/nope"}}})
    assert pairs(s) == [(E, "unresolved-ref")]


def test_an_ignore_beside_a_ref_security_scheme_is_honoured_and_a_dangling_one_is_reported_at_its_component():
    s = spec()
    s["components"]["securitySchemes"] = {"k": {"$ref": "#/components/securitySchemes/real", "x-lint-ignore": {"key-in-query": "legacy"}},
                                          "real": {"type": "apiKey", "in": "query", "name": "x"}}
    assert pairs(s) == []
    s["components"]["securitySchemes"] = {"k": {"$ref": "#/components/securitySchemes/real", "x-lint-ignore": {"bad-security": "legacy"}}, "real": {"type": "nope"}}
    assert pairs(s) == []
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/components/securitySchemes/gone"}
    assert [(f[1], f[2]) for f in run(s)] == [("unresolved-ref", "components/securitySchemes/k")]


def test_example_data_links_by_ref_and_cyclic_refs():
    s = resp_spec({"$ref": "#L"}, "3.1.0")
    s["components"]["examples"] = {"E": {"value": {"$anchor": "L", "type": "object"}}}
    assert pairs(s) == [(E, "unresolved-ref")]  # an anchor in example data is no site
    s = resp_spec(OBJ, "3.1.0")
    s["paths"]["/a"]["get"]["responses"]["200"]["links"] = {"l": {"$ref": "#/components/links/L"}}
    s["components"]["links"] = {"L": {"operationId": "x", "parameters": {"q": {"$ref": "literal"}}}}
    assert pairs(s) == []  # a Link reached by $ref has data parameters too
    assert set(pairs(resp_spec(ref("A"), schemas={"A": ref("A")}))) == {(E, "unresolved-ref")}  # a cycle is skipped, not "no schema"


def test_components_callbacks_are_not_walked_but_schemas_are():
    s = spec()
    s["components"]["callbacks"] = {"cb": {"$ref": "#/nope"}}
    assert pairs(s) == []
    s["components"]["schemas"]["S"] = {"$ref": "#/nope"}
    assert pairs(s) == [(E, "unresolved-ref")]


def test_a_multi_hop_dangling_path_item_names_the_hop_that_dangles_and_a_cycle_is_reported_at_the_path():
    def paths_with(items):
        s = spec({"/a": {"$ref": "#/components/pathItems/A"}}, openapi="3.1.0")
        s["components"]["pathItems"] = items
        return s
    found = run(paths_with({"A": {"$ref": "#/nope"}}))
    assert {(f[1], f[2]) for f in found} == {("unresolved-ref", "ANY /a")} and any("'#/nope'" in f[3] for f in found)  # names the hop that dangles
    cyc = run(paths_with({"A": {"$ref": "#/components/pathItems/A"}}))
    assert "ANY /a" in {f[2] for f in cyc}  # reported where it is used, not only at the component
    two = run(paths_with({"A": {"$ref": "#/components/pathItems/B"}, "B": {"$ref": "#/components/pathItems/A"}}))
    assert any("pathItems/B" in f[3] and f[2] == "ANY /a" for f in two)  # the node that closes the cycle is named
    assert any("int" in f[3] for f in run(paths_with({"A": {"$ref": 5}})))  # a non-string $ref in a later hop
