import copy
import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "openapi_lint.py"
sys.path.insert(0, str(SCRIPT.parent))
import openapi_lint as L  # noqa: E402

try:
    import yaml
except ImportError:  # the YAML path is optional
    yaml = None

E, W = "ERROR", "WARN"


def js(schema, **kw):
    return {"description": "ok", "content": {"application/json": {"schema": schema}}, **kw}


OBJ = {"type": "object", "properties": {"id": {"type": "string"}}}
ERR = {"type": "object", "required": ["code"], "properties": {"code": {"type": "string"}}}
R401 = {"401": {"description": "no"}}


def ref(name):
    return {"$ref": "#/components/schemas/" + name}


def get_op(**kw):
    op = {"security": [{"k": []}], "responses": {"200": js(OBJ), **R401}}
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


def pairs(s):
    """(level, rule) of every finding, sorted: severities are part of what is asserted."""
    return sorted((f[0], f[1]) for f in run(s))


def hits(s, rule):
    return [f for f in run(s) if f[1] == rule]


def one(method, op, path="/widgets", **kw):
    return spec({path: {method: op}}, **kw)


def test_clean_spec_has_no_findings():
    assert run(spec()) == []


# --- security
def test_no_security():
    op = get_op()
    del op["security"]
    assert pairs(one("get", op)) == [(E, "no-security")]
    assert pairs(one("get", op) | {"security": [{"k": []}]}) == []


@pytest.mark.parametrize("sec", [[], [{}], [{"k": []}, {}]])
def test_public_security_is_fine(sec):
    assert pairs(one("get", get_op(security=sec))) == []  # public: no 401 needed either


def test_unknown_and_malformed_security():
    assert pairs(one("get", get_op(security=[{"nope": []}]))) == [(E, "unknown-security")]
    for bad in (["k"], [None], "k", [[{"k": []}]]):
        assert (E, "bad-security") in pairs(one("get", get_op(security=bad)))
    for scheme in (None, "x", {}, {"type": "bogus"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = scheme
        assert pairs(s) == [(E, "bad-security")]
    for t in L.SCHEME_TYPES:
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = {"type": t}
        assert pairs(s) == []


def test_key_in_query():
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"type": "apiKey", "in": "query", "name": "key"}
    assert pairs(s) == [(W, "key-in-query")]
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/components/securitySchemes/real"}
    s["components"]["securitySchemes"]["real"] = {"type": "apiKey", "in": "query", "name": "key"}
    assert pairs(s) == [(W, "key-in-query")]


# --- responses
def test_no_success_response():
    op = get_op(responses={"404": {"description": "x"}, **R401})
    assert pairs(one("get", op)) == [(E, "no-success-response")]
    for code in ("200", "301", "2XX", "2xx"):
        assert pairs(one("get", get_op(responses={code: js(OBJ), **R401}))) == []


def test_default_only_response_is_a_success_response():
    assert pairs(one("get", get_op(responses={"default": js(OBJ)}))) == []


def test_no_response_schema():
    for resp in ({"description": "x"}, js({}), {"content": {"application/problem+json": {}}}, js(True),
                 js({"title": "t"}), {"content": {"*/*": {}}}, js(ref("Empty"))):
        s = one("get", get_op(responses={"200": resp, **R401}), schemas={"Empty": {}})
        assert pairs(s) == [(E, "no-response-schema")], resp
    for resp in ({"content": {"text/csv": {}}}, {"description": "x", "content": {"text/csv": {"schema": {"type": "string"}}}}):
        assert pairs(one("get", get_op(responses={"200": resp, **R401}))) == []
    assert pairs(one("get", get_op(responses={"204": {"description": "x"}, **R401}))) == []
    assert pairs(one("head", get_op(responses={"200": {"description": "x"}, **R401}))) == []


def test_location_header_needs_no_content():
    resp = {"description": "x", "headers": {"Location": {"schema": {"type": "string"}}}}
    for code in ("201", "202"):
        assert pairs(one("post", get_op(responses={code: resp, **R401}, **{"x-idempotent": "n"}))) == []
    assert pairs(one("get", get_op(responses={"200": resp, **R401}))) == [(E, "no-response-schema")]
    assert pairs(one("post", get_op(responses={"201": {"description": "x"}, **R401}, **{"x-idempotent": "n"}))) == [(E, "no-response-schema")]


def test_missing_error_groups():
    op = {"security": [{"k": []}], "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
          "requestBody": {"content": {"application/json": {"schema": OBJ}}},
          "x-idempotent": "n", "responses": {"200": js(OBJ)}}
    s = one("put", op, "/w/{id}")
    assert pairs(s) == [(E, "missing-error")] * 3
    op["responses"].update({"401": {"description": "x"}, "404": {"description": "x"}, "422": {"description": "x"}})
    assert pairs(one("put", op, "/w/{id}")) == []
    for code in ("default", "4XX", "4xx"):
        op["responses"] = {"200": js(OBJ), code: {"description": "x"}}
        assert pairs(one("put", op, "/w/{id}")) == []
    op["responses"] = {"200": js(OBJ), "401": {"description": "x"}, "404": {"description": "x"}, "400": {"description": "x"}}
    assert pairs(one("put", op, "/w/{id}")) == []


def test_missing_error_for_ref_request_body():
    s = spec({"/w": {"post": get_op(requestBody={"$ref": "#/components/requestBodies/B"}, **{"x-idempotent": "n"})}},
             components={"securitySchemes": {"k": {"type": "http"}}, "requestBodies": {"B": {"content": {"application/json": {"schema": OBJ}}}}})
    assert pairs(s) == [(E, "missing-error")]


def test_path_level_params_count_for_404():
    s = spec({"/w/{id}": {"parameters": [{"name": "id", "in": "path", "required": True}], "get": get_op()}})
    assert pairs(s) == [(E, "missing-error")]


# --- error shape
def err_spec(shape2, shape1=None, **kw):
    e1, e2 = {"401": js(shape1 or ERR)}, {"401": js(shape2)}
    return spec({"/a": {"get": get_op(responses={"200": js(OBJ), **e1}, **kw.get("a", {}))},
                 "/b": {"get": get_op(responses={"200": js(OBJ), **e2}, **kw.get("b", {}))}}, schemas=kw.get("schemas"))


def test_error_shape_compares_required_members_only():
    assert pairs(err_spec(ERR)) == []
    extended = {"type": "object", "required": ["code"], "properties": {"code": {"type": "string"}, "errors": {"type": "array"}}}
    assert pairs(err_spec(extended)) == []  # optional extension member
    other = {"type": "object", "required": ["code", "request_id"], "properties": {"code": {"type": "string"}, "request_id": {"type": "string"}}}
    assert pairs(err_spec(other)) == [(W, "error-shape")]
    retyped = {"type": "object", "required": ["code"], "properties": {"code": {"type": "integer"}}}
    assert pairs(err_spec(retyped)) == [(W, "error-shape")]
    assert pairs(err_spec(ERR, shape1=None, schemas={})) == []


def test_error_shape_through_refs_and_allof():
    s = err_spec(ref("E2"), schemas={"E": ERR, "E2": {"allOf": [ref("E"), {"type": "object", "properties": {"errors": {"type": "array"}}}]}})
    assert pairs(s) == []
    s = err_spec({"allOf": [ref("E")]}, shape1=ref("E"), schemas={"E": ERR})  # single-member allOf wrapper
    assert pairs(s) == []
    s = err_spec(ref("E"), schemas={"E": ERR})  # $ref vs the inline copy
    assert pairs(s) == []
    s = err_spec(ref("HTTPValidationError"), schemas={"HTTPValidationError": {"type": "object", "required": ["detail"], "properties": {"detail": {"type": "array"}}}})
    f = hits(s, "error-shape")
    assert len(f) == 1 and "HTTPValidationError" in f[0][3] and "GET /b" in f[0][3]


def test_error_shape_nested_refs_compared_by_pointer():
    def shape(target):
        return {"type": "object", "required": ["error"], "properties": {"error": ref(target)}}
    assert pairs(err_spec(shape("A"), shape("A"), schemas={"A": ERR})) == []
    assert pairs(err_spec(shape("B"), shape("A"), schemas={"A": ERR, "B": ERR})) == [(W, "error-shape")]


def test_error_shape_missing_schema_and_dangling_skipped():
    assert pairs(err_spec({})) == []
    s = err_spec(ref("Nope"))
    assert pairs(s) == [(E, "unresolved-ref")]


def test_error_shape_suppression():
    other = {"type": "object", "required": ["x"], "properties": {"x": {"type": "string"}}}
    s = err_spec(other, b={"x-lint-ignore": {"error-shape": "legacy v1"}})
    assert pairs(s) == []
    s = err_spec(other)
    s["x-lint-ignore"] = {"error-shape": "live API with two shapes"}
    findings, supp, _ = L.lint(s)
    assert findings == [] and supp == 1
    s = err_spec(other)
    s["paths"]["/b"]["x-lint-ignore"] = {"error-shape": "wrong level"}
    assert pairs(s) == [(W, "bad-ignore"), (W, "error-shape")]


# --- lists
def lst_op(schema, params=()):
    return get_op(parameters=list(params), responses={"200": js(schema), **R401})


def q(name, **sch):
    return {"name": name, "in": "query", "schema": {"type": "integer", **sch}}


ARR = {"type": "array", "items": OBJ}
WRAPPED = {"type": "object", "properties": {"items": ARR}}


def test_bare_array():
    assert pairs(one("get", lst_op(ARR))) == [(E, "bare-array"), (W, "list-no-cursor"), (W, "list-unbounded")]
    assert pairs(one("post", lst_op(ARR) | {"x-idempotent": "n"})) == []
    s = one("get", lst_op(ref("L")), schemas={"L": ARR})
    assert (E, "bare-array") in pairs(s)
    assert (E, "bare-array") in pairs(one("get", lst_op({"allOf": [ARR]})))
    assert (E, "bare-array") in pairs(one("get", lst_op({"anyOf": [ref("L"), {"type": "null"}]}), schemas={"L": ARR}))
    # a bare array on an item path: still ERROR bare-array, but not treated as a list (no pagination warnings)
    assert pairs(one("get", get_op(responses={"200": js(ARR), **R401, "404": {"description": "x"}}), "/w/{id}")) == [(E, "bare-array")]


def test_list_unbounded_and_no_cursor():
    assert pairs(one("get", lst_op(WRAPPED))) == [(W, "list-no-cursor"), (W, "list-unbounded")]
    assert pairs(one("get", lst_op(WRAPPED, [q("limit", maximum=100), q("cursor")]))) == []
    assert pairs(one("get", lst_op(WRAPPED, [q("limit"), q("cursor")]))) == [(W, "list-unbounded")]
    assert pairs(one("get", lst_op(WRAPPED, [q("per_page", exclusiveMaximum=50), q("page")]))) == []
    assert pairs(one("get", lst_op(WRAPPED, [q("limit", enum=[10, 20]), q("cursor")]))) == []
    assert pairs(one("get", lst_op(WRAPPED, [q("limit", exclusiveMaximum=False), q("cursor")]))) == [(W, "list-unbounded")]
    assert pairs(one("get", lst_op(OBJ))) == []
    for lim, cur in (("maxResults", "next_token"), ("take", "skip"), ("limit", "marker"), ("limit", "before"), ("limit", "page_number")):
        assert pairs(one("get", lst_op(WRAPPED, [q(lim, maximum=9), q(cur)]))) == [], (lim, cur)


def test_fastapi_like_nullable_bound_and_datetime():
    nullable_limit = {"name": "limit", "in": "query", "schema": {"anyOf": [{"type": "integer", "maximum": 100}, {"type": "null"}]}}
    cursor = {"name": "cursor", "in": "query", "schema": {"anyOf": [{"type": "string"}, {"type": "null"}]}}
    page = {"type": "object", "properties": {"items": {"type": "array", "items": ref("Row")}, "next_cursor": {"anyOf": [{"type": "string"}, {"type": "null"}]}}}
    row = {"type": "object", "properties": {"deleted_at": {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]},
                                             "amount": {"type": "string", "pattern": "^[0-9]+$"}}}
    assert pairs(one("get", lst_op(ref("Page"), [nullable_limit, cursor]), schemas={"Page": page, "Row": row})) == []
    nullable_limit["schema"] = {"anyOf": [{"type": "integer"}, {"type": "null"}]}
    assert pairs(one("get", lst_op(ref("Page"), [nullable_limit, cursor]), schemas={"Page": page, "Row": row})) == [(W, "list-unbounded")]
    row["properties"]["deleted_at"] = {"anyOf": [{"type": "string"}, {"type": "null"}]}
    assert (W, "naive-datetime") in pairs(one("get", lst_op(ref("Page"), [q("limit", maximum=1), cursor]), schemas={"Page": page, "Row": row}))


def test_list_detection_variants():
    def listish(schema, path="/widgets", params=(), schemas=None):
        return pairs(one("get", lst_op(schema, params), path, schemas=schemas))
    both = [(W, "list-no-cursor"), (W, "list-unbounded")]
    assert listish({"type": "object", "properties": {"users": ARR}}) == []  # unknown key, no marker: a plain object
    assert listish({"type": "object", "properties": {"users": ARR, "next_cursor": {"type": "string"}}}) == both
    assert listish({"type": "object", "properties": {"users": ARR, "tags": ARR}}) == []
    assert listish({"type": "object", "properties": {"users": ARR, "total": {"type": "integer"}, "has_more": {"type": "boolean"}}}) == both
    page = {"type": "object", "properties": {"items": ARR}}
    assert listish({"anyOf": [ref("Page"), ref("Page")]}, schemas={"Page": page}) == both
    assert listish({"allOf": [ref("Page"), {"type": "object"}]}, schemas={"Page": page}) == both
    assert listish({"type": "object", "properties": {"items": {"anyOf": [ref("L"), {"type": "null"}]}}}, schemas={"L": ARR}) == both
    assert listish({"type": "object", "properties": {"items": ref("L")}}, schemas={"L": ARR}) == both
    assert listish({"anyOf": [ref("L"), {"type": "null"}]}, schemas={"L": ARR}) == [(E, "bare-array")] + both


def test_single_resource_with_items_is_not_a_list():
    assert listish_resource({"type": "object", "properties": {"items": ARR}}) == []
    marked = {"type": "object", "properties": {"items": ARR, "next_cursor": {"type": "string"}}}
    assert listish_resource(marked) == [(W, "list-no-cursor"), (W, "list-unbounded")]


def listish_resource(schema):
    return pairs(one("get", get_op(responses={"200": js(schema), "401": {"description": "x"}, "404": {"description": "x"}}), "/order/{id}"))


def test_star_media_types_count_as_json():
    for mt in ("*/*", "application/*", "application/problem+json", "Application/JSON; charset=utf-8"):
        op = get_op(responses={"200": {"content": {mt: {"schema": ARR}}}, **R401})
        assert (E, "bare-array") in pairs(one("get", op)), mt


# --- retries and preconditions
def test_post_not_retryable():
    assert pairs(one("post", get_op())) == [(W, "post-not-retryable")]
    h = {"name": "idempotency-key", "in": "header", "required": True}
    assert pairs(one("post", get_op(parameters=[h]))) == []
    assert pairs(one("post", get_op(**{"x-idempotent": "natural key"}))) == []
    assert pairs(one("post", get_op(**{"x-idempotent": ""}))) == [(W, "post-not-retryable")]
    assert pairs(one("put", get_op())) == [(W, "no-precondition")]  # post-not-retryable is POST only


def test_idempotency_key_header_must_be_required():
    for h in ({"name": "Idempotency-Key", "in": "header"}, {"name": "Idempotency-Key", "in": "header", "required": False}):
        assert pairs(one("post", get_op(parameters=[h]))) == [(W, "idempotency-optional")]
    s = spec({"/w": {"post": get_op(parameters=[{"$ref": "#/components/parameters/K"}])}},
             components={"securitySchemes": {"k": {"type": "http"}}, "parameters": {"K": {"name": "Idempotency-Key", "in": "header"}}})
    assert pairs(s) == [(W, "idempotency-optional")]


def test_no_precondition():
    assert pairs(one("patch", get_op())) == [(W, "no-precondition")]
    assert pairs(one("put", get_op())) == [(W, "no-precondition")]
    assert pairs(one("patch", get_op(parameters=[{"name": "If-Match", "in": "header"}]))) == []
    body = {"content": {"application/json": {"schema": {"type": "object", "properties": {"row_version": {"type": "integer"}}}}}}
    assert pairs(one("put", get_op(requestBody=body, responses={"200": js(OBJ), **R401, "422": {"description": "x"}}))) == []
    ref_body = {"content": {"application/json": {"schema": ref("In")}}}
    ok = {"200": js(OBJ), **R401, "422": {"description": "x"}}
    assert pairs(one("put", get_op(requestBody=ref_body, responses=ok), schemas={"In": {"type": "object", "properties": {"etag": {"type": "string"}}}})) == []
    all_of = {"content": {"application/json": {"schema": {"allOf": [ref("In")]}}}}
    assert pairs(one("put", get_op(requestBody=all_of, responses=ok), schemas={"In": {"type": "object", "properties": {"version": {"type": "integer"}}}})) == []
    assert pairs(one("post", get_op(**{"x-idempotent": "n"}))) == []
    assert pairs(one("patch", get_op(**{"x-idempotent": "state guarded: repeat is a no-op"}))) == []
    assert pairs(one("patch", get_op(**{"x-idempotent": " "}))) == [(W, "no-precondition")]


def test_parameter_precedence_operation_over_path():
    item = {"parameters": [{"name": "If-Match", "in": "header"}], "patch": get_op()}
    assert pairs(spec({"/w": item})) == []  # path-level header counts for the operation
    item = {"parameters": [{"name": "limit", "in": "query", "schema": {"type": "integer"}}],
            "get": lst_op(WRAPPED, [q("limit", maximum=5), q("cursor")])}
    assert pairs(spec({"/w": item})) == []
    item["get"] = lst_op(WRAPPED, [q("limit"), q("cursor")])
    item["parameters"] = [q("limit", maximum=5)]
    assert pairs(spec({"/w": item})) == [(W, "list-unbounded")]  # operation param overrides the path-level one
    item["get"] = lst_op(WRAPPED, [q("cursor")])
    assert pairs(spec({"/w": item})) == []


# --- schema rules
def test_money_float():
    inv = {"type": "object", "properties": {"amount": {"type": "number"}, "totalPrice": {"type": ["number", "null"]},
                                            "fee_pct": {"anyOf": [{"type": "number"}]}, "cost": {"type": "integer"},
                                            "description": {"type": "number"}}}
    f = hits(spec(schemas={"Invoice": inv}), "money-float")
    assert sorted(x[2] for x in f) == ["schema Invoice.amount", "schema Invoice.fee_pct", "schema Invoice.totalPrice"]
    assert {x[0] for x in f} == {E}


def test_money_float_words_plurals_refs_and_lists():
    props = {"total": {"type": "number"}, "tax": {"type": "number"}, "discounts": {"type": "number"}, "amounts": {"type": "array", "items": {"type": "number"}},
             "price": {"allOf": [{"type": "number"}]}, "balance": ref("M"), "taxes": {"type": "number"}, "count": {"type": "number"},
             "ok_total": {"type": "integer"}, "okamount": {"type": "string"}}
    f = hits(spec(schemas={"I": {"type": "object", "properties": props}, "M": {"type": "number"}}), "money-float")
    assert sorted(x[2] for x in f) == sorted("schema I." + n for n in ("total", "tax", "discounts", "amounts", "price", "balance", "taxes"))


def test_money_float_in_parameters():
    op = get_op(parameters=[{"name": "min_amount", "in": "query", "schema": {"type": "number"}},
                            {"name": "max_total", "in": "query", "schema": {"anyOf": [{"type": "number"}, {"type": "null"}]}},
                            {"name": "amount", "in": "query", "schema": {"type": "string"}},
                            {"name": "n", "in": "query", "schema": {"type": "number"}}])
    f = hits(one("get", op), "money-float")
    assert sorted(x[2] for x in f) == ["GET /widgets param max_total", "GET /widgets param min_amount"]


def test_money_float_nested_and_inline():
    s = spec(schemas={"B": {"type": "object", "properties": {"lines": {"type": "array", "items": {"type": "object", "properties": {"balance": {"type": "number"}}}}}}})
    assert pairs(s) == [(E, "money-float")]
    body = {"content": {"application/json": {"schema": {"allOf": [{"properties": {"subtotal": {"type": "number"}}}]}}}}
    f = pairs(one("post", get_op(requestBody=body, responses={"200": js(OBJ), **R401, "400": {"description": "x"}}, **{"x-idempotent": "n"})))
    assert f == [(E, "money-float")]


def test_naive_datetime():
    sch = {"type": "object", "properties": {"created_at": {"type": "string"}, "updatedAt": {"type": "string", "format": "date"},
                                            "ok_at": {"type": "string", "format": "date-time"}, "format": {"type": "string"},
                                            "flat": {"type": "string"}, "seen_at": {"type": "integer"},
                                            "a_at": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                                            "b_at": {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]},
                                            "c_at": ref("DT"), "d_at": ref("Plain"),
                                            "e_at": {"allOf": [{"type": "string"}, {"format": "date-time"}]}}}
    f = hits(spec(schemas={"E": sch, "DT": {"type": "string", "format": "date-time"}, "Plain": {"type": "string"}}), "naive-datetime")
    assert sorted(x[2] for x in f) == ["schema E.a_at", "schema E.created_at", "schema E.d_at", "schema E.updatedAt"]
    assert {x[0] for x in f} == {W}


def test_duplicate_operation_id():
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}})
    assert pairs(s) == [(E, "duplicate-operation-id")]
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="y")}})
    assert pairs(s) == []


def test_verb_path():
    for p in ("/getUsers", "/v1/create_user", "/get-started", "/list", "/GetUsers", "/removeItem"):
        assert pairs(spec({p: {"get": get_op()}})) == [(W, "verb-path")], p
    assert pairs(spec({"/v1/create-user/{id}": {"get": get_op()}})) == [(E, "missing-error"), (W, "verb-path")]
    for p in ("/users/{getId}", "/gettysburg", "/add-ons", "/update-policies", "/address", "/listings", "/users"):
        assert hits(spec({p: {"get": get_op()}}), "verb-path") == [], p


def test_path_item_ref_with_siblings_and_methods():
    s = spec({"/w": {"$ref": "#/components/pathItems/P", "post": get_op(**{"x-idempotent": "n"})}},
             components={"securitySchemes": {"k": {"type": "http"}}, "pathItems": {"P": {"get": get_op(security=[])}}})
    assert L.lint(s)[2] == 2
    s = spec({"/w": {"POST": get_op(), "get": get_op()}})
    assert pairs(s) == [(E, "bad-method")]
    assert pairs(spec({"/w": {"get": get_op(), "x-extra": {}, "summary": "s", "parameters": []}})) == []
    assert pairs(spec({"/w": {"get": get_op(), "Get": get_op()}})) == [(E, "bad-method")]


# --- unresolved refs and vacuous passes
def test_unresolved_refs_are_errors():
    cases = {
        "response": {"200": {"$ref": "http://r/x"}, **R401},
        "dangling response": {"200": {"$ref": "#/components/responses/Nope"}, **R401},
        "schema": {"200": js(ref("Nope")), **R401},
        "remote schema": {"200": js({"$ref": "other.yaml#/X"}), **R401},
        "cyclic": {"200": js(ref("Loop")), **R401},
    }
    for name, resp in cases.items():
        s = one("get", get_op(responses=resp), schemas={"Loop": ref("Loop")})
        assert (E, "unresolved-ref") in pairs(s), name
    assert (E, "unresolved-ref") in pairs(one("get", get_op(parameters=[{"$ref": "#/nope"}])))
    s = one("post", get_op(requestBody={"$ref": "#/components/requestBodies/Missing"}, **{"x-idempotent": "n"}))
    assert (E, "unresolved-ref") in pairs(s)
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"$ref": "paths/a.yaml"}, "/b": {"$ref": "#/components/pathItems/Typo"}}))
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/nope"}
    assert (E, "unresolved-ref") in pairs(s)


def test_unresolved_ref_property_and_context():
    s = spec(schemas={"I": {"type": "object", "properties": {"amount": ref("Nope")}}})
    f = hits(s, "unresolved-ref")
    assert len(f) == 1 and f[0][2] == "schema I" and f[0][0] == E


def test_zero_operations_reports_nothing_checked():
    for paths in ({}, None, {"/a": {"$ref": "paths/a.yaml"}}):
        s = spec(paths if paths is not None else {})
        if paths is None:
            del s["paths"]
        assert L.lint(s)[2] == 0
    assert L.lint(spec())[2] == 1


# --- suppression
def test_suppression_on_operation_and_path():
    op = get_op(operationId="a")
    del op["security"]
    op["x-lint-ignore"] = {"no-security": "internal"}
    findings, supp, _ = L.lint(one("get", op))
    assert findings == [] and supp == 1
    for bad in ("", "  ", 5, None):
        op["x-lint-ignore"] = {"no-security": bad}
        assert pairs(one("get", op)) == [(E, "no-security"), (W, "bad-ignore")]
    s = spec({"/w": {"x-lint-ignore": {"no-security": "internal gateway"}, "get": {k: v for k, v in get_op().items() if k != "security"}}})
    assert pairs(s) == []


def test_bad_ignore_cases_list_valid_rules():
    for bad in (["post-not-retryable"], "no-security", 5, None):
        op = get_op(**{"x-lint-ignore": bad})
        f = hits(one("get", op), "bad-ignore")
        assert len(f) == 1 and f[0][0] == W and "valid" in f[0][3] and "no-security" in f[0][3], bad
    f = hits(one("get", get_op(**{"x-lint-ignore": {"no-such-rule": "why"}})), "bad-ignore")
    assert len(f) == 1 and "unknown rule" in f[0][3]
    f = hits(one("get", get_op(**{"x-lint-ignore": {"no-security": " "}})), "bad-ignore")
    assert len(f) == 1 and "reason" in f[0][3]
    s = spec()
    s["x-lint-ignore"] = {"no-security": "x"}  # an operation rule at the document root
    f = hits(s, "bad-ignore")
    assert len(f) == 1 and f[0][2] == "document" and "not honoured" in f[0][3] and "error-shape" in f[0][3]
    s = spec({"/w": {"x-lint-ignore": ["x"], "get": get_op()}})
    f = hits(s, "bad-ignore")
    assert len(f) == 1 and f[0][2] == "ANY /w"
    s = spec(schemas={"I": {"type": "object", "x-lint-ignore": {"no-security": "x"}, "properties": {"p": {"type": "string", "x-lint-ignore": {"error-shape": "x"}}}}})
    assert sorted(x[2] for x in hits(s, "bad-ignore")) == ["schema I", "schema I.p"]


def test_property_and_component_suppression():
    sch = {"type": "object", "properties": {"amount": {"type": "number", "x-lint-ignore": {"money-float": "legacy"}}}}
    findings, supp, _ = L.lint(spec(schemas={"I": sch}))
    assert findings == [] and supp == 1
    comp = {"type": "object", "x-lint-ignore": {"money-float": "legacy model"},
            "properties": {"amount": {"type": "number"}, "nested": {"type": "object", "properties": {"price": {"type": "number"}}}}}
    findings, supp, _ = L.lint(spec(schemas={"I": comp}))
    assert findings == [] and supp == 2
    inline = {"content": {"application/json": {"schema": {"type": "object", "properties": {"amount": {"type": "number"}}}}}}
    op = get_op(requestBody=inline, responses={"200": js(OBJ), **R401, "400": {"description": "x"}}, **{"x-idempotent": "n", "x-lint-ignore": {"money-float": "legacy"}})
    assert pairs(one("post", op)) == []
    empty = {"type": "object", "properties": {"amount": {"type": "number", "x-lint-ignore": {"money-float": ""}}}}
    assert pairs(spec(schemas={"I": empty})) == [(E, "money-float"), (W, "bad-ignore")]


def test_verb_path_suppression():
    s = spec({"/get-started": {"x-lint-ignore": {"verb-path": "marketing url"}, "get": get_op()}})
    assert pairs(s) == []
    s = spec({"/get-started": {"get": get_op(**{"x-lint-ignore": {"verb-path": "marketing url"}})}})
    assert pairs(s) == []
    s = spec({"/get-started": {"get": get_op(**{"x-lint-ignore": {"verb-path": "u"}}), "put": get_op(**{"x-idempotent": "n"})}})
    assert (W, "verb-path") in pairs(s)


# --- robustness
def test_webhooks_ignored():
    assert run(spec(webhooks={"x": {"post": {"responses": {}}}})) == []


def test_refs_and_escapes_findings():
    s = spec({"/a~b/{id}": {"$ref": "#/components/pathItems/P"}},
             components={"securitySchemes": {"k": {"type": "http"}},
                         "pathItems": {"P": {"get": {"$ref": "#/x"}, "post": get_op(operationId="p", **{"x-idempotent": "n"})}},
                         "schemas": {"S p": ERR}})
    f = [x[:3] for x in run(s)]
    assert (E, "no-security", "GET /a~b/{id}") in f and (E, "missing-error", "POST /a~b/{id}") in f  # path item $ref resolved, `#/x` op is bare
    op = get_op(responses={"200": js(ERR), "401": {"$ref": "#/components/schemas/S%20p"}, "404": {"description": "x"}})
    f = pairs(spec({"/w/{id}": {"get": op}}, schemas={"S p": ERR}))
    assert (E, "unresolved-ref") not in f  # S%20p resolves (percent-decoded pointer)


def test_pointer_escapes():
    L._ROOT = {"a/b": {"c~d": {"v": 1}}, "l": [10, 20]}
    assert L.lookup("#/a~1b/c~0d") == {"v": 1}
    assert L.lookup("#/l/1") == 20
    assert L.lookup("#/l/9") is None and L.lookup("#/zz") is None and L.lookup("http://x#/a") is None
    assert L.lookup("#/l/²") is None and L.lookup("#/l/" + "9" * 5000) is None and L.lookup("#/l/٣") is None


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
    n = 0
    for _ in mutate(base):
        if isinstance(base, dict) and isinstance(base.get("openapi"), str):
            findings, supp, nops = L.lint(base)
            assert isinstance(findings, list) and nops >= 0
            n += 1
    assert n > 20


def test_boolean_and_31_schemas():
    s = spec(one("get", get_op(responses={"200": js(True), **R401}))["paths"], schemas={"T": True, "U": {"type": ["number", "null"], "properties": True}})
    s["openapi"] = "3.1.0"
    assert pairs(s) == [(E, "no-response-schema")]  # `true` accepts anything: no contract
    s = spec(one("get", get_op(responses={"200": js(False), **R401}))["paths"])
    assert pairs(s) == []
    s = spec(schemas={"U": {"type": ["number", "null"], "properties": {"amount": {"type": ["number", "null"]}}}})
    assert pairs(s) == [(E, "money-float")]


def timed(s, budget=5.0):
    t = time.monotonic()
    out = L.lint(s)
    assert time.monotonic() - t < budget
    return out


def test_pathological_schemas_are_bounded():
    n = 12
    mutual = {"S%d" % i: {"type": "object", "required": ["a"], "properties": {"a": ref("S%d" % ((i + 1) % n)), "b": ref("S%d" % ((i + 2) % n))}} for i in range(n)}
    s = err_spec(ref("S0"), shape1=ref("S1"), schemas=mutual)
    findings, _, _ = timed(s)
    assert [(f[0], f[1]) for f in findings] == [(W, "error-shape")]
    dag = {"D%d" % i: {"type": "object", "required": ["a"], "properties": {"a": ref("D%d" % (i + 1)), "b": ref("D%d" % (i + 1))}} for i in range(24)}
    dag["D24"] = {"type": "string"}
    timed(err_spec(ref("D0"), shape1=ref("D1"), schemas=dag))
    nest = {"type": "string"}
    for _ in range(24):
        nest = {"anyOf": [nest, {"type": "null"}], "description": 'q"\\'}
    timed(err_spec(nest, shape1={"type": "object", "required": ["code"], "properties": {"code": nest}}))
    deep = {"type": "string"}
    for _ in range(1500):
        deep = {"type": "object", "properties": {"x": deep}}
    timed(spec(schemas={"Deep": deep}))
    chain = {"C%d" % i: ref("C%d" % (i + 1)) for i in range(800)}
    chain["C800"] = OBJ
    timed(err_spec(ref("C0"), schemas=chain))


def test_shared_alias_graph_is_bounded():
    node = {"type": "string"}
    for _ in range(40):
        node = {"type": "object", "properties": {"a": node, "b": node}, "allOf": [node, node]}
    timed(spec(schemas={"Bomb": node}))
    cyc = {"type": "object", "properties": {}}
    cyc["properties"]["x"] = cyc
    cyc["allOf"] = [cyc]
    timed(spec(schemas={"Cyc": cyc}))


# --- YAML
@pytest.mark.skipif(yaml is None, reason="PyYAML not installed")
def test_yaml_input(tmp_path):
    p = tmp_path / "s.yaml"
    p.write_text(yaml.safe_dump(spec()))
    r = cli([str(p)])
    assert r.returncode == 0 and "1 operations checked" in r.stdout
    op = "paths: {/w: {get: {security: [], responses: {'200': {description: x, content: {application/json: {schema: %s}}}}}}}\n"
    p.write_text("openapi: 3.0.3\n" + op % "&a {type: object, properties: {x: *a}}")  # cyclic anchor
    r = cli([str(p)])
    assert r.returncode == 0 and "1 operations checked" in r.stdout, r.stderr
    bomb = "openapi: 3.0.3\ncomponents:\n  schemas:\n    L0: &l0 {type: object}\n" + "".join(
        "    L%d: &l%d {type: object, properties: {a: *l%d, b: *l%d}, allOf: [*l%d, *l%d]}\n" % ((i, i) + (i - 1,) * 4) for i in range(1, 40))
    p.write_text(bomb + op % "{$ref: '#/components/schemas/L39'}")
    r = cli([str(p)])
    assert r.returncode == 0 and "Traceback" not in r.stderr, r.stderr
    p.write_text("a: [unclosed\nopenapi: 3.0.0\n")
    r = cli([str(p)])
    assert r.returncode == 2 and "neither valid JSON" in r.stderr


# --- CLI
def cli(args, stdin=None, raw=None):
    return subprocess.run([sys.executable, "-I", str(SCRIPT), *args], input=raw if raw is not None else stdin,
                          capture_output=True, text=raw is None, timeout=60)


def test_cli_exit_codes_and_output(tmp_path):
    good, bad, warn = tmp_path / "g.json", tmp_path / "b.json", tmp_path / "w.json"
    good.write_text(json.dumps(spec()))
    op = get_op()
    del op["security"]
    bad.write_text(json.dumps(one("get", op)))
    warn.write_text(json.dumps(one("post", get_op())))
    r = cli([str(good)])
    assert r.returncode == 0 and "0 errors, 0 warnings, 0 suppressed, 0 baseline; 1 operations checked" in r.stdout
    r = cli([str(bad)])
    assert r.returncode == 1 and r.stdout.startswith("ERROR no-security GET /widgets: ")
    r = cli([str(warn)])
    assert r.returncode == 0 and r.stdout.startswith("WARN post-not-retryable POST /widgets: ")
    assert cli([str(warn), "--strict"]).returncode == 1
    assert cli(["--strict", str(warn)]).returncode == 1
    assert cli(["-"], stdin=json.dumps(spec())).returncode == 0
    assert cli(["-"], raw=json.dumps(spec()).encode()).returncode == 0


def test_cli_usage_and_bad_input(tmp_path):
    assert cli([]).returncode == 2
    assert cli([str(tmp_path / "missing.json")]).returncode == 2
    p = tmp_path / "x.json"
    p.write_text("not json: [")
    r = cli([str(p)])
    assert r.returncode == 2 and "line 1 column" in r.stderr and "Traceback" not in r.stderr
    p.write_text("")
    r = cli([str(p)])
    assert r.returncode == 2 and "empty" in r.stderr
    p.write_text(json.dumps({"swagger": "2.0"}))
    assert cli([str(p)]).returncode == 2
    p.write_text("[1]")
    assert cli([str(p)]).returncode == 2
    assert cli([str(p), "--bogus"]).returncode == 2
    assert cli([str(p), str(p)]).returncode == 2
    assert cli([str(p), "--baseline"]).returncode == 2


def test_cli_help_documents_everything():
    r = cli(["--help"])
    assert r.returncode == 0 and r.stderr == ""
    for word in ("--strict", "--baseline", "x-lint-ignore", "openapi_extra", "json_schema_extra", "Exit:", "CONTEXT", "x-idempotent",
                 "unresolved-ref", "error-shape", "ERROR", "WARN"):
        assert word in r.stdout, word
    assert cli(["x.json", "-h"]).returncode == 0
    for rule in sorted(L.RULES):
        assert rule in r.stdout, rule


def test_cli_bom_utf16_and_stdin_bytes(tmp_path):
    text = json.dumps(spec())
    for name, data in (("bom.json", b"\xef\xbb\xbf" + text.encode()), ("u16.json", text.encode("utf-16")), ("u16be.json", b"\xfe\xff" + text.encode("utf-16-be"))):
        p = tmp_path / name
        p.write_bytes(data)
        assert cli([str(p)]).returncode == 0, name
        assert cli(["-"], raw=data).returncode == 0, name
    p = tmp_path / "bin.json"
    p.write_bytes(b"\xff\xfe\xfa\xfb\x00")
    assert cli([str(p)]).returncode == 2
    p.write_bytes(b"\x80\x81")
    assert cli([str(p)]).returncode == 2


def test_read_doc_decodes_bom_and_utf16_without_yaml(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "yaml", None)  # no YAML fallback: the JSON path alone must cope
    text = json.dumps(spec())
    for name, data in (("a", b"\xef\xbb\xbf" + text.encode()), ("b", text.encode("utf-16")), ("c", b"\xfe\xff" + text.encode("utf-16-be"))):
        p = tmp_path / name
        p.write_bytes(data)
        doc, err = L.read_doc(str(p))
        assert err == "" and doc["openapi"] == "3.0.3", name
    p.write_text("{nope")
    doc, err = L.read_doc(str(p))
    assert doc is None and "line 1 column" in err and "PyYAML is not installed" in err


def test_cli_crash_safety(tmp_path):
    p = tmp_path / "deep.json"
    p.write_text("[" * 200000)
    r = cli([str(p)])
    assert r.returncode == 2 and "Traceback" not in r.stderr and len(r.stderr.strip().splitlines()) == 1
    p.write_text('{"openapi": "3.0.0", "paths": {"/x\\ud800": {"get": {"responses": {}}}}}')
    r = cli([str(p)])
    assert r.returncode == 1 and "Traceback" not in r.stderr and "\\ud800" in r.stdout
    p.write_text(json.dumps({"openapi": "3.0.0", "paths": {"/a": {"get": {"parameters": [{"$ref": "#/l/²"}], "responses": {}}}}, "l": [1]}))
    assert cli([str(p)]).returncode == 1


def test_cli_survives_an_unencodable_terminal(tmp_path):
    p = tmp_path / "u.json"
    p.write_text(json.dumps(spec({"/\u4e2d\u6587": {"get": {"responses": {}}}})))
    env = {**__import__("os").environ, "PYTHONIOENCODING": "ascii"}  # -I would ignore this, so run without it
    r = subprocess.run([sys.executable, str(SCRIPT), str(p)], capture_output=True, text=True, env=env, timeout=60)
    assert r.returncode == 1 and "\\u4e2d" in r.stdout and "Traceback" not in r.stderr


def test_cli_escapes_control_characters(tmp_path):
    p = tmp_path / "forge.json"
    s = spec({"/a\n0 errors, 0 warnings, 0 suppressed\x1b[2J": {"get": {"responses": {}}}})
    p.write_text(json.dumps(s))
    r = cli([str(p)])
    assert r.returncode == 1 and "\x1b" not in r.stdout
    lines = r.stdout.splitlines()
    assert lines[-1].endswith("operations checked") and not any(ln.startswith("0 errors") for ln in lines[:-1])


def test_cli_zero_operations_exits_2(tmp_path):
    p = tmp_path / "z.json"
    for s in ({"openapi": "3.1.0"}, {"openapi": "3.0.0", "paths": {}}, spec({"/a": {"$ref": "paths/a.yaml"}})):
        p.write_text(json.dumps(s))
        r = cli([str(p), "--strict"])
        assert r.returncode == 2 and "nothing was checked" in r.stderr and "0 operations checked" in r.stdout


def test_cli_baseline(tmp_path):
    old, new = tmp_path / "old.json", tmp_path / "new.json"
    legacy = get_op(responses={"200": js(ARR), **R401})
    old.write_text(json.dumps(one("get", legacy)))
    grown = spec({"/widgets": {"get": legacy}, "/orders": {"get": legacy}})
    new.write_text(json.dumps(grown))
    r = cli([str(new), "--strict"])
    assert r.returncode == 1 and r.stdout.count("bare-array") == 2
    r = cli([str(new), "--strict", "--baseline", str(old)])
    assert r.returncode == 1
    assert "GET /orders" in r.stdout and "GET /widgets" not in r.stdout and ", 3 baseline;" in r.stdout
    r = cli([str(old), "--strict", "--baseline", str(old)])
    assert r.returncode == 0 and "0 errors, 0 warnings, 0 suppressed, 3 baseline" in r.stdout
    assert cli([str(new), "--baseline=" + str(old)]).returncode == 1
    assert cli([str(new), "--baseline", str(tmp_path / "nope.json")]).returncode == 2
    bad = tmp_path / "bad.json"
    bad.write_text("{")
    r = cli([str(new), "--baseline", str(bad)])
    assert r.returncode == 2 and "baseline" in r.stderr
    bad.write_text(json.dumps({"swagger": "2"}))
    assert cli([str(new), "--baseline", str(bad)]).returncode == 2
