import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "openapi_lint.py"
sys.path.insert(0, str(SCRIPT.parent))
sys.dont_write_bytecode = True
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
DESC = {"description": "x"}
HTTP_VALIDATION_ERROR = {  # FastAPI's own 422 body: no `required`
    "type": "object", "title": "HTTPValidationError",
    "properties": {"detail": {"type": "array", "items": {"type": "object"}, "title": "Detail"}}}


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


def msgs(s, rule):
    return [f[3] for f in run(s) if f[1] == rule]


def one(method, op, path="/widgets", **kw):
    return spec({path: {method: op}}, **kw)


def with_schema(schema, rule_level="ERROR"):
    """A POST body schema, so the property rules see it inline."""
    return one("post", get_op(requestBody={"content": {"application/json": {"schema": schema}}},
                              responses={"201": js(OBJ), "400": DESC, **R401}, **{"x-idempotent": "n"}))


def prop(name, schema):
    return with_schema({"type": "object", "properties": {name: schema}})


def cli(tmp_path, capsys, doc, *args, raw=None, name="s.json"):
    p = tmp_path / name
    if raw is not None:
        p.write_bytes(raw)
    else:
        p.write_text(json.dumps(doc))
    code = L.main([str(p), *args])
    cap = capsys.readouterr()
    return code, cap.out, cap.err


def test_clean_spec_has_no_findings():
    assert run(spec()) == []


# --- security
def test_no_security_and_null_falls_back_to_document_security():
    op = get_op()
    del op["security"]
    assert pairs(one("get", op)) == [(E, "no-security")]
    assert pairs(one("get", op) | {"security": [{"k": []}]}) == []
    assert pairs(one("get", get_op(security=None)) | {"security": [{"k": []}]}) == []  # null inherits the document's
    assert pairs(one("get", get_op(security=[])) | {"security": [{"k": []}]}) == []  # [] is an explicit "public"
    inherited = one("get", get_op(security=None, responses={"200": js(OBJ)})) | {"security": [{"k": []}]}
    assert pairs(inherited) == [(E, "missing-error")]  # the inherited requirement is a secured operation


@pytest.mark.parametrize("sec", [[], [{}], [{"k": []}, {}]])
def test_public_security_needs_no_401(sec):
    op = get_op(security=sec, responses={"200": js(OBJ)})
    assert pairs(one("get", op)) == []
    assert pairs(one("get", get_op(security=[{"k": []}], responses={"200": js(OBJ)}))) == [(E, "missing-error")]


def test_unknown_and_malformed_security():
    assert pairs(one("get", get_op(security=[{"nope": []}]))) == [(E, "unknown-security")]
    assert "'nope'" in msgs(one("get", get_op(security=[{"nope": []}])), "unknown-security")[0]
    for bad, text in (("k", "list"), ([None], "NoneType"), (["k"], "str"), ([{"k": "x"}], "scopes must be a list")):
        got = msgs(one("get", get_op(security=bad)), "bad-security")
        assert got and text in got[0], (bad, got)
        assert (E, "bad-security") in pairs(one("get", get_op(security=bad)))
    for scheme in (None, "x", {}, {"type": "bogus"}, {"type": "apiKey", "name": "x"}, {"type": "apiKey", "in": "header"},
                   {"type": "apiKey", "in": "body", "name": "x"}, {"type": "http"}, {"type": "oauth2"}, {"type": "openIdConnect"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = scheme
        got = msgs(s, "bad-security")
        assert got and "'k'" in got[0], scheme
    for good in ({"type": "apiKey", "in": "cookie", "name": "c"}, {"type": "http", "scheme": "bearer"},
                 {"type": "oauth2", "flows": {"implicit": {}}}, {"type": "openIdConnect", "openIdConnectUrl": "https://x"},
                 {"type": "mutualTLS"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = good
        assert pairs(s) == [], good


def test_key_in_query():
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"type": "apiKey", "in": "query", "name": "key"}
    assert pairs(s) == [(W, "key-in-query")]
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/components/securitySchemes/real"}
    s["components"]["securitySchemes"]["real"] = {"type": "apiKey", "in": "query", "name": "key"}
    assert pairs(s) == [(W, "key-in-query")]


# --- responses
def test_no_success_response():
    op = get_op(responses={"404": DESC, **R401})
    assert pairs(one("get", op)) == [(E, "no-success-response")]
    for code in ("200", "301", "2XX", "2xx"):
        assert pairs(one("get", get_op(responses={code: js(OBJ), **R401}))) == []


def test_default_only_response_is_the_success_response_and_is_checked():
    assert pairs(one("get", get_op(responses={"default": js(OBJ)}))) == [(E, "missing-error")]  # it cannot also be the 401
    for bad in (DESC, js({}), {"content": {"application/json": {}}}):
        assert (E, "no-response-schema") in pairs(one("get", get_op(responses={"default": bad})))
    got = pairs(one("get", get_op(responses={"default": js({"type": "array", "items": {}})})))
    assert (E, "bare-array") in got and (W, "list-unbounded") in got
    assert pairs(one("get", get_op(responses={"default": js(OBJ), **R401}))) == []  # and its body is no error shape
    s = spec({"/a": {"get": get_op(responses={"default": js(OBJ), **R401})}, "/b": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR)})}})  # noqa: E501
    assert (W, "error-shape") not in pairs(s)


def test_default_beside_a_success_code_still_documents_errors():
    s = one("get", get_op(responses={"200": js(OBJ), "default": js(ERR)}))
    assert pairs(s) == []


def test_no_response_schema():
    for resp in ({"description": "x"}, js({}), {"content": {"application/problem+json": {}}}, js(True),
                 js({"title": "t"}), {"content": {"*/*": {}}}, js(ref("Empty"))):
        s = one("get", get_op(responses={"200": resp, **R401}), schemas={"Empty": {}})
        assert pairs(s) == [(E, "no-response-schema")], resp
    for resp in ({"content": {"text/csv": {}}}, {"description": "x", "content": {"text/csv": {"schema": {"type": "string"}}}}):
        assert pairs(one("get", get_op(responses={"200": resp, **R401}))) == []
    for code in ("204", "205", "304"):  # no body expected
        assert pairs(one("get", get_op(responses={code: DESC, **R401}))) == []
    assert pairs(one("head", get_op(responses={"200": DESC, **R401}))) == []


def test_location_header_needs_no_content():
    resp = {"description": "x", "headers": {"Location": {"schema": {"type": "string"}}}}
    post = lambda r: one("post", get_op(responses={**r, **R401, "400": DESC}, **{"x-idempotent": "n"}))  # noqa: E731
    for code in ("201", "202"):
        assert pairs(post({code: resp})) == []
        assert pairs(post({code: {"headers": {"location": {}}}})) == []
    assert pairs(post({"200": resp})) == [(E, "no-response-schema")]
    assert pairs(post({"201": DESC})) == [(E, "no-response-schema")]


def test_missing_error_groups_and_messages():
    op = {"security": [{"k": []}], "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
          "requestBody": {"content": {"application/json": {"schema": OBJ}}}, "x-idempotent": "n", "responses": {"200": js(OBJ)}}
    got = msgs(one("put", op, "/w/{id}"), "missing-error")
    assert len(got) == 3 and any("401" in m for m in got) and any("404" in m for m in got) and any("400 nor 422" in m for m in got)
    op["responses"].update({"401": DESC, "404": DESC, "422": DESC})
    assert pairs(one("put", op, "/w/{id}") | {}) == [(W, "no-precondition")]
    for code in ("default", "4XX", "4xx"):
        op["responses"] = {"200": js(OBJ), code: DESC}
        assert (E, "missing-error") not in pairs(one("put", op, "/w/{id}"))


def test_missing_error_for_ref_request_body_and_path_level_params():
    s = spec({"/w": {"post": get_op(requestBody={"$ref": "#/components/requestBodies/B"}, **{"x-idempotent": "n"})}},
             components={"securitySchemes": {"k": {"type": "http", "scheme": "basic"}},
                         "requestBodies": {"B": {"content": {"application/json": {"schema": OBJ}}}}})
    assert pairs(s) == [(E, "missing-error")]
    s = spec({"/w/{id}": {"parameters": [{"name": "id", "in": "path", "required": True}], "get": get_op()}})
    assert pairs(s) == [(E, "missing-error")]


# --- error-shape (flat: top-level type, required names else property names)
def err_spec(shape2, shape1=None, **kw):
    return spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(shape1 or ERR)}, **kw.get("a", {}))},
                 "/b": {"get": get_op(responses={"200": js(OBJ), "401": js(shape2)}, **kw.get("b", {}))}}, schemas=kw.get("schemas"))


def test_error_shape_matches_by_required_members_and_ignores_extensions():
    assert pairs(err_spec(ERR)) == []
    extended = {"type": "object", "required": ["code"], "properties": {"code": {"type": "string"}, "errors": {"type": "array"}}}
    assert pairs(err_spec(extended)) == []
    no_required = {"type": "object", "properties": {"code": {"type": "string"}}}
    assert pairs(err_spec(no_required)) == []  # same names whether or not `required` is declared
    assert pairs(err_spec(ref("A"), schemas={"A": ERR})) == []  # a $ref equals its inline copy
    assert pairs(err_spec(ref("B"), ref("A"), schemas={"A": ERR, "B": dict(ERR)})) == []  # identical under two names


def test_error_shape_detects_different_bodies_including_fastapi_default():
    other = {"type": "object", "required": ["message"], "properties": {"message": {"type": "string"}}}
    assert pairs(err_spec(other)) == [(W, "error-shape")]
    assert pairs(err_spec(HTTP_VALIDATION_ERROR, ref("Problem"), schemas={"Problem": ERR})) == [(W, "error-shape")]
    got = msgs(err_spec(HTTP_VALIDATION_ERROR), "error-shape")[0]
    assert "object{detail}" in got and "object{code}" in got and "FastAPI" in got and "GET /a" in got
    two = {"type": "object", "required": ["code", "message"]}
    assert pairs(err_spec(two, {"type": "object", "required": ["code", "detail"]})) == [(W, "error-shape")]  # the second name differs
    assert pairs(err_spec(two, {"type": "object", "required": ["message", "code"]})) == []  # order does not
    assert pairs(err_spec({"type": "string"})) == [(W, "error-shape")]
    assert "string{}" in msgs(err_spec({"type": "string"}), "error-shape")[0]


def test_error_shape_ignores():
    other = {"type": "object", "required": ["message"]}
    s = err_spec(other, b={"x-lint-ignore": {"error-shape": "legacy"}})
    assert pairs(s) == [] and L.lint(s)[1] == 1
    s = err_spec(other) | {"x-lint-ignore": {"error-shape": "legacy"}}
    assert pairs(s) == [] and L.lint(s)[1] == 1
    s = err_spec(ERR, b={"x-lint-ignore": {"error-shape": "legacy"}})  # nothing to suppress: reported, not counted
    assert pairs(s) == [(W, "bad-ignore")] and L.lint(s)[1] == 0


# --- lists
def list_op(schema, params=(), path="/widgets"):
    return one("get", get_op(responses={"200": js(schema)}, parameters=list(params)) | {"responses": {"200": js(schema), **R401}}, path)


def q(name, schema):
    return {"name": name, "in": "query", "schema": schema}


BOUNDED = q("limit", {"type": "integer", "maximum": 100})
CURSOR = q("cursor", {"type": "string"})
ARR = {"type": "array", "items": OBJ}


@pytest.mark.parametrize("schema", [
    {"type": "object", "properties": {"items": ARR}},
    {"type": "object", "properties": {"data": ARR}},
    {"type": "object", "properties": {"edges": ARR}},
    {"type": "object", "properties": {"nodes": ARR}},
    {"type": "object", "properties": {"values": ARR}},
    {"type": "object", "properties": {"results": ARR}},
    {"type": "object", "properties": {"rows": ARR, "next_cursor": {"type": "string"}}},
    {"type": "object", "properties": {"rows": ARR, "nextPageToken": {"type": "string"}}},
    {"type": "object", "properties": {"rows": ARR, "cursor": {"type": "string"}}},
    {"type": "object", "properties": {"rows": ARR, "has_more": {"type": "boolean"}}},
    {"type": "object", "properties": {"rows": ARR, "endCursor": {"type": "string"}}},
    {"type": "object", "properties": {"rows": ARR, "pageInfo": {"type": "object"}}},
    {"anyOf": [{"type": "object", "properties": {"items": ARR}}, {"type": "null"}]},
    {"allOf": [{"type": "object", "properties": {"items": ARR}}]},
    {"type": "object", "properties": {"items": {"anyOf": [ARR, {"type": "null"}]}}},
])
def test_list_shapes_need_limit_and_cursor(schema):
    assert pairs(list_op(schema)) == [(W, "list-no-cursor"), (W, "list-unbounded")]
    assert pairs(list_op(schema, [BOUNDED, CURSOR])) == []


@pytest.mark.parametrize("schema", [
    {"type": "object", "properties": {"users": ARR}},  # no list key, no cursor marker
    {"type": "object", "properties": {"rows": ARR, "total": {"type": "integer"}}},  # a total is not a pagination cursor
    {"type": "object", "properties": {"rows": ARR, "count": {"type": "integer"}}},
    {"type": "object", "properties": {"id": {"type": "string"}}},
])
def test_non_lists_are_not_flagged(schema):
    assert pairs(list_op(schema)) == []


def test_item_paths_need_a_cursor_marker_for_objects_but_bare_arrays_still_count():
    order = {"type": "object", "properties": {"id": {"type": "string"}, "items": ARR, "total": {"type": "integer"}}}
    for path in ("/orders/{id}", "/orders/{id}/"):
        s = one("get", get_op(responses={"200": js(order), "404": DESC, **R401}), path)
        assert pairs(s) == [], path
        paged = {"type": "object", "properties": {"items": ARR, "next_cursor": {"type": "string"}}}
        s = one("get", get_op(responses={"200": js(paged), "404": DESC, **R401}), path)
        assert pairs(s) == [(W, "list-no-cursor"), (W, "list-unbounded")], path
        s = one("get", get_op(responses={"200": js(ARR), "404": DESC, **R401}), path)
        assert pairs(s) == [(E, "bare-array"), (W, "list-no-cursor"), (W, "list-unbounded")], path


def test_bare_array_is_an_error_through_refs_and_anyof():
    for schema in (ARR, ref("L"), {"anyOf": [ref("L"), {"type": "null"}]}, {"allOf": [ref("L")]}):
        got = pairs(one("get", get_op(responses={"200": js(schema), **R401}), schemas={"L": ARR}))
        assert (E, "bare-array") in got, schema
    assert (E, "bare-array") not in pairs(one("post", get_op(responses={"201": js(ARR), **R401, "400": DESC}, **{"x-idempotent": "n"})))


@pytest.mark.parametrize("limit,is_bounded", [
    ({"type": "integer", "maximum": 100}, True),
    ({"type": "integer", "exclusiveMaximum": 101}, True),
    ({"type": "integer", "enum": [10, 25, 50]}, True),
    ({"type": "integer"}, False),
    ({"type": "integer", "minimum": 1}, False),
    ({"type": "integer", "maximum": True}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "null"}]}, True),
    ({"allOf": [{"type": "integer"}, {"maximum": 100}]}, True),
    ({"anyOf": [{"type": "integer"}, {"type": "null"}]}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "integer"}]}, False),  # one numeric branch is open
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "string", "enum": ["all"]}]}, False),
    ({"anyOf": [{"type": "integer"}, {"enum": ["all"]}]}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"enum": ["all"]}]}, False),
    ({"type": "string"}, False),
    ({}, False),
])
def test_limit_is_bounded_only_when_every_numeric_branch_is(limit, is_bounded):
    got = pairs(list_op({"type": "object", "properties": {"items": ARR}}, [q("limit", limit), CURSOR]))
    assert got == ([] if is_bounded else [(W, "list-unbounded")])


def test_limit_and_cursor_names_matter():
    base = {"type": "object", "properties": {"items": ARR}}
    assert pairs(list_op(base, [q("max", {"type": "integer", "maximum": 5}), CURSOR])) == [(W, "list-unbounded")]
    assert pairs(list_op(base, [BOUNDED, q("zzz", {"type": "string"})])) == [(W, "list-no-cursor")]
    for name in ("page_token", "offset", "after", "starting_after"):
        assert pairs(list_op(base, [BOUNDED, q(name, {"type": "string"})])) == []


# --- money
@pytest.mark.parametrize("name,level", [
    ("amount", E), ("unit_price", E), ("subtotalCents", E), ("amount_due", E), ("prices", E), ("amounts", E), ("grossAmount", E),
    ("total", W), ("order_total", W), ("tax", W), ("taxes", W), ("discount", W), ("balance", W), ("load_balance", W),
    ("cost", W), ("fee", W), ("fees", W), ("shipping_fee", W),
    ("tax_rate", None), ("total_hours", None), ("discount_percent", None), ("total_distance_km", None), ("total_score", None),
    ("cost_ratio", None), ("fee_pct", None), ("total_count", None), ("totalPages", None), ("total_seconds", None),
    ("amount_count", None), ("price_index", None), ("fee_factor", None), ("balance_days", None), ("total_bytes", None),
    ("total_items", None), ("weight", None), ("size", None), ("miles", None), ("min_total_score", None), ("total_ms", None),
    ("tax_total_minutes", None), ("fee_kg", None), ("balanced", None), ("latitude", None), ("totally", None), ("costume", None),
    ("fee_schedule", None), ("amount_total_taxonomy", E),
])
def test_money_name_levels(name, level):
    assert L.money_level(name) == level


def test_money_float_property_levels_and_types():
    assert pairs(prop("amount", {"type": "number"})) == [(E, "money-float")]
    assert pairs(prop("total", {"type": "number"})) == [(W, "money-float")]
    assert pairs(prop("tax_rate", {"type": "number"})) == []
    assert pairs(prop("amount", {"type": "string"})) == [] and pairs(prop("amount", {"type": "integer"})) == []
    assert pairs(prop("amount", {"type": ["number", "null"]})) == [(E, "money-float")]
    assert pairs(prop("amount", {"anyOf": [{"type": "number"}, {"type": "null"}]})) == [(E, "money-float")]
    assert pairs(prop("amount", {"allOf": [{"type": "number"}]})) == [(E, "money-float")]
    assert pairs(prop("amount", {"type": "array", "items": {"type": "number"}})) == [(E, "money-float")]
    deep = {"type": "array", "items": {"type": "array", "items": {"type": "number"}}}
    assert pairs(prop("amounts", deep)) == [(E, "money-float")]  # list[list[float]]: three schema levels
    assert pairs(prop("amounts", {"type": "array", "items": {"type": "array", "items": {"type": "array", "items": {"type": "number"}}}})) == []
    assert pairs(prop("prices", {"type": "object", "additionalProperties": {"type": "number"}})) == [(E, "money-float")]
    assert pairs(prop("prices", {"type": "object", "additionalProperties": {"type": "string"}})) == []
    assert msgs(prop("amount", {"type": "number"}), "money-float")[0].startswith("monetary value")
    assert msgs(prop("total", {"type": "number"}), "money-float")[0].startswith("possible monetary")


def test_duplicate_findings_are_reported_once():
    schema = {"type": "object", "properties": {"amount": {"type": "number"}}}
    op = get_op(responses={"200": {"content": {"application/json": {"schema": schema}, "application/vnd.x+json": {"schema": schema}}}, **R401})
    assert pairs(one("get", op)) == [(E, "money-float")]


def test_money_float_through_refs_everywhere():
    s = spec(schemas={"Price": {"type": "number"}, "Order": {"type": "object", "properties": {"amount": ref("Price")}}})
    assert pairs(s) == [(E, "money-float")] and run(s)[0][2] == "schema Order.amount"
    # a body that is a $ref to something outside components.schemas is followed
    s = with_schema({"$ref": "#/x-models/O"})
    s["x-models"] = {"O": {"type": "object", "properties": {"amount": {"type": "number"}}}}
    assert pairs(s) == [(E, "money-float")]
    s = spec(schemas={"A": {"$defs": {"B": {"type": "object", "properties": {"price": {"type": "number"}}}},
                            "type": "object", "properties": {"b": {"$ref": "#/components/schemas/A/$defs/B"}}}})
    assert pairs(s) == [(E, "money-float")]
    s = spec(schemas={"A": {"$ref": "#/x/B"}}) | {"x": {"B": {"properties": {"x": {"$ref": "#/x/B"}, "fee": {"type": "number"}}}}}
    assert pairs(s) == [(W, "money-float")]  # a $ref cycle outside components terminates


def test_total_beside_a_list_is_a_count_not_money():
    page = {"type": "object", "properties": {"items": ARR, "total": {"type": "number"}}}
    assert pairs(spec(schemas={"P": page})) == []
    assert pairs(spec(schemas={"P": {"type": "object", "properties": {"order_total": {"type": "number"}, "items": ARR}}})) == [(W, "money-float")]
    assert pairs(spec(schemas={"P": {"type": "object", "properties": {"total": {"type": "number"}}}})) == [(W, "money-float")]


def test_money_float_parameters_by_schema_or_content():
    def op(p):
        return one("get", get_op(parameters=[p]))
    assert pairs(op(q("amount", {"type": "number"}))) == [(E, "money-float")]
    assert pairs(op(q("total", {"type": "number"}))) == [(W, "money-float")]
    assert pairs(op({"name": "price", "in": "query", "content": {"application/json": {"schema": {"type": "number"}}}})) == [(E, "money-float")]
    assert pairs(op(q("min_total_score", {"type": "number"}))) == []
    assert pairs(op(q("amount", {"type": "string"}))) == []
    assert run(op(q("amount", {"type": "number"})))[0][2] == "GET /widgets param amount"


# --- naive datetime
@pytest.mark.parametrize("schema,flagged", [
    ({"type": "string"}, True),
    ({"type": "string", "format": "date"}, True),
    ({"type": "string", "format": "date-time"}, False),
    ({"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]}, False),
    ({"anyOf": [{"type": "string"}, {"type": "null"}]}, True),
    ({"anyOf": [{"type": "string"}, {"format": "date-time"}]}, True),  # only allOf merges an untyped format branch
    ({"allOf": [{"type": "string"}, {"format": "date-time"}]}, False),
    ({"type": ["string", "null"], "format": "date-time"}, False),
    ({"type": "integer"}, False),
])
def test_naive_datetime(schema, flagged):
    assert pairs(prop("created_at", schema)) == ([(W, "naive-datetime")] if flagged else [])


def test_naive_datetime_names_and_refs():
    assert pairs(prop("createdAt", {"type": "string"})) == [(W, "naive-datetime")]
    assert pairs(prop("name", {"type": "string"})) == [] and pairs(prop("format", {"type": "string"})) == []
    s = spec(schemas={"T": {"type": "string", "format": "date-time"}, "O": {"type": "object", "properties": {"shipped_at": ref("T")}}})
    assert pairs(s) == []


# --- verb paths
@pytest.mark.parametrize("path,flagged", [
    ("/getUsers", True), ("/users/create", True), ("/list_items", True), ("/delete-user", True), ("/fetch", True),
    ("/get.json", True), ("/users/create.json", True), ("/get{id}", True), ("/update(id)", True), ("/list:all", True),
    ("/get-policies", True), ("/create-policies", True), ("/list-policies", True), ("/add-on-x", True), ("/remove-ons", True),
    ("/add-on", False), ("/add-ons", False), ("/Add-Ons", False), ("/update-policies", False),
    ("/users", False), ("/address", False), ("/listing", False), ("/getaway", False), ("/updates", False), ("/{get}", False),
    ("/users/{id}", False), ("/prices/list-prices-x", True), ("/get2", False), ("/list1x", False), ("/v2/users", False),
])
def test_verb_path(path, flagged):
    s = one("get", get_op(), path)
    s["paths"][path]["get"]["responses"]["404"] = DESC
    assert pairs(s) == ([(W, "verb-path")] if flagged else [])


# --- retries and preconditions
def post_op(**kw):
    return get_op(responses={"201": js(OBJ), "400": DESC, **R401}, **kw)


def key_param(required=True, name="Idempotency-Key"):
    return {"name": name, "in": "header", "required": required, "schema": {"type": "string"}}


def test_post_retry_rules():
    assert pairs(one("post", post_op())) == [(W, "post-not-retryable")]
    assert pairs(one("post", post_op(parameters=[key_param()]))) == []
    assert pairs(one("post", post_op(parameters=[key_param(name="idempotency-key")]))) == []  # header names are case-insensitive
    assert pairs(one("post", post_op(parameters=[key_param(False)]))) == [(W, "idempotency-optional")]
    omitted = {"name": "Idempotency-Key", "in": "header", "schema": {"type": "string"}}  # `required` defaults to false
    assert pairs(one("post", post_op(parameters=[omitted]))) == [(W, "idempotency-optional")]
    assert pairs(one("post", post_op(**{"x-idempotent": "state guarded"}))) == []
    for blank in ("", "  ", None, True, ["x"]):
        assert pairs(one("post", post_op(**{"x-idempotent": blank}))) == [(W, "post-not-retryable")], blank
    # x-idempotent excuses a missing key only; an optional key stays a finding
    assert pairs(one("post", post_op(parameters=[key_param(False)], **{"x-idempotent": "n"}))) == [(W, "idempotency-optional")]
    assert pairs(one("get", get_op())) == []  # only POST is judged
    s = spec({"/w": {"parameters": [key_param()], "post": post_op()}})  # a path-level parameter counts
    assert pairs(s) == []
    s = spec({"/w": {"parameters": [key_param()], "post": post_op(parameters=[key_param(False)])}})  # the operation overrides
    assert pairs(s) == [(W, "idempotency-optional")]


def put_op(**kw):
    return get_op(requestBody={"content": {"application/json": {"schema": OBJ}}}, responses={"200": js(OBJ), "400": DESC, **R401}, **kw)


def test_put_patch_need_a_precondition_unless_excused_by_x_concurrency():
    for m in ("put", "patch"):
        assert pairs(one(m, put_op())) == [(W, "no-precondition")]
        assert pairs(one(m, put_op(parameters=[key_param(name="If-Match")]))) == []
        assert pairs(one(m, put_op(parameters=[key_param(name="if-match")]))) == []
        assert pairs(one(m, put_op(**{"x-concurrency": "last write wins: notes"}))) == []
        assert pairs(one(m, put_op(**{"x-idempotent": "state guarded"}))) == [(W, "no-precondition")]  # that key is for POST
        assert pairs(one(m, put_op(**{"x-concurrency": " "}))) == [(W, "no-precondition")]
    versioned = {"type": "object", "properties": {"row_version": {"type": "integer"}}}
    op = put_op()
    op["requestBody"] = {"content": {"application/json": {"schema": versioned}}}
    assert pairs(one("put", op)) == []
    op["requestBody"] = {"content": {"application/json": {"schema": ref("V")}}}
    assert pairs(one("put", op, schemas={"V": versioned})) == []


def test_duplicate_operation_id():
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}})
    assert pairs(s) == [(E, "duplicate-operation-id")] and "'x' also used by GET /a" in run(s)[0][3]
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="y")}})
    assert pairs(s) == []
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}, "/c": {"get": get_op(operationId="x")}})
    assert [m.endswith("also used by GET /a") for m in msgs(s, "duplicate-operation-id")] == [True, True]  # always the first user


# --- structure: methods, refs, anchors
def test_bad_method_keys_and_malformed_items():
    for key in ("POST", "Get", "GET", "query", "foo", "additionalOperations"):
        s = spec({"/a": {"get": get_op(), key: get_op()}})
        got = [f for f in run(s) if f[1] == "bad-method"]
        assert got and f"'{key}'" in got[0][3] and got[0][0] == E, key
    for ok in ("x-internal", "summary", "description", "servers", "parameters"):
        assert pairs(spec({"/a": {"get": get_op(), ok: [] if ok in ("servers", "parameters") else "x"}})) == [], ok
    assert pairs(spec({"/a": {"get": get_op(), "post": "nope"}})) == [(E, "bad-method")]
    assert pairs(spec({"/a": {"get": get_op()}, "/b": []})) == [(E, "bad-method")]
    got = msgs(spec({"/a": {"get": get_op(), "post": None}}), "bad-method")[0]
    assert "'post'" in got and "must be an object" in got and "NoneType" in got


def test_path_item_ref_merges_siblings_and_unresolved_ones_are_errors():
    s = spec({"/a": {"$ref": "#/components/pathItems/A", "get": get_op()}})
    s["components"]["pathItems"] = {"A": {"post": post_op(**{"x-idempotent": "n"})}}
    assert pairs(s) == [] and L.lint(s)[2] == 2
    assert {"get", "post"} == {k for k in L.path_item(s["paths"]["/a"])}
    s = spec({"/a": {"$ref": "#/components/pathItems/A", "get": get_op()}})
    assert pairs(s) == [(E, "unresolved-ref")]
    s["components"]["pathItems"] = {"A": {"get": get_op(operationId="from-ref")}}  # a sibling wins over the ref's operation
    assert run(s) == [] and "operationId" not in L.path_item(s["paths"]["/a"])["get"]


@pytest.mark.parametrize("where", ["responses", "requestBody", "param", "schema", "pathitem", "webhook", "security", "extra"])
def test_unresolved_refs_are_errors_wherever_they_sit(where):
    dangling, remote = {"$ref": "#/components/schemas/Nope"}, {"$ref": "models.yaml#/Order"}
    for bad in (dangling, remote):
        if where == "responses":
            s = one("get", get_op(responses={"200": js(OBJ), "404": bad, **R401}))
        elif where == "requestBody":
            s = one("post", get_op(requestBody={"content": {"application/json": {"schema": bad}}}, responses={"201": js(OBJ), "400": DESC, **R401},
                                   **{"x-idempotent": "n"}))
        elif where == "param":
            s = one("get", get_op(parameters=[bad]))
        elif where == "schema":
            s = spec(schemas={"A": {"allOf": [bad]}, "B": {"type": "object", "additionalProperties": bad}})
        elif where == "pathitem":
            s = spec({"/a": bad, "/b": {"get": get_op()}})
        elif where == "webhook":
            s = spec(webhooks={"w": {"post": {"requestBody": {"content": {"application/json": {"schema": bad}}}}}})
        elif where == "security":
            s = one("get", get_op())
            s["components"]["securitySchemes"]["k"] = bad
        else:
            s = spec(schemas={"A": {"properties": {"p": bad}}})
        got = [f for f in run(s) if f[1] == "unresolved-ref"]
        assert got and all(f[0] == E and bad["$ref"] in f[3] for f in got), (where, bad)


def test_unresolved_ref_messages_and_types():
    s = spec(schemas={"A": {"$ref": 5}})
    assert "not int" in msgs(s, "unresolved-ref")[0]
    s = spec(schemas={"A": {"$ref": "#/components/schemas/Gone"}})
    got = run(s)
    assert [f[:3] for f in got] == [(E, "unresolved-ref", "schema A")] and "'#/components/schemas/Gone'" in got[0][3]
    long = "#/components/schemas/" + "x" * 300
    assert len(msgs(spec(schemas={"A": {"$ref": long}}), "unresolved-ref")[0]) < 260


def test_refs_inside_example_default_enum_const_and_extensions_are_data():
    junk = {"$ref": "#/nope"}
    s = spec(schemas={"A": {"type": "object", "example": junk, "default": junk, "enum": [junk], "const": junk,
                            "examples": [junk], "x-meta": junk, "properties": {"example": {"type": "string"}}}})
    s["paths"]["/widgets"]["get"]["responses"]["200"]["content"]["application/json"]["example"] = junk
    assert pairs(s) == []
    s = spec(schemas={"A": {"type": "object", "properties": {"example": {"$ref": "#/e"}, "default": {"$ref": "#/d"}, "x-a": {"$ref": "#/x"}}}})
    assert [f[1] for f in run(s)] == ["unresolved-ref"] * 3  # property NAMES are not the data keywords


@pytest.mark.parametrize("section", ["schemas", "responses", "parameters", "requestBodies", "securitySchemes", "headers"])
def test_keywords_used_as_component_names_are_still_scanned(section):
    s = spec()
    s["components"][section] = {name: {"$ref": "#/gone/" + name} for name in ("default", "example", "enum")}
    s["paths"]["/widgets"]["get"]["responses"]["default"] = {"$ref": "#/gone/resp"}
    got = [f[3] for f in run(s) if f[1] == "unresolved-ref"]
    assert len(got) == 4 and any("'#/gone/resp'" in m for m in got), got  # three names, plus the `default` response


def test_keyword_named_defs_definitions_and_headers_are_scanned():
    s = spec(schemas={"A": {"$defs": {"default": {"$ref": "#/g1"}}, "definitions": {"enum": {"$ref": "#/g2"}}, "type": "object"}})
    s["paths"]["/widgets"]["get"]["responses"]["200"]["headers"] = {"example": {"$ref": "#/g3"}}
    got = msgs(s, "unresolved-ref")
    assert [any("'#/g%d'" % i in m for m in got) for i in (1, 2, 3)] == [True] * 3 and len(got) == 3


def test_a_property_named_like_a_keyword_is_not_a_name_map_for_its_children():
    schema = {"type": "object", "properties": {"properties": {"type": "string", "default": {"$ref": "#/nope"}}, "default": {"type": "string"}}}
    assert pairs(spec(schemas={"A": schema})) == []


def test_anchor_refs_in_31_only():
    schemas = {"A": {"$anchor": "money", "type": "number"}, "O": {"type": "object", "properties": {"amount": {"$ref": "#money"}}}}
    assert pairs(spec(schemas=schemas, openapi="3.1.0")) == [(E, "money-float")]  # resolved through the anchor
    assert pairs(spec(schemas={"O": schemas["O"]}, openapi="3.1.0")) == [(E, "unresolved-ref")]
    got = [f for f in run(spec(schemas=schemas, openapi="3.0.3")) if f[1] == "unresolved-ref"]
    assert got and "#money" in got[0][3]


def test_duplicate_anchors_resolve_to_the_first_and_component_contexts_are_named():
    schemas = {"A": {"$anchor": "a", "type": "number"}, "B": {"$anchor": "a", "type": "string"},
               "O": {"type": "object", "properties": {"amount": {"$ref": "#a"}}}}
    assert pairs(spec(schemas=schemas, openapi="3.1.0")) == [(E, "money-float")]
    s = spec(components={"securitySchemes": {"k": {"type": "http", "scheme": "basic"}}, "responses": {"R": {"$ref": "#/gone"}}, "parameters": {"P": {"$ref": "#/gone2"}}})
    assert sorted(f[2] for f in run(s)) == ["parameters P", "responses R"]


def test_31_ref_siblings_are_merged_but_30_ignores_them():
    schemas = {"T": {"description": "d"}, "O": {"type": "object", "properties": {"amount": {"$ref": "#/components/schemas/T", "type": "number"}}}}
    assert pairs(spec(schemas=schemas, openapi="3.1.0")) == [(E, "money-float")]
    assert pairs(spec(schemas=schemas, openapi="3.0.3")) == []


def test_ref_cycles_terminate():
    s = spec(schemas={"A": {"$ref": "#/components/schemas/B"}, "B": {"$ref": "#/components/schemas/A"}},
             paths={"/w": {"get": get_op(responses={"200": js(ref("A")), **R401})}})
    assert (E, "no-response-schema") not in pairs(s)  # a cyclic body is "junk", not "empty": the cycle is the only report
    s = spec(schemas={"N": {"type": "object", "properties": {"next": ref("N"), "amount": {"type": "string"}},
                            "allOf": [ref("N")], "anyOf": [ref("N")]}})
    assert pairs(s) == []
    s = spec({"/w": {"get": get_op(responses={"200": js(ref("N")), "401": js(ref("N"))})}},
             schemas={"N": {"allOf": [ref("N")], "properties": {"n": ref("N")}}})
    assert (E, "bare-array") not in pairs(s)


def test_deep_diamond_refs_do_not_blow_up():
    schemas = {"S%d" % i: {"type": "object", "properties": {"a": ref("S%d" % (i + 1)), "b": ref("S%d" % (i + 1))}} for i in range(40)}
    schemas["S40"] = {"type": "object", "properties": {"code": {"type": "string"}}}
    s = spec({"/w": {"get": get_op(responses={"200": js(OBJ), "401": js(ref("S0")), "default": js(ref("S0"))})}}, schemas=schemas)
    t0 = time.time()
    assert pairs(s) == []
    assert time.time() - t0 < 5


def test_pointer_escapes_and_list_indexes_resolve_or_fail_cleanly():
    money = {"type": "object", "properties": {"amount": {"type": "number"}}}
    for name in ("a/b", "a~b", "a b"):
        pointer = "#/x-models/" + name.replace("~", "~0").replace("/", "~1").replace(" ", "%20")
        s = spec(schemas={"O": {"type": "object", "properties": {"x": {"$ref": pointer}}}}) | {"x-models": {name: money}}
        assert [f[1] for f in run(s)] == ["money-float"], name  # found only by following the escaped pointer
    for target in ("#/x/²", "#/x/" + "9" * 5000, "#/x/-1", "#/x/7", "#/x/0/y"):
        s = spec(schemas={"A": {"$ref": target}}) | {"x": [1]}
        assert [f[1] for f in run(s)] == ["unresolved-ref"], target
    s = spec(schemas={"A": {"$ref": "#/x/1"}}) | {"x": [{}, {"type": "number"}]}
    assert run(s) == []


def test_relative_file_refs_are_remote_not_pointers():
    s = spec(schemas={"A": {"$ref": "x/components/schemas/Real"}, "Real": OBJ})
    assert [f[1] for f in run(s)] == ["unresolved-ref"]


def test_property_rules_reach_nested_schemas():
    money = {"type": "object", "properties": {"amount": {"type": "number"}}}
    for nested in ({"type": "array", "items": money}, {"type": "object", "additionalProperties": money},
                   {"allOf": [money]}, {"anyOf": [money, {"type": "null"}]}, {"oneOf": [money]}):
        assert pairs(prop("wrapper", nested)) == [(E, "money-float")], nested
        assert pairs(spec(schemas={"W": {"type": "object", "properties": {"w": nested}}})) == [(E, "money-float")], nested
    assert pairs(spec(schemas={"W": {"items": money}})) == [(E, "money-float")]
    assert pairs(spec(schemas={"W": {"additionalProperties": money}})) == [(E, "money-float")]
    assert pairs(spec(schemas={"W": {"allOf": [money]}})) == [(E, "money-float")]


def test_keyword_named_properties_and_refs_are_not_misread():
    s = spec(schemas={"A": {"type": "object", "properties": {"$ref": {"type": "string"}, "x-lint-ignore": {"type": "string"}}}})
    assert pairs(s) == []


def test_dangling_error_body_is_not_an_error_shape_and_5xx_bodies_count():
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR), "404": js({"$ref": "#/gone"})})}}, )
    assert [f[1] for f in run(s)] == ["unresolved-ref"]
    five = {"type": "object", "required": ["fault"]}
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR), "500": js(five)})}})
    assert pairs(s) == [(W, "error-shape")]
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR), "5XX": js(five)})}})
    assert pairs(s) == [(W, "error-shape")]
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR), "300": js(five)})}})
    assert pairs(s) == []


def test_path_parameter_without_template_still_needs_a_404():
    s = one("get", get_op(parameters=[{"name": "id", "in": "path", "required": True}]))
    assert pairs(s) == [(E, "missing-error")] and "404" in msgs(s, "missing-error")[0]


def test_total_beside_a_non_list_array_is_still_money():
    page = {"type": "object", "properties": {"rows": ARR, "total": {"type": "number"}}}
    assert pairs(spec(schemas={"P": page})) == [(W, "money-float")]


def test_header_names_are_case_insensitive_across_item_and_operation():
    s = spec({"/w": {"parameters": [key_param(name="Idempotency-Key")], "post": post_op(parameters=[key_param(False, name="idempotency-key")])}})
    assert pairs(s) == [(W, "idempotency-optional")]
    s = spec({"/w": {"parameters": [key_param(False, name="idempotency-key")], "post": post_op(parameters=[key_param(True, name="IDEMPOTENCY-KEY")])}})
    assert pairs(s) == []


# --- x-lint-ignore (generic)
def ign(rule, why="because"):
    return {"x-lint-ignore": {rule: why}}


def test_ignores_suppress_at_every_documented_level_and_are_counted():
    s = one("get", get_op(**ign("no-security")) | {"security": None})
    s["paths"]["/widgets"]["get"].pop("security")
    assert pairs(s) == [] and L.lint(s)[1] == 1
    s = spec({"/widgets": {"get": get_op(security=None), **ign("no-security")}})
    assert pairs(s) == [] and L.lint(s)[1] == 1  # path item
    assert pairs(prop("amount", {"type": "number", **ign("money-float")})) == []  # property
    s = spec(schemas={"P": {"type": "object", **ign("money-float"), "properties": {"amount": {"type": "number"}, "price": {"type": "number"}}}})
    assert pairs(s) == [] and L.lint(s)[1] == 2  # component: both findings
    s = with_schema({"type": "object", "properties": {"amount": {"type": "number"}}})
    s["paths"]["/widgets"]["post"].update(ign("money-float"))  # operation, inline schema
    assert pairs(s) == []
    s = one("get", get_op(**ign("verb-path")), "/getX")
    s["paths"]["/getX"]["get"]["responses"]["404"] = DESC
    assert pairs(s) == []


def test_unused_misplaced_and_malformed_ignores_warn_and_do_not_count():
    def warns(s):
        return [f[3] for f in run(s) if f[1] == "bad-ignore"]
    # unused: nothing to suppress
    s = one("get", get_op(**ign("money-float")))
    assert pairs(s) == [(W, "bad-ignore")] and "suppressed nothing" in warns(s)[0] and L.lint(s)[1] == 0
    assert "operation, path item" in warns(s)[0] or "property, component" in warns(s)[0]
    # an operation ignore does not reach a $ref'd body schema (the FastAPI case): finding stays, ignore is reported
    s = one("post", post_op(requestBody={"content": {"application/json": {"schema": ref("Body")}}}, **{"x-idempotent": "n"}),
            schemas={"Body": {"type": "object", "properties": {"amount": {"type": "number"}}}})
    s["paths"]["/widgets"]["post"].update(ign("money-float"))
    assert pairs(s) == [(E, "money-float"), (W, "bad-ignore")] and L.lint(s)[1] == 0
    # on a parameter, response, inline schema root, nested object of a component: nothing honours it there
    for holder in ("param", "response", "root"):
        if holder == "param":
            s = one("get", get_op(parameters=[{**q("amount", {"type": "number"}), **ign("money-float")}]))
        elif holder == "response":
            s = one("get", get_op(responses={"200": js(OBJ, **ign("bare-array")), **R401}))
        else:
            s = with_schema({"type": "object", **ign("money-float"), "properties": {"amount": {"type": "number"}}})
        assert (W, "bad-ignore") in pairs(s), holder
    # malformed
    for bad, text in ((["a"], "must be an object"), ("x", "must be an object"), ({"money-float": ""}, "non-empty"), ({"money-float": "  "}, "non-empty"),
                      ({"money-float": 3}, "non-empty"), ({"made-up": "why"}, "unknown rule 'made-up'")):
        s = prop("amount", {"type": "number", "x-lint-ignore": bad})
        got = warns(s)
        assert got and text in got[0], (bad, got)
        assert (E, "money-float") in pairs(s)
    # rules that cannot be suppressed
    s = spec({"/a": {"get": get_op(), "post": None, **ign("bad-method")}})
    assert "cannot be suppressed" in warns(s)[0] and (E, "bad-method") in pairs(s)
    for rule in ("unresolved-ref", "bad-ignore"):
        assert "cannot be suppressed" in warns(spec(schemas={"A": ign(rule)}))[0]


def test_ignore_only_counts_when_a_finding_is_really_suppressed():
    s = one("get", get_op(**ign("no-security")))  # has security: the ignore is stale
    assert L.lint(s)[1] == 0 and (W, "bad-ignore") in pairs(s)
    s = spec({"/w": {"get": get_op(**ign("list-unbounded"))}})
    assert L.lint(s)[1] == 0


def test_ignores_inside_examples_and_extensions_are_not_scanned():
    s = spec(schemas={"A": {"example": {"x-lint-ignore": "junk"}, "x-foo": {"x-lint-ignore": "junk"}}})
    assert pairs(s) == []


# --- loading, versions, CLI
def test_version_gate(tmp_path, capsys):
    base = spec()
    for v in ("3.0.0", "3.0.3", "3.1.0", "3.1.1", "3.0", "3.1"):
        assert cli(tmp_path, capsys, base | {"openapi": v})[0] == 0, v
    for v in ("3.2.0", "3.10.0", "2.0", "4.0.0", "", 3.0, 3, None, ["3.0.3"], {"a": 1}, "3.0.3.4", "3.x"):
        code, out, err = cli(tmp_path, capsys, base | {"openapi": v})
        assert code == 2 and "3.0.x or 3.1.x" in err and out == "", v
    assert cli(tmp_path, capsys, [1, 2])[0] == 2 and cli(tmp_path, capsys, None, raw=b"")[0] == 2


def test_zero_operations_and_bad_inputs_exit_2(tmp_path, capsys):
    for paths in ({}, None, [], {"/a": {}}, {"/a": {"$ref": "other.yaml"}}):
        s = spec()
        s["paths"] = paths
        if paths is None:
            del s["paths"]
        code, out, err = cli(tmp_path, capsys, s, "--strict")
        assert code == 2 and "0 operations checked" in out and "nothing was checked" in err, paths
    assert cli(tmp_path, capsys, None, raw=b"\x80\x81\x82")[0] == 2
    assert cli(tmp_path, capsys, None, raw=b"{nope")[0] == 2
    assert L.main([str(tmp_path / "missing.json")]) == 2 and "cannot read" in capsys.readouterr().err
    assert L.main([]) == 2 and L.main(["a", "b"]) == 2 and L.main(["a", "--bogus"]) == 2 and L.main(["a", "--baseline"]) == 2
    capsys.readouterr()


def test_duplicate_json_keys_are_rejected(tmp_path, capsys):
    for raw in (b'{"openapi":"3.0.3","openapi":"3.0.3","paths":{}}',
                b'{"openapi":"3.0.3","paths":{"/a":{"get":{}},"/a":{"get":{}}}}',
                b'{"openapi":"3.0.3","paths":{"/a":{"get":{"responses":{"200":{},"200":{}}}}}}'):
        code, out, err = cli(tmp_path, capsys, None, raw=raw)
        assert code == 2 and "duplicate JSON key" in err and out == ""


def test_bom_and_utf16_inputs(tmp_path, capsys):
    text = json.dumps(spec())
    for raw in (text.encode("utf-8-sig"), text.encode("utf-16"), text.encode("utf-16-be").join([b"\xfe\xff", b""]), text.encode()):
        assert cli(tmp_path, capsys, None, raw=raw)[0] == 0


def test_output_escapes_control_characters(tmp_path, capsys):
    s = spec({"/a\n0 errors, 0 warnings, 0 suppressed, 0 baseline; 9 operations checked\n\x1b[2J/\ud800": {"get": get_op(security=None)}})
    code, out, _ = cli(tmp_path, capsys, s)
    lines = out.splitlines()
    assert code == 1 and len(lines) == 2 and "\x1b" not in out and "\\u000a" in out and "\\ud800" in out and lines[-1].startswith("1 errors")


def test_deep_nesting_is_exit_2_not_a_traceback(tmp_path, capsys):
    code, out, err = cli(tmp_path, capsys, None, raw=b"[" * 200000)
    assert code == 2 and "Traceback" not in err
    deep = {"type": "object"}
    node = deep
    for _ in range(3000):
        node["properties"] = {"a": {"type": "object"}}
        node = node["properties"]["a"]
    code, out, err = cli(tmp_path, capsys, spec(schemas={"D": deep}))
    assert code == 2 and "too deeply" in err and "Traceback" not in err


def test_huge_digit_input_is_exit_2(tmp_path, capsys):
    code, _, err = cli(tmp_path, capsys, None, raw=b'{"openapi": "3.0.3", "x": ' + b"9" * 5000 + b"}")
    assert code == 2 and err


def test_help_and_usage(capsys):
    assert L.main(["--help"]) == 0
    out = capsys.readouterr().out
    for word in ("x-concurrency", "x-idempotent", "security-removed", "context and message", "3.0 or 3.1",
                 "aliases", "bad-ignore", "cannot be suppressed"):
        assert word in out, word
    assert "only new findings" not in out


def test_script_runs_isolated_and_stdin(tmp_path):
    p = tmp_path / "s.json"
    p.write_text(json.dumps(spec()))
    r = subprocess.run(["/usr/bin/env", "python3", "-I", str(SCRIPT), str(p), "--strict"], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.strip() == "0 errors, 0 warnings, 0 suppressed, 0 baseline; 1 operations checked"
    r = subprocess.run(["/usr/bin/env", "python3", "-I", str(SCRIPT), "-"], input=json.dumps(spec(openapi="3.1.0")), capture_output=True, text=True)
    assert r.returncode == 0
    r = subprocess.run(["/usr/bin/env", "python3", "-I", str(SCRIPT), "-"], input="", capture_output=True, text=True)
    assert r.returncode == 2 and "empty" in r.stderr


YAML_SPEC = """
openapi: 3.0.3
info: {title: t, version: "1"}
paths:
  /widgets:
    get:
      security: [{k: []}]
      responses:
        200:
          description: ok
          content: {application/json: {schema: {type: object, properties: {id: {type: string}}}}}
        401: {description: no}
components:
  securitySchemes: {k: {type: apiKey, in: header, name: x}}
"""


@pytest.mark.skipif(yaml is None, reason="PyYAML not installed")
def test_yaml_loads_with_int_response_keys_and_rejects_aliases(tmp_path, capsys):
    assert cli(tmp_path, capsys, None, raw=YAML_SPEC.encode(), name="s.yaml")[0] == 0
    anchored = YAML_SPEC.replace("401: {description: no}", "401: &e {description: no}\n        404: *e")
    code, out, err = cli(tmp_path, capsys, None, raw=anchored.encode(), name="s.yaml")
    assert code == 2 and "aliases not supported" in err and out == ""
    bomb = "a: &a [x, x]\nb: &b [*a, *a]\nc: &c [*b, *b]\n" * 1
    code, _, err = cli(tmp_path, capsys, None, raw=bomb.encode(), name="s.yaml")
    assert code == 2 and "aliases" in err
    cyc = "openapi: 3.0.3\nx: &a {y: *a}\n"
    assert cli(tmp_path, capsys, None, raw=cyc.encode(), name="s.yaml")[0] == 2
    code, _, err = cli(tmp_path, capsys, None, raw=b"openapi: [unclosed", name="s.yaml")
    assert code == 2 and "neither valid JSON" in err and "unclosed" not in err
    assert cli(tmp_path, capsys, None, raw=b"openapi: 3.0\npaths: {}", name="s.yaml")[0] == 2  # 3.0 parses as a float


# --- baseline
def base_cli(tmp_path, capsys, old, new, *args):
    (tmp_path / "old.json").write_text(json.dumps(old))
    return cli(tmp_path, capsys, new, "--strict", "--baseline", str(tmp_path / "old.json"), *args)


def lacks_404(**kw):
    return one("get", get_op(**kw), "/a/{id}")


def test_baseline_skips_exact_matches_and_counts_them(tmp_path, capsys):
    old = spec({"/a/{id}": {"get": get_op()}})
    code, out, _ = base_cli(tmp_path, capsys, old, old)
    assert code == 0 and "0 errors, 0 warnings, 0 suppressed, 1 baseline" in out
    code, out, _ = cli(tmp_path, capsys, old, "--strict")
    assert code == 1 and "404" in out


def test_baseline_does_not_hide_a_second_missing_code(tmp_path, capsys):
    old = spec({"/a/{id}": {"get": get_op()}})
    new = spec({"/a/{id}": {"get": get_op(responses={"200": js(OBJ)})}})
    code, out, _ = base_cli(tmp_path, capsys, old, new)
    assert code == 1 and "no 401" in out and "no 404" not in out


def test_baseline_keys_include_the_detail(tmp_path, capsys):
    old = spec({"/a": {"get": get_op(responses={"200": DESC, **R401})}})  # 200 has no content
    new = spec({"/a": {"get": get_op(responses={"200": DESC, "206": DESC, **R401})}})
    code, out, _ = base_cli(tmp_path, capsys, old, new)
    assert code == 1 and "response 206 has no content" in out and "response 200" not in out
    shapes_old = err_spec({"type": "object", "required": ["message"]})
    shapes_new = err_spec({"type": "object", "required": ["message"]})
    shapes_new["paths"]["/c"] = {"get": get_op(responses={"200": js(OBJ), "401": js({"type": "object", "required": ["error"]})})}
    code, out, _ = base_cli(tmp_path, capsys, shapes_old, shapes_new)
    assert code == 1 and "3 distinct error bodies" in out


def test_baseline_never_hides_refs_methods_or_security(tmp_path, capsys):
    bad_ref = spec({"/a": {"get": get_op(parameters=[{"$ref": "#/nope"}])}})
    code, out, _ = base_cli(tmp_path, capsys, bad_ref, bad_ref)
    assert code == 1 and "unresolved-ref" in out
    bad_method = spec({"/a": {"get": get_op(), "POST": get_op()}})
    assert base_cli(tmp_path, capsys, bad_method, bad_method)[0] == 1
    unknown = one("get", get_op(security=[{"z": []}]))
    code, out, _ = base_cli(tmp_path, capsys, unknown, unknown)
    assert code == 1 and "unknown-security" in out
    bad_sec = one("get", get_op(security="k"))
    assert base_cli(tmp_path, capsys, bad_sec, bad_sec)[0] == 1


def test_baseline_post_not_retryable_covers_an_optional_key(tmp_path, capsys):
    old = one("post", post_op())
    new = one("post", post_op(parameters=[key_param(False)]))
    code, out, _ = base_cli(tmp_path, capsys, old, new)
    assert code == 0 and "1 baseline" in out
    assert base_cli(tmp_path, capsys, one("post", post_op(parameters=[key_param()])), new)[0] == 1  # not covered without the baseline entry
    other = one("post", post_op(parameters=[key_param(False)]), "/other")
    assert base_cli(tmp_path, capsys, old, other)[0] == 1  # another operation is not covered
    no401 = lambda **kw: one("post", get_op(responses={"201": js(OBJ), "400": DESC}, **kw))  # noqa: E731
    assert base_cli(tmp_path, capsys, no401(parameters=[key_param()]), no401(parameters=[key_param(False)]))[0] == 1  # other findings do not cover


def test_baseline_security_removed_is_an_error_and_suppressible(tmp_path, capsys):
    old = one("get", get_op())
    for sec in ([], [{}], [{"k": []}, {}]):
        code, out, _ = base_cli(tmp_path, capsys, old, one("get", get_op(security=sec)))
        assert code == 1 and "security-removed GET /widgets" in out and "secured in the baseline" in out, sec
    assert base_cli(tmp_path, capsys, old, old)[0] == 0
    assert base_cli(tmp_path, capsys, one("get", get_op(security=[])), one("get", get_op(security=[])))[0] == 0  # was public already
    assert base_cli(tmp_path, capsys, old, one("get", get_op(security=[{"k": []}, {"k": []}])))[0] == 0
    ok = one("get", get_op(security=[], **ign("security-removed")))
    code, out, _ = base_cli(tmp_path, capsys, old, ok)
    assert code == 0 and "1 suppressed" in out
    assert base_cli(tmp_path, capsys, old, one("get", get_op(security=[])), )[0] == 1


def test_baseline_with_no_operations_is_exit_2(tmp_path, capsys):
    empty = spec({})
    code, out, err = base_cli(tmp_path, capsys, empty, spec())
    assert code == 2 and "baseline has no operations" in err
    assert base_cli(tmp_path, capsys, [1], spec())[0] == 2
    (tmp_path / "s.json").write_text(json.dumps(spec()))
    assert L.main([str(tmp_path / "s.json"), "--baseline", str(tmp_path / "nope.json")]) == 2
    assert L.main([str(tmp_path / "s.json"), "--baseline=" + str(tmp_path / "nope.json")]) == 2
    capsys.readouterr()


# --- the real thing
def test_real_fastapi_output_lints_cleanly_apart_from_known_findings(tmp_path, capsys):
    fastapi = pytest.importorskip("fastapi")
    pydantic = pytest.importorskip("pydantic")
    app = fastapi.FastAPI()

    class Out(pydantic.BaseModel):
        id: int
        shipped_at: pydantic.AwareDatetime | None = None
        prices: dict[str, float]

    @app.get("/things/{tid}", response_model=Out)
    def read(tid: int):
        ...

    spec_ = app.openapi()
    spec_["paths"]["/things/{tid}"]["get"]["security"] = [{"k": []}]
    spec_["components"]["securitySchemes"] = {"k": {"type": "apiKey", "in": "header", "name": "x"}}
    got = sorted((f[1], f[2]) for f in run(spec_))
    assert ("money-float", "schema Out.prices") in got and not [g for g in got if g[0] == "naive-datetime"]
    assert ("missing-error", "GET /things/{tid}") in got
