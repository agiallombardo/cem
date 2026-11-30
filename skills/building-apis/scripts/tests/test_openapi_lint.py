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

E, W = "ERROR", "WARN"


def js(schema, **kw):
    return {"description": "ok", "content": {"application/json": {"schema": schema}}, **kw}


OBJ = {"type": "object", "properties": {"id": {"type": "string"}}}
ERR = {"type": "object", "required": ["code"], "properties": {"code": {"type": "string"}}}
R401, DESC = {"401": {"description": "no"}}, {"description": "x"}
HTTP_VALIDATION_ERROR = {"type": "object", "title": "HTTPValidationError",
                         "properties": {"detail": {"type": "array", "items": {"type": "object"}, "title": "Detail"}}}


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


def msgs(s, rule):
    return [f[3] for f in run(s) if f[1] == rule]


def one(method, op, path="/widgets", **kw):
    return spec({path: {method: op}}, **kw)


def post_with(schema):
    return one("post", get_op(requestBody={"content": {"application/json": {"schema": schema}}}, responses={"201": js(OBJ), "400": DESC, **R401},
                              **{"x-idempotent": "n"}))


def prop(name, schema):
    return post_with({"type": "object", "properties": {name: schema}})


def cli(tmp_path, capsys, doc, *args, raw=None, name="s.json"):
    p = tmp_path / name
    p.write_bytes(raw) if raw is not None else p.write_text(json.dumps(doc))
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
    assert pairs(one("get", get_op(security=None)) | {"security": [{"k": []}]}) == []
    assert pairs(one("get", get_op(security=[])) | {"security": [{"k": []}]}) == []  # [] is an explicit "public"
    assert pairs(one("get", get_op(security=None, responses={"200": js(OBJ)})) | {"security": [{"k": []}]}) == [(E, "missing-error")]


@pytest.mark.parametrize("sec", [[], [{}], [{"k": []}, {}]])
def test_public_security_needs_no_401(sec):
    assert pairs(one("get", get_op(security=sec, responses={"200": js(OBJ)}))) == []
    assert pairs(one("get", get_op(security=[{"k": []}], responses={"200": js(OBJ)}))) == [(E, "missing-error")]


def test_unknown_and_malformed_security():
    assert pairs(one("get", get_op(security=[{"nope": []}]))) == [(E, "unknown-security")]
    for bad, text in (("k", "list"), ([None], "NoneType"), (["k"], "str"), ([{"k": "x"}], "scopes must be a list")):
        got = msgs(one("get", get_op(security=bad)), "bad-security")
        assert got and text in got[0], (bad, got)
    for scheme in (None, "x", {}, {"type": "bogus"}, {"type": ["apiKey"]}, {"type": "apiKey", "name": "x"}, {"type": "apiKey", "in": "header"},
                   {"type": "apiKey", "in": "body", "name": "x"}, {"type": "http"}, {"type": "oauth2"}, {"type": "oauth2", "flows": []},
                   {"type": "openIdConnect"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = scheme
        assert (E, "bad-method" if scheme in (None, "x") else "bad-security") in pairs(s), scheme
    for good in ({"type": "apiKey", "in": "cookie", "name": "c"}, {"type": "http", "scheme": "bearer"}, {"type": "oauth2", "flows": {}},
                 {"type": "oauth2", "flows": {"implicit": {}}}, {"type": "openIdConnect", "openIdConnectUrl": "https://x"}, {"type": "mutualTLS"}):
        s = one("get", get_op())
        s["components"]["securitySchemes"]["k"] = good
        assert pairs(s) == [], good


def test_key_in_query_also_through_a_ref():
    s = one("get", get_op())
    s["components"]["securitySchemes"] = {"k": {"$ref": "#/components/securitySchemes/real"}, "real": {"type": "apiKey", "in": "query", "name": "key"}}
    assert pairs(s) == [(W, "key-in-query")]


# --- responses
def test_no_success_response_and_codes():
    assert pairs(one("get", get_op(responses={"404": DESC, **R401}))) == [(E, "no-success-response")]
    for code in ("200", "301", "2XX", "2xx"):
        assert pairs(one("get", get_op(responses={code: js(OBJ), **R401}))) == []
    assert pairs(one("get", get_op(responses={"200": js(OBJ), "4xx": DESC}))) == []


def test_default_only_response_is_the_success_response_and_is_checked():
    assert pairs(one("get", get_op(responses={"default": js(OBJ)}))) == [(E, "missing-error")]
    for bad in (DESC, js({}), {"content": {"application/json": {}}}):
        assert (E, "no-response-schema") in pairs(one("get", get_op(responses={"default": bad})))
    got = pairs(one("get", get_op(responses={"default": js({"type": "array", "items": {}})})))
    assert (E, "bare-array") in got and (W, "list-unbounded") in got
    s = spec({"/a": {"get": get_op(responses={"default": js(OBJ), **R401})}, "/b": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR)})}})
    assert pairs(s) == []  # a default-only success body is no error shape
    assert pairs(one("get", get_op(responses={"200": js(OBJ), "default": js(ERR)}))) == []


@pytest.mark.parametrize("resp", [{"description": "x"}, js({}), {"content": {"application/problem+json": {}}}, js(True), js({"title": "t"}),
                                  {"content": {"*/*": {}}}, js(ref("Empty")), js({"$ref": "#/components/schemas/Empty", "description": "x"}),
                                  js({"anyOf": [{}, {"description": "y"}]})])
def test_no_response_schema(resp):
    assert pairs(one("get", get_op(responses={"200": resp, **R401}), schemas={"Empty": {}})) == [(E, "no-response-schema")]


@pytest.mark.parametrize("resp", [None, "x", [], 5, js(False), js("x"), js(5), js([])])
def test_null_and_junk_responses_are_errors(resp):
    for code in ("200", "404"):
        got = pairs(one("get", get_op(responses={"200": js(OBJ), **R401, code: resp})))
        assert (E, "no-response-schema") in got, (resp, code)


def test_schema_with_sibling_constraints_on_a_ref_to_empty_is_not_empty_in_31():
    s = one("get", get_op(responses={"200": js({"$ref": "#/components/schemas/Empty", "type": "object", "properties": {"a": {"type": "string"}}}), **R401}),
            schemas={"Empty": {}}) | {"openapi": "3.1.0"}
    assert pairs(s) == []


def test_body_less_successes():
    for resp in ({"content": {"text/csv": {}}}, {"description": "x", "content": {"text/csv": {"schema": {"type": "string"}}}}):
        assert pairs(one("get", get_op(responses={"200": resp, **R401}))) == []
    for code in ("204", "205", "304"):
        assert pairs(one("get", get_op(responses={code: DESC, **R401}))) == []
    assert pairs(one("head", get_op(responses={"200": DESC, **R401}))) == []


def test_location_header_needs_no_content():
    resp = {"description": "x", "headers": {"Location": {"schema": {"type": "string"}}}}
    post = lambda r: one("post", get_op(responses={**r, **R401, "400": DESC}, **{"x-idempotent": "n"}))  # noqa: E731
    for code in ("201", "202"):
        assert pairs(post({code: resp})) == [] and pairs(post({code: {"headers": {"location": {}}}})) == []
    assert pairs(post({"200": resp})) == [(E, "no-response-schema")] == pairs(post({"201": DESC}))


def test_missing_error_groups_and_details():
    op = {"security": [{"k": []}], "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
          "requestBody": {"content": {"application/json": {"schema": OBJ}}}, "x-idempotent": "n", "responses": {"200": js(OBJ)}}
    f = [x for x in run(one("put", op, "/w/{id}")) if x[1] == "missing-error"]
    assert sorted(x[4] for x in f) == ["400/422", "401", "404"]
    op["responses"].update({"401": DESC, "404": DESC, "422": DESC})
    assert pairs(one("put", op, "/w/{id}")) == [(W, "no-precondition")]
    for code in ("default", "4XX", "4xx"):
        op["responses"] = {"200": js(OBJ), code: DESC}
        assert (E, "missing-error") not in pairs(one("put", op, "/w/{id}"))


def test_missing_error_for_ref_request_body_and_path_level_params():
    s = spec({"/w": {"post": get_op(requestBody={"$ref": "#/components/requestBodies/B"}, **{"x-idempotent": "n"})}},
             components={"securitySchemes": {"k": {"type": "http", "scheme": "basic"}}, "requestBodies": {"B": {"content": {"application/json": {"schema": OBJ}}}}})
    assert pairs(s) == [(E, "missing-error")]
    assert pairs(spec({"/w/{id}": {"parameters": [{"name": "id", "in": "path", "required": True}], "get": get_op()}})) == [(E, "missing-error")]


# --- error-shape
def err_spec(shape2, shape1=None, **kw):
    return spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(shape1 or ERR)}, **kw.get("a", {}))},
                 "/b": {"get": get_op(responses={"200": js(OBJ), "401": js(shape2)}, **kw.get("b", {}))}}, schemas=kw.get("schemas"))


def shapes(s):
    return sorted(f[3].split(": ")[1] for f in run(s) if f[1] == "error-shape")


def test_error_shape_same_bodies_are_clean():
    extended = {"type": "object", "required": ["code"], "properties": {"code": {"type": "string"}, "errors": {"type": "array"}}}
    no_required = {"type": "object", "properties": {"code": {"type": "string"}}}
    untyped = {"required": ["code"], "properties": {"code": {"type": "string"}}}  # no `type`, has properties: an object
    for other in (ERR, extended, no_required, untyped):
        assert pairs(err_spec(other)) == []
    assert pairs(err_spec(ref("A"), schemas={"A": ERR})) == [] == pairs(err_spec(ref("B"), ref("A"), schemas={"A": ERR, "B": dict(ERR)}))


def test_error_shape_one_finding_per_shape_with_the_shape_only():
    other = {"type": "object", "required": ["message"], "properties": {"message": {"type": "string"}}}
    assert shapes(err_spec(other)) == ["object{code:string}", "object{message:string}"]
    f = [x for x in run(err_spec(other)) if x[1] == "error-shape"]
    assert all(x[2] == "document" and x[0] == W and "GET" not in x[3] for x in f) and {x[5] for x in f} == {" (e.g. GET /a)", " (e.g. GET /b)"}
    assert shapes(err_spec(HTTP_VALIDATION_ERROR)) == ["object{code:string}", "object{detail:array}"]  # FastAPI's default 422
    err = {"type": "object", "properties": {"detail": {"type": "string"}}}  # Err(detail: str) next to the default 422
    assert shapes(err_spec(HTTP_VALIDATION_ERROR, err)) == ["object{detail:array}", "object{detail:string}"]
    assert shapes(err_spec({"type": "string"})) == ["object{code:string}", "string{}"]
    one_member = lambda t: {"type": "object", "required": ["error"], "properties": {"error": {"type": t}}}  # noqa: E731
    assert len(shapes(err_spec(one_member("object"), one_member("string")))) == 2  # member types count
    two = {"type": "object", "required": ["code", "message"]}
    assert len(shapes(err_spec(two, {"type": "object", "required": ["code", "detail"]}))) == 2
    assert shapes(err_spec(two, {"type": "object", "required": ["message", "code"]})) == []  # order does not matter
    assert shapes(err_spec({"type": "object", "required": ["code"], "properties": {"code": {"enum": ["a"]}}})) == ["object{code:any}", "object{code:string}"]


def test_error_shape_messages_do_not_depend_on_order_or_count():
    other = {"type": "object", "required": ["m"]}
    third = {"type": "object", "required": ["t"]}
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR), "403": js(other), "404": js(third)})}})
    assert len([f for f in run(s) if f[1] == "error-shape"]) == 3
    s2 = spec({"/z": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR)})}, **s["paths"]})
    assert sorted(f[3] for f in run(s) if f[1] == "error-shape") == sorted(f[3] for f in run(s2) if f[1] == "error-shape")


def test_error_shape_ignores():
    other = {"type": "object", "required": ["message"]}
    s = err_spec(other, b={"x-lint-ignore": {"error-shape": "legacy"}})
    assert pairs(s) == []  # b's bodies are dropped from the comparison: one shape left
    s = err_spec(other) | {"x-lint-ignore": {"error-shape": "legacy"}}
    assert pairs(s) == [] and L.lint(s)[1] == 2
    assert pairs(err_spec(ERR, b={"x-lint-ignore": {"error-shape": "legacy"}})) == [(W, "bad-ignore")]  # nothing to suppress


# --- lists
def list_op(schema, params=(), path="/widgets"):
    return one("get", get_op(responses={"200": js(schema), "404": DESC, **R401}, parameters=list(params)), path)


def q(name, schema):
    return {"name": name, "in": "query", "schema": schema}


BOUNDED, CURSOR, ARR = q("limit", {"type": "integer", "maximum": 100}), q("cursor", {"type": "string"}), {"type": "array", "items": OBJ}
NEED = [(W, "list-no-cursor"), (W, "list-unbounded")]


def obj(**p):
    return {"type": "object", "properties": p}


@pytest.mark.parametrize("schema", [obj(items=ARR), obj(data=ARR), obj(edges=ARR), obj(nodes=ARR), obj(values=ARR), obj(results=ARR),
                                    obj(records=ARR), obj(rows=ARR, next_cursor={"type": "string"}), obj(rows=ARR, nextPageToken={"type": "string"}),
                                    obj(rows=ARR, cursor={"type": "string"}), obj(rows=ARR, has_more={"type": "boolean"}),
                                    obj(rows=ARR, endCursor={"type": "string"}), obj(rows=ARR, pageInfo={"type": "object"}),
                                    obj(rows=ARR, next={"type": "string"}), obj(rows=ARR, next_url={"type": "string"}),
                                    obj(orders=ARR, total={"type": "integer"}), obj(orders=ARR, total_count={"type": "integer"}),
                                    obj(orders=ARR, count={"type": "integer"}),
                                    {"anyOf": [obj(items=ARR), {"type": "null"}]}, {"allOf": [obj(items=ARR)]}, obj(items={"anyOf": [ARR, {"type": "null"}]})])
def test_list_shapes_need_limit_and_cursor(schema):
    assert pairs(list_op(schema)) == NEED
    assert pairs(list_op(schema, [BOUNDED, CURSOR])) == []


@pytest.mark.parametrize("schema", [obj(users=ARR), obj(id={"type": "string"}), obj(rows=ARR, total_x={"type": "integer"}),
                                    obj(tags=ARR, next_run_at={"type": "string", "format": "date-time"}), obj(tags=ARR, nextBillingDate={"type": "string"}),
                                    obj(a=ARR, b=ARR, total={"type": "integer"})])
def test_non_lists_are_not_flagged(schema):
    assert pairs(list_op(schema)) == []


def test_item_paths_need_a_cursor_marker_for_objects_but_bare_arrays_still_count():
    order = obj(id={"type": "string"}, items=ARR, total={"type": "integer"})
    for path in ("/orders/{id}", "/orders/{id}/"):
        assert pairs(list_op(order, path=path)) == [], path
        assert pairs(list_op(obj(items=ARR), path=path)) == [], path  # a LIST_KEYS name alone is not enough here
        assert pairs(list_op(obj(items=ARR, next_cursor={"type": "string"}), path=path)) == NEED, path
        assert pairs(list_op(ARR, path=path)) == [(E, "bare-array")] + NEED, path


def test_bare_array_is_an_error_through_refs_and_anyof():
    for schema in (ARR, ref("L"), {"anyOf": [ref("L"), {"type": "null"}]}, {"allOf": [ref("L")]}):
        assert (E, "bare-array") in pairs(one("get", get_op(responses={"200": js(schema), **R401}), schemas={"L": ARR})), schema
    assert (E, "bare-array") not in pairs(one("post", get_op(responses={"201": js(ARR), **R401, "400": DESC}, **{"x-idempotent": "n"})))


@pytest.mark.parametrize("limit,is_bounded", [
    ({"type": "integer", "maximum": 100}, True), ({"type": "integer", "exclusiveMaximum": 101}, True),
    ({"type": "integer", "enum": [10, 25, 50]}, True), ({"const": 50}, True), ({"type": "integer", "const": 50}, True),
    ({"type": "integer"}, False), ({"type": "integer", "minimum": 1}, False), ({"type": "integer", "maximum": True}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "null"}]}, True), ({"maximum": 100, "anyOf": [{"type": "integer"}, {"type": "null"}]}, True),
    ({"allOf": [{"type": "integer"}, {"maximum": 100}]}, True),
    ({"allOf": [{"anyOf": [{"type": "integer", "maximum": 100}, {"type": "null"}]}]}, True), ({"$ref": "#/components/schemas/Lim"}, True),
    ({"oneOf": [{"type": "integer", "maximum": 100}, {"type": "integer"}]}, False), ({"anyOf": [{"type": "integer"}, {"type": "null"}]}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "string", "enum": ["all"]}]}, False),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "string", "enum": ["10", "20"]}]}, True),
    ({"anyOf": [{"type": "integer", "maximum": 100}, {"type": "string"}]}, False), ({"anyOf": [{"type": "integer"}, {"enum": ["all"]}]}, False),
    ({"type": "string"}, False), ({"type": "string", "enum": ["10", "all"]}, False), ({"type": "null"}, False), ({}, False)])
def test_limit_bounds(limit, is_bounded):
    schema = obj(items=ARR)
    s = list_op(schema, [q("limit", limit), CURSOR]) | {}
    s["components"]["schemas"]["Lim"] = {"type": "integer", "maximum": 100}
    assert (pairs(s) == []) is is_bounded, limit


def test_limit_via_content_params_alias_names_and_cursor_names():
    s = list_op(obj(items=ARR), [{"name": "limit", "in": "query", "content": {"application/json": {"schema": {"type": "integer", "maximum": 5}}}}, CURSOR])
    assert pairs(s) == []
    for name in ("page_size", "per_page", "pageSize", "perPage", "first", "size", "max_results", "maxResults", "take"):
        assert pairs(list_op(obj(items=ARR), [q(name, BOUNDED["schema"]), CURSOR])) == [], name
    for name in ("page_token", "pageToken", "after", "starting_after", "page", "offset", "skip", "page_number", "pageNumber", "next_token", "nextToken", "before", "marker"):
        assert pairs(list_op(obj(items=ARR), [BOUNDED, q(name, {"type": "string"})])) == [], name
    assert pairs(list_op(obj(items=ARR), [BOUNDED, {"name": "cursor", "in": "header", "schema": {"type": "string"}}])) == [(W, "list-no-cursor")]
    s = spec({"/w": {"parameters": [BOUNDED, CURSOR], "get": get_op(responses={"200": js(obj(items=ARR)), **R401})}})  # path-level params
    assert pairs(s) == []


# --- money and time
@pytest.mark.parametrize("name", ["amount", "price", "subtotal", "balance", "cost", "fee", "total", "tax", "discount", "unitPrice", "total_amount",
                                  "items_total", "line_items_total", "items_subtotal", "price_per_kg", "price_per_unit", "tax_rate_amount", "total_usd",
                                  "total_cents", "total_due", "balance_due", "cost_usd", "fee_eur", "total_paid", "amount1", "price2", "Amounts",
                                  "taxes", "available_balance", "load_balance", "price_per_hour", "price_per_item", "shippingFee", "refund_amount"])
def test_money_names_warn(name):
    for s in (prop(name, {"type": "number"}), prop(name, {"type": "array", "items": {"type": "number"}}), prop(name, {"type": "object", "additionalProperties": {"type": "number"}}),
              prop(name, {"anyOf": [{"type": "number"}, {"type": "null"}]}), prop(name, {"$ref": "#/components/schemas/N"})):
        s["components"]["schemas"]["N"] = {"type": "number"}
        assert pairs(s) == [(W, "money-float")], (name, s)


@pytest.mark.parametrize("name", ["tax_rate", "total_hours", "discount_percent", "total_distance_km", "total_score", "cost_ratio", "fee_pct", "totalCount", "totalPages",
                                  "total_count", "balance_index", "price_factor", "amount_days", "total_weight", "total_minutes", "total_seconds", "total_miles",
                                  "name", "latitude", "amounts_x", "id"])
def test_non_money_names_do_not_warn(name):
    s = prop(name, {"type": "number"})
    assert pairs(s) == ([(W, "money-float")] if name == "amounts_x" else []), name


def test_money_types_and_levels():
    for t in ({"type": "integer"}, {"type": "string"}, {"type": "array", "items": {"type": "integer"}}, {}):
        assert pairs(prop("amount", t)) == []
    assert pairs(prop("amount", {"type": "number"})) == [(W, "money-float")]  # a WARN, never an ERROR


def test_money_parameter_and_content_parameter():
    for p in ({"name": "price", "in": "query", "schema": {"type": "number"}},
              {"name": "price", "in": "query", "content": {"application/json": {"schema": {"type": "number"}}}}):
        s = one("get", get_op(parameters=[p]))
        assert [(f[0], f[1], f[2]) for f in run(s)] == [(W, "money-float", "GET /widgets param price")]
    assert pairs(one("get", get_op(parameters=[{"name": "price", "in": "query", "schema": {"type": "string"}}]))) == []


@pytest.mark.parametrize("name", ["created_at", "shippedAt", "deleted_at"])
def test_naive_datetime(name):
    assert pairs(prop(name, {"type": "string"})) == [(W, "naive-datetime")]
    for ok in ({"type": "string", "format": "date-time"}, {"type": "integer"}, {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]},
               {"format": "date-time", "anyOf": [{"type": "string"}, {"type": "null"}]}, {"allOf": [{"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]}]},
               {"$ref": "#/components/schemas/T"}):
        s = prop(name, ok)
        s["components"]["schemas"]["T"] = {"type": "string", "format": "date-time"}
        assert pairs(s) == [], ok
    s = prop(name, {"allOf": [{"anyOf": [{"type": "string"}, {"type": "null"}]}]})
    assert pairs(s) == [(W, "naive-datetime")]
    assert pairs(prop("name", {"type": "string"})) == []


# --- retries and concurrency
def test_post_rules():
    key = lambda **kw: {"name": "Idempotency-Key", "in": "header", **kw}  # noqa: E731
    post = lambda **kw: one("post", get_op(responses={"201": js(OBJ), **R401}, **kw))  # noqa: E731
    assert pairs(post()) == [(W, "post-not-retryable")]
    assert pairs(post(parameters=[key(required=True)])) == []
    assert pairs(post(parameters=[{"name": "idempotency-key", "in": "header", "required": True}])) == []  # header names are case-insensitive
    assert pairs(post(parameters=[key()])) == [(W, "idempotency-optional")]
    assert pairs(post(parameters=[key(required="true")])) == [(W, "idempotency-optional")]
    assert pairs(post(**{"x-idempotent": "state guarded"})) == []
    assert pairs(post(parameters=[key()], **{"x-idempotent": "state guarded"})) == []  # a repeat is safe: an optional key is fine
    assert pairs(post(**{"x-idempotent": " "})) == [(W, "post-not-retryable")]
    assert pairs(post(**{"x-idempotent": True})) == [(W, "post-not-retryable")]


def test_put_patch_preconditions():
    body = lambda **p: {"content": {"application/json": {"schema": obj(**p)}}}  # noqa: E731
    put = lambda **kw: one("put", get_op(responses={"200": js(OBJ), "400": DESC, **R401}, **kw), "/w")  # noqa: E731
    assert pairs(put(requestBody=body(a={"type": "string"}))) == [(W, "no-precondition")]
    assert pairs(put()) == [(W, "no-precondition")]  # no body at all
    for k in ("version", "etag", "revision", "row_version"):
        assert pairs(put(requestBody=body(**{k: {"type": "string"}}))) == []
    assert pairs(put(parameters=[{"name": "If-Match", "in": "header", "required": True}])) == []
    assert pairs(put(**{"x-concurrency": "last write wins"})) == []
    assert pairs(put(requestBody={"$ref": "#/components/requestBodies/B"}) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"],
                                                                               "requestBodies": {"B": body(version={"type": "string"})}}}) == []
    assert pairs(one("patch", get_op(responses={"200": js(OBJ), "400": DESC, **R401}), "/w")) == [(W, "no-precondition")]


def test_duplicate_operation_ids_are_one_finding_per_id_at_the_root():
    s = spec({"/a": {"get": get_op(operationId="x")}, "/b": {"get": get_op(operationId="x")}, "/c": {"get": get_op(operationId="y")}})
    f = [x for x in run(s) if x[1] == "duplicate-operation-id"]
    assert [(x[0], x[2], x[4]) for x in f] == [(E, "document", "x")]
    assert pairs(s | {"x-lint-ignore": {"duplicate-operation-id": "generated"}}) == []


# --- refs fail closed
def test_dangling_remote_and_malformed_refs_are_errors_everywhere():
    paths = [
        spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "#/components/schemas/Nope"}}}}, **{"x-idempotent": "n"})}}),
        spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "models.yaml#/Order"}}}}, **{"x-idempotent": "n"})}}),
        spec(schemas={"A": {"allOf": [{"$ref": "#/components/schemas/Nope"}]}}),
        spec(schemas={"A": {"type": "object", "additionalProperties": {"$ref": "#/components/schemas/Nope"}}}),
        spec(schemas={"A": {"type": "array", "prefixItems": [{"$ref": "#/nope"}]}}),
        spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/components/responses/Nope"}, **R401})}}),
        spec({"/a": {"$ref": "#/nope"}, "/b": {"get": get_op()}}), spec({"/a": {"$ref": "./a.yaml"}, "/b": {"get": get_op()}}),
        spec({"/a": {"get": get_op()}}, schemas={"A": {"$ref": 5}}), spec({"/a": {"get": get_op()}}, schemas={"A": {"$ref": "#"}}),
    ]
    for s in paths[:-1]:
        assert (E, "unresolved-ref") in pairs(s), s
    s = paths[-1]  # `#` is the document itself: it resolves to a dict, so it is a (silly) pointer, not an error
    assert (E, "unresolved-ref") not in pairs(s)


def test_cyclic_ref_chains_fail_closed_but_recursive_schemas_do_not():
    a_self = {"/a": {"$ref": "#/paths/~1a", "post": get_op()}, "/b": {"get": get_op()}}
    assert (E, "unresolved-ref") in pairs(spec(a_self))
    s = spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/components/responses/R"}})}}) | {}
    s["components"]["responses"] = {"R": {"$ref": "#/components/responses/R"}}
    assert (E, "unresolved-ref") in pairs(s)
    cyc = spec({"/a": {"get": get_op(responses={"200": js(ref("A")), **R401})}}, schemas={"A": ref("B"), "B": ref("A")})
    assert (E, "unresolved-ref") in pairs(cyc)
    tree = obj(children={"type": "array", "items": ref("Node")})
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js(ref("Node")), **R401})}}, schemas={"Node": tree})) == []


def test_refs_that_do_not_resolve_to_objects():
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"$ref": "#/info/title"}, "/b": {"get": get_op()}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/info/title"}, **R401})}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(parameters=[{"$ref": "#/info/title"}])}}))
    assert (E, "bad-method") in pairs(spec({"/a": {"get": get_op(parameters=[5])}}))
    assert (E, "unresolved-ref") in pairs(spec({"/a": {"get": get_op(requestBody={"$ref": "#/info/title"})}}))
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"$ref": "#/info/title"}
    assert (E, "unresolved-ref") in pairs(s)
    assert (E, "bad-method") in pairs(spec({"/a": {"get": None}})) and (E, "bad-method") in pairs(spec({"/a": None, "/b": {"get": get_op()}}))


def test_path_item_refs_merge_siblings_at_every_hop():
    s = spec({"/a": {"$ref": "#/x-items/A"}}) | {"x-items": {"A": {"$ref": "#/x-items/B", "get": get_op()}, "B": {"post": {"responses": {"200": js(OBJ)}}}}}
    assert pairs(s) == [(E, "no-security"), (E, "no-security")][:0] + sorted([(E, "no-security"), (W, "post-not-retryable")])
    for name in ("purge", "x-extra"):
        assert [(f[0], f[1]) for f in run(spec({"/a": {"get": get_op(), name: {}}}))] == ([(E, "bad-method")] if name == "purge" else [])
    assert pairs(spec({"/a": {"get": get_op(), "GET": get_op()}})) == [(E, "bad-method")]  # `GET` is not a method key
    assert pairs(spec({"/a": {"get": get_op(), "post ": get_op()}})) == [(E, "bad-method")]


def test_extensions_under_paths_and_components_are_skipped():
    s = spec({"x-internal": {"foo": 1}, "x-str": "s", "/a": {"get": get_op()}})
    s["components"]["x-vendor"] = {"a": {"$ref": "#/nope"}}
    assert pairs(s) == []


def test_example_data_is_never_scanned_but_an_example_object_ref_is():
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ, content={"application/json": {"schema": OBJ, "example": {"$ref": "#/x"}, "examples": {"e": {"value": {"$ref": "#/x"}}}}}), **R401})}})
    s["components"]["examples"] = {"E": {"value": {"$ref": "#/data", "amount": 1.5}}, "F": {"value": 1}}
    s["components"]["schemas"]["S"] = {"type": "object", "default": {"$ref": "#/x"}, "enum": [{"$ref": "#/x"}], "const": {"$ref": "#/x"}, "x-data": {"$ref": "#/y"}}
    assert pairs(s) == []
    s["components"]["examples"]["G"] = {"$ref": "#/components/examples/Nope"}
    assert pairs(s) == [(E, "unresolved-ref")]
    s["paths"]["/a"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["bad"] = {"$ref": "#/components/examples/Nope2"}
    assert pairs(s) == [(E, "unresolved-ref")] * 2


# --- walking schemas, shared targets and suppression
def float_amount():
    return {"type": "object", "properties": {"amount": {"type": "number"}}}


def test_property_rules_reach_every_schema_keyword():
    nest = {"type": "number"}
    for key, val in (("prefixItems", [obj(amount=nest)]), ("patternProperties", {"^a": obj(amount=nest)}), ("$defs", {"d": obj(amount=nest)}), ("if", obj(amount=nest)),
                     ("then", obj(amount=nest)), ("else", obj(amount=nest)), ("not", obj(amount=nest)), ("items", obj(amount=nest)),
                     ("additionalProperties", obj(amount=nest)), ("oneOf", [obj(amount=nest)])):
        s = spec(schemas={"A": {key: val}}) | {"openapi": "3.1.0"}
        assert pairs(s) == [(W, "money-float")], key
    assert pairs(spec(schemas={"A": {"type": "object", "properties": {"prices": {"type": "object", "additionalProperties": {"type": "number"}}}}})) == [(W, "money-float")]


def test_ignores_at_property_component_operation_and_path_item():
    prop_ig = obj(amount={"type": "number", "x-lint-ignore": {"money-float": "legacy"}})
    for s in (spec(schemas={"A": prop_ig}), spec(schemas={"A": {**float_amount(), "x-lint-ignore": {"money-float": "legacy"}}}),
              spec(schemas={"A": {"type": "object", "properties": {"b": {**float_amount(), "x-lint-ignore": {"money-float": "legacy"}}}}})):
        assert pairs(s) == [] and L.lint(s)[1] == 1
    s = post_with(float_amount())
    s["paths"]["/widgets"]["post"]["x-lint-ignore"] = {"money-float": "legacy"}
    assert pairs(s) == []
    s = post_with(float_amount())
    s["paths"]["/widgets"]["x-lint-ignore"] = {"money-float": "legacy"}
    assert pairs(s) == []
    s = post_with(float_amount())  # an operation ignore does not cover another operation's schema
    s["paths"]["/other"] = {"get": get_op(x_dummy=1)}
    s["paths"]["/other"]["get"]["x-lint-ignore"] = {"money-float": "legacy"}
    assert (W, "money-float") in pairs(s) and (W, "bad-ignore") in pairs(s)


def test_shared_non_component_targets_are_walked_once_without_the_callers_ignores():
    def make(order):
        ign = {"x-lint-ignore": {"money-float": "legacy"}}
        body = lambda extra: {"content": {"application/json": {"schema": {"$ref": "#/x-m/O"}}}, **extra}  # noqa: E731
        ops = {"/a": {"post": get_op(requestBody=body({}), responses={"201": js(OBJ), "400": DESC, **R401}, **{"x-idempotent": "n"}, **ign)},
               "/b": {"post": get_op(requestBody=body({}), responses={"201": js(OBJ), "400": DESC, **R401}, **{"x-idempotent": "n"})}}
        return spec({k: ops[k] for k in order}) | {"x-m": {"O": float_amount()}}
    for order in (("/a", "/b"), ("/b", "/a")):
        s = make(order)
        assert [(f[1], f[2]) for f in run(s) if f[1] == "money-float"] == [("money-float", "schema x-m/O.amount")]
        assert (W, "bad-ignore") in pairs(s)  # /a's ignore is for nothing: the target belongs to nobody
    assert [f[2] for f in run(spec(schemas={"X": obj(a={"$ref": "#"})}))] == []


def test_refs_into_a_component_are_reported_once_under_the_component():
    s = spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "#/components/schemas/A/properties/b"}}}},
                                    responses={"201": js(OBJ), "400": DESC, **R401}, **{"x-idempotent": "n"})}},
             schemas={"A": obj(b=float_amount() | {"properties": {"price": {"type": "number"}}})})
    assert [f[2] for f in run(s)] == ["schema A.b.price"]
    s = spec({"/a": {"post": get_op(requestBody={"content": {"application/json": {"schema": {"$ref": "#oney"}}}}, responses={"201": js(OBJ), "400": DESC, **R401},
                                    **{"x-idempotent": "n"})}}) | {"openapi": "3.1.0", "$defs": {"O": {"$anchor": "oney", "properties": {"price": {"type": "number"}}}}}
    assert [f[2] for f in run(s)] == ["schema oney.price"]
    s["$defs"] = {}  # the anchor now lives in a component: reported there, once
    s["components"]["schemas"]["A"] = {"$anchor": "oney", "properties": {"price": {"type": "number"}}}
    assert [f[2] for f in run(s)] == ["schema A.price"]


def test_an_ignore_on_one_anyof_branch_does_not_hide_the_same_name_in_another():
    ig = {"type": "number", "x-lint-ignore": {"money-float": "legacy"}}
    s = spec(schemas={"A": {"anyOf": [obj(amount=ig), obj(amount={"type": "number"})]}})
    assert pairs(s) == [(W, "money-float")]
    assert pairs(spec(schemas={"A": {"anyOf": [obj(amount=ig), obj(amount=ig)]}})) == []


def test_bad_ignores():
    assert pairs(one("get", get_op(**{"x-lint-ignore": "x"}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"nope": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"money-float": " "}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"unresolved-ref": "x"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"money-float": "unused"}}))) == [(W, "bad-ignore")]
    assert pairs(one("get", get_op(responses={"200": js(OBJ)}, **{"x-lint-ignore": {"missing-error": "ok"}}))) == []


# --- complexity
def timed(s, limit=3.0):
    t = time.time()
    got = run(s)
    assert time.time() - t < limit
    return got


def test_diamonds_cycles_and_wide_unions_are_bounded():
    n = 40
    sch = {"S%d" % i: {"anyOf": [ref("S%d" % (i + 1)), ref("T%d" % (i + 1))]} for i in range(n)}
    sch.update({"T%d" % i: {"anyOf": [ref("S%d" % (i + 1)), ref("T%d" % (i + 1))]} for i in range(n)})
    sch.update({"S%d" % n: {"type": "object", "required": ["a"]}, "T%d" % n: {"type": "object", "required": ["b"]}})
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ref("S0")), "404": js(ref("T0"))})}}, schemas=sch)
    assert "too-complex" in [f[1] for f in timed(s)]
    mutual = {"M%d" % i: obj(next=ref("M%d" % ((i + 1) % 30))) for i in range(30)}
    assert timed(spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ref("M0"))})}}, schemas=mutual)) == []
    wide = {"W": {"anyOf": [ARR] * 150 + [{"$ref": "#/components/schemas/W"}]}}
    timed(prop("created_at", ref("W")) | {"components": {"securitySchemes": spec()["components"]["securitySchemes"], "schemas": wide}})
    chain = {"C%d" % i: {"allOf": [ref("C%d" % (i + 1))]} for i in range(400)} | {"C400": {"type": "integer"}}
    assert (E, "unresolved-ref") not in [(f[0], f[1]) for f in timed(prop("amount", ref("C0")) | {"components": spec(schemas=chain)["components"]})]
    chain_anyof = {"A%d" % i: {"anyOf": [ref("A%d" % (i + 1)), {"type": "null"}]} for i in range(300)} | {"A300": {"type": "number"}}
    timed(prop("amount", ref("A0")) | {"components": spec(schemas=chain_anyof)["components"]})
    many_ops = {"/o%d" % i: {"get": get_op(responses={"200": {"$ref": "#/components/responses/R"}, **R401})} for i in range(300)}
    big = spec(many_ops)
    big["components"]["responses"] = {"R": js(obj(**{"p%d" % i: {"type": "string"} for i in range(200)}))}
    timed(big)


def test_alternatives_cap_reports_too_complex_once_and_it_can_be_ignored():
    sch = {"U": {"anyOf": [{"type": "integer", "maximum": i} for i in range(300)]}}
    s = list_op(obj(items=ARR), [q("limit", ref("U")), CURSOR])
    s["components"]["schemas"] = sch
    assert [f[1] for f in run(s)].count("too-complex") == 1
    assert pairs(s | {"x-lint-ignore": {"too-complex": "huge enum of limits"}}) == []


# --- loader and CLI
def test_cli_exit_codes_and_output(tmp_path, capsys):
    code, out, _ = cli(tmp_path, capsys, spec())
    assert code == 0 and out.strip() == "0 errors, 0 warnings, 0 suppressed, 0 baseline; 1 operations checked"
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
    deep = {"/a": {"get": get_op(responses={"200": js(obj(a={"$ref": "#/components/schemas/D"})), **R401})}}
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


# --- baseline
def base_cli(tmp_path, capsys, old, new, *args):
    (tmp_path / "old.json").write_text(json.dumps(old))
    return cli(tmp_path, capsys, new, "--baseline", str(tmp_path / "old.json"), "--strict", *args)


def test_baseline_skips_old_findings_and_reports_new_ones(tmp_path, capsys):
    old = one("get", get_op(responses={"200": js(OBJ)}), "/w/{id}")  # no 401, no 404
    code, out, _ = base_cli(tmp_path, capsys, old, old)
    assert code == 0 and "2 baseline" in out
    new = one("get", get_op(responses={"200": js(OBJ), "404": DESC}), "/w/{id}")  # 404 documented, 401 still missing; nothing new
    assert base_cli(tmp_path, capsys, old, new)[0] == 0
    both = one("get", get_op(responses={"200": js(OBJ), "401": DESC}), "/w/{id}")
    old404 = one("get", get_op(responses={"200": js(OBJ), "401": DESC}), "/w/{id}")
    new401 = one("get", get_op(responses={"200": js(OBJ), "404": DESC}), "/w/{id}")
    assert base_cli(tmp_path, capsys, old404, new401)[0] == 1  # the 404 was missing, now the 401 is: a new finding
    assert base_cli(tmp_path, capsys, both, both)[0] == 0
    renamed = one("get", get_op(responses={"200": js(OBJ)}), "/w/{wid}")
    assert base_cli(tmp_path, capsys, old, renamed)[0] == 0  # {names} are ignored in the context


def test_baseline_never_skips_refs_bad_methods_and_bad_security(tmp_path, capsys):
    for bad in (spec({"/a": {"get": get_op(responses={"200": {"$ref": "#/nope"}, **R401})}}), spec({"/a": {"get": get_op(), "GET": {}}}),
                spec({"/a": {"get": get_op(security=[{"nope": []}])}})):
        assert base_cli(tmp_path, capsys, bad, bad)[0] == 1, bad
    assert base_cli(tmp_path, capsys, spec({}), spec())[0] == 2
    assert cli(tmp_path, capsys, spec(), "--baseline", str(tmp_path / "missing.json"))[0] == 2


def test_baseline_error_shape_is_a_set_difference_not_document_order(tmp_path, capsys):
    other, third = {"type": "object", "required": ["m"]}, {"type": "object", "required": ["t"]}
    mk = lambda *codes: spec({"/%s" % c: {"get": get_op(responses={"200": js(OBJ), "401": js(body)})} for c, body in codes})  # noqa: E731
    old = mk(("b", ERR), ("c", other))
    assert base_cli(tmp_path, capsys, old, mk(("a", ERR), ("b", ERR), ("c", other)))[0] == 0  # a conforming route added first
    assert base_cli(tmp_path, capsys, mk(("a", ERR), ("b", other), ("c", third)), mk(("b", ERR), ("c", other)))[0] == 0  # fewer shapes
    assert base_cli(tmp_path, capsys, old, mk(("b", ERR), ("c", other), ("d", third)))[0] == 1  # a third shape
    old5 = mk(*[(str(i), {"type": "object", "required": ["m%d" % i]}) for i in range(5)])
    new5 = mk(*[(str(i), {"type": "object", "required": ["m%d" % i if i < 4 else "brand_new"]}) for i in range(5)])
    assert base_cli(tmp_path, capsys, old5, new5)[0] == 1  # the fifth shape was replaced: not hidden


def test_baseline_duplicate_operation_ids_by_id(tmp_path, capsys):
    old = spec({"/b": {"get": get_op(operationId="x")}, "/c": {"get": get_op(operationId="x")}})
    new = spec({"/z": {"get": get_op(operationId="x")}, **old["paths"]})
    assert base_cli(tmp_path, capsys, old, old)[0] == 0 and base_cli(tmp_path, capsys, old, new)[0] == 0  # a third use of a duplicate is not a new id
    assert base_cli(tmp_path, capsys, old, spec({"/b": {"get": get_op(operationId="y")}, "/c": {"get": get_op(operationId="y")}}))[0] == 1


def test_baseline_security_removed_even_when_the_param_is_renamed(tmp_path, capsys):
    old = one("get", get_op(), "/a/{id}")
    pub = one("get", get_op(security=[], responses={"200": js(OBJ), "404": DESC}), "/a/{aid}")
    code, out, _ = base_cli(tmp_path, capsys, old, pub)
    assert code == 1 and "ERROR security-removed" in out
    old2 = one("get", get_op(), "/b")
    assert base_cli(tmp_path, capsys, old2, one("get", get_op(security=None), "/b") | {"security": [{"k": []}, {}]})[0] == 1


@pytest.mark.parametrize("old_extra", [{"x-lint-ignore": {"post-not-retryable": "legacy"}}, {"x-idempotent": "state guarded"}, {}])
def test_baseline_sanctioned_optional_key_passes(tmp_path, capsys, old_extra):
    old = one("post", get_op(responses={"201": js(OBJ), **R401}, **old_extra))
    key = {"name": "Idempotency-Key", "in": "header"}
    new = one("post", get_op(responses={"201": js(OBJ), **R401}, parameters=[key], **old_extra))
    code, out, _ = base_cli(tmp_path, capsys, old, new)
    assert code == 0, out
    required = one("post", get_op(responses={"201": js(OBJ), **R401}, parameters=[dict(key, required=True)], **old_extra))
    assert base_cli(tmp_path, capsys, old, required)[0] == 0
    assert base_cli(tmp_path, capsys, one("post", get_op(responses={"201": js(OBJ), **R401}, parameters=[key], **{"x-idempotent": "s"})), new)[0] in (0, 1)


def test_baseline_does_not_excuse_a_post_that_already_had_a_key(tmp_path, capsys):
    key = {"name": "Idempotency-Key", "in": "header"}
    old = one("post", get_op(responses={"201": js(OBJ), **R401}, parameters=[dict(key, required=True)]))
    new = one("post", get_op(responses={"201": js(OBJ), **R401}, parameters=[key]))
    assert base_cli(tmp_path, capsys, old, new)[0] == 1  # a required key became optional: a regression


# --- behaviours pinned by the mutation sweep
def test_vendor_extensions_inside_an_operation_are_not_scanned():
    assert pairs(one("get", get_op(**{"x-data": {"$ref": "#/nope"}}))) == []
    assert pairs(spec(schemas={"A": {"type": "object", "x-vendor": {"$ref": "#/nope"}}})) == []


def test_all_of_members_are_merged():
    assert pairs(prop("created_at", {"allOf": [{"type": "string"}, {"format": "date-time"}]})) == []  # the member's format reaches the type
    assert pairs(post_with({"allOf": [obj(a={"type": "string"}), obj(amount={"type": "number"})]})) == [(W, "money-float")]
    split = {"allOf": [{"type": "object", "required": ["code"]}, {"required": ["message"], "properties": {"code": {"type": "string"}, "message": {"type": "string"}}}]}
    joined = {"type": "object", "required": ["code", "message"], "properties": {"code": {"type": "string"}, "message": {"type": "string"}}}
    assert shapes(err_spec(split, joined)) == []


def test_alternative_cap_boundary_and_nesting_bound():
    fan = lambda n: {"anyOf": [{"type": "integer", "maximum": i} for i in range(n)]}  # noqa: E731
    for n, complex_ in ((256, False), (257, True)):
        s = list_op(obj(items=ARR), [q("limit", fan(n)), CURSOR])
        assert ("too-complex" in [f[1] for f in run(s)]) is complex_, n
    deep = lambda n: {"type": "number"} if n == 0 else {"type": "array", "items": deep(n - 1)}  # noqa: E731
    assert pairs(prop("amount", deep(3))) == [(W, "money-float")] and pairs(prop("amount", deep(4))) == []  # list[list[list[float]]] is the bound


def test_schemas_with_only_extensions_are_empty():
    assert pairs(one("get", get_op(responses={"200": js({"x-foo": 1}), **R401}))) == [(E, "no-response-schema")]
    assert pairs(one("get", get_op(responses={"200": js({"type": "object"}), **R401}))) == []


def test_contexts_name_the_position_in_the_schema():
    s = spec(schemas={"A": {"type": "array", "items": obj(price={"type": "number"})}, "B": {"type": "object", "additionalProperties": obj(price={"type": "number"})}})
    assert sorted(f[2] for f in run(s)) == ["schema A[].price", "schema B.*.price"]


def test_header_parameters_merge_case_insensitively_and_the_operation_wins():
    key = lambda name, req: {"name": name, "in": "header", "required": req}  # noqa: E731
    s = spec({"/p": {"parameters": [key("Idempotency-Key", False)], "post": get_op(responses={"201": js(OBJ), **R401}, parameters=[key("idempotency-key", True)])}})
    assert pairs(s) == []
    s = spec({"/p": {"parameters": [{"name": "Limit", "in": "query"}], "get": get_op()}})
    assert pairs(s) == []


def test_top_level_nullable_array_is_a_list_and_a_bare_array():
    assert pairs(list_op({"anyOf": [ARR, {"type": "null"}]})) == [(E, "bare-array")] + NEED


@pytest.mark.parametrize("limit,is_bounded", [({"enum": [10, "all"]}, False), ({"enum": [10, 20]}, True), ({"enum": "x"}, False), ({"type": "integer", "enum": [1, "a"]}, False)])
def test_enum_limits_must_be_all_numeric(limit, is_bounded):
    assert (pairs(list_op(obj(items=ARR), [q("limit", limit), CURSOR])) == []) is is_bounded


def test_scheme_fields_must_be_strings_and_secured_means_every_duplicate():
    s = one("get", get_op())
    s["components"]["securitySchemes"]["k"] = {"type": "http", "scheme": 5}
    assert pairs(s) == [(E, "bad-security")]
    s = spec({"/a/{id}": {"get": get_op()}, "/a/{x}": {"get": get_op(security=[], responses={"200": js(OBJ), "404": DESC})}})
    assert L.lint(s)[3] == {"GET /a/{}": False}


def test_empty_error_schemas_are_no_shape_and_the_example_is_the_first_operation():
    assert pairs(err_spec({})) == [] and pairs(err_spec(True)) == []
    other = {"type": "object", "required": ["m"]}
    s = spec({"/a": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR)})}, "/b": {"get": get_op(responses={"200": js(OBJ), "401": js(other)})},
              "/c": {"get": get_op(responses={"200": js(OBJ), "401": js(ERR)})}})
    assert {f[5] for f in run(s)} == {" (e.g. GET /a)", " (e.g. GET /b)"}


def test_path_item_siblings_win_over_the_ref_target_and_a_property_named_ref_is_a_name():
    s = spec({"/a": {"$ref": "#/x/I", "get": get_op(security=None, responses={"200": js(OBJ)})}}) | {"x": {"I": {"get": get_op()}}}
    assert pairs(s) == [(E, "no-security")]
    assert pairs(spec(schemas={"A": obj(**{"$ref": {"type": "string"}})})) == []


def test_ignore_reasons_must_be_strings():
    assert pairs(one("get", get_op(**{"x-lint-ignore": {"money-float": 5}}))) == [(W, "bad-ignore")]


def test_load_errors_say_what_failed(tmp_path, capsys, monkeypatch):
    assert "cannot read" in cli(tmp_path, capsys, None, raw=b"\x80\x81")[2]
    assert L.main([str(tmp_path / "nope.json")]) == 2 and "cannot read" in capsys.readouterr().err
    monkeypatch.setitem(sys.modules, "yaml", None)  # `import yaml` now fails
    assert "PyYAML is not installed" in cli(tmp_path, capsys, None, raw=b"openapi: 3.0.3", name="y.yaml")[2]
    monkeypatch.undo()
    assert "unsupported or missing" in cli(tmp_path, capsys, {"openapi": "2.0"})[2]
    assert "baseline:" in cli(tmp_path, capsys, spec(), "--baseline", str(tmp_path / "gone.json"))[2]
    pytest.importorskip("yaml")
    assert "neither valid JSON" in cli(tmp_path, capsys, None, raw=b"a: [", name="z.yaml")[2]


def test_example_lists_pointer_bounds_allof_properties_and_query_name_case():
    assert pairs(spec(schemas={"A": {"type": "string", "examples": [{"$ref": "#/nope"}]}}) | {"openapi": "3.1.0"}) == []  # data, not a schema
    s = spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/paths/~1a/get/security/1"}), **R401})}})  # one requirement: index 1 is past the end
    assert (E, "unresolved-ref") in pairs(s)
    assert pairs(spec({"/a": {"get": get_op(responses={"200": js({"$ref": "#/paths/~1a/get/security/0"}), **R401})}})) == []  # index 0 resolves
    props2 = {"allOf": [obj(a={"type": "string"}), obj(b={"type": "string"})]}
    assert shapes(err_spec(props2, obj(a={"type": "string"}, b={"type": "string"}))) == []  # the members' properties are merged
    assert pairs(list_op(obj(items=ARR), [q("Limit", BOUNDED["schema"]), CURSOR])) == [(W, "list-unbounded")]  # parameter names are case-sensitive
