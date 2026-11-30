"""Probes for references/fastapi_example.py: every behaviour the skill's FastAPI guidance claims."""
import asyncio
import base64
import json
import re
import subprocess
import sys
import threading
import uuid
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
REFS = Path(__file__).resolve().parents[2] / "references"
FASTAPI_MD = REFS / "fastapi.md"
SCRIPT = Path(__file__).resolve().parents[1] / "openapi_lint.py"
sys.path.insert(0, str(REFS))
sys.dont_write_bytecode = True
import fastapi_example as X  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

A, RO, B = {"X-API-Key": "key-a"}, {"X-API-Key": "key-ro"}, {"X-API-Key": "key-b"}
OK = {"amount": "5", "currency": "USD", "reference": "r"}


@pytest.fixture()
def c():
    X.PAYMENTS.clear()
    X.IDEM.clear()
    return TestClient(X.asgi, raise_server_exceptions=False)


def post(c, body=None, key="k1", headers=A, **kw):
    h = {**headers, **({"Idempotency-Key": key} if key is not None else {})}
    return c.post("/payments", json=OK if body is None else body, headers=h, **kw)


def b64(obj):
    return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode()


def test_create_replay_and_key_reuse(c):
    r = post(c)
    assert r.status_code == 201 and r.json()["amount"] == "5.00" and r.headers["Location"] == "/payments/1"
    again = post(c)
    assert again.status_code == 201 and again.json() == r.json() and len(X.PAYMENTS) == 1
    assert list(X.IDEM) == [("tenant-a", "payments.create", "k1")]  # logical operation, not "POST /payments"
    reused = post(c, {**OK, "amount": "6"})
    assert reused.status_code == 422 and reused.json()["code"] == "key_reused"
    assert post(c, key="k2", headers=B).status_code == 201  # another tenant: a separate slot


@pytest.mark.parametrize("amount", ["1e5", "1E+2", " 5 ", "1_000", "+5", "٥", ".5", "5.", "1e-2", "5\n", 5, 1.5, "1.234", "12345678901", "0", None])
def test_money_is_a_strict_ascii_decimal_string(c, amount):
    assert post(c, {**OK, "amount": amount}).status_code == 400


def test_money_output_is_quantized(c):
    assert post(c, {**OK, "amount": "1.5"}).json()["amount"] == "1.50"


@pytest.mark.parametrize("ref", ["", "   ", "a\x00", "\ud800", "x" * 65])
def test_reference_rejects_blank_nul_surrogate_and_long(c, ref):
    r = c.post("/payments", content=json.dumps({**OK, "reference": ref}), headers={**A, "Idempotency-Key": "r", "Content-Type": "application/json"})
    assert r.status_code == 400 and r.json()["code"] == "invalid_request"


@pytest.mark.parametrize("key", [None, "", " ", "a b", "x" * 129])
def test_idempotency_key_is_required_nonblank_and_bounded(c, key):
    assert post(c, key=key).status_code == 400


BODIES = [b"{", b"\xff", b"[" * 60000, b"1" * 5000, b'{"amount": 1e999}', b""]  # framework parse failures: 400 HTTPException or 422


@pytest.mark.parametrize("body", BODIES)
def test_auth_comes_before_validation_for_every_body_parse_failure(c, body):
    h = {"Content-Type": "application/json", "Idempotency-Key": "k"}
    assert c.post("/payments", content=body, headers=h).status_code == 401  # no key
    assert c.post("/payments", content=body, headers={**h, "X-API-Key": "nope"}).status_code == 401
    assert c.post("/payments", content=body, headers={**h, **RO}).status_code == 403  # read-only key, route needs write
    r = c.post("/payments", content=body, headers={**h, **A})
    assert r.status_code == 400 and r.json()["code"] == "invalid_request" and r.json()["message"] in ("invalid request", "There was an error parsing the body")


def test_auth_comes_before_validation_for_parameters(c):
    assert c.post("/payments", json={}).status_code == 401
    assert c.get("/payments/abc").status_code == 401
    assert c.get("/payments?limit=0").status_code == 401
    assert c.get("/payments?limit=0", headers=A).status_code == 400


def test_scope_gives_403_and_reads_still_work(c):
    r = post(c, headers=RO)
    assert r.status_code == 403 and r.json()["code"] == "forbidden"
    assert c.get("/payments", headers=RO).status_code == 200


def test_tenants_are_isolated_and_404_is_uniform(c):
    post(c)
    assert c.get("/payments/1", headers=A).status_code == 200
    other, missing = c.get("/payments/1", headers=B), c.get("/payments/99", headers=B)
    assert other.status_code == missing.status_code == 404
    assert {k: v for k, v in other.json().items() if k != "request_id"} == {k: v for k, v in missing.json().items() if k != "request_id"}
    assert c.get("/payments", headers=B).json() == {"items": [], "next_cursor": None}


@pytest.mark.parametrize("pid", ["+1", "1_0", "1.0", "01", "0", "abc", "9" * 30, "-1"])
def test_path_ids_are_canonical_and_bounded(c, pid):
    assert c.get("/payments/" + pid, headers=A).status_code == 400


@pytest.mark.parametrize("pid", [str(2**63), str(2**63 - 1)])
def test_huge_ids_are_404_not_500(c, pid):
    assert c.get("/payments/" + pid, headers=A).status_code == 404


def test_paging_walks_every_row_once(c):
    for i in range(5):
        post(c, key="p%d" % i)
    seen, cursor = [], None
    for _ in range(10):
        params = {"limit": 2, **({"cursor": cursor} if cursor else {})}
        page = c.get("/payments", params=params, headers=A).json()
        seen += [p["id"] for p in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == [1, 2, 3, 4, 5]
    page = c.get("/payments", params={"limit": 2}, headers=A).json()
    assert c.get("/payments", params={"limit": 2, "cursor": page["next_cursor"]}, headers=B).status_code == 400  # foreign cursor
    assert c.get("/payments", params={"limit": 2, "cursor": page["next_cursor"], "currency": "EUR"}, headers=A).status_code == 400  # other filter
    assert "tenant-a" not in base64.urlsafe_b64decode(page["next_cursor"]).decode()  # a hash of the scope, not the scope


H = X.digest_of(["tenant-a", "id", None])


@pytest.mark.parametrize("cursor", ["NQ==", b64(None), b64(True), b64(1.5), b64("ab"), b64({"a": 1, "b": 2}), b64([1]), "", "!!", "é",
                                    b64([10**150, H]), b64([-1, H]), b64([2**63, H]), b64([True, H]), b64([1, "x"]), b64([1, ["tenant-a", "id", None]]),
                                    b64([1, H]) + "\n", "\n" + b64([1, H]), b64([1, H])[:8] + " " + b64([1, H])[8:], b64([1, H]).rstrip("=") + "%"])
def test_tampered_cursors_are_400_never_500(c, cursor):
    r = c.get("/payments", params={"cursor": cursor}, headers=A)
    assert r.status_code == 400 and r.json()["message"] == "invalid cursor"


def test_query_params_are_strict(c):
    for q in ("limit=0", "limit=101", "x=1", "currency=XXX"):
        assert c.get("/payments?" + q, headers=A).status_code == 400


def test_framework_errors_share_one_shape_and_keep_headers(c):
    r = c.get("/payments", headers={"X-API-Key": "nope"})
    assert r.status_code == 401 and r.headers["WWW-Authenticate"] == "ApiKey"
    r = c.delete("/payments", headers=A)
    assert r.status_code == 405 and "allow" in r.headers
    r = c.get("/nope", headers=A)
    for resp in (r, c.get("/payments", headers={"X-API-Key": "nope"})):
        assert set(resp.json()) == {"code", "message", "request_id"} and resp.headers["X-Request-Id"] == resp.json()["request_id"]


def test_non_ascii_key_is_401_not_500(c):
    assert c.get("/payments", headers={"X-API-Key": "kéy".encode("latin-1")}).status_code == 401


def test_a_valid_cursor_for_this_scope_works(c):
    post(c)
    assert c.get("/payments", params={"cursor": b64([0, H])}, headers=A).json()["items"][0]["id"] == 1


def test_body_cap_413_on_content_length_and_chunked(c):
    big = b"x" * (X.MAX_BODY + 1)
    r = c.post("/payments", content=big, headers={**A, "Idempotency-Key": "b", "Content-Type": "application/json"})
    assert r.status_code == 413 and r.json()["code"] == "too_large"

    def chunks():
        for _ in range(200):
            yield b"x" * 1024
    r = c.post("/payments", content=chunks(), headers={**A, "Idempotency-Key": "b2", "Content-Type": "application/json"})
    assert r.status_code == 413 and r.json()["code"] == "too_large"
    assert post(c, key="after").status_code == 201  # the cap does not break normal requests


def test_concurrent_identical_requests_create_one_payment(c):
    codes = []
    threads = [threading.Thread(target=lambda: codes.append(post(c, key="same").status_code)) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert set(codes) == {201} and len(X.PAYMENTS) == 1


def test_spec_declares_only_returnable_errors_and_lints_clean(tmp_path):
    spec = X.app.openapi()
    codes = {m: sorted(o["responses"]) for p in spec["paths"].values() for m, o in p.items()}
    assert "422" in codes["post"] and "413" in codes["post"]
    assert all("422" not in o["responses"] for p in spec["paths"].values() for m, o in p.items() if m != "post")
    assert spec["paths"]["/payments"]["post"]["responses"]["422"]["content"]["application/json"]["schema"]["$ref"].endswith("/Problem")
    assert spec["paths"]["/payments"]["post"]["parameters"][0]["required"] is True
    out = tmp_path / "openapi.json"
    out.write_text(json.dumps(spec))
    r = subprocess.run(["/usr/bin/env", "python3", "-I", str(SCRIPT), str(out), "--strict"], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.strip() == "0 errors, 0 warnings, 0 suppressed, 0 baseline; 3 operations checked", r.stdout


def asgi_call(app, headers, body_chunks, path="/x"):
    """Drive a raw ASGI app; return the messages it sent."""
    sent, queue = [], [{"type": "http.request", "body": b, "more_body": True} for b in body_chunks] + [{"type": "http.request", "body": b""}]

    async def receive():
        return queue.pop(0) if queue else {"type": "http.disconnect"}

    async def send(m):
        sent.append(m)
    scope = {"type": "http", "method": "POST", "path": path, "headers": headers, "query_string": b"", "http_version": "1.1"}
    asyncio.run(app(scope, receive, send))
    return sent


def test_cap_never_sends_a_second_response_start():
    async def streaming(scope, receive, send):  # starts its response, then keeps reading the body
        await send({"type": "http.response.start", "status": 200, "headers": []})
        while (m := await receive())["type"] == "http.request" and m.get("more_body"):
            pass
        await send({"type": "http.response.body", "body": b"done"})
    app = X.body_limit(streaming, limit=10)
    sent = asgi_call(app, [], [b"x" * 6, b"x" * 6])
    assert [m["type"] for m in sent].count("http.response.start") == 1 and sent[0]["status"] == 200
    assert sent[-1] == {"type": "http.response.body", "body": b"done"}  # the app's response completes untouched

    async def reader(scope, receive, send):  # reads before responding: our 413 is the only response
        while (m := await receive())["type"] == "http.request" and m.get("more_body"):
            pass
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"late"})
    sent = asgi_call(X.body_limit(reader, limit=10), [], [b"x" * 6, b"x" * 6])
    assert [m["type"] for m in sent] == ["http.response.start", "http.response.body"] and sent[0]["status"] == 413


@pytest.mark.parametrize("length", [b"9" * 19, b"9" * 20, b"9" * 5000, b"65537"])
def test_declared_length_is_checked_without_int_overflow(length):
    async def never(scope, receive, send):
        raise AssertionError("must not reach the app")
    sent = asgi_call(X.body_limit(never, limit=X.MAX_BODY), [(b"content-length", length)], [])
    assert sent[0]["status"] == 413


def test_declared_length_within_the_cap_passes_through():
    async def ok(scope, receive, send):
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b""})
    assert asgi_call(X.body_limit(ok), [(b"content-length", b"65536")], [])[0]["status"] == 204


def test_reads_declare_413_too():
    spec = X.app.openapi()
    assert "413" in spec["paths"]["/payments"]["get"]["responses"] and "413" in spec["paths"]["/payments/{payment_id}"]["get"]["responses"]
    r = TestClient(X.asgi, raise_server_exceptions=False).request("GET", "/payments", headers=A, content=b"x" * (X.MAX_BODY + 1))
    assert r.status_code == 413 and r.json()["code"] == "too_large"


def snippet(name):
    """The first python block of fastapi.md that defines `name`."""
    for block in re.findall(r"```python\n(.*?)```", FASTAPI_MD.read_text(), re.S):
        if name in block:
            return "\n".join(line[2:] if line.startswith("  ") else line for line in block.splitlines())
    raise AssertionError(name)


def test_reqid_snippet_gives_one_header_equal_to_the_body_id(c):
    ns = {"uuid": uuid, "asgi": X.asgi}
    exec(snippet("class ReqId"), ns)  # noqa: S102 - the documented snippet, run as written
    wrapped = TestClient(ns["asgi"], raise_server_exceptions=False)
    big = b"x" * (X.MAX_BODY + 1)
    for r in (wrapped.get("/nope", headers=A), wrapped.get("/payments"), wrapped.delete("/payments", headers=A),
              wrapped.post("/payments", content=big, headers={**A, "Content-Type": "application/json"}),
              wrapped.post("/payments", json=OK, headers={**A, "Idempotency-Key": "z"}), wrapped.get("/payments", headers=A)):
        ids = r.headers.get_list("x-request-id")
        assert len(ids) == 1, (r.status_code, ids)
        if r.status_code >= 400:
            assert r.json()["request_id"] == ids[0]
    a, b = wrapped.get("/payments", headers=A).headers["x-request-id"], wrapped.get("/payments", headers=A).headers["x-request-id"]
    assert a != b
