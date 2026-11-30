"""Run: `uvicorn fastapi_example:asgi` (serve `asgi`, the size-capped wrapper; `app` stays the FastAPI object for
routes, `app.openapi()` and `app.dependency_overrides`). In-memory stand-ins mark where a DB goes ("real:")."""
import base64, hashlib, hmac, itertools, json, re, threading, uuid
from decimal import Decimal
from typing import Annotated, Literal
from fastapi import Depends, FastAPI, Header, Path, Query, Response, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer, WithJsonSchema
from starlette.exceptions import HTTPException

KEYS = {"key-a": ("tenant-a", {"payments:read", "payments:write"}), "key-ro": ("tenant-a", {"payments:read"}),
        "key-b": ("tenant-b", {"payments:read", "payments:write"})}  # real: key hashes in a DB
LOCK, PAYMENTS, IDEM = threading.Lock(), [], {}
CODES = {400: "invalid_request", 401: "unauthorized", 403: "forbidden", 404: "not_found", 405: "method_not_allowed", 413: "too_large", 422: "key_reused"}
Currency = Literal["USD", "EUR"]  # real: ISO 4217
MAX_ID, MAX_BODY = 2**63 - 1, 64 * 1024  # int64 bound for ids and cursor positions

class Problem(BaseModel):
    code: str; message: str; request_id: str

def clean(s: str) -> str:
    s.encode("utf-8")  # lone surrogate: ValueError, so 400 not 500
    if "\x00" in s or not s.strip():
        raise ValueError("NUL or blank")
    return s

def decimal_string(v):  # a JSON number, " 5 ", "1e5", "+5", "٥", "5\n" never reach Decimal
    return v if isinstance(v, str) and re.fullmatch(r"[0-9]{1,10}(\.[0-9]{1,2})?", v) else None

Money = Annotated[Decimal, BeforeValidator(decimal_string), Field(gt=0, max_digits=12, decimal_places=2),
                  WithJsonSchema({"type": "string", "pattern": r"^[0-9]{1,10}(\.[0-9]{1,2})?$"})]

class PaymentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount: Money
    currency: Currency
    reference: Annotated[str, Field(max_length=64), AfterValidator(clean)]

class PaymentOut(BaseModel):
    id: int; currency: str; reference: str
    amount: Annotated[Decimal, PlainSerializer(lambda v: f"{v:.2f}", return_type=str, when_used="json")]  # "5.00", never "1E+5"

class Page(BaseModel):
    items: list[PaymentOut]; next_cursor: str | None

class ListQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")  # unknown params: 400
    limit: int = Field(50, ge=1, le=100)
    cursor: str | None = Field(None, max_length=256)
    currency: Currency | None = None

def errors(*codes):
    return {c: {"model": Problem} for c in (*codes, 500)}  # only what the route can return

app = FastAPI()
api_key = APIKeyHeader(name="X-API-Key", auto_error=False)

def openapi():  # FastAPI adds a 422 to every route with parameters; only key reuse is 422, so GETs drop it
    spec = app.openapi_schema or FastAPI.openapi(app)
    for item in spec["paths"].values():
        item.get("get", {}).get("responses", {}).pop("422", None)
    return spec

app.openapi = openapi

def problem(status, message, headers=None):
    rid = str(uuid.uuid4())
    body = Problem(code=CODES.get(status, "error"), message=message, request_id=rid).model_dump()
    return JSONResponse(body, status, {**(headers or {}), "X-Request-Id": rid})

def authenticate(key):
    for k, who in KEYS.items():  # real: indexed lookup by key hash, then one compare_digest
        if key and hmac.compare_digest(k.encode(), key.encode()):
            return who
    raise HTTPException(401, "invalid api key", headers={"WWW-Authenticate": "ApiKey"})

def fail(request, exc):  # `def`: Starlette runs it in the threadpool, so a real (blocking) key lookup is safe here
    if isinstance(exc, RequestValidationError):  # malformed JSON is rejected before dependencies: authenticate first
        try:
            authenticate(request.headers.get("X-API-Key"))
        except HTTPException as e:
            exc = e
        else:
            return problem(400, "invalid request")  # never echo input
    if isinstance(exc, HTTPException):  # keeps Allow, WWW-Authenticate
        return problem(exc.status_code, str(exc.detail), exc.headers)
    return problem(500, "internal error")

for cls in (RequestValidationError, HTTPException, Exception):
    app.add_exception_handler(cls, fail)

def require(scope):
    def dep(key: Annotated[str | None, Security(api_key)]) -> str:
        tenant, scopes = authenticate(key)
        if scope not in scopes:
            raise HTTPException(403, "missing scope")
        return tenant
    return dep

@app.post("/payments", status_code=201, response_model=PaymentOut, responses=errors(400, 401, 403, 413, 422))
def create(body: PaymentIn, response: Response,
           t: Annotated[str, Depends(require("payments:write"))],
           key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[\x21-\x7e]+$")]):
    # slot: tenant (principal if ownership is per user) + operation + key; digest of the request as sent, not the defaulted model
    slot, digest = (t, "POST /payments", key), hashlib.sha256(body.model_dump_json(exclude_unset=True).encode()).hexdigest()
    with LOCK:  # real: INSERT ... ON CONFLICT in the effect's transaction (never hold a lock across a provider call)
        if slot in IDEM and IDEM[slot][0] != digest:
            return problem(422, "key used with a different request")
        if slot not in IDEM:
            out = PaymentOut(id=len(PAYMENTS) + 1, **body.model_dump())
            PAYMENTS.append((t, out)); IDEM[slot] = (digest, out)
    response.headers["Location"] = f"/payments/{IDEM[slot][1].id}"
    return IDEM[slot][1]

@app.get("/payments/{payment_id}", response_model=PaymentOut, responses=errors(400, 401, 403, 404))
def read(payment_id: Annotated[str, Path(pattern=r"^[1-9][0-9]{0,18}$")], t: Annotated[str, Depends(require("payments:read"))]):
    n = int(payment_id)  # canonical digits only: "+1", "1_0", "01" are 400, so one resource has one URL
    found = next((p for o, p in PAYMENTS if o == t and p.id == n), None) if n <= MAX_ID else None  # real: WHERE tenant_id=? AND id=?
    if found is None:
        raise HTTPException(404, "not found")  # other tenant's id looks the same
    return found

def decode(cursor: str, scope: list) -> int:
    try:
        after, bound = json.loads(base64.urlsafe_b64decode(cursor.encode("ascii")))
        if type(after) is int and 0 <= after <= MAX_ID and bound == scope:
            return after
    except (ValueError, TypeError):  # bad base64 or JSON, or a JSON scalar that cannot be unpacked
        pass
    raise HTTPException(400, "invalid cursor")

@app.get("/payments", response_model=Page, responses=errors(400, 401, 403))
def list_payments(t: Annotated[str, Depends(require("payments:read"))], q: Annotated[ListQuery, Query()]):
    scope = [t, "id", q.currency]  # bound to tenant, sort, filters, not limit
    after = 0 if q.cursor is None else decode(q.cursor, scope)  # "" is a bad cursor, not page 1
    # real: WHERE tenant_id=? AND id>? [AND currency=?] ORDER BY id LIMIT limit+1, on an index (tenant_id, currency, id)
    rows = list(itertools.islice((p for o, p in PAYMENTS if o == t and p.id > after and q.currency in (None, p.currency)), q.limit + 1))
    more = json.dumps([rows[q.limit - 1].id, scope]).encode() if len(rows) > q.limit else None
    return Page(items=rows[: q.limit], next_cursor=more and base64.urlsafe_b64encode(more).decode())

def body_limit(inner, limit=MAX_BODY):
    """Pure ASGI cap: 413 on Content-Length, or once the counted bytes pass the cap (FastAPI turns errors raised
    inside `receive` into 400). Wraps the app *object*, so it also covers the 404/405/500 paths."""
    async def wrapper(scope, receive, send):
        if scope["type"] != "http":
            return await inner(scope, receive, send)
        st = {"n": 0, "over": False}
        async def reject():
            st["over"] = True
            await problem(413, "body too large")(scope, receive, send)
        async def counted():
            if not st["over"]:
                m = await receive()
                st["n"] += len(m.get("body", b""))
                if st["n"] <= limit:
                    return m
                await reject()
            return {"type": "http.disconnect"}
        async def guarded(m):
            if not st["over"]:  # drop whatever the app sends after our 413
                await send(m)
        declared = dict(scope["headers"]).get(b"content-length", b"")
        if declared.isdigit() and int(declared) > limit:
            return await reject()
        await inner(scope, counted, guarded)
    return wrapper

asgi = body_limit(app)
