"""Run: `uvicorn fastapi_example:asgi` (serve `asgi`, the size-capped wrapper; `app` stays the FastAPI object for
routes, `app.openapi()` and `app.dependency_overrides`). In-memory stand-ins mark where a DB goes ("real:")."""
import base64, datetime, enum, hashlib, hmac, itertools, json, re, threading, uuid
from decimal import Decimal
from typing import Annotated, Literal
from fastapi import Depends, FastAPI, Header, Path, Query, Request, Response, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer, SecretBytes, SecretStr, WithJsonSchema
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

def digits(v):  # a query value is a string: "1_0", "+5", "5.0", " 5" never reach int()
    return v if not isinstance(v, str) or re.fullmatch(r"[1-9][0-9]{0,2}", v) else None

class ListQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")  # unknown params: 400
    limit: Annotated[int, Field(ge=1, le=100), BeforeValidator(digits)] = 50
    cursor: str | None = Field(None, max_length=256)
    currency: Currency | None = None
def errors(*codes):
    return {c: {"model": Problem} for c in (*codes, 500)}  # only what the route can return
app = FastAPI()
api_key = APIKeyHeader(name="X-API-Key", auto_error=False)
def openapi():  # FastAPI adds its default 422 to every route with parameters; only key reuse is 422, so drop the default
    spec = app.openapi_schema or FastAPI.openapi(app)
    for item in spec["paths"].values():
        for op in (v for v in item.values() if isinstance(v, dict) and "responses" in v):
            r = op["responses"].get("422", {}).get("content", {}).get("application/json", {}).get("schema", {})
            if r.get("$ref", "").endswith("/HTTPValidationError"):
                del op["responses"]["422"]
    return spec
app.openapi = openapi
def problem(scope, status, message, headers=None):
    rid = scope.setdefault("state", {}).setdefault("request_id", str(uuid.uuid4()))  # one id per request, shared with outer ASGI layers
    body = Problem(code=CODES.get(status, "error"), message=message, request_id=rid).model_dump()
    return JSONResponse(body, status, {**(headers or {}), "X-Request-Id": rid})
def authenticate(key, scope="payments:read"):
    for k, (tenant, scopes) in KEYS.items():  # real: indexed lookup by key hash, then one compare_digest
        if key and hmac.compare_digest(k.encode(), key.encode()):
            if scope not in scopes:
                raise HTTPException(403, "missing scope")
            return tenant
    raise HTTPException(401, "invalid api key", headers={"WWW-Authenticate": "ApiKey"})
def fail(request, exc):  # maps errors to the one shape; authentication is a dependency, not done here
    if isinstance(exc, RequestValidationError):
        return problem(request.scope, 400, "invalid request")  # never echo input
    if isinstance(exc, HTTPException):  # keeps Allow, WWW-Authenticate; a route's own 400 stays 400
        return problem(request.scope, exc.status_code, str(exc.detail), exc.headers)
    return problem(request.scope, 500, "internal error")

for cls in (RequestValidationError, HTTPException, Exception):
    app.add_exception_handler(cls, fail)
def require(scope):
    def dep(key: Annotated[str | None, Security(api_key)]) -> str:
        return authenticate(key, scope)
    return dep
def canon(v):  # explicit canonical form for hashing: a type with no rule here raises TypeError instead of hashing the wrong thing
    if isinstance(v, BaseModel): return {n: canon(getattr(v, n)) for n in v.model_fields_set}  # what the caller sent, excluded fields too
    if isinstance(v, (list, tuple, set, frozenset)): return sorted(map(canon, v), key=json.dumps) if isinstance(v, (set, frozenset)) else list(map(canon, v))
    if isinstance(v, dict): return {str(k): canon(x) for k, x in v.items()}
    if isinstance(v, (SecretStr, SecretBytes)): v = v.get_secret_value()  # the real value: the masked form would make two cards collide
    if isinstance(v, enum.Enum): v = v.value
    if isinstance(v, Decimal): return f"{v:.2f}"  # every Decimal quantised: "5" == "5.00"
    if isinstance(v, (datetime.date, uuid.UUID, bytes)): return v.hex() if isinstance(v, bytes) else str(v)  # ISO for dates and datetimes
    if v is None or isinstance(v, (str, int, float)): return v
    raise TypeError("no canonical form for " + type(v).__name__)
def request_digest(body: PaymentIn) -> str:  # sha256 of canon(body): only what the caller sent, so a newly added default does not change it
    return hashlib.sha256(json.dumps(canon(body), sort_keys=True).encode()).hexdigest()

@app.post("/payments", status_code=201, response_model=PaymentOut, responses=errors(400, 401, 403, 413, 422))
def create(request: Request, body: PaymentIn, response: Response,
           t: Annotated[str, Depends(require("payments:write"))],
           key: Annotated[str, Header(alias="Idempotency-Key", max_length=128, pattern=r"^[\x21-\x7e]+$")]):
    slot, digest = (t, "payments.create", key), request_digest(body)  # slot: tenant (+ principal if per user) + logical operation (not the URL) + key
    with LOCK:  # real: INSERT ... ON CONFLICT in the effect's transaction (never hold a lock across a provider call)
        if slot in IDEM and IDEM[slot][0] != digest:
            return problem(request.scope, 422, "key used with a different request")
        if slot not in IDEM:
            out = PaymentOut(id=len(PAYMENTS) + 1, **body.model_dump())
            PAYMENTS.append((t, out)); IDEM[slot] = (digest, out)
    response.headers["Location"] = f"/payments/{IDEM[slot][1].id}"
    return IDEM[slot][1]

@app.get("/payments/{payment_id}", response_model=PaymentOut, responses=errors(400, 401, 403, 404, 413))
def read(payment_id: Annotated[str, Path(pattern=r"^[1-9][0-9]{0,18}$")], t: Annotated[str, Depends(require("payments:read"))]):
    n = int(payment_id)  # canonical digits only: "+1", "1_0", "01" are 400, so one resource has one URL
    found = next((p for o, p in PAYMENTS if o == t and p.id == n), None) if n <= MAX_ID else None  # real: WHERE tenant_id=? AND id=?
    if found is None:
        raise HTTPException(404, "not found")  # other tenant's id looks the same
    return found
def digest_of(scope: list) -> str:  # the cursor carries a short hash of tenant + sort + filters, never the raw scope
    return hashlib.sha256(json.dumps(scope).encode()).hexdigest()[:16]
def decode(cursor: str, scope: list) -> int:
    try:
        after, bound = json.loads(base64.b64decode(cursor.encode("ascii"), altchars=b"-_", validate=True))
        if type(after) is int and 0 <= after <= MAX_ID and bound == digest_of(scope):
            return after
    except (ValueError, TypeError):  # bad base64 or JSON, or a JSON scalar that cannot be unpacked
        pass
    raise HTTPException(400, "invalid cursor")

@app.get("/payments", response_model=Page, responses=errors(400, 401, 403, 413))
def list_payments(t: Annotated[str, Depends(require("payments:read"))], q: Annotated[ListQuery, Query()]):
    scope = [t, "id", q.currency]  # bound to tenant, sort, filters, not limit
    after = 0 if q.cursor is None else decode(q.cursor, scope)  # "" is a bad cursor, not page 1
    # real: WHERE tenant_id=? AND id>? [AND currency=?] ORDER BY id LIMIT limit+1; indexes (tenant_id, id) and (tenant_id, currency, id)
    rows = list(itertools.islice((p for o, p in PAYMENTS if o == t and p.id > after and q.currency in (None, p.currency)), q.limit + 1))
    more = json.dumps([rows[q.limit - 1].id, digest_of(scope)]).encode() if len(rows) > q.limit else None
    return Page(items=rows[: q.limit], next_cursor=more and base64.urlsafe_b64encode(more).decode())

def body_limit(inner, limit=MAX_BODY):
    """Pure ASGI cap: 413 on Content-Length, or once the counted bytes pass the cap (FastAPI turns errors raised
    inside `receive` into 400). Wraps the app *object*, so it also covers the 404/405/500 paths. If the app already
    started its response, the cap only ends the request body (`http.disconnect`): a second response.start is illegal."""
    async def wrapper(scope, receive, send):
        if scope["type"] != "http":
            return await inner(scope, receive, send)
        st = {"n": 0, "started": False, "ours": False}
        async def reject():
            if not st["started"]:
                st["ours"] = True
                await problem(scope, 413, "body too large")(scope, receive, send)
        async def counted():
            if st["n"] > limit:
                return {"type": "http.disconnect"}
            m = await receive()
            st["n"] += len(m.get("body", b""))
            if st["n"] <= limit:
                return m
            await reject()
            return {"type": "http.disconnect"}
        async def guarded(m):
            if not st["ours"]:  # drop whatever the app sends after our 413
                st["started"] |= m["type"] == "http.response.start"
                await send(m)
        declared = dict(scope["headers"]).get(b"content-length", b"")
        if declared.isdigit() and (len(declared) > 19 or int(declared) > limit):
            return await reject()
        await inner(scope, counted, guarded)
    return wrapper

asgi = body_limit(app)
