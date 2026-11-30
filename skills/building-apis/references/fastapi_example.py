"""Run: `uvicorn fastapi_example:app`. In-memory stand-ins mark where a DB goes."""
import base64
import hashlib
import hmac
import json
import threading
import uuid
from decimal import Decimal
from typing import Annotated, Literal
from fastapi import Depends, FastAPI, Header, Query, Request, Response, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, WithJsonSchema
from starlette.exceptions import HTTPException
KEYS = {"key-a": "tenant-a", "key-b": "tenant-b"}  # real: hashed, in a DB
LOCK, PAYMENTS, IDEM = threading.Lock(), [], {}  
CODES = {400: "invalid_request", 401: "unauthorized", 404: "not_found", 405: "method_not_allowed", 422: "key_reused"}
Currency = Literal["USD", "EUR"]  # real: ISO 4217
class Problem(BaseModel):
    code: str; message: str; request_id: str

def clean(s: str) -> str:
    s.encode("utf-8")  # lone surrogate: ValueError, so 400 not 500
    if "\x00" in s:
        raise ValueError("NUL")
    return s

Money = Annotated[Decimal, BeforeValidator(lambda v: v if isinstance(v, str) else None),
                  Field(gt=0, max_digits=12, decimal_places=2),
                  WithJsonSchema({"type": "string", "pattern": r"^\d{1,10}(\.\d{1,2})?$"})]

class PaymentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount: Money
    currency: Currency
    reference: Annotated[str, Field(max_length=64), AfterValidator(clean)]

class PaymentOut(BaseModel):
    id: int; amount: Decimal; currency: str; reference: str

class Page(BaseModel):
    items: list[PaymentOut]; next_cursor: str | None

class ListQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")  # unknown params: 400
    limit: int = Field(50, ge=1, le=100)
    cursor: str | None = Field(None, max_length=256)
    currency: Currency | None = None

app = FastAPI(responses={c: {"model": Problem} for c in (400, 401, 404, 422, 500)})
api_key = APIKeyHeader(name="X-API-Key", auto_error=False)

def problem(status, message, headers=None):
    rid = str(uuid.uuid4())
    body = Problem(code=CODES.get(status, "error"), message=message, request_id=rid).model_dump()
    return JSONResponse(body, status, {**(headers or {}), "X-Request-Id": rid})

async def fail(request, exc):  # one shape on every path; never echo input
    if isinstance(exc, RequestValidationError):
        return problem(400, "invalid request")
    if isinstance(exc, HTTPException):  # keeps Allow, WWW-Authenticate
        return problem(exc.status_code, str(exc.detail), exc.headers)
    return problem(500, "internal error")

for cls in (RequestValidationError, HTTPException, Exception):
    app.add_exception_handler(cls, fail)

def tenant(key: Annotated[str | None, Security(api_key)]) -> str:
    t = next((t for k, t in KEYS.items() if key and hmac.compare_digest(k.encode(), key.encode())), None)
    if t is None:
        raise HTTPException(401, "invalid api key", headers={"WWW-Authenticate": "ApiKey"})
    return t

async def raw_body(request: Request) -> bytes:
    return await request.body()

@app.post("/payments", status_code=201, response_model=PaymentOut)
def create(body: PaymentIn, raw: Annotated[bytes, Depends(raw_body)], response: Response,
           t: Annotated[str, Depends(tenant)], key: Annotated[str, Header(alias="Idempotency-Key", max_length=128)]):
    slot, digest = (t, "POST /payments", key), hashlib.sha256(raw).hexdigest()
    with LOCK:  # real: INSERT ... ON CONFLICT in the effect's transaction
        if slot in IDEM and IDEM[slot][0] != digest:
            return problem(422, "key used with a different request")
        if slot not in IDEM:
            out = PaymentOut(id=len(PAYMENTS) + 1, **body.model_dump())
            PAYMENTS.append((t, out)); IDEM[slot] = (digest, out)
    response.headers["Location"] = f"/payments/{IDEM[slot][1].id}"
    return IDEM[slot][1]

@app.get("/payments/{payment_id}", response_model=PaymentOut)
def read(payment_id: int, t: Annotated[str, Depends(tenant)]):
    found = next((p for o, p in PAYMENTS if o == t and p.id == payment_id), None)
    if found is None:
        raise HTTPException(404, "not found")  # other tenant's id looks the same
    return found

@app.get("/payments", response_model=Page)
def list_payments(t: Annotated[str, Depends(tenant)], q: Annotated[ListQuery, Query()]):
    scope, after = [t, "id", q.currency], 0  # bound to tenant, sort, filters, not limit
    if q.cursor:
        try:
            after, bound = json.loads(base64.urlsafe_b64decode(q.cursor.encode()))
            if bound != scope or type(after) is not int:
                raise ValueError
        except ValueError:
            raise HTTPException(400, "invalid cursor")
    rows = [p for o, p in PAYMENTS if o == t and p.id > after and q.currency in (None, p.currency)][: q.limit + 1]
    more = json.dumps([rows[q.limit - 1].id, scope]).encode() if len(rows) > q.limit else None
    return Page(items=rows[: q.limit], next_cursor=more and base64.urlsafe_b64encode(more).decode())
