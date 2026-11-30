# FastAPI specifics

Verified by running code on fastapi 0.165.0, starlette 1.10.0, pydantic 2.14.4, httpx 0.29.0 (TestClient). Re-check after a major upgrade.

A complete example is in [fastapi_example.py](fastapi_example.py): one stable `code` per status on every path, an `APIKeyHeader` scheme, response models, string-only money, a required `Idempotency-Key` with 201 + `Location` replay, other tenant 404, and a list with an opaque `next_cursor` bound to tenant, sort and `currency` (bad cursor: 400). Its spec passes `openapi_lint.py --strict`.

## Spec completeness

- A returned `JSONResponse` or dict leaves the success schema `{}`. Set `response_model=` or a return annotation, and `responses={201: {"model": Out}}` for response objects.
- Use `Security(APIKeyHeader(name="X-API-Key", auto_error=False))` or `HTTPBearer`, not a raw `Header` param: only these put a security scheme in the spec. `auto_error=False` lets you raise your own 401 with `WWW-Authenticate`.
- Declare error models once: `FastAPI(responses={400: {"model": Problem}, 401: ..., 500: ...})` or per router.
- `HTTPValidationError` stays in the spec for 422 even if you return 400. Declaring `responses={422: {"model": Problem}}` removes it (verified; use that 422 for key reuse), or override `openapi()`. Changing the handler does not change the schema.

## Errors

- Register on Starlette's `HTTPException` (`starlette.exceptions`), not FastAPI's, so framework 404/405 use your shape. Pass `exc.headers` through, or `Allow` and `WWW-Authenticate` are lost.
- `exc.errors()` includes `input` (sometimes `ctx`): build your own list of locations and codes.
- With the **default** 422 handler, a body value that fails validation and is `NaN` or infinite (`NaN`, `1e400`) turns the error response into a 500: the echoed `input` is not JSON-encodable. Your own handler avoids it.
- The `Exception` handler runs in `ServerErrorMiddleware`, *outside* `add_middleware` middleware: the 500 has no middleware-added headers (CORS too). Set `X-Request-Id` in the handler, or wrap the app object in pure ASGI middleware, which also covers 500 and 404 (verified; `add_middleware` does not):

  ```python
  class ReqId:
      def __init__(self, app): self.app = app
      async def __call__(self, scope, receive, send):
          async def snd(m):
              if m["type"] == "http.response.start":
                  m["headers"] = [*m.get("headers", []), (b"x-request-id", new_id())]
              await send(m)
          await self.app(scope, receive, snd if scope["type"] == "http" else send)
  app = ReqId(app)  # run uvicorn on this object
  ```
- Test 500s with `TestClient(app, raise_server_exceptions=False)`. Clear `app.dependency_overrides` after each test.

## Input

- **Order of evaluation:** malformed or invalid bodies are rejected *before* dependencies run, so a caller without a key gets a validation error, not 401. Smallest fix (verified: no key + malformed JSON gives 401):

  ```python
  @app.exception_handler(RequestValidationError)
  async def invalid(request, exc):
      check_key(request)  # same function the route depends on; raises HTTPException 401/403
      return problem(400, "invalid request")
  ```
- **Decimal accepts JSON numbers** (`1.5` passes as `Decimal`). Require a string:

  ```python
  Money = Annotated[Decimal, BeforeValidator(lambda v: v if isinstance(v, str) else None),
                    Field(gt=0, max_digits=12, decimal_places=2),
                    WithJsonSchema({"type": "string", "pattern": r"^\d{1,10}(\.\d{1,2})?$"})]
  ```

  Without `WithJsonSchema` the input schema is `anyOf` number/string, which the lint rejects.
- **Surrogates:** `"\ud800"` passes `str` validation and fails later when encoding (response or DB) with `UnicodeEncodeError`: a 500. Validate with `s.encode("utf-8")` in an `AfterValidator`; it raises a `ValueError`, so you get a 400. NUL passes validation too; check for it.
- `ConfigDict(extra="forbid")` on every write model. Query params are ignored by default; a Pydantic model with `extra="forbid"` used as `Annotated[Q, Query()]` rejects unknown ones.
- `AwareDatetime` rejects naive times (`timezone_aware` error).
- PATCH: use `model.model_fields_set` to tell absent from null (`{"a": null}` gives `{"a"}`).
- Plain `int` accepts `"5"`, `bool` accepts `"yes"`: use `StrictInt`, `StrictBool` for exact types.
- A wrong `Content-Type` on a JSON body gives 422, not 415; add a check for 415.
- No body size limit exists (20 MB was accepted). Enforce at the proxy or in ASGI middleware. An exception raised from `receive` inside FastAPI becomes 400, so the middleware must check Content-Length first, count bytes in a wrapped `receive`, and on overflow send the 413 itself, return `http.disconnect`, and drop whatever the app sends after (verified for chunked and Content-Length bodies).

- Compare keys with `hmac.compare_digest(a.encode(), b.encode())`; `str` arguments raise `TypeError` on non-ASCII.

## Runtime

- `def` handlers run in a threadpool; `async def` runs on the event loop, so a blocking call inside it stalls every request. Use `def` for blocking DB or SDK code.
- Dependencies with `yield`: the code after `yield` runs **after the response is sent** (observed: handler, response, exit), so a commit there can fail after the client saw 201. Recommended: `Depends(dep, scope="function")` runs the exit code before the response is sent (observed: handler, exit, response; checked on fastapi 0.165.0, no older version verified). Otherwise commit in the handler or service.
- `BackgroundTasks` are not durable. Use an outbox and a worker for anything that must happen.
- Startup and shutdown work goes in `lifespan`.
- `/docs`, `/redoc`, `/openapi.json` in production is a decision: `FastAPI(docs_url=None, redoc_url=None, openapi_url=None)` turns them off.
