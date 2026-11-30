# FastAPI specifics

Verified on fastapi 0.165.0, starlette 1.10.0, pydantic 2.14.4, httpx 0.29.0 (TestClient). Re-check after upgrades.

A complete example is in [fastapi_example.py](fastapi_example.py): one `code` per status on every path, an `APIKeyHeader` scheme with a scope check (403), response models listing only the errors each route returns, string-only `Money`, a required `Idempotency-Key` with 201 + `Location` replay, other tenant 404, canonical ids, an opaque `next_cursor` bound to tenant, sort and `currency` (bad cursor: 400), a 413 body cap, and auth before validation. Serve `asgi`; `app` stays the FastAPI object. Its spec passes `openapi_lint.py --strict`.

## Spec completeness

- A returned `JSONResponse` or dict leaves the success schema `{}`. Set `response_model=` or a return annotation, and `responses={201: {"model": Out}}` for response objects. A streamed or file response needs `response_class=StreamingResponse` (or `FileResponse`) and its `content` declared (`{200: {"content": {"text/csv": {}}}}`): otherwise FastAPI also emits an empty `application/json` schema and the lint reports it.
- Use `Security(APIKeyHeader(name="X-API-Key", auto_error=False))` or `HTTPBearer`, not a raw `Header` param: only these put a scheme in the spec. `auto_error=False` lets you raise your own 401 with `WWW-Authenticate`.
- Declare error models once: `FastAPI(responses={400: {"model": Problem}, ...})` or per router.
- FastAPI adds its default 422 (`HTTPValidationError`) to every route with parameters, even if you return 400; changing the handler does not change the schema. Declaring `responses={422: {"model": Problem}}` replaces it (that is the key-reuse 422); the example's `app.openapi` prunes every remaining default 422.

## Errors

- Register on Starlette's `HTTPException` (`starlette.exceptions`), not FastAPI's, so framework 404/405 use your shape. Pass `exc.headers` through or `Allow` and `WWW-Authenticate` are lost.
- `exc.errors()` includes `input` (sometimes `ctx`): build your own list.
- With the **default** 422 handler, an invalid `NaN` or infinite body value (`NaN`, `1e400`) turns the error response into a 500: the echoed `input` is not JSON-encodable. Your own handler avoids it.
- The `Exception` handler runs in `ServerErrorMiddleware`, *outside* `add_middleware` middleware: the 500 has no middleware-added headers (CORS too). Wrap the outermost ASGI callable in pure ASGI middleware, which also covers 500 and 404. One id per request lives in `scope["state"]["request_id"]`: the example's `problem(scope, ...)` reads it (minting one if no outer layer did) and sets the header, so the middleware adds the header only when absent:

  ```python
  class ReqId:
      def __init__(self, app): self.app = app
      async def __call__(self, scope, receive, send):
          if scope["type"] != "http":
              return await self.app(scope, receive, send)
          rid = scope.setdefault("state", {}).setdefault("request_id", str(uuid.uuid4()))
          async def snd(m):
              if m["type"] == "http.response.start" and not any(k.lower() == b"x-request-id" for k, _ in m.get("headers", [])):
                  m["headers"] = [*m.get("headers", []), (b"x-request-id", rid.encode())]
              await send(m)
          await self.app(scope, receive, snd)
  asgi = ReqId(asgi)  # outermost: serve this; keep `app` for routes, openapi(), dependency_overrides
  ```
- Test 500s with `TestClient(app, raise_server_exceptions=False)`; clear `app.dependency_overrides` after each test.

## Input

- **Order of evaluation:** body parsing runs before dependencies, so any parse failure (malformed JSON, bad UTF-8, a deeply nested body: a `RequestValidationError` or Starlette's own `HTTPException(400)`) reaches your handler before the key check, and a caller without a key gets 400, not 401 (verified for `{`, `\xff`, 60,000 `[` and a 5,000-digit integer). Fix: in the handler for both, authenticate with the matched route's own scope (`route_scope` in the example), only if its `require` dependency has not run (it sets `request.state.tenant`: one lookup) and only for these 400s; public routes and a route's own 400 stay 400 with their headers. Declare it `def`: Starlette runs it in the threadpool, where a blocking lookup does not stall the loop.
- **Decimal accepts JSON numbers** (`1.5`) and echoes `1E+5` for `Decimal("1E+5")`. Use `Money` from the example: a `BeforeValidator` that `re.fullmatch`es ASCII `[0-9]` digits (never `\d`, which matches Arabic-Indic digits), `WithJsonSchema` so the input schema is a string, and a quantizing serializer.
- **Surrogates:** `"\ud800"` passes `str` validation and fails later when encoding (response or DB): a 500. Call `s.encode("utf-8")` in an `AfterValidator`; its `ValueError` gives a 400. NUL passes validation too; check for it.
- `ConfigDict(extra="forbid")` on every write model. Unknown query params are ignored unless a Pydantic model with `extra="forbid"` is used as `Annotated[Q, Query()]`.
- `AwareDatetime` rejects naive times.
- PATCH: use `model.model_fields_set` to tell absent from null (`{"a": null}` gives `{"a"}`).
- Plain `int` accepts `"5"` and `bool` accepts `"yes"`: use `StrictInt`, `StrictBool`. Query ints also take `"1_0"`, `"+5"`, `"5.0"`: see `digits` in the example. Repeated query keys and duplicate JSON keys are last-wins: reject them at the proxy.
- A wrong `Content-Type` on a JSON body gives 422: add a 415 check.
- No body size limit exists (20 MB was accepted). Enforce at the proxy or in ASGI middleware (`body_limit` in the example). An exception raised from `receive` inside FastAPI becomes 400, so the middleware checks Content-Length first, counts bytes in a wrapped `receive`, and on overflow sends the 413 itself, returns `http.disconnect` and drops what the app sends after. If the app already started its response, it only returns `http.disconnect`: a second `http.response.start` is a protocol error.

## Runtime

- `def` handlers run in a threadpool; `async def` runs on the event loop, where a blocking call stalls every request. Use `def` for blocking code.
- Dependencies with `yield`: the code after `yield` runs **after the response is sent** (observed: handler, response, exit), so a commit there can fail after the client saw 201. Recommended: `Depends(dep, scope="function")` runs the exit code before the response (handler, exit, response; needs fastapi >= 0.121: `TypeError` on 0.115). Otherwise commit in the handler or service.
- `BackgroundTasks` are not durable: use an outbox and a worker.
- Startup and shutdown work goes in `lifespan`. `/docs`, `/redoc`, `/openapi.json` in production is a decision (`FastAPI(docs_url=None, redoc_url=None, openapi_url=None)` turns them off).
