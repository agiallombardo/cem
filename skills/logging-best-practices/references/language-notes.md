# Language & Runtime Notes

The principles in SKILL.md apply everywhere. This file lists only what's **specific** to a language/runtime: idiomatic libraries, the contextual-logging mechanism, and known traps. Verify library versions/APIs against current docs before using.

| Concept | Python | Node.js / TS | Java / JVM | .NET | Go | Rust |
|---|---|---|---|---|---|---|
| Structured logger | stdlib `logging` + JSON formatter, **structlog**, loguru | **pino**, winston | SLF4J + Logback/Log4j2 (JSON encoder, e.g. logstash-logback-encoder) | `ILogger<T>` + **Serilog** / built-in JSON console | **`log/slog`** (stdlib), zap, zerolog | **`tracing`** + `tracing-subscriber` (json) |
| Request context | `contextvars`, structlog `bind_contextvars`, `LoggerAdapter` | `AsyncLocalStorage`, `logger.child({...})` | **MDC** (clear it! thread pools reuse threads) | `ILogger.BeginScope`, Serilog `LogContext` | `context.Context` + `slog.With` / handler pulling from ctx | `tracing` spans (`#[instrument]`) |
| OTel trace IDs | opentelemetry-instrumentation-logging | @opentelemetry auto-instrumentation | OTel Java agent injects into MDC | `Activity.Current` TraceId/SpanId | otel `trace.SpanFromContext` | `tracing-opentelemetry` |
| Structured fields (not just lazy) | structlog kwargs, or `extra={...}` with a JSON formatter (`%s` args are lazy but land in the message text) | pino object first: `log.info({v}, "x")` | SLF4J 2 `atInfo().addKeyValue(...)` or logstash `kv()` (`{}` placeholders are lazy but not structured) | message templates `"x {order_id}"` (the names become properties, so keep them in your naming convention); `[LoggerMessage]` source gen for hot paths | `slog.Info("x", "k", v)`; `LogValuer` for lazy | macros are lazy by default |

## Python

- Use `logging.getLogger(__name__)` per module; configure handlers **once** at entry point (`dictConfig`). Libraries must only add a `NullHandler`, never configure root.
- Put queryable values in structlog kwargs or `extra=`, and keep the message constant. Never use f-strings. f-strings always format; `%s` defers only the formatting, and the arguments are still evaluated. Guard expensive arguments with `logger.isEnabledFor(logging.DEBUG)`.
- Never pass user input as the message. `logger.info(user_input)` makes the message non-constant, and with a non-escaping formatter CR/LF can forge lines. `%` in it is interpreted only when args are also passed. Use `logger.info("login failed", extra={"login_name": user_input})`.
- `extra` keys must not collide with LogRecord attributes (`message`, `asctime`, `filename`, `module`, `name`, `args`, `msg`, `levelname`, `lineno`…), or the call raises `KeyError` in the request path. Prefix them (`upload_filename`), nest them under one key, or use structlog.
- `logger.exception(...)` inside `except` attaches the traceback; use `exc_info=True` elsewhere. Never a bare `except:` that silently drops the error (see SKILL.md §5).
- Files: `RotatingFileHandler` / `TimedRotatingFileHandler` (stdlib) or loguru `rotation=`, `retention=`, `compression=`. Containers: stdout only.
- `print` to journald needs `flush=True` or `PYTHONUNBUFFERED=1`.
- Human-readable output (CLIs, dev): the stdlib default `Formatter` **never renders `extra`**, so details vanish. Use structlog `ConsoleRenderer` or a formatter that appends the non-LogRecord attributes as `key=value`.
- loguru `enqueue=True` hands records to a background worker through a pipe-backed queue. A slow sink can fill the pipe and **block the caller** (the docs call enqueue non-blocking, but the queue is bounded by the OS pipe buffer). Call `logger.complete()` on shutdown (it's synchronous; await its result only with coroutine sinks), or `logger.remove()`.
- loguru `diagnose=True` (the default) prints local variable values in tracebacks, which leaks secrets. Set `diagnose=False` in production.
- For very high throughput, a faster JSON encoder (e.g. orjson) materially reduces serialization cost.
- Use `datetime.now(timezone.utc)`, not deprecated `utcnow()`.
- Don't double-encode: pass dicts to structlog, not `json.dumps(...)` strings.

## Python ASGI (FastAPI / Starlette / uvicorn)

- **Exception handlers run outside your middleware.** Starlette's `Exception` (500) handler lives in `ServerErrorMiddleware`, the outermost layer. By the time it runs, your request middleware has already emitted its event and cleared contextvars, so the error event loses `request_id`. Then the middleware re-raises, and the server logs the error again. Fix: wrap the whole app in your request middleware (`app = RequestContextMiddleware(fastapi_app)`) so it's outermost. Catch `Exception` there, attach the error to the request event, emit once at ERROR, and send the 500 yourself (only if the response hasn't started).
- **`uvicorn.access` logs the full path with query string plus the client IP**, and it stays on whenever the app is started with the `uvicorn` CLI rather than your own entry point. Disable it in your logging config (`logging.getLogger("uvicorn.access").disabled = True`), and let your middleware's wide event replace it.
- **Route template**: `scope["route"].path` can be relative to the included router in FastAPI, so `/api/v1/jobs/{id}` logs as `/jobs/{id}`. Build an `{endpoint: full_path}` map at startup, and look it up from `scope["endpoint"]`.
- **Wide-event state**: keep a mutable dict in `scope["state"]` (e.g. `scope["state"]["log"]`) that dependencies, handlers, and error handlers enrich; the middleware emits it.
- **Background jobs / tasks**: `asyncio.create_task` copies the current context, so `structlog.contextvars.bind_contextvars(job_id=…)` at the top of each task scopes job fields to that task safely.
- **Blocking**: a plain `StreamHandler` writes synchronously on the event loop. If stdout can stall, use `QueueHandler`/`QueueListener` with a **bounded** `queue.Queue(maxsize=…)` (the stdlib default is unbounded) and count drops.
- **Root level**: set the root logger to INFO or WARNING, and apply `LOG_LEVEL=DEBUG` only to your package's logger (`logging.getLogger("yourpkg")`).
- **Exceptions**: structlog's `format_exc_info`/`dict_tracebacks` render full exception messages and can include locals. Use a custom processor that emits type and frames only, and walks `__cause__`/`__context__` for the chain.
- **Secrets in reprs**: type DSNs and keys as `pydantic.SecretStr`, or use `field(repr=False)` on dataclasses, so `repr(settings)` and error-tracker locals don't print them.

## Node.js / TypeScript

- pino is fast and JSON-native; use `logger.child({request_id})` or `AsyncLocalStorage` for request context. `pino-pretty` only in dev.
- Prefer pino `serializers` (allowlist what's emitted for `req`, `res`, `err`, domain objects) over `redact`. Use `redact` only as the backstop: each `*` wildcard matches exactly one level, so `*.password` misses `body.user.password`. List explicit deep paths.
- Don't use `console.log` in services. It's unstructured and has no real levels (`console.warn`/`error` only choose stderr), and its blocking behavior depends on the target: sync to files and POSIX TTYs, async to pipes on POSIX, sync to pipes on Windows. Configure the pino destination explicitly instead.
- Handle `process.on('uncaughtException' | 'unhandledRejection')`: log at fatal, flush, then exit.
- Use `crypto.randomUUID()` for request IDs when none arrives.

## Java / JVM

- Code against SLF4J; pick Logback or Log4j2 as backend. Never use string concatenation.
- **MDC** is thread-local: set in a filter, **clear in `finally`**; propagate manually (or via decorators) across executors, `CompletableFuture`, and reactive pipelines (Reactor context).
- For queryable values use the key/value APIs in the table; reserve `{}` placeholders for legacy code.
- Use async appenders with bounded queues and set the overflow policy deliberately:
  - Logback `AsyncAppender`: `queueSize`, `discardingThreshold`, `neverBlock`. By default it **silently discards TRACE/DEBUG/INFO when the queue is 80% full**, and `neverBlock=false` **blocks the caller** when it is completely full. Don't route audit events through it.
  - Log4j2: `blocking` on `AsyncAppender`. For all async components, `log4j2.asyncQueueFullPolicy` (the default blocks; `Discard` drops) plus `log4j2.discardThreshold` (default INFO).
- **Spring Boot 3**: Micrometer Tracing writes `traceId`/`spanId` into MDC. Keep the tracer's native names, or map them once in the encoder (to `trace_id`/`span_id`); never duplicate them. Use the built-in structured console output (`logging.structured.format.console=ecs` or `logstash`). Enable Spring Kafka observation (`spring.kafka.template.observation-enabled`, `spring.kafka.listener.observation-enabled`) so `traceparent` propagates through headers instead of being hand-rolled.
- Keep Log4j2 on the latest 2.x release, and check logging.apache.org/security rather than pinning a remembered version. 2.17.1 was only the Log4Shell floor; several CVEs since then (in TLS config, layouts, `log4j-api`, and `log4j-1.2-api`) required later releases. Message lookups and JNDI were removed or disabled in the Log4Shell fixes, and the old `formatMsgNoLookups` flag is not an adequate mitigation.
- A dedicated named logger (e.g. `"AUDIT"`) routed to its own appender is a clean way to split the audit stream.

## .NET

- Inject `ILogger<T>`; avoid static logger access in app code. Use message templates (`"Order {order_id} placed"`), not interpolated strings — interpolation defeats structure and lazy evaluation.
- `[LoggerMessage]` source-generated methods with explicit `EventId`s for hot paths.
- **Libraries / NuGet packages**: depend only on `Microsoft.Extensions.Logging.Abstractions`, accept an optional `ILogger<T>` or `ILoggerFactory`, and default to `NullLogger.Instance`. Use `[LoggerMessage]` with EventIds. Never take a Serilog dependency, and never write to `Console`.
- Serilog: bootstrap logger in `Program`, `Log.CloseAndFlush[Async]()` in `finally`; `Enrich.FromLogContext()`; `UseSerilogRequestLogging()` for one-event-per-request; override `Microsoft.*`/`System.*` to Warning.
- Correlation: read `X-Correlation-Id` and **validate** it (format, length, charset) before echoing it, or use `Activity.Current.TraceId`. Push it into `LogContext`/`BeginScope`.
- Never pass user input as the template. `LogInformation(userInput)` makes it the `{OriginalFormat}`, so structured providers such as Serilog may parse `{...}` in it, and event grouping breaks (analyzer CA2254). Use `LogInformation("Login failed {login_name}", userInput)`.

## Go

- Prefer stdlib `log/slog` (JSON handler) for new code; zap/zerolog when you need maximum throughput.
- Pass `context.Context` everywhere and call `slog.InfoContext(ctx, ...)`. The built-in `JSONHandler`/`TextHandler` **ignore the ctx**, so a small wrapping handler that pulls request/trace IDs from ctx is required, not optional.
- Never pass user input as the format string: `log.Printf(userInput)`.
- Return wrapped errors (`fmt.Errorf("charge: %w", err)`) and log once at the top — don't log at every return.
- Implement `slog.LogValuer` on types holding secrets to redact them centrally.
- Migrate stdlib `log.Printf` to `slog`. `log` has no levels, and an `"ERROR:"` prefix in the text is not a level. `slog.SetDefault` also routes old `log` calls through the new handler during migration.
- Wide-event middleware for `net/http`: wrap `http.ResponseWriter` in a struct that records `WriteHeader`'s status (default 200), start a timer, put a mutable event map/struct into `ctx`, call `next`, then emit in a `defer`. Early returns via `http.Error` still flow through the defer. Use `recover()` in the same defer to log panics as failures before re-panicking (or returning 500 if headers aren't written yet), and re-panic `http.ErrAbortHandler`. Implement `Unwrap() http.ResponseWriter` so `http.ResponseController` keeps working, and also delegate `Flush`/`Hijack` if any code type-asserts `http.Flusher`/`http.Hijacker` (older SSE and websocket code does).

## Rust

- `tracing` with spans gives context propagation for free across `async`. `#[instrument]` records **every argument** (via `Debug`, except a few primitive types recorded as values), including structs holding secrets. Prefer `#[instrument(skip_all, fields(user_id = %id))]` to allowlist fields, over `skip(password)`, which denylists them.
- `tracing-subscriber` with `fmt().json()`; non-blocking writer via `tracing-appender` — hold the `WorkerGuard` until shutdown or logs are lost.
- **Wide events in `tracing`**: span fields must be declared when the span is created (`field::Empty` placeholders). `Span::record` on an undeclared field is **silently ignored**, and `fmt().json()` doesn't emit one line per span. Either declare every wide-event field up front and log one completion event, or keep a mutable event struct in request extensions and emit it from a `Drop` guard. The `Drop` guard also fires when the future is dropped on client disconnect (set `outcome = cancelled` if the request never completed), which is Rust's equivalent of `finally`. `tower_http::trace::TraceLayer` is a good starting point for HTTP.
- **Redaction**: `tracing` fields are flat `Debug`/`Display` values, so redact at the type. Use `secrecy::SecretString` or newtypes whose `Debug` prints `[REDACTED]`.

## Shell / ops

- `logger` writes to syslog/journald; `journalctl -o json` for structured export.
- Post-mortem without a stack: `jq` over JSONL, DuckDB SQL over JSONL files, `lnav`.
- journald for audit-ish host logs: `Storage=persistent`, plus size and retention caps. For Forward Secure Sealing, run `journalctl --setup-keys`: `Seal=` defaults to yes but does nothing without a key. Store the verification key off-host and check with `journalctl --verify`.
