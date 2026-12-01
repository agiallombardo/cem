"""Request body cap (pure ASGI, never buffers a body).

FastAPI reads and parses a JSON body before authentication, so without a cap one unauthenticated
request can make the API allocate gigabytes. This layer sits INSIDE ``RequestContextMiddleware``
(request id, wide event and ``X-Request-ID`` still apply) and refuses a body larger than
``MAX_BODY_BYTES`` with 413 ``payload_too_large`` in the house error shape:

* a declared ``Content-Length`` over the cap is refused before a single body byte is read;
* otherwise the bytes are counted as the app receives them, and the read that crosses the cap
  raises ``BodyTooLargeError``. That is an ``HTTPException(413)``, which the app's own handler turns
  into the one response (no second ``http.response.start`` is ever sent); if it reaches this layer
  instead (an app that does not handle it) and no response has started, this layer answers 413.
"""

from __future__ import annotations

from starlette.datastructures import Headers
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

#: 1 MiB. Every string and array field of a valid request is bounded far below this.
MAX_BODY_BYTES = 1024 * 1024
CODE = "payload_too_large"
MESSAGE = f"The request body is larger than {MAX_BODY_BYTES} bytes"


class BodyTooLargeError(HTTPException):
    def __init__(self) -> None:
        super().__init__(413, MESSAGE)


def _too_large(scope: Scope) -> JSONResponse:
    state = scope.setdefault("state", {})
    state.setdefault("log", {})["error_code"] = CODE
    return JSONResponse(
        {"error": {"code": CODE, "message": MESSAGE, "request_id": state.get("request_id")}},
        status_code=413,
    )


def _declares_more_than(declared: str, limit: int) -> bool:
    """Whether a ``Content-Length`` value is all digits and over ``limit``. Never calls ``int`` on a
    value longer than the limit's own digits (Python refuses a string of over 4300 digits)."""
    if not (declared.isascii() and declared.isdigit()):
        return False
    digits = declared.lstrip("0")
    return len(digits) > len(str(limit)) or int(digits or "0") > limit


class BodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_bytes: int = MAX_BODY_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        declared = Headers(scope=scope).get("content-length", "")
        if _declares_more_than(declared, self.max_bytes):
            await _too_large(scope)(scope, receive, send)
            return

        received = 0
        response_started = False

        async def counted_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > self.max_bytes:
                    raise BodyTooLargeError
            return message

        async def tracked_send(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, counted_receive, tracked_send)
        except BodyTooLargeError:
            if response_started:
                raise
            await _too_large(scope)(scope, receive, send)
