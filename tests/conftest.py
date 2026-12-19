from __future__ import annotations

import io
import json
import logging
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import pytest
import structlog
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cem.api.deps import get_engine
from cem.config import Settings
from cem.logging import configure_logging
from cem.main import create_app

# CEM_ENVIRONMENT has no default (startup refuses to run without it): every test process sets it
# explicitly. A test of the missing-setting path deletes it with monkeypatch.
os.environ["CEM_ENVIRONMENT"] = "dev"

APP_KEY = "dashboards-secret-key-0001"  # app "dashboards", scope operate (reads and writes)
OTHER_KEY = "cost-form-secret-key-00002"  # app "cost-form", scope read
READ_KEY = OTHER_KEY
API_KEYS = f"dashboards:operate:{APP_KEY},cost-form:read:{OTHER_KEY}"


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("CEM_TEST_DATABASE_URL"):
        return
    skip = pytest.mark.skip(reason="CEM_TEST_DATABASE_URL is not set")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


# ---- logging hygiene --------------------------------------------------------------------------

_LOGGER_NAMES = (
    "",
    "cem",
    "cem.audit",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "httpx",
    "httpcore",
    "sqlalchemy.engine",
    "psycopg",
    "asyncio",
)


@pytest.fixture(autouse=True)
def _no_startup_role_check(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """``create_app`` asks the database which role the API connects as. Unit tests have no database:
    the check reports a plain role (the tests of the check itself replace this). Integration tests
    run the real check."""
    if request.node.get_closest_marker("integration") is None:
        from cem.db.roles import RoleCheck

        monkeypatch.setattr("cem.main._run_role_check", lambda _settings: RoleCheck())


@pytest.fixture(autouse=True)
def _restore_logging() -> Iterator[None]:
    """A test that calls ``configure_logging`` must not leave handlers writing into a dead stream."""
    saved = {}
    for name in _LOGGER_NAMES:
        lg = logging.getLogger(name)
        saved[name] = (lg.handlers[:], lg.level, lg.propagate, lg.disabled)
    raise_exceptions = logging.raiseExceptions
    yield
    structlog.reset_defaults()
    structlog.contextvars.clear_contextvars()
    logging.raiseExceptions = raise_exceptions
    for name, (handlers, level, propagate, disabled) in saved.items():
        lg = logging.getLogger(name)
        lg.handlers[:] = handlers
        lg.setLevel(level)
        lg.propagate = propagate
        lg.disabled = disabled


@dataclass
class LogCapture:
    buf: io.StringIO

    @property
    def text(self) -> str:
        return self.buf.getvalue()

    @property
    def events(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.text.splitlines() if line.startswith("{")]

    def named(self, message: str) -> list[dict[str, Any]]:
        return [e for e in self.events if e.get("message") == message]


@pytest.fixture
def log_capture() -> Callable[..., LogCapture]:
    """``log_capture("DEBUG")`` configures JSON logging into a buffer and returns the reader."""

    def start(level: str = "INFO", service: str = "cem-test") -> LogCapture:
        buf = io.StringIO()
        configure_logging(
            level, True, service=service, version="0.0-test", environment="test", stream=buf
        )
        return LogCapture(buf)

    return start


# ---- fakes for a database-free API test -------------------------------------------------------


class FakeResult:
    rowcount = 1

    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows

    def mappings(self) -> FakeResult:
        return self

    def all(self) -> list[Any]:
        return self._rows

    def first(self) -> Any:
        return self._rows[0] if self._rows else None

    one_or_none = first

    def one(self) -> Any:
        return self._rows[0]

    def scalar_one_or_none(self) -> Any:
        return self._rows[0][0] if self._rows else None


class FakeConn:
    """Records statements. ``script`` maps a SQL substring to the rows that statement returns."""

    def __init__(
        self, rows: list[Any] | None = None, script: dict[str, list[Any]] | None = None
    ) -> None:
        self.rows = rows or []
        self.script = script or {}
        self.calls: list[tuple[str, Any]] = []

    async def execute(self, statement: Any, params: Any = None) -> FakeResult:
        sql = str(statement)
        self.calls.append((sql, params))
        for needle, rows in self.script.items():
            if needle in sql:
                return FakeResult(rows)
        return FakeResult(self.rows)


class FakeBegin:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn

    async def __aenter__(self) -> FakeConn:
        return self.conn

    async def __aexit__(self, *exc: object) -> None:
        return None


class FakeEngine:
    """Quacks like AsyncEngine for ``transaction()``: ``begin()`` yields a FakeConn."""

    def __init__(self, conn: FakeConn | None = None, error: Exception | None = None) -> None:
        self.conn = conn or FakeConn()
        self.error = error

    def begin(self) -> FakeBegin:
        if self.error:
            raise self.error
        return FakeBegin(self.conn)

    def connect(self) -> FakeBegin:
        return self.begin()


@pytest.fixture
def settings() -> Settings:
    return Settings(_env_file=None, api_keys=API_KEYS)  # type: ignore[call-arg]


@pytest.fixture
def app(settings: Settings) -> FastAPI:
    return create_app(settings, configure_logs=False)


@pytest.fixture
def fake_engine(app: FastAPI) -> FakeEngine:
    engine = FakeEngine()
    app.dependency_overrides[get_engine] = lambda: engine
    return engine


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app, raise_server_exceptions=False) as c:
        yield c


def auth(key: str = APP_KEY, actor: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {key}"}
    if actor is not None:
        headers["X-CEM-Actor"] = actor
    return headers
