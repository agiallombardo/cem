"""Classify a database failure: unreachable (retry later) or a real error (do not retry blindly).

One rule for the API (503 / 500) and the CLI (exit 3 / exit 1), so the two never disagree.
"""

from __future__ import annotations

import re

import psycopg
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError


def is_db_unavailable(exc: BaseException) -> bool:
    """True when the database could not be reached or timed out: a connection error, a pool
    timeout or an invalidated connection. The raw driver's errors count too (the migrations run
    their SQL on a bare psycopg cursor, so SQLAlchemy never wraps them): ``psycopg.OperationalError``
    (which includes a lock or statement timeout, SQLSTATE 55P03 / 57014, and a refused connection)
    and ``psycopg.InterfaceError``. ProgrammingError, IntegrityError, a failing trigger and
    the like are errors of the statement, not of availability."""
    unavailable = (
        OperationalError,
        InterfaceError,
        PoolTimeoutError,
        psycopg.OperationalError,
        psycopg.InterfaceError,
    )
    if isinstance(exc, unavailable):
        return True
    return isinstance(exc, DBAPIError) and exc.connection_invalidated


_SQLSTATE = re.compile(r"[0-9A-Z]{5}")
_IDENTIFIER = re.compile(r"[A-Za-z0-9_$]{1,63}")  # a PostgreSQL identifier (NAMEDATALEN 64)


def db_error_details(exc: BaseException) -> tuple[str | None, str | None]:
    """``(sqlstate, constraint_name)`` of a database error, each None when absent or not of the
    expected shape. Read from the driver's error (``exc.orig`` under SQLAlchemy, else ``exc``).

    These two identify WHICH rule failed (``23514`` / ``load_batch_check``) and are safe to print
    and log. The server's message (``message_primary``, ``message_detail``) can quote row values
    and is never read here."""
    orig = getattr(exc, "orig", None) or exc
    raw_state = getattr(orig, "sqlstate", None)
    state = raw_state if isinstance(raw_state, str) and _SQLSTATE.fullmatch(raw_state) else None
    raw_name = getattr(getattr(orig, "diag", None), "constraint_name", None)
    name = raw_name if isinstance(raw_name, str) and _IDENTIFIER.fullmatch(raw_name) else None
    return state, name
