"""Classify a database failure: unreachable (retry later) or a real error (do not retry blindly).

One rule for the API (503 / 500) and the CLI (exit 3 / exit 1), so the two never disagree.
"""

from __future__ import annotations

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
