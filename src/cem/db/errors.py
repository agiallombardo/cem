"""Classify a database failure: unreachable (retry later) or a real error (do not retry blindly).

One rule for the API (503 / 500) and the CLI (exit 3 / exit 1), so the two never disagree.
"""

from __future__ import annotations

from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError


def is_db_unavailable(exc: BaseException) -> bool:
    """True when the database could not be reached or timed out: a connection error, a pool
    timeout or an invalidated connection. ProgrammingError, IntegrityError, a failing trigger and
    the like are errors of the statement, not of availability."""
    if isinstance(exc, OperationalError | InterfaceError | PoolTimeoutError):
        return True
    return isinstance(exc, DBAPIError) and exc.connection_invalidated
