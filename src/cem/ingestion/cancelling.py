"""Cancel tasks and really wait for them to end (shared by the worker and the scheduler)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any


async def cancel_and_wait(tasks: Iterable[asyncio.Future[Any]], every_s: float) -> None:
    """Cancel every task and wait until all are done, cancelling the ones still not done again each
    ``every_s`` seconds (a hung close swallowed the cancel). Done tasks are only retrieved. Every
    exception is retrieved, so asyncio never logs one as "never retrieved" (which would print the
    raw error text). If this waiter is cancelled meanwhile, the tasks are cancelled again, the wait
    goes on, and the cancel is re-raised at the end: an outer cancel never leaves a task alive."""
    every = list(tasks)
    outer = False
    pending = {t for t in every if not t.done()}
    while pending:
        for task in pending:
            task.cancel()
        try:
            _, pending = await asyncio.wait(pending, timeout=every_s)
        except asyncio.CancelledError:
            outer = True
            pending = {t for t in pending if not t.done()}
    for task in every:
        if not task.cancelled():
            task.exception()  # retrieved
    if outer:
        raise asyncio.CancelledError
