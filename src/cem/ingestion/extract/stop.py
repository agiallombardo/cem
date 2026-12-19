"""Cooperative stop for a staged extract.

The extract runs in a worker thread (``asyncio.to_thread``) that cancelling the awaiting task cannot
interrupt. The loader sets a ``threading.Event`` when it stops waiting (cancel, lost lease,
shutdown, deadline); the extract checks it between pages and between records and aborts by raising
:class:`ExtractStopped`. An aborted extract raises, it never ends quietly: a load cut short must not
be recorded or read back as a complete one.
"""

from __future__ import annotations

import inspect
import threading
from collections.abc import Callable
from typing import Any


class ExtractStopped(RuntimeError):
    """The extract was stopped before it finished; nothing was staged."""

    safe_to_store = True  # our own message, no source values
    retryable = True


def check_stop(stop: threading.Event | None) -> None:
    """Raise :class:`ExtractStopped` if ``stop`` is set. Call between pages."""
    if stop is not None and stop.is_set():
        raise ExtractStopped("the extract was stopped before it finished; the load is incomplete")


def accepts_stop(fn: Callable[..., Any]) -> bool:
    """True when ``fn`` has a parameter named ``stop`` that can be passed by keyword (``**kwargs``
    alone and a positional-only ``stop`` do not count)."""
    try:
        param = inspect.signature(fn).parameters.get("stop")
    except (TypeError, ValueError):
        return False
    return param is not None and param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )
