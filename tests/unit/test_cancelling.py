"""``cancel_and_wait``: cancel tasks and really wait for them."""

from __future__ import annotations

import asyncio
import gc
from typing import Any

import pytest

from cem.ingestion.cancelling import cancel_and_wait


def _stubborn(swallow: int, ended: list[int] | None = None) -> Any:
    """A coroutine function: swallows ``swallow`` cancels, the next one ends it."""
    cancels = [0]

    async def run() -> None:
        try:
            while True:
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    cancels[0] += 1
                    if cancels[0] > swallow:
                        raise
        finally:
            if ended is not None:
                ended.append(cancels[0])

    return run


async def test_cancels_every_task_and_returns_when_all_are_done() -> None:
    tasks = [asyncio.create_task(asyncio.sleep(30)) for _ in range(3)]
    await asyncio.sleep(0)
    await cancel_and_wait(tasks, 1)
    assert all(t.cancelled() for t in tasks)


async def test_a_cancel_the_task_swallows_is_repeated_each_interval() -> None:
    ended: list[int] = []
    task = asyncio.create_task(_stubborn(2, ended)())
    await asyncio.sleep(0)
    started = asyncio.get_running_loop().time()
    await asyncio.wait_for(cancel_and_wait([task], 0.05), 3)
    assert task.cancelled() and ended == [3]
    assert asyncio.get_running_loop().time() - started >= 0.09  # two intervals, not one


async def test_done_tasks_are_only_retrieved_not_cancelled() -> None:
    async def fine() -> str:
        return "done"

    async def broken() -> None:
        raise RuntimeError("canary-secret")

    ok, bad = asyncio.create_task(fine()), asyncio.create_task(broken())
    await asyncio.sleep(0.01)
    handled: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda loop, ctx: handled.append(ctx))
    try:
        await cancel_and_wait([ok, bad], 1)
        assert ok.result() == "done" and not ok.cancelled()
        del bad
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(None)
    assert handled == []  # the broken task's exception was retrieved


async def test_an_exception_a_cancel_turned_into_is_retrieved() -> None:
    async def fails_on_cancel() -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("canary-secret") from None

    task = asyncio.create_task(fails_on_cancel())
    await asyncio.sleep(0)
    handled: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda loop, ctx: handled.append(ctx))
    try:
        await cancel_and_wait([task], 1)
        assert isinstance(task.exception(), RuntimeError)
        del task
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(None)
    assert handled == []


async def test_an_outer_cancel_is_forwarded_waited_out_and_re_raised() -> None:
    ended: list[int] = []
    tasks = [asyncio.create_task(_stubborn(1, ended)()) for _ in range(2)]
    await asyncio.sleep(0)
    waiter = asyncio.create_task(cancel_and_wait(tasks, 0.1))
    await asyncio.sleep(0.02)  # the tasks swallowed the first cancel
    waiter.cancel()  # the outer cancel: forwarded to them again
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(waiter, 3)  # before: returned normally / abandoned the tasks
    assert all(t.done() for t in tasks) and sorted(ended) == [2, 2]


async def test_nothing_to_wait_for_returns_at_once() -> None:
    await cancel_and_wait([], 1)
