#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Bounded concurrent operations for CLI commands."""

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, TypeVar

SESSION_BATCH_SIZE = 8
_FirstT = TypeVar("_FirstT")
_SecondT = TypeVar("_SecondT")


async def _wait_for_tasks(*tasks: asyncio.Task[Any]) -> None:
    """Cancel siblings on failure and finish cleanup before returning control."""
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            # Canceling gather already canceled the children. A second cancel
            # would interrupt asynchronous cleanup, such as reaping Docker.
            if not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def gather_pair(
    first: Coroutine[Any, Any, _FirstT], second: Callable[[], Awaitable[_SecondT]]
) -> tuple[_FirstT, _SecondT]:
    """Run two operations together, canceling and draining the sibling on error."""
    left = asyncio.create_task(first)

    async def run_second() -> _SecondT:
        # A local validation error can finish the first task without yielding.
        if left.done():
            left.result()
        return await second()

    right = asyncio.create_task(run_second())
    await _wait_for_tasks(left, right)
    return left.result(), right.result()


async def run_session_batch(
    session_ids: list[uuid.UUID], operation: Callable[[uuid.UUID], Awaitable[None]]
) -> list[Exception | None]:
    """Finish in-flight writes and return one outcome per ID in input order."""

    async def attempt(session_id: uuid.UUID) -> Exception | None:
        try:
            await operation(session_id)
        except Exception as error:
            return error
        return None

    tasks = [asyncio.create_task(attempt(item)) for item in session_ids]
    await _wait_for_tasks(*tasks)
    return [task.result() for task in tasks]
