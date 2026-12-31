#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Deadline-aware CLI polling for jobs and experiment runs."""

import asyncio
import math
import uuid
from collections.abc import Awaitable, Callable, Collection
from typing import Any, TypeVar

from kitaru.api_models.v1.experiment_run import ExperimentRunResponse
from kitaru.api_models.v1.job import JobResponse, JobStatus
from kitaru.cli.output import CLIError, emit_event
from kitaru.cli.task_diagnostics import get_task_diagnostics
from kitaru.client.polling import iter_poll_intervals

_StatusT = TypeVar("_StatusT", JobResponse, ExperimentRunResponse)
_STALL_SECONDS = 10.0


async def poll_until_terminal(
    client: Any,
    resource_id: uuid.UUID,
    *,
    load: Callable[[uuid.UUID], Awaitable[_StatusT]],
    terminal: Collection[str],
    timeout_error: Callable[
        [uuid.UUID, dict[str, Any] | None, dict[str, Any] | None], CLIError
    ],
    initial: _StatusT | None,
    interval: float | None,
    timeout: float | None,
    clock: Callable[[], float],
    sleep: Callable[[float], Awaitable[None]],
) -> _StatusT:
    """Emit meaningful snapshots and diagnose pending or stalled work."""
    if interval is not None and (not math.isfinite(interval) or interval <= 0):
        raise CLIError("invalid_arguments", "--interval must be positive and finite.")
    if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
        raise CLIError("invalid_arguments", "--timeout must be positive and finite.")

    deadline = None if timeout is None else clock() + timeout
    previous = (
        None
        if initial is None
        else initial.model_dump(mode="json", exclude={"updated"})
    )
    latest: dict[str, Any] | None = None
    reported: dict[str, Any] | None = None
    was_pending = False
    next_check = clock() + _STALL_SECONDS
    delays = iter_poll_intervals(interval)

    def remaining_time() -> float | None:
        if deadline is None:
            return None
        remaining = deadline - clock()
        if remaining <= 0:
            raise timeout_error(resource_id, previous, latest)
        return remaining

    while True:
        timer = asyncio.timeout(remaining_time())
        try:
            async with timer:
                resource = await load(resource_id)
        except TimeoutError as error:
            if not timer.expired():
                raise
            raise timeout_error(resource_id, previous, latest) from error

        item = resource.model_dump(mode="json")
        fingerprint = dict(item)
        fingerprint.pop("updated", None)
        changed = fingerprint != previous
        if changed:
            emit_event("snapshot", item)
            previous = fingerprint

        if resource.status in terminal:
            return resource

        if isinstance(resource, JobResponse):
            pending = resource.status is JobStatus.PENDING
            selector = {"job_id": resource_id}
        else:
            pending = resource.progress.pending > 0
            selector = {"experiment_run_id": resource_id}

        delay = next(delays)
        remaining = remaining_time()
        now = clock()
        if changed:
            next_check = now + _STALL_SECONDS
        # A running import can enqueue follow-up work without changing status.
        # Also sample near the deadline so timeouts carry current worker advice.
        if (
            (pending and not was_pending)
            or (changed and latest and latest["warnings"])
            or now >= next_check
            or (remaining is not None and remaining <= 2 * delay)
        ):
            diagnostics, warnings = await get_task_diagnostics(
                client, **selector, timeout=5.0 if remaining is None else remaining
            )
            current = {
                "task_diagnostics": diagnostics.model_dump(mode="json")
                if diagnostics
                else None,
                "warnings": warnings,
            }
            if current != reported and (warnings or reported is not None):
                emit_event("diagnostics", {**selector, **current})
                reported = current
            # A failed refresh cannot tell us whether the worker issue cleared.
            if diagnostics is not None or latest is None:
                latest = current
            next_check = clock() + _STALL_SECONDS
        was_pending = pending

        remaining = remaining_time()
        timer = asyncio.timeout(remaining)
        try:
            async with timer:
                await sleep(delay if remaining is None else min(delay, remaining))
        except TimeoutError as error:
            if not timer.expired():
                raise
            raise timeout_error(resource_id, previous, latest) from error
