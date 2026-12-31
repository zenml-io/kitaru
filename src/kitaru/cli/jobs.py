#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Job inspection, polling, and cancellation commands."""

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from kitaru.api_models.v1.filter import AndFilter, FilterCondition, FilterOp
from kitaru.api_models.v1.job import JobKind, JobListParams, JobResponse, JobStatus
from kitaru.cli.links import read_with_dashboard_links, resolve_dashboard_links
from kitaru.cli.output import CLIError, CommandResult, emit_event
from kitaru.cli.polling import poll_until_terminal
from kitaru.cli.registration import list_params, page_result
from kitaru.cli.task_diagnostics import get_task_diagnostics
from kitaru.client.dashboard_urls import get_job_url

_TERMINAL_EXIT_CODES = {
    JobStatus.COMPLETED: 0,
    JobStatus.FAILED: 8,
    JobStatus.CANCELED: 9,
}


async def list_jobs(
    client: Any,
    *,
    size: int,
    cursor: str | None,
    sort: str,
    filter: str | None,
    kind: JobKind | None = None,
    status: JobStatus | None = None,
) -> CommandResult:
    """List one bounded server page of jobs."""
    params = list_params("job", size=size, cursor=cursor, sort=sort, filter=filter)
    assert isinstance(params, JobListParams)
    conditions = []
    if params.filter is not None:
        conditions.append(params.filter)
    if kind is not None:
        conditions.append(
            FilterCondition(field="kind", op=FilterOp.EQ, value=kind.value)
        )
    if status is not None:
        conditions.append(
            FilterCondition(field="status", op=FilterOp.EQ, value=status.value)
        )
    if conditions:
        expression = (
            conditions[0]
            if len(conditions) == 1
            else AndFilter.model_validate({"and": conditions})
        )
        params = params.model_copy(update={"filter": expression})
    return page_result(await client.jobs.list(params), size=size)


async def get_job(client: Any, job_id: uuid.UUID, *, tasks: bool) -> CommandResult:
    """Get one job and optionally include all of its tasks."""
    job, links, link_warnings = await read_with_dashboard_links(
        client,
        client.jobs.get(job_id),
        lambda base, job: {"dashboard": get_job_url(base, job.id)},
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. The job read succeeded."
        ),
    )
    item = job.model_dump(mode="json")
    if tasks:
        item["tasks"] = [
            task.model_dump(mode="json")
            async for task in client.jobs.iter_tasks(job_id)
        ]
    diagnostics, warnings = await get_task_diagnostics(client, job_id=job_id)
    item["task_diagnostics"] = (
        diagnostics.model_dump(mode="json") if diagnostics else None
    )
    return CommandResult(
        item=item,
        links=links,
        warnings=[*warnings, *link_warnings],
    )


async def poll_job(
    client: Any,
    job_id: uuid.UUID,
    *,
    interval: float | None,
    timeout: float | None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    initial_job: JobResponse | None = None,
) -> JobResponse:
    """Poll a job until it settles, emitting only meaningful changes."""
    return await poll_until_terminal(
        client,
        job_id,
        load=client.jobs.get,
        terminal=_TERMINAL_EXIT_CODES,
        timeout_error=_get_poll_timeout,
        initial=initial_job,
        interval=interval,
        timeout=timeout,
        clock=clock,
        sleep=sleep,
    )


async def watch_job(
    client: Any,
    job_id: uuid.UUID,
    *,
    interval: float | None,
    timeout: float | None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> CommandResult:
    """Watch a job and map its terminal status to the public CLI contract."""
    job = await poll_job(
        client,
        job_id,
        interval=interval,
        timeout=timeout,
        clock=clock,
        sleep=sleep,
    )
    item = job.model_dump(mode="json")
    if job.status is JobStatus.COMPLETED:
        links, warnings = await resolve_dashboard_links(
            client,
            lambda base: {"dashboard": get_job_url(base, job.id)},
            warning=(
                "Could not resolve a dashboard link because the server info "
                "request failed. The job completed."
            ),
        )
        return CommandResult(
            item=item, links=links, warnings=warnings, event="terminal"
        )

    emit_event("terminal", item)
    kind = "remote_failed" if job.status is JobStatus.FAILED else "remote_canceled"
    raise CLIError(
        kind,
        f"Job {job_id} settled as {job.status.value}.",
        details={"job": item},
    )


async def cancel_job(client: Any, job_id: uuid.UUID) -> CommandResult:
    """Request cancellation once without waiting for the job to settle."""
    job = await client.jobs.cancel(job_id)
    item = job.model_dump(mode="json")
    item["cancellation_requested"] = True
    links, warnings = await resolve_dashboard_links(
        client,
        lambda base: {"dashboard": get_job_url(base, job.id)},
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. Cancellation was requested."
        ),
    )
    return CommandResult(
        item=item,
        links=links,
        warnings=warnings,
        next_actions=[f"kitaru job watch {job_id}"],
    )


def _get_poll_timeout(
    job_id: uuid.UUID,
    previous: dict[str, Any] | None,
    diagnostics: dict[str, Any] | None = None,
) -> CLIError:
    """Build the stable local polling-timeout error."""
    return CLIError(
        "timeout",
        f"Timed out waiting for job {job_id}; remote work continues.",
        details={
            **(diagnostics or {}),
            "job_id": str(job_id),
            "last_status": previous["status"] if previous is not None else None,
            "remote_continues": True,
        },
    )
