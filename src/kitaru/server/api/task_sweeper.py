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
"""Background stale-task, cancel-propagation, and dead-worker sweep loop."""

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TypeVar

from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from kitaru.analytics.client import AnalyticsClient
from kitaru.server.adapters.db.errors import is_lock_not_available
from kitaru.server.adapters.rest.dependencies import (
    get_idempotency_key_repository,
    get_job_service,
    get_server_analytics,
    get_task_service,
    get_worker_service,
)
from kitaru.server.api.config import APISettings
from kitaru.server.application.services.job_service import JobService
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.services.task_service import TaskService
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.job import pending_timeout_error

logger = logging.getLogger(__name__)

S = TypeVar("S")
T = TypeVar("T")
ServiceBuilder = Callable[[AsyncSession, AsyncEngine, APISettings, ServerAnalytics], S]

# Bound on the batches one tick drains, so a large backlog cannot keep a tick
# running past the next interval.
_IDEMPOTENCY_KEY_SWEEP_MAX_BATCHES = 100


async def _run_transaction(
    database: DatabaseService,
    body: Callable[[AsyncSession], Awaitable[T]],
    label: str,
) -> T | None:
    """Run a body in its own transaction and commit it.

    A failure rolls the body back and leaves the remaining sweep work to run.

    Args:
        database: Database service the body opens a session against.
        body: Work to run against the session.
        label: Name of the work for the failure log.

    Returns:
        Result of the body, or ``None`` when it failed.
    """
    result: T | None = None
    async for session in database.get_async_session():
        try:
            result = await body(session)
            await session.commit()
        except Exception as exc:
            await session.rollback()
            if isinstance(exc, DBAPIError) and is_lock_not_available(exc):
                logger.debug("Sweep unit %s skipped a contended row.", label)
            else:
                logger.warning("Sweep unit %s failed: %s", label, exc)
    return result


async def _run_unit(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
    build: ServiceBuilder[S],
    unit: Callable[[S], Awaitable[None]],
    label: str,
) -> None:
    """Run one sweep unit in its own transaction and commit it.

    Builds the service the same way a request does, so a settlement the unit
    applies dispatches through the same event subscribers.

    Args:
        database: Database service the unit opens a session against.
        settings: API settings for this process.
        analytics: Analytics client for this process.
        build: Service factory the unit runs against.
        unit: Work to run against the service.
        label: Name of the unit for the failure log.
    """

    async def body(session: AsyncSession) -> None:
        tracker = get_server_analytics(session, analytics)
        await unit(build(session, database.engine, settings, tracker))

    await _run_transaction(database, body, label)


async def _sweep_idempotency_keys(
    database: DatabaseService,
    settings: APISettings,
    now: datetime,
) -> None:
    """Delete expired idempotency keys, one batch per transaction.

    Batches run until one comes back short, or the per-tick batch bound is hit.

    Args:
        database: Database service the sweep opens sessions against.
        settings: API settings for this process.
        now: Current time.
    """
    cutoff = now - timedelta(seconds=settings.IDEMPOTENCY_KEY_RETENTION_SECONDS)
    limit = settings.TASK_SWEEP_BATCH_LIMIT

    async def body(session: AsyncSession) -> int:
        deleted = await get_idempotency_key_repository(
            session, settings
        ).delete_expired(cutoff=cutoff, limit=limit)
        if deleted > 0:
            logger.debug("Sweep deleted %d expired idempotency keys.", deleted)
        return deleted

    for _ in range(_IDEMPOTENCY_KEY_SWEEP_MAX_BATCHES):
        deleted = await _run_transaction(database, body, "idempotency key retention")
        if deleted is None or deleted < limit:
            break


async def _run_worker_unit(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
    now: datetime,
) -> None:
    """Prune dead workers in their own transaction.

    Args:
        database: Database service the unit opens a session against.
        settings: API settings for this process.
        analytics: Analytics client for this process.
        now: Current time.
    """

    async def body(session: AsyncSession) -> int:
        tracker = get_server_analytics(session, analytics)
        return await get_worker_service(session, settings, tracker).prune_dead_workers(
            now
        )

    await _run_transaction(database, body, "dead worker prune")


async def _read_candidates(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
    now: datetime,
    pending_cutoff: datetime,
) -> tuple[list[uuid.UUID], list[uuid.UUID], list[uuid.UUID]]:
    """Read the stale task ids, the canceling job ids, and the expired pending job ids.

    Takes no lock.

    Args:
        database: Database service the read opens a session against.
        settings: API settings for this process.
        analytics: Analytics client for this process.
        now: Current time.
        pending_cutoff: Bound a pending job's creation must be older than.

    Returns:
        Stale task ids, job ids owing a cancel propagation, and pending job
        ids the timeout has expired.
    """
    async for session in database.get_async_session():
        try:
            tracker = get_server_analytics(session, analytics)
            tasks = get_task_service(session, database.engine, settings, tracker)
            jobs = get_job_service(session, database.engine, settings, tracker)
            task_ids = await tasks.list_stale_task_ids(now)
            job_ids = await tasks.list_unpropagated_cancel_job_ids()
            expired_pending_job_ids = await jobs.list_expired_pending_job_ids(
                pending_cutoff
            )
            return task_ids, job_ids, expired_pending_job_ids
        finally:
            await session.rollback()
    return [], [], []


async def sweep_once(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
) -> None:
    """Propagate cancels, expire unclaimed jobs, and rescue stale tasks per item.

    Each unit runs in its own transaction. A candidate another replica
    already holds is skipped and picked up on a later tick. A failing unit
    logs and leaves the remaining units to run.

    Args:
        database: Database service the sweep opens sessions against.
        settings: API settings for this process.
        analytics: Analytics client for this process.
    """
    now = datetime.now(UTC)
    pending_cutoff = now - timedelta(seconds=settings.JOB_PENDING_TIMEOUT_SECONDS)
    pending_error = pending_timeout_error(settings.JOB_PENDING_TIMEOUT_SECONDS)
    task_ids, job_ids, expired_pending_job_ids = await _read_candidates(
        database, settings, analytics, now, pending_cutoff
    )
    # Propagate first. The rescue chooses between canceling and requeuing by
    # reading the task's own cancel_requested_at, so a stale task of a
    # canceling job whose stamp has not landed yet is requeued instead of
    # canceled, burning a retry attempt and leaving a window for a worker to
    # claim it.
    for job_id in job_ids:
        await _run_unit(
            database,
            settings,
            analytics,
            get_task_service,
            partial(TaskService.propagate_job_cancel, job_id=job_id),
            f"cancel propagation for job {job_id}",
        )
    for job_id in expired_pending_job_ids:
        await _run_unit(
            database,
            settings,
            analytics,
            get_job_service,
            partial(
                JobService.expire_pending_job,
                job_id=job_id,
                cutoff=pending_cutoff,
                error=pending_error,
                now=now,
            ),
            f"pending timeout for job {job_id}",
        )
    for task_id in task_ids:
        await _run_unit(
            database,
            settings,
            analytics,
            get_task_service,
            partial(TaskService.sweep_stale_task, task_id=task_id, now=now),
            f"stale task {task_id}",
        )
    await _sweep_idempotency_keys(database, settings, now)
    await _run_worker_unit(database, settings, analytics, now)


async def _run_sweep_loop(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
    interval_seconds: int,
) -> None:
    """Run sweep_once on a fixed interval, logging and continuing on failure.

    Args:
        database: Database service the sweep opens sessions against.
        settings: API settings for this process.
        analytics: Analytics client for this process.
        interval_seconds: Delay between sweeps.
    """
    while True:
        try:
            await sweep_once(database, settings, analytics)
        except Exception as exc:
            logger.warning("Stale task sweep tick failed: %s", exc)
        await asyncio.sleep(interval_seconds)


def _log_sweeper_exit(task: asyncio.Task[None]) -> None:
    """Log a sweep loop that stopped running.

    Args:
        task: Finished sweep task.
    """
    if task.cancelled():
        return
    exception = task.exception()
    if exception is None:
        logger.error("Stale task sweep loop exited without an error.")
    else:
        logger.error("Stale task sweep loop died: %s", exception, exc_info=exception)


def start_task_sweeper(
    database: DatabaseService,
    settings: APISettings,
    analytics: AnalyticsClient,
) -> asyncio.Task[None] | None:
    """Start the background sweep loop unless it is disabled.

    Args:
        database: Database service the sweep opens sessions against.
        settings: API settings for this process.
        analytics: Analytics client for this process.

    Returns:
        Running sweep task, or ``None`` when the interval setting is zero.
    """
    if settings.TASK_SWEEP_INTERVAL_SECONDS <= 0:
        return None
    task = asyncio.create_task(
        _run_sweep_loop(
            database, settings, analytics, settings.TASK_SWEEP_INTERVAL_SECONDS
        )
    )
    task.add_done_callback(_log_sweeper_exit)
    return task


async def stop_task_sweeper(task: asyncio.Task[None] | None) -> None:
    """Cancel the background sweep task and wait for it to finish.

    Args:
        task: Running sweep task, or ``None`` when the sweeper was disabled.
    """
    if task is None:
        return
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
