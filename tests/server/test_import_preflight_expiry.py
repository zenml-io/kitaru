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
"""Tests for failing import preflights no worker claims in time."""

import uuid
from datetime import UTC, datetime

import pytest

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightFailureReason,
    ImportPreflightStatus,
)
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.adapters.rest.mapping.import_preflights import (
    import_preflight_to_response,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.import_preflight_service import (
    ImportPreflightService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.import_preflight import UNCLAIMED_PREFLIGHT_ERROR
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import (
    IllegalTaskStatusTransition,
    ImportPreflightTask,
)
from kitaru_test_support import (
    UNSCOPED_WORKER_SCOPE,
    JobAndTaskServices,
    build_job_and_task_services,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job and task repositories."""
    return build_job_and_task_services()


def _service(services: JobAndTaskServices, timeout: int) -> ImportPreflightService:
    """Build a preflight service over the fakes with a claim timeout."""
    return ImportPreflightService(
        services.jobs,
        services.tasks,
        services.agents,
        services.plugins,
        services.connections,
        services.transitions,
        timeout,
    )


async def _preflight(services: JobAndTaskServices) -> ImportPreflightTask:
    """Store a pending preflight job and task."""
    job = await services.jobs.create(
        Job(owner_id=ACCOUNT.id, kind=JobKind.IMPORT_PREFLIGHT)
    )
    task = await services.tasks.create(
        ImportPreflightTask(
            job_id=job.id,
            plugin_version_id=uuid.uuid4(),
            query={"trace_ids": ["trace1"]},
        )
    )
    assert isinstance(task, ImportPreflightTask)
    return task


async def test_read_after_the_deadline_fails_the_preflight(
    services: JobAndTaskServices,
) -> None:
    """A preflight still pending past the deadline fails with the no-worker reason."""
    task = await _preflight(services)

    expired = await _service(services, 0).get_preflight(task.id, ACTOR)

    assert expired.status is TaskStatus.TIMED_OUT
    assert expired.error == UNCLAIMED_PREFLIGHT_ERROR
    assert expired.ended_at is not None
    job = await services.jobs.get(task.job_id)
    assert job.status is JobStatus.FAILED
    assert job.error == UNCLAIMED_PREFLIGHT_ERROR
    response = import_preflight_to_response(expired)
    assert response.status is ImportPreflightStatus.FAILED
    assert response.failure_reason is ImportPreflightFailureReason.NO_WORKER
    assert response.error == UNCLAIMED_PREFLIGHT_ERROR
    reread = await _service(services, 0).get_preflight(task.id, ACTOR)
    assert reread == expired


async def test_read_before_the_deadline_leaves_the_preflight_pending(
    services: JobAndTaskServices,
) -> None:
    """A preflight younger than the deadline keeps waiting for a worker."""
    task = await _preflight(services)

    read = await _service(services, 3600).get_preflight(task.id, ACTOR)

    assert read.status is TaskStatus.PENDING
    assert (await services.jobs.get(task.job_id)).status is JobStatus.PENDING
    response = import_preflight_to_response(read)
    assert response.status is ImportPreflightStatus.PENDING
    assert response.failure_reason is None


async def test_late_worker_cannot_claim_an_expired_preflight(
    services: JobAndTaskServices,
) -> None:
    """A worker polling after the expiry finds nothing to claim."""
    task = await _preflight(services)
    await _service(services, 0).get_preflight(task.id, ACTOR)

    claimed = await services.tasks.claim_pending(
        UNSCOPED_WORKER_SCOPE, uuid.uuid4(), 10, datetime.now(UTC)
    )

    assert claimed == []
    assert (await services.tasks.get(task.id)).status is TaskStatus.TIMED_OUT


async def test_claimed_preflight_is_not_expired(services: JobAndTaskServices) -> None:
    """A preflight a worker claimed before the read keeps running past the deadline."""
    task = await _preflight(services)
    [claimed] = await services.tasks.claim_pending(
        UNSCOPED_WORKER_SCOPE, uuid.uuid4(), 10, datetime.now(UTC)
    )
    assert claimed.id == task.id

    read = await _service(services, 0).get_preflight(task.id, ACTOR)

    assert read.status is TaskStatus.CLAIMED
    assert read.error is None
    response = import_preflight_to_response(read)
    assert response.status is ImportPreflightStatus.RUNNING
    assert response.failure_reason is None


def test_running_timeout_is_not_reported_as_no_worker() -> None:
    """Only a preflight that never started carries the no-worker reason."""
    task = ImportPreflightTask(
        job_id=uuid.uuid4(),
        plugin_version_id=uuid.uuid4(),
        query={},
        status=TaskStatus.RUNNING,
        started_at=datetime.now(UTC),
    )
    task.time_out(error="slow", now=datetime.now(UTC))
    assert not task.expired_unclaimed


def test_expire_unclaimed_requires_a_pending_task() -> None:
    """Expiry refuses a preflight a worker already holds."""
    task = ImportPreflightTask(
        job_id=uuid.uuid4(),
        plugin_version_id=uuid.uuid4(),
        query={},
        status=TaskStatus.CLAIMED,
    )
    with pytest.raises(IllegalTaskStatusTransition):
        task.expire_unclaimed(error=UNCLAIMED_PREFLIGHT_ERROR, now=datetime.now(UTC))
