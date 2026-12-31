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
"""Tests for pool-aware claims and gracefully released task claims."""

import uuid
from datetime import UTC, datetime

import pytest
from test_task_service import (
    ACTOR,
    _claimable_agent_task,
    _claimable_import_task,
    _pending_job,
)

from kitaru.api_models.v1.task import (
    TaskKind,
    TaskStatus,
)
from kitaru.api_models.v1.worker import (
    WorkerClaim,
    WorkerScope,
)
from kitaru.server.application.models.task import TaskUpdate
from kitaru.server.domain.task import (
    AgentTask,
    IllegalTaskStatusTransition,
    TaskAttemptMismatch,
)
from kitaru_test_support import (
    JobAndTaskServices,
    build_job_and_task_services,
    build_task_actor,
    build_worker_actor,
    create_agent_task,
    create_session,
    create_worker,
    create_worker_pool,
)


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job and task services."""
    return build_job_and_task_services()


async def test_claim_uses_the_pool_scope_not_the_workers_stored_scope(
    services: JobAndTaskServices,
) -> None:
    """A worker joined to a pool claims by the pool's scope, not its own."""
    job_id = await _pending_job(services)
    import_task = await _claimable_import_task(services, job_id)
    await _claimable_agent_task(services, job_id)
    pool = await create_worker_pool(
        services.worker_pools,
        ACTOR.account.id,
        scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.IMPORTER)]),
    )
    worker = await create_worker(services.workers, ACTOR.account.id, pool_id=pool.id)

    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    assert [item.task.id for item in claimed] == [import_task.id]


async def test_claim_pool_scope_update_retargets_without_reregistration(
    services: JobAndTaskServices,
) -> None:
    """Updating a pool's scope retargets the next claim without re-registering."""
    job_id = await _pending_job(services)
    agent_task = await _claimable_agent_task(services, job_id)
    import_task = await _claimable_import_task(services, job_id)
    pool = await create_worker_pool(
        services.worker_pools,
        ACTOR.account.id,
        scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.AGENT)]),
    )
    worker = await create_worker(services.workers, ACTOR.account.id, pool_id=pool.id)

    first_claim = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    assert [item.task.id for item in first_claim] == [agent_task.id]

    pool.update_scope(WorkerScope(claims=[WorkerClaim(kind=TaskKind.IMPORTER)]))
    await services.worker_pools.update(pool)

    second_claim = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    assert [item.task.id for item in second_claim] == [import_task.id]


async def test_update_task_release_requeues_a_claimed_task_for_a_later_claim(
    services: JobAndTaskServices,
) -> None:
    """A released claimed task requeues and the next claim picks it up."""
    job_id = await _pending_job(services)
    released = await _claimable_agent_task(services, job_id)
    worker = await create_worker(services.workers, ACTOR.account.id, name="releasing")
    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    assert len(claimed) == 1

    updated = await services.task_service.update_task(
        released.id,
        TaskUpdate(status=TaskStatus.PENDING),
        actor=build_task_actor(ACTOR.account, released.id, 1, worker.id),
    )
    assert updated.status is TaskStatus.PENDING
    assert updated.worker_id is None
    assert updated.attempt == 1

    other_worker = await create_worker(services.workers, ACTOR.account.id, name="other")
    reclaimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, other_worker.id)
    )
    assert len(reclaimed) == 1
    assert reclaimed[0].task.id == released.id
    assert reclaimed[0].task.attempt == 2
    assert reclaimed[0].task.worker_id == other_worker.id


async def test_update_task_release_unlinks_the_result_session(
    services: JobAndTaskServices,
) -> None:
    """Releasing a claimed agent task frees its result session slot."""
    job_id = await _pending_job(services)
    task = await _claimable_agent_task(services, job_id)
    worker = await create_worker(services.workers, ACTOR.account.id)
    await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    session = await create_session(
        services.sessions, ACTOR.account.id, agent_id=uuid.uuid4(), task_id=task.id
    )

    await services.task_service.update_task(
        task.id,
        TaskUpdate(status=TaskStatus.PENDING),
        actor=build_task_actor(ACTOR.account, task.id, 1, worker.id),
    )

    reloaded_task = await services.tasks.get(task.id)
    assert isinstance(reloaded_task, AgentTask)
    assert reloaded_task.status is TaskStatus.PENDING
    reloaded_session = await services.sessions.get(session.id, include_payloads=False)
    assert reloaded_session.task_id is None


async def test_update_task_release_with_cancel_requested_settles_canceled(
    services: JobAndTaskServices,
) -> None:
    """Releasing a task with a pending cancel request settles canceled, not requeued."""
    job_id = await _pending_job(services)
    task = await _claimable_agent_task(services, job_id)
    worker = await create_worker(services.workers, ACTOR.account.id)
    await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    stored = await services.tasks.get(task.id)
    stored.cancel_requested_at = datetime.now(UTC)
    await services.tasks.update(stored)

    updated = await services.task_service.update_task(
        task.id,
        TaskUpdate(status=TaskStatus.PENDING),
        actor=build_task_actor(ACTOR.account, task.id, 1, worker.id),
    )
    assert updated.status is TaskStatus.CANCELED


async def test_update_task_release_attempt_fencing(
    services: JobAndTaskServices,
) -> None:
    """A release fenced by a stale attempt conflicts."""
    job_id = await _pending_job(services)
    await _claimable_agent_task(services, job_id)
    worker = await create_worker(services.workers, ACTOR.account.id)
    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    task_id = claimed[0].task.id

    with pytest.raises(TaskAttemptMismatch):
        await services.task_service.update_task(
            task_id,
            TaskUpdate(status=TaskStatus.PENDING),
            actor=build_task_actor(ACTOR.account, task_id, 0, worker.id),
        )


async def test_update_task_release_on_a_pending_task_is_illegal(
    services: JobAndTaskServices,
) -> None:
    """Releasing a task that was never claimed is an illegal transition."""
    job_id = await _pending_job(services)
    task = await create_agent_task(services.tasks, job_id)

    with pytest.raises(IllegalTaskStatusTransition):
        await services.task_service.update_task(
            task.id,
            TaskUpdate(status=TaskStatus.PENDING),
            actor=build_task_actor(ACTOR.account, task.id, 0, uuid.uuid4()),
        )
