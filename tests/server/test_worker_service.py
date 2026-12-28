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
"""Tests for worker use cases."""

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from worker_coverage_cases import COVERAGE_CASES, CoverageCase, CoverageIds

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.task import TaskKind
from kitaru.api_models.v1.worker import (
    LabelSelector,
    WorkerClaim,
    WorkerRuntime,
    WorkerScope,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.worker import WorkerFilter
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.services.worker_service import WorkerService
from kitaru.server.domain.account import Account
from kitaru.server.domain.task import AgentTask, AnalysisTask, ImportTask
from kitaru.server.domain.worker import WorkerAccessDenied, WorkerNotFound
from kitaru.server.domain.worker_pool import WorkerPoolNotFound
from kitaru.server.filtering import FilterCondition
from kitaru_test_support import (
    UNSCOPED_WORKER_SCOPE,
    FakeTaskRepository,
    FakeWorkerPoolRepository,
    FakeWorkerRepository,
    create_agent_task,
    create_worker,
    create_worker_pool,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))
RETENTION_SECONDS = 86400
SWEEP_BATCH_LIMIT = 100


class _RecordingAnalytics(ServerAnalytics):
    """Analytics tracker recording track calls instead of buffering them."""

    def __init__(self) -> None:
        """Initialize the tracker."""
        self.tracked: list[tuple[uuid.UUID, str, dict[str, Any]]] = []

    def track(
        self,
        user_id: uuid.UUID,
        event: AnalyticsEvent | str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Record a track call instead of buffering it.

        Args:
            user_id: User id.
            event: Event name.
            properties: Event properties.
        """
        self.tracked.append((user_id, event, properties or {}))


@pytest.fixture
def task_repository() -> FakeTaskRepository:
    """Provide a fake task repository."""
    return FakeTaskRepository()


@pytest.fixture
def repository(task_repository: FakeTaskRepository) -> FakeWorkerRepository:
    """Provide a fake worker repository."""
    return FakeWorkerRepository(tasks=task_repository)


@pytest.fixture
def worker_pool_repository(
    repository: FakeWorkerRepository,
) -> FakeWorkerPoolRepository:
    return FakeWorkerPoolRepository(repository)


@pytest.fixture
def service(
    repository: FakeWorkerRepository,
    worker_pool_repository: FakeWorkerPoolRepository,
) -> WorkerService:
    """Provide a worker service backed by the fake repository."""
    return WorkerService(
        repository=repository,
        liveness_timeout_seconds=60,
        worker_pool_repository=worker_pool_repository,
    )


async def test_register_worker(service: WorkerService) -> None:
    """Register a new worker."""
    worker = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=3,
        metadata={"region": "eu"},
        pool=None,
        actor=ACTOR,
    )
    assert worker.name == "worker-1"
    assert worker.owner_id == ACTOR.account.id
    assert worker.concurrency == 3
    assert worker.metadata == {"region": "eu"}
    assert worker.created is not None
    assert worker.updated is not None


async def test_register_worker_tracks_every_registration(
    repository: FakeWorkerRepository,
) -> None:
    """Track the worker registered event on every registration."""
    analytics = _RecordingAnalytics()
    service = WorkerService(
        repository=repository, liveness_timeout_seconds=60, analytics=analytics
    )

    for _ in range(2):
        await service.register_worker(
            name="worker-1",
            scope=UNSCOPED_WORKER_SCOPE,
            runtime=WorkerRuntime(platform="docker"),
            metadata={},
            actor=ACTOR,
        )

    assert (
        analytics.tracked
        == [
            (
                ACTOR.account.id,
                AnalyticsEvent.WORKER_REGISTERED,
                {"worker_platform": "docker"},
            )
        ]
        * 2
    )


async def test_register_worker_same_name_creates_a_second_worker(
    service: WorkerService,
) -> None:
    """Registering under an existing name creates a separate worker."""
    first = await service.register_worker(
        name="worker-1",
        scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.AGENT)]),
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={"region": "eu"},
        pool=None,
        actor=ACTOR,
    )
    second = await service.register_worker(
        name="worker-1",
        scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.IMPORTER)]),
        runtime=WorkerRuntime(platform="docker"),
        concurrency=1,
        metadata={"region": "us"},
        pool=None,
        actor=ACTOR,
    )
    assert second.id != first.id
    assert (await service.get_worker(first.id, actor=ACTOR)).scope == first.scope
    assert (await service.get_worker(second.id, actor=ACTOR)).scope == second.scope


@pytest.mark.parametrize(
    "case", COVERAGE_CASES, ids=[case.name for case in COVERAGE_CASES]
)
async def test_is_covered_matches_claim_cases(
    service: WorkerService, repository: FakeWorkerRepository, case: CoverageCase
) -> None:
    """is_covered agrees with the shared worker coverage cases."""
    ids = CoverageIds(
        job_id=uuid.uuid4(),
        other_job_id=uuid.uuid4(),
        agent_version_id=uuid.uuid4(),
        agent_version_id_2=uuid.uuid4(),
        plugin_version_id=uuid.uuid4(),
        import_id=uuid.uuid4(),
        session_id=uuid.uuid4(),
    )
    await create_worker(repository, ACTOR.account.id, scope=case.scope(ids))
    assert await service.is_covered([case.task(ids)]) is case.covered


async def test_is_covered_ignores_stale_workers(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """A covering worker outside the liveness window does not count."""
    await create_worker(
        repository,
        ACTOR.account.id,
        scope=UNSCOPED_WORKER_SCOPE,
        last_seen_at=datetime.now(UTC) - timedelta(minutes=5),
    )
    task = AgentTask(job_id=uuid.uuid4(), agent_version_id=uuid.uuid4())
    assert await service.is_covered([task]) is False


async def test_is_covered_without_workers(service: WorkerService) -> None:
    """No live workers means no task is covered."""
    task = AgentTask(job_id=uuid.uuid4(), agent_version_id=uuid.uuid4())
    assert await service.is_covered([task]) is False


async def test_is_covered_requires_every_task(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """One uncovered task among covered ones leaves the job uncovered."""
    await create_worker(
        repository,
        ACTOR.account.id,
        scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.AGENT)]),
    )
    job_id = uuid.uuid4()
    agent_task = AgentTask(job_id=job_id, agent_version_id=uuid.uuid4())
    import_task = ImportTask(job_id=job_id, import_id=uuid.uuid4())
    assert await service.is_covered([agent_task]) is True
    assert await service.is_covered([agent_task, import_task]) is False


async def test_is_covered_without_tasks(service: WorkerService) -> None:
    """A job with nothing to run needs no worker."""
    assert await service.is_covered([]) is True


async def test_is_covered_counts_workers_of_other_accounts(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """A live worker owned by another account still covers the task."""
    other = AuthContext(account=Account(id=uuid.uuid4(), name="bob"))
    await create_worker(repository, other.account.id, scope=UNSCOPED_WORKER_SCOPE)
    task = AgentTask(job_id=uuid.uuid4(), agent_version_id=uuid.uuid4())
    assert await service.is_covered([task]) is True


async def test_register_ephemeral_worker(service: WorkerService) -> None:
    """Register a worker with the ephemeral scope of one job."""
    job_id = uuid.uuid4()
    runtime = WorkerRuntime(platform="bare")
    worker = await service.register_ephemeral_worker(
        job_id=job_id,
        runtime=runtime,
        selectors=[
            LabelSelector(key="kitaru/requires-credentials", values=["langfuse"])
        ],
        trusted=True,
        actor=ACTOR,
    )
    assert worker.name == f"job-{job_id}"
    assert worker.scope == WorkerScope(
        claims=[
            WorkerClaim(kind=TaskKind.IMPORTER),
            WorkerClaim(kind=TaskKind.EVALUATOR),
            WorkerClaim(kind=TaskKind.ANALYZER),
        ],
        selectors=[
            LabelSelector(
                key="kitaru/plugin_namespace", values=["kitaru"], required=True
            ),
            LabelSelector(key="kitaru/requires-credentials", values=["langfuse"]),
        ],
        job_id=job_id,
    )
    assert worker.runtime == runtime
    assert worker.metadata == {"ephemeral": "true"}
    assert worker.owner_id == ACTOR.account.id


async def test_register_untrusted_ephemeral_worker(service: WorkerService) -> None:
    """Register an untrusted worker claiming plugins of any namespace."""
    job_id = uuid.uuid4()
    worker = await service.register_ephemeral_worker(
        job_id, WorkerRuntime(platform="modal"), [], trusted=False, actor=ACTOR
    )
    assert worker.scope.selectors is None
    for labels, covered in [
        ({"kitaru/plugin_namespace": "custom"}, True),
        ({}, True),
        ({"kitaru/plugin_namespace": "kitaru"}, True),
        (
            {
                "kitaru/plugin_namespace": "kitaru",
                "kitaru/requires-credentials": "openai",
            },
            False,
        ),
    ]:
        task = AnalysisTask(
            job_id=job_id,
            plugin_version_id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            import_id=uuid.uuid4(),
            labels=labels,
        )
        assert worker.covers(task) is covered


@pytest.mark.parametrize(
    ("namespace", "same_job", "covered"),
    [
        ("kitaru", True, True),
        ("custom", True, False),
        (None, True, False),
        ("kitaru", False, False),
    ],
)
async def test_ephemeral_analyzer_scope(
    service: WorkerService, namespace: str | None, same_job: bool, covered: bool
) -> None:
    """Only reserved analyzers belonging to this job can use its worker."""
    job_id = uuid.uuid4()
    worker = await service.register_ephemeral_worker(
        job_id, WorkerRuntime(platform="modal"), [], trusted=True, actor=ACTOR
    )
    task = AnalysisTask(
        job_id=job_id if same_job else uuid.uuid4(),
        plugin_version_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        import_id=uuid.uuid4(),
        labels={"kitaru/plugin_namespace": namespace} if namespace else {},
    )
    assert worker.covers(task) is covered


async def test_renew_worker_stamps_last_seen_at(service: WorkerService) -> None:
    """Renewing a worker stamps it as seen."""
    created = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        metadata={},
        actor=ACTOR,
    )
    await service.renew_worker(created.id, actor=ACTOR)
    reloaded = await service.get_worker(created.id, actor=ACTOR)
    assert reloaded.last_seen_at >= created.last_seen_at


async def test_renew_worker_not_found(service: WorkerService) -> None:
    """Renewing an unknown worker raises WorkerNotFound."""
    with pytest.raises(WorkerNotFound):
        await service.renew_worker(uuid.uuid4(), actor=ACTOR)


async def test_renew_worker_of_another_account(service: WorkerService) -> None:
    """Renewing a worker of another account raises WorkerAccessDenied."""
    created = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        metadata={},
        actor=ACTOR,
    )
    other = AuthContext(account=Account(id=uuid.uuid4(), name="bob"))
    with pytest.raises(WorkerAccessDenied):
        await service.renew_worker(created.id, actor=other)


async def test_get_worker(service: WorkerService) -> None:
    """Load a stored worker by id."""
    created = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool=None,
        actor=ACTOR,
    )
    loaded = await service.get_worker(created.id, actor=ACTOR)
    assert loaded == created


async def test_get_worker_not_found(service: WorkerService) -> None:
    """Raise for an unknown worker id."""
    missing_id = uuid.uuid4()
    with pytest.raises(WorkerNotFound, match=f"Worker {missing_id} was not found"):
        await service.get_worker(missing_id, actor=ACTOR)


async def test_list_workers(service: WorkerService) -> None:
    """List workers newest-first with filters."""
    for name in ["worker-1", "worker-2", "worker-3"]:
        await service.register_worker(
            name=name,
            scope=UNSCOPED_WORKER_SCOPE,
            runtime=WorkerRuntime(platform="bare"),
            concurrency=1,
            metadata={},
            pool=None,
            actor=ACTOR,
        )

    workers, next_cursor = await service.list_workers(WorkerFilter(), actor=ACTOR)
    assert next_cursor is None
    assert [worker.name for worker in workers] == ["worker-3", "worker-2", "worker-1"]

    workers, next_cursor = await service.list_workers(
        WorkerFilter(
            expression=FilterCondition(field="name", op=FilterOp.EQ, value="worker-2")
        ),
        actor=ACTOR,
    )
    assert next_cursor is None
    assert workers[0].name == "worker-2"


async def test_list_workers_hides_stale_unless_included(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """Leave workers past the liveness window out unless the filter includes them."""
    now = datetime.now(UTC)
    stale = await create_worker(
        repository,
        ACTOR.account.id,
        name="stale",
        last_seen_at=now - timedelta(hours=1),
    )
    fresh = await create_worker(
        repository, ACTOR.account.id, name="fresh", last_seen_at=now
    )

    workers, next_cursor = await service.list_workers(WorkerFilter(), actor=ACTOR)
    assert next_cursor is None
    assert [worker.id for worker in workers] == [fresh.id]

    workers, _ = await service.list_workers(
        WorkerFilter(include_stale=True), actor=ACTOR
    )
    assert {worker.id for worker in workers} == {stale.id, fresh.id}


async def test_delete_worker(service: WorkerService) -> None:
    """Delete a stored worker."""
    created = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool=None,
        actor=ACTOR,
    )
    await service.delete_worker(created.id, actor=ACTOR)
    with pytest.raises(WorkerNotFound):
        await service.get_worker(created.id, actor=ACTOR)


async def test_delete_worker_not_found(service: WorkerService) -> None:
    """Raise for an unknown worker id."""
    with pytest.raises(WorkerNotFound):
        await service.delete_worker(uuid.uuid4(), actor=ACTOR)


async def test_worker_scope_round_trip(service: WorkerService) -> None:
    """Round-trip a scope carrying selectors and a job pin."""
    scope = WorkerScope(
        claims=[WorkerClaim(kind=TaskKind.AGENT), WorkerClaim(kind=TaskKind.EVALUATOR)],
        selectors=[LabelSelector(key="agent_version", values=["v1", "v2"])],
        job_id=uuid.uuid4(),
    )
    created = await service.register_worker(
        name="worker-1",
        scope=scope,
        runtime=WorkerRuntime(platform="kubernetes", namespace="default"),
        concurrency=1,
        metadata={},
        pool=None,
        actor=ACTOR,
    )
    loaded = await service.get_worker(created.id, actor=ACTOR)
    assert loaded.scope == scope


async def test_is_live_true(service: WorkerService) -> None:
    """Report a recently seen worker as live."""
    created = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool=None,
        actor=ACTOR,
    )
    assert created.is_live(datetime.now(UTC), timeout_seconds=60) is True


async def test_is_live_false(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """Report a worker outside the liveness window as not live."""
    stale = await create_worker(
        repository,
        ACTOR.account.id,
        last_seen_at=datetime.now(UTC) - timedelta(minutes=5),
    )
    assert stale.is_live(datetime.now(UTC), timeout_seconds=60) is False


async def test_register_worker_with_pool_resolves_and_stamps_pool_id(
    service: WorkerService, worker_pool_repository: FakeWorkerPoolRepository
) -> None:
    """Registering with a pool name resolves it and stamps pool_id."""
    pool = await create_worker_pool(
        worker_pool_repository, ACTOR.account.id, name="pool-1"
    )
    worker = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool="pool-1",
        actor=ACTOR,
    )
    assert worker.pool_id == pool.id


async def test_register_worker_unknown_pool(service: WorkerService) -> None:
    """Raise for an unknown pool name."""
    with pytest.raises(WorkerPoolNotFound):
        await service.register_worker(
            name="worker-1",
            scope=UNSCOPED_WORKER_SCOPE,
            runtime=WorkerRuntime(platform="bare"),
            concurrency=1,
            metadata={},
            pool="missing",
            actor=ACTOR,
        )


async def test_same_name_registrations_preserve_independent_pool_memberships(
    service: WorkerService, worker_pool_repository: FakeWorkerPoolRepository
) -> None:
    """The same name can label workers in different pools or no pool."""
    pool_a = await create_worker_pool(
        worker_pool_repository, ACTOR.account.id, name="pool-a"
    )
    pool_b = await create_worker_pool(
        worker_pool_repository, ACTOR.account.id, name="pool-b"
    )
    first = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool="pool-a",
        actor=ACTOR,
    )
    assert first.pool_id == pool_a.id

    moved = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool="pool-b",
        actor=ACTOR,
    )
    assert moved.id != first.id
    assert moved.pool_id == pool_b.id

    unset = await service.register_worker(
        name="worker-1",
        scope=UNSCOPED_WORKER_SCOPE,
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        metadata={},
        pool=None,
        actor=ACTOR,
    )
    assert unset.id not in {first.id, moved.id}
    assert unset.pool_id is None


async def test_prune_dead_workers_deletes_a_stale_unreferenced_worker(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """A stale worker holding no in-flight task is pruned."""
    now = datetime.now(UTC)
    stale = await create_worker(
        repository,
        ACTOR.account.id,
        last_seen_at=now - timedelta(seconds=RETENTION_SECONDS + 1),
    )

    deleted = await service.prune_dead_workers(now)

    assert deleted == 1
    with pytest.raises(WorkerNotFound):
        await repository.get(stale.id)


async def test_prune_dead_workers_keeps_a_worker_with_an_in_flight_task(
    service: WorkerService,
    repository: FakeWorkerRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """A stale worker still claimed by an in-flight task survives the prune."""
    now = datetime.now(UTC)
    stale = await create_worker(
        repository,
        ACTOR.account.id,
        last_seen_at=now - timedelta(seconds=RETENTION_SECONDS + 1),
    )
    task = await create_agent_task(task_repository, uuid.uuid4())
    task.claim(stale.id, now)
    await task_repository.update(task)

    deleted = await service.prune_dead_workers(now)

    assert deleted == 0
    assert await repository.get(stale.id) == stale


async def test_prune_dead_workers_keeps_a_live_worker(
    service: WorkerService, repository: FakeWorkerRepository
) -> None:
    """A worker seen within the retention window survives the prune."""
    now = datetime.now(UTC)
    live = await create_worker(repository, ACTOR.account.id, last_seen_at=now)

    deleted = await service.prune_dead_workers(now)

    assert deleted == 0
    assert await repository.get(live.id) == live
