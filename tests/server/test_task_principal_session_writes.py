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
"""Tests for task-principal write boundaries on sessions, nodes, and evaluations."""

import uuid

import httpx
import pytest

from conftest import local_settings, stub_auth_session
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.adapters.auth.auth_service import AuthService
from kitaru.server.adapters.auth.jwt import TaskSubject
from kitaru.server.adapters.auth.passwords import BcryptPasswordHasher
from kitaru.server.adapters.rest.dependencies import (
    get_auth_service,
    get_auth_session,
    get_evaluation_service,
    get_idempotency_key_repository,
    get_session_node_service,
    get_session_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.application.models.auth import (
    AuthContext,
    GrantKind,
    TaskPrincipal,
)
from kitaru.server.application.models.evaluation import EvaluationCreate
from kitaru.server.application.models.session import SessionCreate, SessionUpdate
from kitaru.server.application.models.session_node import SessionNodeUpsert
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.session_node_service import SessionNodeService
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.domain.account import Account
from kitaru.server.domain.session import SessionAccessDenied
from kitaru.server.domain.task import (
    AgentTask,
    AnalysisTask,
    EvaluationTask,
    ImportTask,
    TaskAttemptMismatch,
    TaskNotRunning,
)
from kitaru_test_support import (
    FakeAccountRepository,
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeApiKeyRepository,
    FakeEvaluationRepository,
    FakeIdempotencyKeyRepository,
    FakeImportRepository,
    FakeReplayRepository,
    FakeSessionNodeRepository,
    FakeSessionRepository,
    FakeTaskRepository,
    build_payload_store,
    create_session,
)


def _task_actor(
    task_id: uuid.UUID,
    *,
    attempt: int = 1,
    grants: dict[GrantKind, frozenset[uuid.UUID]] | None = None,
) -> AuthContext:
    """Build an auth context for a task principal."""
    return AuthContext(
        account=Account(id=uuid.uuid4(), name="job-owner"),
        principal=TaskPrincipal(
            task_id=task_id,
            attempt=attempt,
            worker_id=uuid.uuid4(),
            job_id=uuid.uuid4(),
            grants=grants or {},
        ),
    )


def _node_upsert() -> SessionNodeUpsert:
    """Build a minimal node upsert."""
    return SessionNodeUpsert(
        external_id="n0",
        node_type=NodeType.LLM_CALL,
        name="call",
        status=NodeStatus.COMPLETED,
    )


async def test_update_session_allows_running_owner_and_denies_others() -> None:
    """Allow a running task to update its own session and deny unowned/input ones."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=build_payload_store().store,
    )
    owner_task = await tasks.create(
        AgentTask(
            job_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    other_task = await tasks.create(
        AgentTask(
            job_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    session = await create_session(
        sessions, uuid.uuid4(), uuid.uuid4(), task_id=owner_task.id
    )
    updated = await service.update_session(
        session.id, SessionUpdate(name="renamed"), actor=_task_actor(owner_task.id)
    )
    assert updated.name == "renamed"

    with pytest.raises(SessionAccessDenied):
        await service.update_session(
            session.id, SessionUpdate(name="x"), actor=_task_actor(other_task.id)
        )
    with pytest.raises(SessionAccessDenied):
        await service.update_session(
            session.id,
            SessionUpdate(name="x"),
            actor=_task_actor(
                other_task.id, grants={GrantKind.SESSION: frozenset({session.id})}
            ),
        )


@pytest.mark.parametrize("task_kind", ["evaluator", "analyzer"])
async def test_create_session_denies_evaluator_and_analyzer_tasks(
    task_kind: str,
) -> None:
    """Reject evaluator and analyzer tasks attempting to create sessions."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=build_payload_store().store,
    )
    task = (
        EvaluationTask(
            job_id=uuid.uuid4(),
            plugin_version_id=uuid.uuid4(),
            input_session_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
        if task_kind == "evaluator"
        else AnalysisTask(
            job_id=uuid.uuid4(),
            plugin_version_id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            import_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    await tasks.create(task)
    with pytest.raises(SessionAccessDenied):
        await service.create_session(
            SessionCreate(agent_id=uuid.uuid4(), origin=SessionOrigin.RECORDED),
            actor=_task_actor(task.id),
        )


@pytest.mark.parametrize(
    "task_status",
    [
        TaskStatus.PENDING,
        TaskStatus.CLAIMED,
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELED,
    ],
)
async def test_update_session_rejects_non_running_task_principal(
    task_status: TaskStatus,
) -> None:
    """Reject session updates when the owning task is not running."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=build_payload_store().store,
    )
    task = await tasks.create(
        AgentTask(
            job_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
            status=task_status,
            attempt=1,
        )
    )
    session = await create_session(
        sessions, uuid.uuid4(), uuid.uuid4(), task_id=task.id
    )
    with pytest.raises(TaskNotRunning):
        await service.update_session(
            session.id, SessionUpdate(name="renamed"), actor=_task_actor(task.id)
        )


async def test_update_session_rejects_stale_attempt_task_principal() -> None:
    """Reject session updates from a superseded task attempt."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=build_payload_store().store,
    )
    task = await tasks.create(
        AgentTask(
            job_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=2,
        )
    )
    session = await create_session(
        sessions, uuid.uuid4(), uuid.uuid4(), task_id=task.id
    )
    with pytest.raises(TaskAttemptMismatch):
        await service.update_session(
            session.id,
            SessionUpdate(name="renamed"),
            actor=_task_actor(task.id, attempt=1),
        )


@pytest.mark.parametrize(
    "task_status",
    [
        TaskStatus.PENDING,
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELED,
    ],
)
async def test_ingest_nodes_rejects_non_running_import_task_principal(
    task_status: TaskStatus,
) -> None:
    """Reject node ingestion from an import task that is requeued or terminal."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionNodeService(
        repository=FakeSessionNodeRepository(),
        session_repository=sessions,
        task_repository=tasks,
        payload_store=build_payload_store().store,
    )
    task = await tasks.create(
        ImportTask(
            job_id=uuid.uuid4(),
            import_id=uuid.uuid4(),
            status=task_status,
            attempt=1,
        )
    )
    session = await create_session(
        sessions,
        uuid.uuid4(),
        agent_id=uuid.uuid4(),
        origin=SessionOrigin.IMPORTED,
        task_id=task.id,
        status=SessionStatus.COMPLETED,
    )
    with pytest.raises(TaskNotRunning):
        await service.ingest_nodes(
            session.id, [_node_upsert()], actor=_task_actor(task.id)
        )


async def test_ingest_nodes_rejects_stale_attempt_task_principal() -> None:
    """Reject node ingestion from a superseded task attempt."""
    tasks = FakeTaskRepository()
    sessions = FakeSessionRepository()
    service = SessionNodeService(
        repository=FakeSessionNodeRepository(),
        session_repository=sessions,
        task_repository=tasks,
        payload_store=build_payload_store().store,
    )
    task = await tasks.create(
        AgentTask(
            job_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=2,
        )
    )
    session = await create_session(
        sessions,
        uuid.uuid4(),
        agent_id=uuid.uuid4(),
        task_id=task.id,
        status=SessionStatus.IN_PROGRESS,
    )
    with pytest.raises(TaskAttemptMismatch):
        await service.ingest_nodes(
            session.id, [_node_upsert()], actor=_task_actor(task.id, attempt=1)
        )


async def test_http_endpoints_enforce_task_principal_write_boundaries() -> None:
    """Observe 403 for forbidden task kinds/grants and 409 for terminal tasks."""
    account = Account(id=uuid.uuid4(), name="owner")
    accounts = FakeAccountRepository()
    await accounts.create(account)
    settings = local_settings()
    auth_service = AuthService(
        settings=settings,
        account_repository=accounts,
        api_key_repository=FakeApiKeyRepository(),
        password_hasher=BcryptPasswordHasher(),
    )
    sessions = FakeSessionRepository()
    nodes = FakeSessionNodeRepository()
    evaluations = FakeEvaluationRepository()
    tasks = FakeTaskRepository()
    payload_store = build_payload_store().store

    app = create_app(settings)
    app.dependency_overrides[get_session_service] = lambda: SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=payload_store,
    )
    app.dependency_overrides[get_session_node_service] = lambda: SessionNodeService(
        repository=nodes,
        session_repository=sessions,
        task_repository=tasks,
        payload_store=payload_store,
    )
    app.dependency_overrides[get_evaluation_service] = lambda: EvaluationService(
        repository=evaluations,
        session_repository=sessions,
        task_repository=tasks,
    )
    app.dependency_overrides[get_auth_service] = lambda: auth_service
    app.dependency_overrides[get_idempotency_key_repository] = lambda: (
        FakeIdempotencyKeyRepository()
    )
    app.dependency_overrides[get_auth_session] = stub_auth_session

    def _mint(
        task_id: uuid.UUID,
        grants: dict[GrantKind, frozenset[uuid.UUID]] | None = None,
    ) -> dict[str, str]:
        token = auth_service.issue_task_token(
            TaskSubject(
                task_id=task_id,
                attempt=1,
                worker_id=uuid.uuid4(),
                account_id=account.id,
                job_id=uuid.uuid4(),
                grants=grants or {},
            ),
            timeout_seconds=3600,
        ).token
        return {"Authorization": f"Bearer {token}"}

    import_id = uuid.uuid4()
    eval_task = await tasks.create(
        EvaluationTask(
            job_id=uuid.uuid4(),
            plugin_version_id=uuid.uuid4(),
            input_session_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    done_import_task = await tasks.create(
        ImportTask(
            job_id=uuid.uuid4(),
            import_id=import_id,
            status=TaskStatus.COMPLETED,
            attempt=1,
        )
    )
    analysis_task = await tasks.create(
        AnalysisTask(
            job_id=uuid.uuid4(),
            plugin_version_id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            import_id=import_id,
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    imported_session = await create_session(
        sessions,
        account.id,
        agent_id=uuid.uuid4(),
        origin=SessionOrigin.IMPORTED,
        import_id=import_id,
        task_id=done_import_task.id,
        status=SessionStatus.COMPLETED,
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Running evaluator task cannot create sessions (403)
        create_resp = await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": str(uuid.uuid4()),
                "origin": "recorded",
                "inputs": None,
                "outputs": None,
            },
            headers=_mint(eval_task.id),
        )
        assert create_resp.status_code == 403

        # 2. Completed import task cannot ingest nodes or post evaluations (409)
        done_headers = _mint(done_import_task.id)
        node_resp = await client.post(
            f"/api/v1/sessions/{imported_session.id}/nodes",
            json={
                "nodes": [
                    {
                        "external_id": "n0",
                        "node_type": "llm_call",
                        "name": "call",
                        "status": "completed",
                        "inputs": None,
                        "outputs": None,
                        "attributes": None,
                    }
                ]
            },
            headers=done_headers,
        )
        assert node_resp.status_code == 409
        assert "not running" in node_resp.json()["detail"]

        eval_done_resp = await client.post(
            f"/api/v1/sessions/{imported_session.id}/evaluations",
            json={"evaluations": [{"name": "stale", "score": 1.0}]},
            headers=done_headers,
        )
        assert eval_done_resp.status_code == 409
        assert "not running" in eval_done_resp.json()["detail"]

        # 3. Running analysis task with import read grant cannot post evaluations (403)
        eval_analysis_resp = await client.post(
            f"/api/v1/sessions/{imported_session.id}/evaluations",
            json={"evaluations": [{"name": "forged", "score": 1.0}]},
            headers=_mint(
                analysis_task.id,
                grants={GrantKind.IMPORT: frozenset({import_id})},
            ),
        )
        assert eval_analysis_resp.status_code == 403

        # 4. Running task cannot update or ingest nodes into an unowned session (403)
        other_session = await create_session(
            sessions,
            account.id,
            agent_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            status=SessionStatus.IN_PROGRESS,
        )
        other_headers = _mint(analysis_task.id)
        patch_resp = await client.patch(
            f"/api/v1/sessions/{other_session.id}",
            json={"name": "renamed"},
            headers=other_headers,
        )
        assert patch_resp.status_code == 403
        unowned_node_resp = await client.post(
            f"/api/v1/sessions/{other_session.id}/nodes",
            json={
                "nodes": [
                    {
                        "external_id": "n0",
                        "node_type": "llm_call",
                        "name": "call",
                        "status": "completed",
                        "inputs": None,
                        "outputs": None,
                        "attributes": None,
                    }
                ]
            },
            headers=other_headers,
        )
        assert unowned_node_resp.status_code == 403


async def test_legacy_analysis_task_session_link_cannot_write_or_evaluate() -> None:
    """A pre-existing session linked to an analysis task still denies writes."""
    sessions = FakeSessionRepository()
    nodes = FakeSessionNodeRepository()
    evaluations = FakeEvaluationRepository()
    tasks = FakeTaskRepository()
    payload_store = build_payload_store().store
    session_service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=payload_store,
    )
    node_service = SessionNodeService(
        repository=nodes,
        session_repository=sessions,
        task_repository=tasks,
        payload_store=payload_store,
    )
    evaluation_service = EvaluationService(
        repository=evaluations,
        session_repository=sessions,
        task_repository=tasks,
    )
    analysis_task = await tasks.create(
        AnalysisTask(
            job_id=uuid.uuid4(),
            plugin_version_id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            import_id=uuid.uuid4(),
            status=TaskStatus.RUNNING,
            attempt=1,
        )
    )
    owner_id = uuid.uuid4()
    in_progress = await create_session(
        sessions,
        owner_id,
        agent_id=uuid.uuid4(),
        task_id=analysis_task.id,
        status=SessionStatus.IN_PROGRESS,
    )
    completed = await create_session(
        sessions,
        owner_id,
        agent_id=uuid.uuid4(),
        task_id=analysis_task.id,
        status=SessionStatus.COMPLETED,
    )
    actor = _task_actor(analysis_task.id)

    with pytest.raises(SessionAccessDenied):
        await session_service.update_session(
            in_progress.id, SessionUpdate(name="renamed"), actor=actor
        )
    with pytest.raises(SessionAccessDenied):
        await node_service.ingest_nodes(in_progress.id, [_node_upsert()], actor=actor)
    with pytest.raises(SessionAccessDenied):
        await evaluation_service.create_evaluations(
            completed.id,
            [
                EvaluationCreate(
                    name="forged",
                    data_type=EvaluationDataType.FLOAT,
                    score=1.0,
                )
            ],
            actor=actor,
        )
