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
"""Round-trip tests for the synchronous user-facing Kitaru client."""

import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from kitaru.api_models.v1.agent import (
    AgentCreateRequest,
    AgentListParams,
    AgentResponse,
)
from kitaru.api_models.v1.agent_version import (
    AgentCapabilities,
    AgentVersionCreateRequest,
    AgentVersionResponse,
    RunSpec,
)
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.plugin import EvaluatorConfig
from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayResponse,
    ReplayStatus,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import AgentRegistrationError, NotFoundError
from kitaru.client.sync_client import KitaruSyncClient


def _agent_response(**overrides: Any) -> AgentResponse:
    """Build an agent response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "owner_id": uuid.uuid4(),
        "created": now,
        "updated": now,
        "name": "assistant",
        "description": None,
        "latest_version": 1,
    }
    values.update(overrides)
    return AgentResponse(**values)


def _agent_version_response(**overrides: Any) -> AgentVersionResponse:
    """Build an agent version response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "owner_id": uuid.uuid4(),
        "created": now,
        "updated": now,
        "agent_id": uuid.uuid4(),
        "version": 1,
        "display_version": None,
        "description": None,
        "run_spec": RunSpec(command="python agent.py"),
        "capabilities": AgentCapabilities(),
    }
    values.update(overrides)
    return AgentVersionResponse(**values)


def _replay_response(**overrides: Any) -> ReplayResponse:
    """Build a replay response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "job_id": uuid.uuid4(),
        "experiment_run_id": None,
        "baseline_session_id": uuid.uuid4(),
        "result_session_id": None,
        "override": None,
        "tool_policy": {"default": {"type": "passthrough"}, "tools": {}},
        "evaluators": [{"evaluator": "accuracy", "version": 1, "params": {}}],
        "evaluate_baselines": False,
        "baseline_evaluation_mode": BaselineEvaluationMode.NONE,
        "status": ReplayStatus.PENDING,
        "error": None,
        "created": now,
        "updated": now,
    }
    values.update(overrides)
    return ReplayResponse(**values)


@pytest.fixture
def mock_client() -> Iterator[tuple[KitaruAPIClient, KitaruSyncClient]]:
    """Provide a KitaruSyncClient over a bare, unrouted API client for mocking."""
    api_client = KitaruAPIClient(base_url="http://test", api_key="k")
    client = KitaruSyncClient(api_client=api_client)
    yield api_client, client
    client.close()


def test_context_manager_returns_self_and_closes_the_loop() -> None:
    """Enter the context manager and stop the event loop thread on exit."""
    api_client = KitaruAPIClient(base_url="http://test", api_key="k")
    with KitaruSyncClient(api_client=api_client) as client:
        assert client.api is api_client
    assert client._loop.is_closed()


def test_get_agent_by_name(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Get an agent by its exact name."""
    api_client, client = mock_client
    agent = _agent_response(name="assistant")
    api_client.agents.list = AsyncMock(
        return_value=Page(items=[agent], next_cursor=None)
    )

    loaded = client.get_agent("assistant")

    assert loaded == agent


def test_register_agent_forwards_all_inputs(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Expose synchronous parity for new-agent registration."""
    api_client, client = mock_client
    run_spec = RunSpec(command="python agent.py")
    capabilities = AgentCapabilities(tools=["search"])
    agent = _agent_response()
    version = _agent_version_response(agent_id=agent.id)
    api_client.agents.create = AsyncMock(return_value=agent)
    api_client.agents.create_version = AsyncMock(return_value=version)

    result = client.register_agent(
        "assistant",
        run_spec,
        description="Parent",
        display_version="v1",
        version_description="Initial",
        capabilities=capabilities,
        agent_idempotency_key="agent-key",
        version_idempotency_key="version-key",
    )

    assert result.agent == agent
    assert result.version == version
    api_client.agents.create.assert_awaited_once_with(
        AgentCreateRequest(name="assistant", description="Parent"),
        idempotency_key="agent-key",
    )
    api_client.agents.create_version.assert_awaited_once_with(
        agent.id,
        AgentVersionCreateRequest(
            display_version="v1",
            description="Initial",
            run_spec=run_spec,
            capabilities=capabilities,
        ),
        idempotency_key="version-key",
    )


def test_register_agent_version_forwards_all_inputs(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Expose synchronous parity for existing-agent registration."""
    api_client, client = mock_client
    run_spec = RunSpec(command="python agent.py")
    agent = _agent_response()
    version = _agent_version_response(agent_id=agent.id, version=2)
    api_client.agents.list = AsyncMock(
        return_value=Page(items=[agent], next_cursor=None)
    )
    api_client.agents.create_version = AsyncMock(return_value=version)

    result = client.register_agent_version(
        "assistant",
        run_spec,
        display_version="v2",
        description="Second",
        capabilities=AgentCapabilities(skills=["review"]),
        idempotency_key="version-key",
    )

    assert result == version
    api_client.agents.create_version.assert_awaited_once_with(
        agent.id,
        AgentVersionCreateRequest(
            display_version="v2",
            description="Second",
            run_spec=run_spec,
            capabilities=AgentCapabilities(skills=["review"]),
        ),
        idempotency_key="version-key",
    )


def test_register_agent_reports_partial_failure(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Expose the async registration recovery payload synchronously."""
    api_client, client = mock_client
    agent = _agent_response()
    run_spec = RunSpec(command="python agent.py")
    cause = RuntimeError("response lost")
    api_client.agents.create = AsyncMock(return_value=agent)
    api_client.agents.create_version = AsyncMock(side_effect=cause)

    with pytest.raises(AgentRegistrationError) as exc_info:
        client.register_agent("assistant", run_spec)

    assert exc_info.value.agent == agent
    assert exc_info.value.version_request == AgentVersionCreateRequest(
        run_spec=run_spec
    )
    assert uuid.UUID(exc_info.value.version_idempotency_key)
    assert exc_info.value.cause is cause
    api_client.agents.create.assert_awaited_once()
    api_client.agents.create_version.assert_awaited_once_with(
        agent.id,
        exc_info.value.version_request,
        idempotency_key=exc_info.value.version_idempotency_key,
    )


def test_get_agent_by_name_not_found(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Raise NotFoundError for an unknown agent name."""
    api_client, client = mock_client
    api_client.agents.list = AsyncMock(return_value=Page(items=[], next_cursor=None))

    with pytest.raises(NotFoundError):
        client.get_agent("missing")


def test_list_agents_yields_items_lazily(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Drain agents one at a time instead of collecting the whole page upfront."""
    api_client, client = mock_client
    first = _agent_response(name="assistant")
    second = _agent_response(name="reviewer")
    advanced: list[str] = []

    async def fake_iter(
        params: AgentListParams | None = None,
    ) -> AsyncIterator[AgentResponse]:
        advanced.append("first")
        yield first
        advanced.append("second")
        yield second

    api_client.agents.iter = cast(Any, fake_iter)
    iterator = client.list_agents()

    assert advanced == []
    assert next(iterator) == first
    assert advanced == ["first"]
    assert next(iterator) == second
    assert advanced == ["first", "second"]
    with pytest.raises(StopIteration):
        next(iterator)


def test_replay_wait_true_returns_terminal_replay(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Wait for a replay to reach a terminal status and return it."""
    api_client, client = mock_client
    session_id = uuid.uuid4()
    pending = _replay_response(status=ReplayStatus.PENDING)
    completed = _replay_response(id=pending.id, status=ReplayStatus.COMPLETED)
    api_client.replays.create = AsyncMock(return_value=pending)
    api_client.replays.get = AsyncMock(return_value=completed)

    result = client.replay(
        session_id, evaluators=[EvaluatorConfig(evaluator="accuracy")]
    )

    assert result.status == ReplayStatus.COMPLETED
    api_client.replays.get.assert_awaited_once_with(pending.id)


def test_sync_client_resolves_cohorts_and_versions(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Expose synchronous parity for cohort and @latest version lookups."""
    from kitaru.api_models.v1.cohort import CohortResponse
    from kitaru.api_models.v1.cohort_version import CohortVersionResponse

    api_client, client = mock_client
    now = datetime.now(UTC)
    agent_version = _agent_version_response(version=2)
    cohort = CohortResponse(
        id=uuid.uuid4(),
        owner_id=uuid.uuid4(),
        created=now,
        updated=now,
        name="smoke",
        description=None,
        agent_id=agent_version.agent_id,
        metadata={},
        latest_version=1,
    )
    cohort_version = CohortVersionResponse(
        id=uuid.uuid4(),
        owner_id=cohort.owner_id,
        created=now,
        updated=now,
        cohort_id=cohort.id,
        version=1,
        display_version=None,
        session_count=2,
    )
    api_client.agents.resolve_version = AsyncMock(return_value=agent_version)
    api_client.cohorts.resolve = AsyncMock(return_value=cohort)
    api_client.cohorts.resolve_version = AsyncMock(return_value=cohort_version)

    assert client.get_agent_version("assistant@latest") == agent_version
    assert client.get_cohort("smoke") == cohort
    assert client.get_cohort_version("smoke@latest") == cohort_version


def test_sync_client_replay_and_run_experiment_resolve_version_references(
    mock_client: tuple[KitaruAPIClient, KitaruSyncClient],
) -> None:
    """Expose synchronous parity for @latest version refs in replay and experiments."""
    from kitaru.api_models.v1.cohort_version import CohortVersionResponse
    from kitaru.api_models.v1.experiment import ExperimentResponse
    from kitaru.api_models.v1.experiment_run import (
        ExperimentRunCreateRequest,
        ExperimentRunProgress,
        ExperimentRunResponse,
        ExperimentRunStatus,
    )
    from kitaru.api_models.v1.replay_config import PassthroughConfig, ToolPolicy

    api_client, client = mock_client
    now = datetime.now(UTC)
    agent_version = _agent_version_response(version=3)
    cohort_version = CohortVersionResponse(
        id=uuid.uuid4(),
        owner_id=agent_version.owner_id,
        created=now,
        updated=now,
        cohort_id=uuid.uuid4(),
        version=2,
        display_version=None,
        session_count=4,
    )
    experiment = ExperimentResponse(
        id=uuid.uuid4(),
        owner_id=agent_version.owner_id,
        created=now,
        updated=now,
        name="regression",
        description=None,
        agent_id=agent_version.agent_id,
        override=None,
        tool_policy=ToolPolicy(default=PassthroughConfig()),
        evaluators=[EvaluatorConfig(evaluator="accuracy", version=1)],
    )
    pending_replay = _replay_response(status=ReplayStatus.PENDING)
    completed_run = ExperimentRunResponse(
        id=uuid.uuid4(),
        owner_id=experiment.owner_id,
        created=now,
        updated=now,
        experiment_id=experiment.id,
        number=1,
        status=ExperimentRunStatus.COMPLETED,
        cohort_version_id=cohort_version.id,
        agent_version_id=agent_version.id,
        evaluate_baselines=False,
        baseline_evaluation_mode=BaselineEvaluationMode.IF_MISSING,
        started_at=None,
        ended_at=None,
        error=None,
        progress=ExperimentRunProgress(
            pending=0,
            evaluating=0,
            completed=1,
            failed=0,
            canceled=0,
            total=1,
        ),
    )

    api_client.agents.resolve_version = AsyncMock(return_value=agent_version)
    api_client.cohorts.resolve_version = AsyncMock(return_value=cohort_version)
    api_client.experiments.list = AsyncMock(
        return_value=Page(items=[experiment], next_cursor=None)
    )
    api_client.replays.create = AsyncMock(return_value=pending_replay)
    api_client.experiments.start_run = AsyncMock(return_value=completed_run)

    replay = client.replay(
        uuid.uuid4(),
        evaluators=[EvaluatorConfig(evaluator="accuracy")],
        agent_version_id="assistant@latest",
        wait=False,
    )
    assert replay is pending_replay
    assert api_client.replays.create.await_args is not None
    assert api_client.replays.create.await_args.args[0].agent_version_id == (
        agent_version.id
    )

    run = client.run_experiment(
        "regression",
        cohort_version_id="smoke@latest",
        agent_version_id="assistant@latest",
        wait=False,
    )
    assert run is completed_run
    api_client.experiments.start_run.assert_awaited_once_with(
        experiment.id,
        ExperimentRunCreateRequest(
            cohort_version_id=cohort_version.id,
            agent_version_id=agent_version.id,
            baseline_evaluation_mode=BaselineEvaluationMode.IF_MISSING,
        ),
    )


def test_sync_client_init_failure_does_not_leak_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not start the background thread if KitaruClient initialization raises."""
    import threading

    monkeypatch.delenv("KITARU_SERVER_URL", raising=False)
    before = threading.active_count()
    with pytest.raises(RuntimeError):
        KitaruSyncClient()
    assert threading.active_count() == before


def test_sync_client_close_is_idempotent_and_cleans_up_on_error() -> None:
    """Keep close() idempotent and still stop the thread if client.close() raises."""
    from unittest.mock import MagicMock

    fake_api = MagicMock(spec=KitaruAPIClient)
    fake_api.close = AsyncMock(side_effect=RuntimeError("close boom"))
    client = KitaruSyncClient(api_client=fake_api)

    with pytest.raises(RuntimeError, match="close boom"):
        client.close()
    assert not client._thread.is_alive()
    assert client._loop.is_closed()
    client.close()
