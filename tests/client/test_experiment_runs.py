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
"""Round-trip tests for the experiment runs SDK resource, and experiments.start_run."""

import uuid
from collections.abc import AsyncGenerator
from functools import partial

import pytest
from pydantic import ValidationError as PydanticValidationError

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.experiment import ExperimentCreateRequest
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateGroup,
    EvaluationAggregateParams,
    EvaluationAggregateResponse,
    EvaluationStats,
    EvaluationValue,
    ExperimentRunCreateRequest,
    ExperimentRunJobsListParams,
    ExperimentRunListParams,
    ExperimentRunResponse,
    ReplayEvaluationValues,
)
from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.job import JobResponse
from kitaru.api_models.v1.plugin import EvaluatorConfig
from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError, NotFoundError
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_experiment_run_evaluation_service,
    get_experiment_run_service,
    get_experiment_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.api.run_cancellation import get_run_canceler
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.replay import ReplayStatusCounts
from kitaru.server.application.services.experiment_run_evaluation_service import (
    ExperimentRunEvaluationService,
)
from kitaru.server.application.services.experiment_run_service import (
    ExperimentRunService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent_version import RunSpec
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.experiment_run import ExperimentRun
from kitaru.server.domain.plugin import PluginKind, ScriptPluginSource
from kitaru_test_support import (
    ReplayServices,
    build_replay_services,
    create_agent,
    create_agent_version,
    create_blob,
    create_cohort,
    create_cohort_version,
    create_plugin,
    create_session,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
def services() -> ReplayServices:
    """Provide fake-backed experiment, replay, and run services."""
    return build_replay_services()


async def _cancel_run(
    service: ExperimentRunService, experiment_run_id: uuid.UUID, actor: AuthContext
) -> tuple[ExperimentRun, ReplayStatusCounts]:
    """Drive both cancellation phases against one fake-backed service."""
    await service.mark_run_canceling(experiment_run_id, actor=actor)
    return await service.cancel_run_jobs(experiment_run_id, actor=actor)


@pytest.fixture
async def api_client(services: ReplayServices) -> AsyncGenerator[KitaruAPIClient, None]:
    """Provide an API client routed to the app with fake-backed services."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_experiment_service] = lambda: (
        services.experiment_service
    )
    app.dependency_overrides[get_experiment_run_service] = lambda: (
        services.experiment_run_service
    )
    app.dependency_overrides[get_experiment_run_evaluation_service] = lambda: (
        ExperimentRunEvaluationService(
            repository=services.experiment_runs,
            replay_repository=services.replays,
            evaluation_repository=services.evaluations,
            session_repository=services.sessions,
        )
    )
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    app.dependency_overrides[get_run_canceler] = lambda: partial(
        _cancel_run, services.experiment_run_service
    )
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        yield client


@pytest.fixture
async def agent_id(services: ReplayServices) -> uuid.UUID:
    """Provide an agent shared by the experiment and its runs."""
    agent = await create_agent(services.agents, ACCOUNT.id)
    return agent.id


@pytest.fixture
async def run_request(
    services: ReplayServices, agent_id: uuid.UUID
) -> ExperimentRunCreateRequest:
    """Provide a run request for an experiment run.

    The request names a non-empty cohort version and a runnable version.
    """
    version = await create_agent_version(
        services.agent_versions,
        agent_id=agent_id,
        owner_id=ACCOUNT.id,
        run_spec=RunSpec(command="run.sh"),
    )
    session = await create_session(
        services.sessions,
        ACCOUNT.id,
        agent_id=agent_id,
        agent_version_id=version.id,
        origin=SessionOrigin.RECORDED,
        status=SessionStatus.COMPLETED,
    )
    cohort = await create_cohort(services.cohorts, ACCOUNT.id, agent_id)
    cohort_version = await create_cohort_version(
        services.cohort_versions, ACCOUNT.id, cohort.id, [session.id]
    )
    return ExperimentRunCreateRequest(
        cohort_version_id=cohort_version.id, agent_version_id=version.id
    )


@pytest.fixture
async def experiment_id(
    api_client: KitaruAPIClient, services: ReplayServices, agent_id: uuid.UUID
) -> uuid.UUID:
    """Provide the id of an experiment with a registered evaluator."""
    plugin = await create_plugin(
        services.plugins, ACCOUNT.id, kind=PluginKind.EVALUATOR, name="accuracy"
    )
    blob = await create_blob(services.blobs, ACCOUNT.id, content=b"score")
    await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="score"),
        display_version=None,
    )
    experiment = await api_client.experiments.create(
        ExperimentCreateRequest(
            name="exp1",
            agent_id=agent_id,
            evaluators=[EvaluatorConfig(evaluator="accuracy")],
        )
    )
    return experiment.id


async def test_start_run(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Start a run through the experiments resource."""
    run = await api_client.experiments.start_run(experiment_id, run_request)
    assert isinstance(run, ExperimentRunResponse)
    assert run.experiment_id == experiment_id
    assert run.number == 1
    assert run.progress.total == 1
    assert run.progress.pending == 1


async def test_start_run_rejects_empty_cohort_version(
    api_client: KitaruAPIClient, experiment_id: uuid.UUID, services: ReplayServices
) -> None:
    """Surface HTTP 422 as a typed error for an empty cohort version."""
    empty_cohort = await create_cohort(
        services.cohorts, ACCOUNT.id, uuid.uuid4(), name="empty-cohort"
    )
    empty_version = await create_cohort_version(
        services.cohort_versions, ACCOUNT.id, empty_cohort.id, []
    )
    with pytest.raises(APIError) as excinfo:
        await api_client.experiments.start_run(
            experiment_id,
            ExperimentRunCreateRequest(
                cohort_version_id=empty_version.id, agent_version_id=uuid.uuid4()
            ),
        )
    assert excinfo.value.status_code == 422


async def test_get(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Get an experiment run by id through the SDK."""
    created = await api_client.experiments.start_run(experiment_id, run_request)
    loaded = await api_client.experiment_runs.get(created.id)
    assert loaded == created


async def test_get_not_found(api_client: KitaruAPIClient) -> None:
    """Surface HTTP 404 as a typed error."""
    with pytest.raises(NotFoundError):
        await api_client.experiment_runs.get(uuid.uuid4())


async def test_get_evaluation_aggregates(
    api_client: KitaruAPIClient,
    agent_id: uuid.UUID,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
    services: ReplayServices,
) -> None:
    """Round-trip pinned evaluation statistics and per-replay values."""
    run = await api_client.experiments.start_run(experiment_id, run_request)
    replay = (await services.replays.list_by_experiment_run(run.id))[0]
    config = await services.experiments.get_replay_config(replay.replay_config_id)
    evaluator_version_id = config.evaluators[0].evaluator_version_id
    result = await create_session(
        services.sessions,
        ACCOUNT.id,
        agent_id=agent_id,
        agent_version_id=run_request.agent_version_id,
        status=SessionStatus.COMPLETED,
    )
    replay.link_result_session(result.id)
    await services.replays.update(replay)
    await services.evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=ACCOUNT.id,
                evaluator_version_id=evaluator_version_id,
                session_id=session_id,
                name="accuracy",
                data_type=EvaluationDataType.FLOAT,
                score=score,
                passed=passed,
                min_score=0.0,
                max_score=1.0,
                target_score=0.8,
            )
            for session_id, score, passed in [
                (replay.baseline_session_id, 0.4, False),
                (result.id, 0.9, True),
            ]
        ],
        replay_id=replay.id,
    )

    aggregates = await api_client.experiment_runs.get_evaluation_aggregates(run.id)

    assert aggregates == [
        EvaluationAggregateResponse(
            name="accuracy",
            evaluator_version_id=evaluator_version_id,
            evaluator_name="accuracy",
            evaluator_version=1,
            data_type=EvaluationDataType.FLOAT,
            baseline=EvaluationStats(
                count=1,
                mean=0.4,
                min=0.4,
                max=0.4,
                pass_rate=0.0,
                min_score=0.0,
                max_score=1.0,
                target_score=0.8,
            ),
            result=EvaluationStats(
                count=1,
                mean=0.9,
                min=0.9,
                max=0.9,
                pass_rate=1.0,
                min_score=0.0,
                max_score=1.0,
                target_score=0.8,
            ),
            replays=[
                ReplayEvaluationValues(
                    replay_id=replay.id,
                    baseline=EvaluationValue(
                        score=0.4,
                        passed=False,
                        min_score=0.0,
                        max_score=1.0,
                        target_score=0.8,
                    ),
                    result=EvaluationValue(
                        score=0.9,
                        passed=True,
                        min_score=0.0,
                        max_score=1.0,
                        target_score=0.8,
                    ),
                )
            ],
        )
    ]


async def test_get_evaluation_aggregates_str_value_counts(
    api_client: KitaruAPIClient,
    agent_id: uuid.UUID,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
    services: ReplayServices,
) -> None:
    """Round-trip string evaluation value counts through the SDK."""
    run = await api_client.experiments.start_run(experiment_id, run_request)
    replay = (await services.replays.list_by_experiment_run(run.id))[0]
    config = await services.experiments.get_replay_config(replay.replay_config_id)
    evaluator_version_id = config.evaluators[0].evaluator_version_id
    result = await create_session(
        services.sessions,
        ACCOUNT.id,
        agent_id=agent_id,
        agent_version_id=run_request.agent_version_id,
        status=SessionStatus.COMPLETED,
    )
    replay.link_result_session(result.id)
    await services.replays.update(replay)
    await services.evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=ACCOUNT.id,
                evaluator_version_id=evaluator_version_id,
                session_id=replay.baseline_session_id,
                name="qa_disposition",
                data_type=EvaluationDataType.STR,
                value="legal_fail",
                passed=False,
            ),
            Evaluation(
                owner_id=ACCOUNT.id,
                evaluator_version_id=evaluator_version_id,
                session_id=result.id,
                name="qa_disposition",
                data_type=EvaluationDataType.STR,
                value="strict_pass",
                passed=True,
            ),
        ],
        replay_id=replay.id,
    )

    aggregates = await api_client.experiment_runs.get_evaluation_aggregates(run.id)

    assert len(aggregates) == 1
    assert aggregates[0].data_type is EvaluationDataType.STR
    assert aggregates[0].baseline.value_counts == {"legal_fail": 1}
    assert aggregates[0].baseline.pass_rate == 0.0
    assert aggregates[0].result.value_counts == {"strict_pass": 1}
    assert aggregates[0].result.pass_rate == 1.0


async def test_get_evaluation_aggregates_empty(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Return an empty list when the run has no linked evaluations."""
    run = await api_client.experiments.start_run(experiment_id, run_request)
    assert await api_client.experiment_runs.get_evaluation_aggregates(run.id) == []


async def test_get_evaluation_aggregates_not_found(
    api_client: KitaruAPIClient,
) -> None:
    """Surface a missing run's HTTP 404 as a typed SDK error."""
    with pytest.raises(NotFoundError):
        await api_client.experiment_runs.get_evaluation_aggregates(uuid.uuid4())


async def test_get_evaluation_aggregates_group_by(
    api_client: KitaruAPIClient,
    services: ReplayServices,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Fetch per-stratum evaluation aggregates through the SDK."""
    run = await api_client.experiments.start_run(experiment_id, run_request)
    replays = await services.replays.list_by_experiment_run(run.id)
    replay = replays[0]
    baseline_session = await services.sessions.get(
        replay.baseline_session_id, include_payloads=False
    )
    baseline_session.metadata = {"stratum": "random"}
    await services.sessions.update(baseline_session)
    result_session = await create_session(
        services.sessions,
        ACCOUNT.id,
        agent_id=baseline_session.agent_id,
        origin=SessionOrigin.REPLAY,
        status=SessionStatus.COMPLETED,
    )
    replay.link_result_session(result_session.id)
    await services.replays.update(replay)

    await services.evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=ACCOUNT.id,
                session_id=session_id,
                name="quality",
                data_type=EvaluationDataType.BOOL,
                score=passed,
                passed=passed,
            )
            for session_id, passed in (
                (replay.baseline_session_id, True),
                (result_session.id, False),
            )
        ],
        replay_id=replay.id,
    )

    aggregates = await api_client.experiment_runs.get_evaluation_aggregates(
        run.id, EvaluationAggregateParams(group_by="metadata.stratum")
    )
    assert len(aggregates) == 1
    assert aggregates[0].groups == [
        EvaluationAggregateGroup(
            key="random",
            baseline=EvaluationStats(
                count=1, mean=1.0, min=1.0, max=1.0, pass_rate=1.0
            ),
            result=EvaluationStats(count=1, mean=0.0, min=0.0, max=0.0, pass_rate=0.0),
        )
    ]

    with pytest.raises(PydanticValidationError):
        EvaluationAggregateParams(group_by="invalid")

    baseline_session.metadata = {"routing": {"password": "secret"}}
    await services.sessions.update(baseline_session)
    with pytest.raises(APIError) as exc_info:
        await api_client.experiment_runs.get_evaluation_aggregates(
            run.id, EvaluationAggregateParams(group_by="metadata.routing")
        )
    assert exc_info.value.status_code == 422


async def test_list_and_iter(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """List and iterate experiment runs through the SDK."""
    await api_client.experiments.start_run(experiment_id, run_request)
    page = await api_client.experiment_runs.list(
        ExperimentRunListParams(
            filter=FilterCondition(
                field="experiment_id", op=FilterOp.EQ, value=experiment_id
            )
        )
    )
    assert len(page.items) == 1

    collected = [item async for item in api_client.experiment_runs.iter()]
    assert len(collected) == 1


async def test_list_and_iter_jobs(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """List and iterate a run's jobs through the SDK."""
    created = await api_client.experiments.start_run(experiment_id, run_request)
    page = await api_client.experiment_runs.list_jobs(created.id)
    assert len(page.items) == 1
    assert isinstance(page.items[0], JobResponse)

    collected = [
        item
        async for item in api_client.experiment_runs.iter_jobs(
            created.id, ExperimentRunJobsListParams(size=1)
        )
    ]
    assert len(collected) == 1


async def test_cancel(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Cancel a run through the SDK."""
    created = await api_client.experiments.start_run(experiment_id, run_request)
    canceled = await api_client.experiment_runs.cancel(created.id)
    assert canceled.status.value == "canceled"


async def test_delete(
    api_client: KitaruAPIClient,
    experiment_id: uuid.UUID,
    run_request: ExperimentRunCreateRequest,
) -> None:
    """Delete a run through the SDK."""
    created = await api_client.experiments.start_run(experiment_id, run_request)
    await api_client.experiment_runs.delete(created.id)
    with pytest.raises(NotFoundError):
        await api_client.experiment_runs.get(created.id)
