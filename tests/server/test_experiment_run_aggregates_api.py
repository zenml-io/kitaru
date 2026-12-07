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
"""Parity tests for aggregate result sessions, grouping, auth, and read routing."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
from experiment_run_aggregate_fixtures import (
    ACCOUNT,
    add_replay_with_result_session,
    build_app,
    build_evaluation_service,
    create_evaluator_version,
    create_run,
    open_client,
    store_linked_evaluation,
)
from fastapi import FastAPI, Request

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.api_models.v1.tag import TagResourceType
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_experiment_run_evaluation_service,
)
from kitaru.server.adapters.rest.request_state import request_uses_read_engine
from kitaru.server.application.services.experiment_run_evaluation_service import (
    MAX_AGGREGATE_GROUPS,
    ExperimentRunEvaluationService,
)
from kitaru.server.domain.replay_config import ReplayConfig, default_tool_policy
from kitaru.server.domain.session import Session
from kitaru.server.domain.tag import Tag, TagLink
from kitaru_test_support import (
    ReplayServices,
    build_replay_services,
    create_job,
    create_replay,
)


@pytest.fixture
def services() -> ReplayServices:
    """Provide fake-backed experiment run, replay, and evaluation services."""
    return build_replay_services()


@pytest.fixture
def evaluation_service(services: ReplayServices) -> ExperimentRunEvaluationService:
    """Provide a fake-backed experiment run evaluation service."""
    return build_evaluation_service(services)


@pytest.fixture
def app(evaluation_service: ExperimentRunEvaluationService) -> FastAPI:
    """Provide the app with fake-backed aggregation and authentication services."""
    return build_app(evaluation_service)


@pytest.fixture(params=["/api/v1/ui", "/api/v1"], ids=["ui", "public"])
async def client(
    app: FastAPI, request: pytest.FixtureRequest
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Exercise the same aggregate contract through both API routes."""
    async with open_client(app, request.param) as client:
        yield client


async def test_aggregates_missing_result_session(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Preserve baseline evidence before a replay produces its result session."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    baseline = uuid.uuid4()
    job = await create_job(services.jobs, ACCOUNT.id)
    config = await services.experiments.create_replay_config(
        ReplayConfig(
            owner_id=ACCOUNT.id, tool_policy=default_tool_policy(), evaluators=[]
        )
    )
    replay = await create_replay(
        services.replays,
        ACCOUNT.id,
        job_id=job.id,
        replay_config_id=config.id,
        baseline_session_id=baseline,
        experiment_run_id=run_id,
    )
    await store_linked_evaluation(
        services,
        replay.id,
        baseline,
        "accuracy",
        EvaluationDataType.FLOAT,
        version_id,
        score=0.7,
    )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregate = response.json()[0]
    assert aggregate["baseline"]["count"] == 1
    assert aggregate["baseline"]["mean"] == 0.7
    assert aggregate["result"]["count"] == 0
    assert aggregate["replays"][0]["baseline"]["score"] == 0.7
    assert aggregate["replays"][0]["result"] is None


async def test_aggregates_groups_by_name_and_data_type(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Sort groups by name and type while retaining string values without a mean."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    baseline, result = uuid.uuid4(), uuid.uuid4()
    replay_id = await add_replay_with_result_session(services, run_id, baseline, result)
    for session_id, name, data_type, score, value in [
        (baseline, "quality", EvaluationDataType.STR, None, "needs review"),
        (result, "quality", EvaluationDataType.FLOAT, 0.8, None),
        (result, "accuracy", EvaluationDataType.BOOL, True, None),
    ]:
        await store_linked_evaluation(
            services,
            replay_id,
            session_id,
            name,
            data_type,
            version_id,
            score=score,
            value=value,
        )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregates = response.json()
    assert [(item["name"], item["data_type"]) for item in aggregates] == [
        ("accuracy", "bool"),
        ("quality", "float"),
        ("quality", "str"),
    ]
    string_group = aggregates[2]
    assert string_group["baseline"]["count"] == 1
    assert string_group["baseline"]["mean"] is None
    assert string_group["baseline"]["value_counts"] is None
    assert string_group["result"]["count"] == 0
    assert string_group["replays"][0]["baseline"]["value"] == "needs review"


async def test_aggregates_require_authentication(
    app: FastAPI, client: httpx.AsyncClient
) -> None:
    """Reject unauthenticated reads before looking up an experiment run."""
    del app.dependency_overrides[authorize]

    response = await client.get(f"experiment-runs/{uuid.uuid4()}/evaluation-aggregates")

    assert response.status_code == 401
    assert response.json() == {"detail": "Missing bearer credential."}


@pytest.mark.parametrize("strong_consistency", [False, True])
async def test_aggregates_route_read_consistency(
    app: FastAPI,
    client: httpx.AsyncClient,
    services: ReplayServices,
    evaluation_service: ExperimentRunEvaluationService,
    strong_consistency: bool,
) -> None:
    """Route ordinary reads to the replica and honor the primary read preference."""
    run_id = await create_run(services)
    read_engine_requests: list[bool] = []

    def provide_service(request: Request) -> ExperimentRunEvaluationService:
        read_engine_requests.append(request_uses_read_engine(request))
        return evaluation_service

    app.dependency_overrides[get_experiment_run_evaluation_service] = provide_service
    headers = {"Prefer": "consistency=strong"} if strong_consistency else {}

    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates", headers=headers
    )

    assert response.status_code == 200
    assert read_engine_requests == [not strong_consistency]
    assert response.headers.get("Preference-Applied") == (
        "consistency=strong" if strong_consistency else None
    )


async def _create_baseline_session(
    services: ReplayServices,
    agent_id: uuid.UUID,
    number: int,
    *,
    metadata: dict[str, object] | None = None,
) -> Session:
    """Create a recorded baseline session with optional metadata."""
    session = Session(
        owner_id=ACCOUNT.id,
        agent_id=agent_id,
        number=number,
        origin=SessionOrigin.RECORDED,
        metadata=metadata or {},
    )
    return await services.sessions.create(session)


async def test_aggregates_group_by_metadata_preserves_overall_and_exposes_strata(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Group by baseline metadata while keeping the overall summary intact."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    agent_id = uuid.uuid4()
    cases = [
        ("random", True, True),
        ("random", True, False),
        ("doubted", False, True),
        ("doubted", False, True),
        (None, False, False),
    ]
    for index, (stratum, base_ok, result_ok) in enumerate(cases, start=1):
        metadata: dict[str, object] = {} if stratum is None else {"stratum": stratum}
        baseline = await _create_baseline_session(
            services, agent_id, index * 2 - 1, metadata=metadata
        )
        result = await _create_baseline_session(services, agent_id, index * 2)
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline.id, result.id
        )
        await store_linked_evaluation(
            services,
            replay_id,
            baseline.id,
            "quality",
            EvaluationDataType.BOOL,
            evaluator_version_id=version_id,
            score=base_ok,
            passed=base_ok,
        )
        await store_linked_evaluation(
            services,
            replay_id,
            result.id,
            "quality",
            EvaluationDataType.BOOL,
            evaluator_version_id=version_id,
            score=result_ok,
            passed=result_ok,
        )

    ungrouped = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")
    assert ungrouped.status_code == 200
    assert ungrouped.json()[0]["groups"] is None

    grouped = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": "metadata.stratum"},
    )
    assert grouped.status_code == 200
    aggregate = grouped.json()[0]
    assert aggregate["baseline"]["count"] == 5
    assert aggregate["baseline"]["pass_rate"] == pytest.approx(0.4)
    assert aggregate["result"]["pass_rate"] == pytest.approx(0.6)
    assert [
        (group["key"], group["baseline"]["pass_rate"], group["result"]["pass_rate"])
        for group in aggregate["groups"]
    ] == [
        ("doubted", 0.0, 1.0),
        ("random", 1.0, 0.5),
        (None, 0.0, 0.0),
    ]


async def test_aggregates_group_by_metadata_handles_nested_dotted_and_non_string_values(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Resolve nested paths, literal dotted keys, booleans, numbers, and nulls."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    agent_id = uuid.uuid4()
    sessions_meta: list[dict[str, object]] = [
        {"routing": {"tier": True}},
        {"routing": {"tier": 2}},
        {"routing.tier": "literal"},
        {"routing": {"tier": None}},
    ]
    for index, metadata in enumerate(sessions_meta, start=1):
        baseline = await _create_baseline_session(
            services, agent_id, index, metadata=metadata
        )
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline.id, uuid.uuid4()
        )
        await store_linked_evaluation(
            services,
            replay_id,
            baseline.id,
            "quality",
            EvaluationDataType.FLOAT,
            evaluator_version_id=version_id,
            score=float(index),
        )

    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": "metadata.routing.tier"},
    )
    assert response.status_code == 200
    groups = response.json()[0]["groups"]
    assert [(group["key"], group["baseline"]["mean"]) for group in groups] == [
        ("2", 2.0),
        ("literal", 3.0),
        ("true", 1.0),
        (None, 4.0),
    ]


async def test_aggregates_group_by_tag_supports_overlap_and_untagged(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """A baseline session with multiple tags contributes to each tag group."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    agent_id = uuid.uuid4()
    tag_doubted = await services.tags.create(Tag(owner_id=ACCOUNT.id, name="doubted"))
    tag_billing = await services.tags.create(Tag(owner_id=ACCOUNT.id, name="billing"))

    s_both = await _create_baseline_session(services, agent_id, 1)
    s_untagged = await _create_baseline_session(services, agent_id, 2)
    await services.tags.create_link(
        TagLink(
            tag_id=tag_doubted.id,
            resource_type=TagResourceType.SESSION,
            resource_id=s_both.id,
        )
    )
    await services.tags.create_link(
        TagLink(
            tag_id=tag_billing.id,
            resource_type=TagResourceType.SESSION,
            resource_id=s_both.id,
        )
    )

    for session, score in ((s_both, 0.2), (s_untagged, 0.8)):
        replay_id = await add_replay_with_result_session(
            services, run_id, session.id, uuid.uuid4()
        )
        await store_linked_evaluation(
            services,
            replay_id,
            session.id,
            "quality",
            EvaluationDataType.FLOAT,
            evaluator_version_id=version_id,
            score=score,
        )

    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": "tag"},
    )
    assert response.status_code == 200
    aggregate = response.json()[0]
    assert aggregate["baseline"]["count"] == 2
    assert [
        (group["key"], group["baseline"]["count"], group["baseline"]["mean"])
        for group in aggregate["groups"]
    ] == [
        ("billing", 1, 0.2),
        ("doubted", 1, 0.2),
        (None, 1, 0.8),
    ]


async def test_aggregates_group_by_keeps_empty_groups_for_uncovered_evaluator(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Uncovered baseline groups remain visible with count=0 for each evaluator."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    agent_id = uuid.uuid4()
    random_session = await _create_baseline_session(
        services, agent_id, 1, metadata={"stratum": "random"}
    )
    other = await _create_baseline_session(
        services, agent_id, 2, metadata={"stratum": "doubted"}
    )

    r1 = await add_replay_with_result_session(
        services, run_id, random_session.id, uuid.uuid4()
    )
    r2 = await add_replay_with_result_session(services, run_id, other.id, uuid.uuid4())
    await store_linked_evaluation(
        services,
        r1,
        random_session.id,
        "quality",
        EvaluationDataType.FLOAT,
        evaluator_version_id=version_id,
        score=0.5,
    )
    await store_linked_evaluation(
        services,
        r2,
        other.id,
        "other_metric",
        EvaluationDataType.FLOAT,
        evaluator_version_id=version_id,
        score=1.0,
    )

    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": "metadata.stratum"},
    )
    assert response.status_code == 200
    by_name = {item["name"]: item for item in response.json()}
    assert [
        (group["key"], group["baseline"]["count"])
        for group in by_name["quality"]["groups"]
    ] == [("doubted", 0), ("random", 1)]


@pytest.mark.parametrize(
    "bad_group_by",
    ["", "tags", "metadata", "metadata.", "metadata..a", "metadata.a.", "metadata. a"],
)
async def test_aggregates_reject_invalid_group_by(
    client: httpx.AsyncClient, services: ReplayServices, bad_group_by: str
) -> None:
    """Reject unsupported group_by selectors with HTTP 422."""
    run_id = await create_run(services)
    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": bad_group_by},
    )
    assert response.status_code == 422


async def test_aggregates_reject_excessive_group_cardinality(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Reject group_by selectors exceeding MAX_AGGREGATE_GROUPS."""
    run_id = await create_run(services)
    agent_id = uuid.uuid4()
    for index in range(MAX_AGGREGATE_GROUPS + 1):
        baseline = await _create_baseline_session(
            services, agent_id, index + 1, metadata={"request_id": f"req-{index}"}
        )
        await add_replay_with_result_session(
            services, run_id, baseline.id, uuid.uuid4()
        )

    response = await client.get(
        f"experiment-runs/{run_id}/evaluation-aggregates",
        params={"group_by": "metadata.request_id"},
    )
    assert response.status_code == 422
