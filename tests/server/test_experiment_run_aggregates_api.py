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
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_experiment_run_evaluation_service,
)
from kitaru.server.adapters.rest.request_state import request_uses_read_engine
from kitaru.server.application.services.experiment_run_evaluation_service import (
    ExperimentRunEvaluationService,
)
from kitaru.server.domain.replay_config import ReplayConfig, default_tool_policy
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
    assert string_group["baseline"]["value_counts"] == {"needs review": 1}
    assert string_group["result"]["count"] == 0
    assert string_group["result"]["value_counts"] == {}
    assert string_group["replays"][0]["baseline"]["value"] == "needs review"


async def test_aggregates_str_label_value_counts(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Count bounded label-like string evaluations on both baseline and result."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    exact_limit_label = "x" * 100
    pairs = [
        ("legal_fail", False, "strict_pass", True),
        ("legal_fail", False, "strict_pass", True),
        ("[urgent]", False, "[NaN]", True),
        (exact_limit_label, False, "soft_pass", True),
    ]
    for baseline_value, baseline_passed, result_value, result_passed in pairs:
        baseline, result = uuid.uuid4(), uuid.uuid4()
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline, result
        )
        await store_linked_evaluation(
            services,
            replay_id,
            baseline,
            "qa_disposition",
            EvaluationDataType.STR,
            version_id,
            value=baseline_value,
            passed=baseline_passed,
        )
        await store_linked_evaluation(
            services,
            replay_id,
            result,
            "qa_disposition",
            EvaluationDataType.STR,
            version_id,
            value=result_value,
            passed=result_passed,
        )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregate = response.json()[0]
    assert aggregate["name"] == "qa_disposition"
    assert aggregate["data_type"] == "str"
    assert aggregate["baseline"]["count"] == 4
    assert aggregate["baseline"]["mean"] is None
    assert aggregate["baseline"]["pass_rate"] == 0.0
    assert aggregate["baseline"]["value_counts"] == {
        "legal_fail": 2,
        "[urgent]": 1,
        exact_limit_label: 1,
    }
    assert aggregate["result"]["count"] == 4
    assert aggregate["result"]["mean"] is None
    assert aggregate["result"]["pass_rate"] == 1.0
    assert aggregate["result"]["value_counts"] == {
        "strict_pass": 2,
        "[NaN]": 1,
        "soft_pass": 1,
    }


@pytest.mark.parametrize(
    "non_label",
    [
        pytest.param("x" * 101, id="too-long"),
        pytest.param("line one\nline two", id="newline"),
        pytest.param("line one\rline two", id="carriage-return"),
        pytest.param("trailing\n", id="trailing-newline"),
        pytest.param("line one\u2028line two", id="unicode-line-separator"),
        pytest.param("line one\u2029line two", id="unicode-paragraph-separator"),
        pytest.param("line one\x85line two", id="next-line"),
        pytest.param("col1\tcol2", id="tab"),
        pytest.param('{"evidence":[],"total":0}', id="json-object"),
        pytest.param('["a","b"]', id="json-array"),
    ],
)
async def test_aggregates_str_skips_value_counts_for_non_label_values(
    client: httpx.AsyncClient, services: ReplayServices, non_label: str
) -> None:
    """Omit value counts on both sides when any string value is not a label."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    baseline, result = uuid.uuid4(), uuid.uuid4()
    replay_id = await add_replay_with_result_session(services, run_id, baseline, result)
    await store_linked_evaluation(
        services,
        replay_id,
        baseline,
        "diagnostics",
        EvaluationDataType.STR,
        version_id,
        value="short_label",
    )
    await store_linked_evaluation(
        services,
        replay_id,
        result,
        "diagnostics",
        EvaluationDataType.STR,
        version_id,
        value=non_label,
    )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregate = response.json()[0]
    assert aggregate["baseline"]["value_counts"] is None
    assert aggregate["result"]["value_counts"] is None


@pytest.mark.parametrize(
    ("result_distinct", "expects_counts"),
    [
        pytest.param(20, True, id="at-50-distinct"),
        pytest.param(21, False, id="over-50-distinct"),
    ],
)
async def test_aggregates_str_value_counts_cardinality_boundary(
    client: httpx.AsyncClient,
    services: ReplayServices,
    result_distinct: int,
    expects_counts: bool,
) -> None:
    """Cap string value counts at 50 combined distinct values across both sides."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    baseline_distinct = 30
    total_replays = max(baseline_distinct, result_distinct)
    for index in range(total_replays):
        baseline, result = uuid.uuid4(), uuid.uuid4()
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline, result
        )
        if index < baseline_distinct:
            await store_linked_evaluation(
                services,
                replay_id,
                baseline,
                "label_spread",
                EvaluationDataType.STR,
                version_id,
                value=f"baseline-{index}",
            )
        if index < result_distinct:
            await store_linked_evaluation(
                services,
                replay_id,
                result,
                "label_spread",
                EvaluationDataType.STR,
                version_id,
                value=f"result-{index}",
            )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregate = response.json()[0]
    if expects_counts:
        assert len(aggregate["baseline"]["value_counts"]) == baseline_distinct
        assert len(aggregate["result"]["value_counts"]) == result_distinct
    else:
        assert aggregate["baseline"]["value_counts"] is None
        assert aggregate["result"]["value_counts"] is None


async def test_aggregates_categorical_value_counts_ignore_str_guard(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Keep categorical value counts populated regardless of string heuristics."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    baseline, result = uuid.uuid4(), uuid.uuid4()
    replay_id = await add_replay_with_result_session(services, run_id, baseline, result)
    long_label = "c" * 120
    await store_linked_evaluation(
        services,
        replay_id,
        result,
        "graded_label",
        EvaluationDataType.CATEGORICAL,
        version_id,
        score=0.9,
        value=long_label,
    )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    aggregate = response.json()[0]
    assert aggregate["baseline"]["value_counts"] == {}
    assert aggregate["result"]["value_counts"] == {long_label: 1}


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


async def test_aggregates_paired_stats_cover_all_replays_beyond_window(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Compute paired stats over all paired replays even beyond the 50-replay window."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    # 55 replays: first misses result, next 4 improve 0.2 -> 0.9, newest 50
    # regress 0.8 -> 0.4.
    for index in range(55):
        baseline, result = uuid.uuid4(), uuid.uuid4()
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline, result
        )
        if index == 0:
            await store_linked_evaluation(
                services,
                replay_id,
                baseline,
                "accuracy",
                EvaluationDataType.FLOAT,
                version_id,
                score=0.1,
            )
            continue
        baseline_score, result_score = (0.2, 0.9) if index < 5 else (0.8, 0.4)
        await store_linked_evaluation(
            services,
            replay_id,
            baseline,
            "accuracy",
            EvaluationDataType.FLOAT,
            version_id,
            score=baseline_score,
        )
        await store_linked_evaluation(
            services,
            replay_id,
            result,
            "accuracy",
            EvaluationDataType.FLOAT,
            version_id,
            score=result_score,
        )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    [aggregate] = response.json()
    assert len(aggregate["replays"]) == 50
    assert aggregate["baseline"]["count"] == 55
    assert aggregate["result"]["count"] == 54
    assert aggregate["paired"]["baseline"]["count"] == 54
    assert aggregate["paired"]["result"]["count"] == 54
    assert aggregate["paired"]["baseline"]["mean"] == pytest.approx(
        (4 * 0.2 + 50 * 0.8) / 54
    )
    assert aggregate["paired"]["result"]["mean"] == pytest.approx(
        (4 * 0.9 + 50 * 0.4) / 54
    )


async def test_aggregates_paired_stats_exclude_mismatched_equal_counts(
    client: httpx.AsyncClient, services: ReplayServices
) -> None:
    """Restrict paired stats to replays scored on both sides when counts match."""
    run_id = await create_run(services)
    version_id = await create_evaluator_version(services)
    pairs = [
        (0.1, None),
        (0.5, 0.5),
        (None, 0.9),
    ]
    for baseline_score, result_score in pairs:
        baseline, result = uuid.uuid4(), uuid.uuid4()
        replay_id = await add_replay_with_result_session(
            services, run_id, baseline, result
        )
        if baseline_score is not None:
            await store_linked_evaluation(
                services,
                replay_id,
                baseline,
                "accuracy",
                EvaluationDataType.FLOAT,
                version_id,
                score=baseline_score,
            )
        if result_score is not None:
            await store_linked_evaluation(
                services,
                replay_id,
                result,
                "accuracy",
                EvaluationDataType.FLOAT,
                version_id,
                score=result_score,
            )

    response = await client.get(f"experiment-runs/{run_id}/evaluation-aggregates")

    assert response.status_code == 200
    [aggregate] = response.json()
    assert aggregate["baseline"]["count"] == 2
    assert aggregate["result"]["count"] == 2
    assert aggregate["paired"]["baseline"]["count"] == 1
    assert aggregate["paired"]["baseline"]["mean"] == pytest.approx(0.5)
    assert aggregate["paired"]["result"]["count"] == 1
    assert aggregate["paired"]["result"]["mean"] == pytest.approx(0.5)
