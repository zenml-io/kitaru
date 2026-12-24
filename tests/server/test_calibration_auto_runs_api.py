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
"""Tests for the calibration auto run routes over fake repositories."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
from test_calibration_auto_run_service import Harness

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.rest.dependencies import get_job_service
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
)
from kitaru.server.domain.connection import ConnectionNotFound
from kitaru.server.domain.job import Job
from kitaru_test_support.calibration_auto_runs import AUTO_RUN_ACTOR
from kitaru_test_support.sessions import create_session


class _FailingJobService:
    """Job service whose evaluation jobs can never be created."""

    evaluation_pair_limit = 100

    async def create_evaluations(self, *args: object, **kwargs: object) -> Job:
        """Fail as a deleted connection does."""
        _ = args, kwargs
        raise ConnectionNotFound(uuid.uuid4())

    async def get_jobs(self, *args: object, **kwargs: object) -> list[Job]:
        """Return no in-flight jobs."""
        _ = args, kwargs
        return []


@pytest.fixture
async def harness() -> Harness:
    """Provide fakes with labels in every set and a calibrated start version."""
    harness = Harness()
    await harness.setup()
    await harness.tested_version(None, train_wrong=4, validation_right=10)
    return harness


@pytest.fixture
async def client(harness: Harness) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app backed by the harness fakes."""
    transport = httpx.ASGITransport(app=harness.build_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_start_read_and_pause(
    client: httpx.AsyncClient, harness: Harness
) -> None:
    """Preflight, start, read, list, and pause an auto run."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/calibration-auto-runs"
    preflight = (await client.get(f"{base}/preflight")).json()
    assert preflight["ok"] is True
    assert preflight["version"] == 1

    response = await client.post(base, json={"max_rounds": 3})
    assert response.status_code == 201
    created = response.json()
    assert created["status"] == "running"
    assert created["rounds"][0]["best"] is True
    assert created["rounds"][0]["validation_agreement"] == 0.5
    assert created["rounds"][0]["train_disagreements"] == 4
    assert (await client.post(base, json={})).status_code == 409

    path = f"{base}/{created['id']}"
    assert (await client.get(path)).json()["id"] == created["id"]
    listed = (await client.get(base)).json()
    assert [item["id"] for item in listed["items"]] == [created["id"]]
    paused = await client.post(f"{path}/pause")
    assert paused.json()["status"] == "paused"
    assert (await client.get(f"{base}/{uuid.uuid4()}")).status_code == 404


async def test_invalid_settings_are_rejected(
    client: httpx.AsyncClient, harness: Harness
) -> None:
    """Reject out-of-range rounds and targets."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/calibration-auto-runs"
    assert (await client.post(base, json={"max_rounds": 0})).status_code == 422
    assert (await client.post(base, json={"target_agreement": 1.5})).status_code == 422


async def test_stop_step_scores_the_best_version_on_test(
    client: httpx.AsyncClient, harness: Harness
) -> None:
    """Start the test calibration of the best version when a rule stops the run."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/calibration-auto-runs"
    created = (await client.post(base, json={"max_rounds": 1})).json()
    await harness.tested_version(1, train_wrong=3, validation_right=12, test_right=5)
    step = await client.post(f"{base}/{created['id']}/next", json={"version": 2})
    assert step.status_code == 200, step.text
    body = step.json()
    assert (body["action"], body["reason"]) == ("stop", "budget")
    auto_run = body["auto_run"]
    assert auto_run["status"] == "completed"
    assert auto_run["test"]["version"] == 2
    assert auto_run["test"]["agreement"] == 1.0
    # 5/5 on test is not below 12/20 on validation.
    assert auto_run["generalizes"] is True


async def test_finish_scores_the_best_version_so_far_on_test(
    client: httpx.AsyncClient, harness: Harness
) -> None:
    """Stop a running run by request and test its best version without accepting."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/calibration-auto-runs"
    created = (await client.post(base, json={"max_rounds": 5})).json()
    path = f"{base}/{created['id']}"
    await harness.tested_version(1, train_wrong=3, validation_right=12, test_right=5)
    step = (await client.post(f"{path}/next", json={"version": 2})).json()
    assert step["action"] == "continue"

    response = await client.post(f"{path}/finish")
    assert response.status_code == 200, response.text
    finished = response.json()
    assert finished["stop_reason"] == "finished_by_user"
    assert finished["status"] == "completed"
    assert finished["test"]["version"] == 2
    assert finished["generalizes"] is True
    version = await harness.plugins.get_version(harness.evaluator_id, 2)
    assert version.state is PluginVersionState.TESTED

    step = (await client.post(f"{path}/next")).json()
    assert (step["action"], step["reason"]) == ("stop", "finished_by_user")
    again = await client.post(f"{path}/finish")
    assert again.status_code == 200, again.text
    assert again.json()["test"]["run_id"] == finished["test"]["run_id"]
    missing = await client.post(f"{base}/{uuid.uuid4()}/finish")
    assert missing.status_code == 404


async def test_test_scoring_that_cannot_start_stops_the_run_as_failed(
    harness: Harness,
) -> None:
    """Commit the stop and show the error when the test jobs cannot be created."""
    app = harness.build_app()
    app.dependency_overrides[get_job_service] = lambda: _FailingJobService()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        base = f"/api/v1/evaluators/{harness.evaluator_id}/calibration-auto-runs"
        created = (await client.post(base, json={"max_rounds": 1})).json()
        await harness.tested_version(
            1, train_wrong=3, validation_right=12, test_right=5
        )
        # A test label the best version has not scored needs a scoring job.
        session = await create_session(
            harness.sessions,
            AUTO_RUN_ACTOR.account.id,
            agent_id=uuid.uuid4(),
            status=SessionStatus.COMPLETED,
        )
        await harness.expectations.create_expectation(
            harness.evaluator_id,
            EvaluatorExpectationCreate(
                session_id=session.id,
                name="accuracy",
                passed=True,
                split=ExpectationSplit.TEST,
            ),
            AUTO_RUN_ACTOR,
        )

        step = await client.post(f"{base}/{created['id']}/next", json={"version": 2})
        assert step.status_code == 200, step.text
        auto_run = step.json()["auto_run"]
        assert auto_run["status"] == "failed"
        assert auto_run["test"] is None
        assert "was not found" in auto_run["test_error"]

        again = await client.post(f"{base}/{created['id']}/next")
        assert again.status_code == 200, again.text
        assert again.json()["auto_run"]["test_error"] == auto_run["test_error"]
        restarted = await client.post(base, json={"max_rounds": 1})
        assert restarted.status_code == 201, restarted.text
