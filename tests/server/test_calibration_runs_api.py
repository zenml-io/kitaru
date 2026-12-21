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
"""Tests for the calibration run routes over fake repositories."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_run_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru_test_support import (
    FakeCalibrationRootCauseRepository,
    FakeCalibrationRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
    create_plugin,
    create_session,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


class Fakes:
    """Services over fake repositories, shared by the app and the test."""

    def __init__(self) -> None:
        """Wire the fakes and the services."""
        self.plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(self.plugins)
        self.sessions = FakeSessionRepository(evaluations=evaluations)
        expectations = FakeEvaluatorExpectationRepository(self.sessions, evaluations)
        run_repository = FakeCalibrationRunRepository(expectations, evaluations)
        root_causes = FakeCalibrationRootCauseRepository(run_repository)
        self.expectations = EvaluatorExpectationService(
            repository=expectations,
            plugin_repository=self.plugins,
            session_repository=self.sessions,
            root_cause_repository=root_causes,
        )
        self.runs = CalibrationRunService(
            repository=run_repository,
            plugin_repository=self.plugins,
            root_cause_repository=root_causes,
        )


@pytest.fixture
def fakes() -> Fakes:
    """Provide fresh fakes."""
    return Fakes()


@pytest.fixture
async def client(fakes: Fakes) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with a fake-backed run service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_calibration_run_service] = lambda: fakes.runs
    app.dependency_overrides[authorize] = lambda: ACTOR
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_run_routes(client: httpx.AsyncClient, fakes: Fakes) -> None:
    """Read runs, their frozen calibration, and their label changes."""
    evaluator = await create_plugin(
        fakes.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
    )
    await fakes.plugins.create_version(evaluator.id, SOURCE, None)
    session = await create_session(
        fakes.sessions,
        ACCOUNT.id,
        agent_id=uuid.uuid4(),
        status=SessionStatus.COMPLETED,
    )
    expectation = await fakes.expectations.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session.id,
            name="accuracy",
            passed=True,
            split=ExpectationSplit.TRAIN,
        ),
        ACTOR,
    )
    first = await fakes.runs.start_run(
        evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR
    )
    await fakes.expectations.update_expectation(
        evaluator.id, expectation.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    second = await fakes.runs.start_run(
        evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR
    )
    base = f"/api/v1/evaluators/{evaluator.id}/calibration-runs"

    listed = await client.get(base, params={"version": 1, "size": 1})
    assert listed.status_code == 200
    assert [item["id"] for item in listed.json()["items"]] == [str(second.id)]
    assert listed.json()["next_cursor"] is not None
    item = listed.json()["items"][0]
    assert item["status"] == "completed"
    assert item["previous_run_id"] == str(first.id)
    assert item["label_changes"] == {"added": 0, "removed": 0, "changed": 1}

    response = await client.get(f"{base}/{first.id}/calibration")
    assert response.status_code == 200
    frozen = response.json()
    assert frozen["split"] == "train"
    assert [row["expectation"]["passed"] for row in frozen["rows"]] == [True]

    response = await client.get(f"{base}/{second.id}/label-changes")
    assert response.status_code == 200
    assert [change["kind"] for change in response.json()["changes"]] == ["changed"]

    response = await client.get(f"{base}/{uuid.uuid4()}")
    assert response.status_code == 404
    response = await client.get(f"/api/v1/evaluators/{uuid.uuid4()}/calibration-runs")
    assert response.status_code == 404
    response = await client.get(base, params={"version": 0})
    assert response.status_code == 422
