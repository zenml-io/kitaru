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
"""Tests for the calibration run SDK methods."""

import uuid

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangeKind,
    CalibrationRunListParams,
    CalibrationRunStatus,
    ExpectationSplit,
)
from kitaru.api_models.v1.session import SessionStatus
from kitaru.client.exceptions import NotFoundError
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


async def test_calibration_run_round_trip() -> None:
    """List and read runs, their frozen calibration, and label changes."""
    plugins = FakePluginRepository()
    evaluations = FakeEvaluationRepository(plugins)
    sessions = FakeSessionRepository(evaluations=evaluations)
    expectation_repository = FakeEvaluatorExpectationRepository(sessions, evaluations)
    run_repository = FakeCalibrationRunRepository(expectation_repository, evaluations)
    root_causes = FakeCalibrationRootCauseRepository(run_repository)
    expectations = EvaluatorExpectationService(
        repository=expectation_repository,
        plugin_repository=plugins,
        session_repository=sessions,
        root_cause_repository=root_causes,
    )
    runs = CalibrationRunService(
        repository=run_repository,
        plugin_repository=plugins,
        root_cause_repository=root_causes,
    )
    evaluator = await create_plugin(plugins, ACCOUNT.id, PluginKind.EVALUATOR, "acc")
    await plugins.create_version(
        evaluator.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        None,
    )
    session = await create_session(
        sessions, ACCOUNT.id, agent_id=uuid.uuid4(), status=SessionStatus.COMPLETED
    )
    expectation = await expectations.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session.id, name="acc", passed=True, split=ExpectationSplit.TRAIN
        ),
        ACTOR,
    )
    first = await runs.start_run(evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR)
    await expectations.update_expectation(
        evaluator.id, expectation.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    second = await runs.start_run(
        evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR
    )

    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_calibration_run_service] = lambda: runs
    app.dependency_overrides[authorize] = lambda: ACTOR
    async with asgi_api_client(app) as client:
        page = await client.evaluators.list_calibration_runs(
            evaluator.id, CalibrationRunListParams(version=1)
        )
        assert [item.id for item in page.items] == [second.id, first.id]
        assert [
            item.id
            async for item in client.evaluators.iter_calibration_runs(
                evaluator.id, CalibrationRunListParams(size=1)
            )
        ] == [second.id, first.id]
        run = await client.evaluators.get_calibration_run(evaluator.id, first.id)
        assert run.status is CalibrationRunStatus.COMPLETED
        assert run.labels == 1

        frozen = await client.evaluators.get_calibration_run_calibration(
            evaluator.id, first.id, name="acc"
        )
        assert [row.expectation.passed for row in frozen.rows] == [True]

        changes = await client.evaluators.list_calibration_run_label_changes(
            evaluator.id, second.id
        )
        assert changes.previous_run_id == first.id
        assert [change.kind for change in changes.changes] == [
            CalibrationLabelChangeKind.CHANGED
        ]
        with pytest.raises(NotFoundError):
            await client.evaluators.get_calibration_run(evaluator.id, uuid.uuid4())
