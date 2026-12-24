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
"""Tests for the evaluator expectation SDK methods."""

import uuid
from collections.abc import AsyncGenerator

import pytest
from pydantic import ValidationError

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationUpdateRequest,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.session import SessionStatus
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError, NotFoundError
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_evaluator_expectation_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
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
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")

Setup = tuple[KitaruAPIClient, uuid.UUID, uuid.UUID]


@pytest.fixture
async def setup() -> AsyncGenerator[Setup, None]:
    """Provide an API client with an evaluator id and a session id."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    plugins = FakePluginRepository()
    evaluations = FakeEvaluationRepository(plugins)
    sessions = FakeSessionRepository(evaluations=evaluations)
    expectation_repository = FakeEvaluatorExpectationRepository(sessions, evaluations)
    service = EvaluatorExpectationService(
        repository=expectation_repository,
        plugin_repository=plugins,
        session_repository=sessions,
        root_cause_repository=FakeCalibrationRootCauseRepository(
            FakeCalibrationRunRepository(expectation_repository, evaluations)
        ),
    )
    evaluator = await create_plugin(
        plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
    )
    await plugins.create_version(
        evaluator.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        None,
    )
    session = await create_session(
        sessions, ACCOUNT.id, agent_id=uuid.uuid4(), status=SessionStatus.COMPLETED
    )
    app.dependency_overrides[get_evaluator_expectation_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        yield client, evaluator.id, session.id


async def test_expectation_lifecycle(setup: Setup) -> None:
    """Create, list, update, and delete an expectation through the SDK."""
    client, evaluator_id, session_id = setup
    created = await client.evaluators.create_expectation(
        evaluator_id,
        EvaluatorExpectationCreateRequest(
            session_id=session_id,
            name="accuracy",
            score=0.8,
            tolerance=0.1,
            status=ExpectationStatus.PROPOSED,
            split=ExpectationSplit.VALIDATION,
        ),
    )
    assert created.evaluator_id == evaluator_id
    assert created.score == 0.8

    page = await client.evaluators.list_expectations(evaluator_id)
    assert [item.id for item in page.items] == [created.id]
    assert [
        item.id async for item in client.evaluators.iter_expectations(evaluator_id)
    ] == [created.id]

    confirmed = await client.evaluators.confirm_expectations(
        evaluator_id, EvaluatorExpectationConfirmRequest(expectation_ids=[created.id])
    )
    assert [item.status for item in confirmed] == [ExpectationStatus.CONFIRMED]

    updated = await client.evaluators.update_expectation(
        evaluator_id, created.id, EvaluatorExpectationUpdateRequest(passed=True)
    )
    assert updated.passed is True
    assert updated.score == 0.8

    await client.evaluators.delete_expectation(evaluator_id, created.id)
    with pytest.raises(NotFoundError):
        await client.evaluators.delete_expectation(evaluator_id, created.id)


def test_update_request_rejects_a_split() -> None:
    """Refuse to move an expectation to another set after creation."""
    with pytest.raises(ValidationError):
        EvaluatorExpectationUpdateRequest.model_validate({"split": "test"})


async def test_create_conflict(setup: Setup) -> None:
    """Raise on a second expectation for the same session and name."""
    client, evaluator_id, session_id = setup
    request = EvaluatorExpectationCreateRequest(
        session_id=session_id, name="accuracy", passed=True
    )
    await client.evaluators.create_expectation(evaluator_id, request)
    with pytest.raises(APIError) as error:
        await client.evaluators.create_expectation(evaluator_id, request)
    assert error.value.status_code == 409


async def test_get_calibration(setup: Setup) -> None:
    """Read a version's calibration limited to one set."""
    client, evaluator_id, session_id = setup
    created = await client.evaluators.create_expectation(
        evaluator_id,
        EvaluatorExpectationCreateRequest(
            session_id=session_id,
            name="accuracy",
            passed=True,
            split=ExpectationSplit.TRAIN,
        ),
    )

    calibration = await client.evaluators.get_calibration(
        evaluator_id, 1, name="accuracy", split=ExpectationSplit.TRAIN
    )

    assert calibration.version == 1
    assert calibration.split == ExpectationSplit.TRAIN
    assert [row.expectation.id for row in calibration.rows] == [created.id]
    assert calibration.rows[0].evaluation is None
    assert [item.split for item in calibration.splits] == [ExpectationSplit.TRAIN]
    assert calibration.splits[0].summary.labeled == 1
    with pytest.raises(NotFoundError):
        await client.evaluators.get_calibration(evaluator_id, 9)


async def test_test_proposal_is_hidden_until_labeled(setup: Setup) -> None:
    """Withhold a test proposal's result from responses until a person labels it."""
    client, evaluator_id, session_id = setup
    created = await client.evaluators.create_expectation(
        evaluator_id,
        EvaluatorExpectationCreateRequest(
            session_id=session_id,
            name="accuracy",
            score=0.2,
            tolerance=0.1,
            passed=False,
            value="bad",
            note="agent reasoning",
            status=ExpectationStatus.PROPOSED,
            source=ExpectationSource.AGENT,
            split=ExpectationSplit.TEST,
        ),
    )
    page = await client.evaluators.list_expectations(evaluator_id)
    for item in (created, *page.items):
        assert item.proposal_hidden is True
        assert (item.score, item.value, item.passed, item.tolerance, item.note) == (
            None,
            None,
            None,
            None,
            None,
        )
        assert item.status is ExpectationStatus.PROPOSED
        assert item.source is ExpectationSource.AGENT

    with pytest.raises(APIError) as error:
        await client.evaluators.confirm_expectations(
            evaluator_id,
            EvaluatorExpectationConfirmRequest(expectation_ids=[created.id]),
        )
    assert error.value.status_code == 409
    with pytest.raises(APIError) as error:
        await client.evaluators.update_expectation(
            evaluator_id,
            created.id,
            EvaluatorExpectationUpdateRequest(status=ExpectationStatus.CONFIRMED),
        )
    assert error.value.status_code == 409

    labeled = await client.evaluators.update_expectation(
        evaluator_id,
        created.id,
        EvaluatorExpectationUpdateRequest(
            passed=True, status=ExpectationStatus.CONFIRMED
        ),
    )
    assert labeled.proposal_hidden is False
    assert (labeled.passed, labeled.score, labeled.value, labeled.note) == (
        True,
        None,
        None,
        None,
    )
    assert labeled.status is ExpectationStatus.CONFIRMED
    assert labeled.source is ExpectationSource.HUMAN
