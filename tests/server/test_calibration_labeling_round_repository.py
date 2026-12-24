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
"""Tests for the calibration labeling round repository implementations."""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.evaluator_expectation_repository import (
    SQLEvaluatorExpectationRepository,
)
from kitaru.server.adapters.db.repositories.labeling_round_repository import (
    SQLCalibrationLabelingRoundRepository,
)
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.calibration_labeling_round_repository import (
    CalibrationLabelingRoundRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.calibration_labeling_round import (
    ActiveCalibrationLabelingRound,
    CalibrationLabelingRound,
    CalibrationLabelingRoundNotFound,
    CalibrationLabelingRoundProgress,
)
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.plugin import Plugin, PluginKind, PluginNotFound
from kitaru.server.domain.session import Session
from kitaru_test_support import (
    FakeCalibrationLabelingRoundRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
)


class Setup(NamedTuple):
    """Labeling round repository with its collaborators."""

    repository: CalibrationLabelingRoundRepository
    expectations: EvaluatorExpectationRepository
    sessions: SessionRepository
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    evaluator_id: uuid.UUID
    is_sql: bool


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each labeling round repository and its collaborators."""
    if request.param == "fake":
        plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(plugins)
        sessions = FakeSessionRepository(evaluations=evaluations)
        expectations = FakeEvaluatorExpectationRepository(sessions, evaluations)
        owner_id = uuid.uuid4()
        evaluator = await plugins.create(
            Plugin(owner_id=owner_id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            FakeCalibrationLabelingRoundRepository(expectations),
            expectations,
            sessions,
            owner_id,
            uuid.uuid4(),
            evaluator.id,
            False,
        )
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="assistant")
        )
        evaluator = await SQLPluginRepository(session).create(
            Plugin(owner_id=owner.id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            SQLCalibrationLabelingRoundRepository(session),
            SQLEvaluatorExpectationRepository(session),
            SQLSessionRepository(session, engine),
            owner.id,
            agent.id,
            evaluator.id,
            True,
        )


def _round(setup: Setup) -> CalibrationLabelingRound:
    return CalibrationLabelingRound(
        owner_id=setup.owner_id, evaluator_id=setup.evaluator_id, target=3
    )


async def _create_expectation(
    setup: Setup, number: int, status: ExpectationStatus, split: ExpectationSplit
) -> EvaluatorExpectation:
    session = await setup.sessions.create(
        Session(
            owner_id=setup.owner_id,
            agent_id=setup.agent_id,
            number=number,
            origin="recorded",
        )
    )
    return await setup.expectations.create(
        EvaluatorExpectation(
            owner_id=setup.owner_id,
            evaluator_id=setup.evaluator_id,
            session_id=session.id,
            name="accuracy",
            passed=True,
            split=split,
            status=status,
        )
    )


async def test_create_get_and_update(setup: Setup) -> None:
    """Round-trip a labeling round and store its outcome."""
    created = await setup.repository.create(_round(setup))
    assert created.created is not None and created.updated is not None
    loaded = await setup.repository.get(created.id, exclusive=True)
    assert loaded == created

    loaded.stop()
    updated = await setup.repository.update(loaded)
    assert updated.updated is not None and updated.updated > created.updated
    stored = await setup.repository.get(created.id)
    assert (stored.status, stored.stop_reason) == (loaded.status, loaded.stop_reason)
    assert stored.finished_at == loaded.finished_at
    with pytest.raises(CalibrationLabelingRoundNotFound):
        await setup.repository.get(uuid.uuid4())


async def test_one_running_round_per_evaluator(setup: Setup) -> None:
    """Reject a second running round, not after the first ended."""
    first = await setup.repository.create(_round(setup))
    with pytest.raises(ActiveCalibrationLabelingRound):
        await setup.repository.create(_round(setup))
    first.complete()
    await setup.repository.update(first)
    second = await setup.repository.create(_round(setup))
    page, _ = await setup.repository.query(
        CalibrationLabelingRoundFilter(evaluator_id=setup.evaluator_id)
    )
    assert [item.id for item in page] == [second.id, first.id]


async def test_create_for_a_missing_evaluator(setup: Setup) -> None:
    """Translate the evaluator foreign key into a not-found error."""
    if not setup.is_sql:
        pytest.skip("The fake keeps no foreign keys")
    labeling_round = _round(setup).model_copy(update={"evaluator_id": uuid.uuid4()})
    with pytest.raises(PluginNotFound):
        await setup.repository.create(labeling_round)


async def test_count_progress_in_a_window(setup: Setup) -> None:
    """Count expectations created inside the window, any set, confirmed apart."""
    before = datetime.now(UTC) - timedelta(seconds=1)
    created = [
        await _create_expectation(setup, number, status, split)
        for number, (status, split) in enumerate(
            [
                (ExpectationStatus.PROPOSED, ExpectationSplit.TRAIN),
                (ExpectationStatus.PROPOSED, ExpectationSplit.TEST),
                (ExpectationStatus.CONFIRMED, ExpectationSplit.VALIDATION),
            ],
            start=1,
        )
    ]
    assert await setup.repository.count_progress(
        setup.evaluator_id, before, None
    ) == CalibrationLabelingRoundProgress(proposed=3, confirmed=1)
    last = created[-1].created
    assert last is not None
    after = last + timedelta(seconds=1)
    assert (
        await setup.repository.count_progress(setup.evaluator_id, after, None)
        == CalibrationLabelingRoundProgress()
    )
    first = created[0].created
    assert first is not None
    assert await setup.repository.count_progress(
        setup.evaluator_id, before, first
    ) == CalibrationLabelingRoundProgress(proposed=1)
    assert (
        await setup.repository.count_progress(uuid.uuid4(), before, None)
        == CalibrationLabelingRoundProgress()
    )
