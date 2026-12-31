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
"""Tests for the calibration auto run repository implementations."""

import uuid
from collections.abc import AsyncGenerator
from typing import NamedTuple

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
)
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.calibration_auto_run_repository import (
    SQLCalibrationAutoRunRepository,
)
from kitaru.server.adapters.db.repositories.evaluator_expectation_repository import (
    SQLEvaluatorExpectationRepository,
)
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.calibration_auto_run_repository import (
    CalibrationAutoRunRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunFilter,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRun,
    CalibrationAutoRunNotFound,
    CalibrationAutoRunRound,
)
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.plugin import (
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
)
from kitaru.server.domain.session import Session
from kitaru_test_support import (
    FakeCalibrationAutoRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
)

SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


class Setup(NamedTuple):
    """Auto run repository with its collaborators."""

    repository: CalibrationAutoRunRepository
    expectations: EvaluatorExpectationRepository
    sessions: SessionRepository
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    evaluator_id: uuid.UUID
    versions: list[PluginVersion]


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each auto run repository and its collaborators."""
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
            FakeCalibrationAutoRunRepository(expectations),
            expectations,
            sessions,
            owner_id,
            uuid.uuid4(),
            evaluator.id,
            [await plugins.create_version(evaluator.id, SOURCE, None) for _ in "ab"],
        )
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="assistant")
        )
        sql_plugins = SQLPluginRepository(session)
        evaluator = await sql_plugins.create(
            Plugin(owner_id=owner.id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            SQLCalibrationAutoRunRepository(session),
            SQLEvaluatorExpectationRepository(session),
            SQLSessionRepository(session, engine),
            owner.id,
            agent.id,
            evaluator.id,
            [
                await sql_plugins.create_version(evaluator.id, SOURCE, None)
                for _ in "ab"
            ],
        )


def _round(version: PluginVersion, matches: int) -> CalibrationAutoRunRound:
    """Build a round of a version."""
    return CalibrationAutoRunRound(
        round=0,
        version=version.version,
        evaluator_version_id=version.id,
        validation_matches=matches,
        validation_labels=20,
        train_disagreements=4,
    )


def _auto_run(setup: Setup) -> CalibrationAutoRun:
    """Build an auto run from the first version with its baseline round."""
    auto_run = CalibrationAutoRun(
        owner_id=setup.owner_id,
        evaluator_id=setup.evaluator_id,
        start_version=1,
        max_rounds=3,
        target_agreement=0.8,
        best_version=1,
    )
    auto_run.record_round(_round(setup.versions[0], 10))
    return auto_run


async def test_create_get_and_append_rounds(setup: Setup) -> None:
    """Round-trip an auto run and append a round on update."""
    created = await setup.repository.create(_auto_run(setup))
    assert created.created is not None
    assert [item.version for item in created.rounds] == [1]
    loaded = await setup.repository.get(created.id, exclusive=True)
    assert loaded == created

    loaded.record_round(_round(setup.versions[1], 12))
    loaded.decide()
    updated = await setup.repository.update(loaded)
    assert updated.updated is not None and created.updated is not None
    assert updated.updated > created.updated
    assert [(item.round, item.version) for item in updated.rounds] == [(0, 1), (1, 2)]
    assert updated.best_version == 2
    assert updated.rounds[1].created is not None
    assert updated.status is CalibrationAutoRunStatus.RUNNING

    updated.status = CalibrationAutoRunStatus.STOPPED
    updated.stop_reason = CalibrationAutoRunStopReason.BUDGET
    stored = await setup.repository.update(updated)
    assert (await setup.repository.get(stored.id)).stop_reason is (
        CalibrationAutoRunStopReason.BUDGET
    )
    with pytest.raises(CalibrationAutoRunNotFound):
        await setup.repository.get(uuid.uuid4())


async def test_one_active_auto_run_per_evaluator(setup: Setup) -> None:
    """Reject a second running or paused auto run, not after a stop."""
    first = await setup.repository.create(_auto_run(setup))
    with pytest.raises(ActiveCalibrationAutoRun):
        await setup.repository.create(_auto_run(setup))
    assert (await setup.repository.get_active(setup.evaluator_id)) == first
    first.status = CalibrationAutoRunStatus.STOPPED
    await setup.repository.update(first)
    assert await setup.repository.get_active(setup.evaluator_id) is None
    second = await setup.repository.create(_auto_run(setup))
    page, _ = await setup.repository.query(
        CalibrationAutoRunFilter(evaluator_id=setup.evaluator_id)
    )
    assert [item.id for item in page] == [second.id, first.id]


async def test_count_confirmed_labels_per_set(setup: Setup) -> None:
    """Count only confirmed expectations, per set."""
    splits = [
        (ExpectationSplit.TRAIN, ExpectationStatus.CONFIRMED),
        (ExpectationSplit.VALIDATION, ExpectationStatus.CONFIRMED),
        (ExpectationSplit.VALIDATION, ExpectationStatus.CONFIRMED),
        (ExpectationSplit.TEST, ExpectationStatus.PROPOSED),
    ]
    for number, (split, status) in enumerate(splits, start=1):
        session = await setup.sessions.create(
            Session(
                owner_id=setup.owner_id,
                agent_id=setup.agent_id,
                number=number,
                origin="recorded",
            )
        )
        await setup.expectations.create(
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
    counts = await setup.repository.count_confirmed_labels(setup.evaluator_id)
    assert counts == {
        ExpectationSplit.TRAIN: 1,
        ExpectationSplit.VALIDATION: 2,
        ExpectationSplit.TEST: 0,
    }
