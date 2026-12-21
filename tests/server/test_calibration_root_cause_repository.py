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
"""Tests for the calibration root cause repository implementations."""

import uuid
from collections.abc import AsyncGenerator
from typing import NamedTuple

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.calibration_root_cause_repository import (
    SQLCalibrationRootCauseRepository,
)
from kitaru.server.adapters.db.repositories.calibration_run_repository import (
    SQLCalibrationRunRepository,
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
from kitaru.server.application.interfaces.calibration_root_cause_repository import (
    CalibrationRootCauseRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseFilter,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    CalibrationRootCauseNotFound,
    DuplicateRootCauseTitle,
    EvaluatorVersionChange,
    RootCauseAssignment,
)
from kitaru.server.domain.calibration_run import CalibrationRun
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.plugin import (
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
)
from kitaru.server.domain.session import Session
from kitaru.server.utils import hash_params
from kitaru_test_support import (
    FakeCalibrationRootCauseRepository,
    FakeCalibrationRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
)

SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")
SPLIT = ExpectationSplit.TRAIN


class Setup(NamedTuple):
    """Root cause repository with its collaborators."""

    repository: CalibrationRootCauseRepository
    runs: CalibrationRunRepository
    expectations: EvaluatorExpectationRepository
    plugins: PluginRepository
    sessions: SessionRepository
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    evaluator_id: uuid.UUID
    version: PluginVersion


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each root cause repository and its collaborators."""
    if request.param == "fake":
        plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(plugins)
        sessions = FakeSessionRepository(evaluations=evaluations)
        expectations = FakeEvaluatorExpectationRepository(sessions, evaluations)
        runs = FakeCalibrationRunRepository(expectations, evaluations)
        owner_id = uuid.uuid4()
        evaluator = await plugins.create(
            Plugin(owner_id=owner_id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            FakeCalibrationRootCauseRepository(runs),
            runs,
            expectations,
            plugins,
            sessions,
            owner_id,
            uuid.uuid4(),
            evaluator.id,
            await plugins.create_version(evaluator.id, SOURCE, None),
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
            SQLCalibrationRootCauseRepository(session),
            SQLCalibrationRunRepository(session),
            SQLEvaluatorExpectationRepository(session),
            sql_plugins,
            SQLSessionRepository(session, engine),
            owner.id,
            agent.id,
            evaluator.id,
            await sql_plugins.create_version(evaluator.id, SOURCE, None),
        )


def _root_cause(setup: Setup, title: str) -> CalibrationRootCause:
    """Build an unstored root cause of the setup's evaluator."""
    return CalibrationRootCause(
        owner_id=setup.owner_id,
        evaluator_id=setup.evaluator_id,
        title=title,
        source=ExpectationSource.AGENT,
    )


async def _run_with_labels(
    setup: Setup, count: int
) -> tuple[CalibrationRun, list[EvaluatorExpectation]]:
    """Store labels and a run whose snapshot copies them."""
    labels = []
    for number in range(count):
        session = await setup.sessions.create(
            Session(
                owner_id=setup.owner_id,
                agent_id=setup.agent_id,
                number=number + 1,
                origin="recorded",
            )
        )
        labels.append(
            await setup.expectations.create(
                EvaluatorExpectation(
                    owner_id=setup.owner_id,
                    evaluator_id=setup.evaluator_id,
                    session_id=session.id,
                    name="accuracy",
                    passed=True,
                    split=SPLIT,
                )
            )
        )
    run = await setup.runs.create(
        CalibrationRun(
            owner_id=setup.owner_id,
            evaluator_id=setup.evaluator_id,
            evaluator_version_id=setup.version.id,
            version=setup.version.version,
            split=SPLIT,
            params_hash=hash_params({}),
        ),
        [],
    )
    await setup.runs.snapshot_labels(run)
    return run, labels


async def test_root_cause_titles_are_unique_per_evaluator(setup: Setup) -> None:
    """Reject a second root cause or a rename onto a taken title."""
    first = await setup.repository.create(_root_cause(setup, "One"))
    second = await setup.repository.create(_root_cause(setup, "Two"))
    assert first.created is not None
    with pytest.raises(DuplicateRootCauseTitle):
        await setup.repository.create(_root_cause(setup, "One"))
    found = await setup.repository.get_by_title(setup.evaluator_id, "One")
    assert found is not None
    assert found.id == first.id
    assert await setup.repository.get_by_title(setup.evaluator_id, "Three") is None
    page, cursor = await setup.repository.query(
        CalibrationRootCauseFilter(evaluator_id=setup.evaluator_id, sort="created:asc")
    )
    assert [item.title for item in page] == ["One", "Two"]
    assert cursor is None
    assert [item.id for item in await setup.repository.get_many([second.id])] == [
        second.id
    ]
    # The failed rename stays pending in the SQL session, so it comes last.
    second.title = "One"
    with pytest.raises(DuplicateRootCauseTitle):
        await setup.repository.update(second)


async def test_assignments_upsert_and_follow_the_newest_run(setup: Setup) -> None:
    """Move an assignment, unassign, and read the newest run's assignments."""
    first = await setup.repository.create(_root_cause(setup, "One"))
    second = await setup.repository.create(_root_cause(setup, "Two"))
    assert (
        await setup.repository.list_version_assignments(setup.version.id, SPLIT, None)
        is None
    )
    run, labels = await _run_with_labels(setup, 2)
    await setup.repository.save_assignments(
        [
            RootCauseAssignment(
                run_id=run.id, expectation_id=label.id, root_cause_id=first.id
            )
            for label in labels
        ]
    )
    await setup.repository.save_assignments(
        [
            RootCauseAssignment(
                run_id=run.id, expectation_id=labels[0].id, root_cause_id=second.id
            )
        ]
    )
    assigned = await setup.repository.list_run_assignments(run.id)
    assert {item.expectation_id: item.root_cause_id for item in assigned} == {
        labels[0].id: second.id,
        labels[1].id: first.id,
    }
    latest = await setup.repository.list_version_assignments(
        setup.version.id, SPLIT, None
    )
    assert latest == assigned
    assert (
        await setup.repository.list_version_assignments(setup.version.id, SPLIT, run.id)
        is None
    )
    await setup.repository.delete_assignments(run.id, [labels[0].id])
    remaining = await setup.repository.list_run_assignments(run.id)
    assert [item.expectation_id for item in remaining] == [labels[1].id]
    await setup.repository.delete(first.id)
    assert await setup.repository.list_run_assignments(run.id) == []
    with pytest.raises(CalibrationRootCauseNotFound):
        await setup.repository.save_assignments(
            [
                RootCauseAssignment(
                    run_id=run.id, expectation_id=labels[1].id, root_cause_id=first.id
                )
            ]
        )


async def test_change_lines_upsert_and_clear(setup: Setup) -> None:
    """Replace a version's line per root cause and remove it."""
    first = await setup.repository.create(_root_cause(setup, "One"))
    second = await setup.repository.create(_root_cause(setup, "Two"))
    version_id = setup.version.id
    await setup.repository.save_changes(
        [
            EvaluatorVersionChange(
                evaluator_version_id=version_id, root_cause_id=first.id, change="A"
            ),
            EvaluatorVersionChange(
                evaluator_version_id=version_id, root_cause_id=second.id, change="B"
            ),
        ]
    )
    await setup.repository.save_changes(
        [
            EvaluatorVersionChange(
                evaluator_version_id=version_id, root_cause_id=first.id, change="C"
            )
        ]
    )
    changes = await setup.repository.list_changes(version_id)
    assert {item.root_cause_id: item.change for item in changes} == {
        first.id: "C",
        second.id: "B",
    }
    assert all(item.created is not None for item in changes)
    named = await setup.repository.list_root_cause_changes(second.id)
    assert [item.change for item in named] == ["B"]
    await setup.repository.delete_changes(version_id, [second.id])
    assert [
        item.change for item in await setup.repository.list_changes(version_id)
    ] == ["C"]
    await setup.repository.delete(first.id)
    assert await setup.repository.list_changes(version_id) == []
