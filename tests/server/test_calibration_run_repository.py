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
"""Tests for the calibration run repository implementations."""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.calibration_run_repository import (
    SQLCalibrationRunRepository,
)
from kitaru.server.adapters.db.repositories.evaluation_repository import (
    SQLEvaluationRepository,
)
from kitaru.server.adapters.db.repositories.evaluator_expectation_repository import (
    SQLEvaluatorExpectationRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.calibration_run import (
    CalibrationLabelChangeCounts,
    CalibrationRun,
    CalibrationRunNotFound,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import (
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
)
from kitaru.server.domain.session import Session
from kitaru.server.utils import hash_params
from kitaru_test_support import (
    FakeCalibrationRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakeJobRepository,
    FakePluginRepository,
    FakeSessionRepository,
)

SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")
SPLIT = ExpectationSplit.VALIDATION


class Setup(NamedTuple):
    """Calibration run repository with its collaborators."""

    repository: CalibrationRunRepository
    expectations: EvaluatorExpectationRepository
    evaluations: EvaluationRepository
    plugins: PluginRepository
    sessions: SessionRepository
    jobs: JobRepository
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    evaluator_id: uuid.UUID
    version: PluginVersion


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each calibration run repository and its collaborators."""
    if request.param == "fake":
        plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(plugins)
        sessions = FakeSessionRepository(evaluations=evaluations)
        expectations = FakeEvaluatorExpectationRepository(sessions, evaluations)
        jobs = FakeJobRepository()
        owner_id = uuid.uuid4()
        evaluator = await plugins.create(
            Plugin(owner_id=owner_id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            FakeCalibrationRunRepository(expectations, evaluations, jobs),
            expectations,
            evaluations,
            plugins,
            sessions,
            jobs,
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
            SQLCalibrationRunRepository(session),
            SQLEvaluatorExpectationRepository(session),
            SQLEvaluationRepository(session),
            sql_plugins,
            SQLSessionRepository(session, engine),
            SQLJobRepository(session),
            owner.id,
            agent.id,
            evaluator.id,
            await sql_plugins.create_version(evaluator.id, SOURCE, None),
        )


async def _expect(
    setup: Setup,
    number: int,
    passed: bool = True,
    split: ExpectationSplit = SPLIT,
    status: ExpectationStatus = ExpectationStatus.CONFIRMED,
) -> EvaluatorExpectation:
    """Store a session and an expectation for it."""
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
            passed=passed,
            note="why",
            split=split,
            status=status,
        )
    )


async def _score(setup: Setup, session_id: uuid.UUID, passed: bool) -> Evaluation:
    """Store an evaluation of the setup's version."""
    result = EvaluationResult(name="accuracy", score=passed)
    stored = await setup.evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=setup.owner_id,
                evaluator_version_id=setup.version.id,
                session_id=session_id,
                name=result.name,
                data_type=result.data_type,
                score=result.score,
                evaluator_params={},
                params_hash=hash_params({}),
            )
        ],
        None,
    )
    return stored[0]


def _run(setup: Setup, split: ExpectationSplit = SPLIT) -> CalibrationRun:
    """Build an unstored run of the setup's version."""
    return CalibrationRun(
        owner_id=setup.owner_id,
        evaluator_id=setup.evaluator_id,
        evaluator_version_id=setup.version.id,
        version=setup.version.version,
        split=split,
        params_hash=hash_params({}),
    )


async def test_create_links_jobs_and_derives_status(setup: Setup) -> None:
    """Load the run with the progress of the jobs it waits on."""
    job = await setup.jobs.create(Job(owner_id=setup.owner_id, kind=JobKind.EVALUATION))
    run = await setup.repository.create(_run(setup), [job.id])
    assert run.created is not None
    assert [item.job_id for item in run.jobs] == [job.id]
    assert run.status.value == "pending"

    now = datetime.now(UTC)
    job.start(now)
    job.settle(JobStatus.FAILED, "boom", now + timedelta(seconds=1))
    await setup.jobs.update(job)
    loaded = await setup.repository.get(run.id)
    assert loaded.status.value == "failed"
    assert loaded.finished_at == now + timedelta(seconds=1)

    with pytest.raises(CalibrationRunNotFound):
        await setup.repository.get(uuid.uuid4())


async def test_snapshot_copies_confirmed_labels_of_the_set(setup: Setup) -> None:
    """Copy confirmed expectations of the run's set, and keep them after edits."""
    kept = await _expect(setup, 1)
    await _expect(setup, 2, status=ExpectationStatus.PROPOSED)
    await _expect(setup, 3, split=ExpectationSplit.TEST)
    run = await setup.repository.create(_run(setup), [])
    assert await setup.repository.snapshot_labels(run) == 1
    assert await setup.repository.list_current_labels(
        run
    ) == await setup.repository.list_labels(run.id)

    await setup.expectations.update(kept.update_expected(None, "x", None, None))
    labels = await setup.repository.list_labels(run.id)
    assert [label.expectation_id for label in labels] == [kept.id]
    assert labels[0].passed is True
    assert labels[0].value is None
    assert labels[0].note == "why"
    assert labels[0].to_expectation(setup.evaluator_id).model_dump(
        exclude={"updated"}
    ) == kept.model_dump(exclude={"updated"})

    await setup.expectations.delete(kept.id)
    assert len(await setup.repository.list_labels(run.id)) == 1


async def test_label_pairs_respect_the_cutoff(setup: Setup) -> None:
    """Pair copied labels with the newest evaluation up to a cutoff."""
    label = await _expect(setup, 1)
    run = await setup.repository.create(_run(setup), [])
    await setup.repository.snapshot_labels(run)
    before = datetime.now(UTC)
    evaluation = await _score(setup, label.session_id, False)

    pairs = await setup.repository.list_label_pairs(run, setup.version.id, None)
    assert [pair.evaluation.id if pair.evaluation else None for pair in pairs] == [
        evaluation.id
    ]
    cut = await setup.repository.list_label_pairs(run, setup.version.id, before)
    assert [pair.evaluation for pair in cut] == [None]


async def test_runs_order_and_filter(setup: Setup) -> None:
    """Find the latest and previous runs, and list them newest first."""
    first = await setup.repository.create(_run(setup), [])
    other = await setup.repository.create(_run(setup, ExpectationSplit.TEST), [])
    second = await setup.repository.create(_run(setup), [])
    latest = await setup.repository.get_latest_run(setup.version.id, SPLIT)
    assert latest is not None and latest.id == second.id
    previous = await setup.repository.get_previous_run(second)
    assert previous is not None and previous.id == first.id
    assert await setup.repository.get_previous_run(first) is None

    runs, _ = await setup.repository.query(
        CalibrationRunFilter(evaluator_id=setup.evaluator_id)
    )
    assert [run.id for run in runs] == [second.id, other.id, first.id]
    runs, _ = await setup.repository.query(
        CalibrationRunFilter(
            evaluator_id=setup.evaluator_id, split=ExpectationSplit.TEST, version=1
        )
    )
    assert [run.id for run in runs] == [other.id]

    second.record_snapshot(4, first.id, CalibrationLabelChangeCounts(added=1))
    updated = await setup.repository.update(second)
    assert updated.labels == 4
    assert updated.previous_run_id == first.id
    assert updated.label_changes == CalibrationLabelChangeCounts(added=1)


async def test_unqueued_sessions_skip_scored_ones_and_link_jobs(setup: Setup) -> None:
    """List the snapshot's unscored sessions and link a job queued for them."""
    scored = await _expect(setup, 1)
    unscored = await _expect(setup, 2)
    await _score(setup, scored.session_id, True)
    run = await setup.repository.create(_run(setup), [])
    await setup.repository.snapshot_labels(run)
    assert await setup.repository.list_unqueued_sessions(run) == [
        (unscored.session_id, setup.agent_id)
    ]

    job = await setup.jobs.create(Job(owner_id=setup.owner_id, kind=JobKind.EVALUATION))
    linked = await setup.repository.link_jobs(run, [job.id])
    assert [item.job_id for item in linked.jobs] == [job.id]
    assert [item.job_id for item in (await setup.repository.get(run.id)).jobs] == [
        job.id
    ]
