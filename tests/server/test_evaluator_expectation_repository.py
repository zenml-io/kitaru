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
"""Tests for the evaluator expectation repository implementations."""

import uuid
from collections.abc import AsyncGenerator
from typing import NamedTuple

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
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
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationFilter,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    DuplicateEvaluatorExpectation,
    EvaluatorExpectation,
    EvaluatorExpectationNotFound,
)
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import (
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginNotFound,
)
from kitaru.server.domain.session import Session, SessionNotFound
from kitaru.server.domain.task import EvaluationTask
from kitaru.server.filtering import FilterCondition
from kitaru.server.utils import hash_params
from kitaru_test_support import (
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
)

SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


class Setup(NamedTuple):
    """Evaluator expectation repository with its collaborators."""

    repository: EvaluatorExpectationRepository
    evaluations: EvaluationRepository
    plugins: PluginRepository
    sessions: SessionRepository
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    evaluator_id: uuid.UUID
    is_sql: bool


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each evaluator expectation repository and its collaborators."""
    if request.param == "fake":
        plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(plugins)
        sessions = FakeSessionRepository(evaluations=evaluations)
        owner_id = uuid.uuid4()
        evaluator = await plugins.create(
            Plugin(owner_id=owner_id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            FakeEvaluatorExpectationRepository(sessions, evaluations),
            evaluations,
            plugins,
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
        sql_plugins = SQLPluginRepository(session)
        evaluator = await sql_plugins.create(
            Plugin(owner_id=owner.id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        yield Setup(
            SQLEvaluatorExpectationRepository(session),
            SQLEvaluationRepository(session),
            sql_plugins,
            SQLSessionRepository(session, engine),
            owner.id,
            agent.id,
            evaluator.id,
            True,
        )


async def _create_session(setup: Setup, number: int = 1) -> uuid.UUID:
    """Store a session and return its id."""
    stored = await setup.sessions.create(
        Session(
            owner_id=setup.owner_id,
            agent_id=setup.agent_id,
            number=number,
            origin="recorded",
        )
    )
    return stored.id


def _expectation(
    setup: Setup, session_id: uuid.UUID, name: str = "accuracy", passed: bool = True
) -> EvaluatorExpectation:
    """Build an unstored expectation of the setup's evaluator."""
    return EvaluatorExpectation(
        owner_id=setup.owner_id,
        evaluator_id=setup.evaluator_id,
        session_id=session_id,
        name=name,
        passed=passed,
    )


async def _score(
    setup: Setup,
    evaluator_version_id: uuid.UUID,
    session_id: uuid.UUID,
    passed: bool,
    name: str = "accuracy",
    params: dict[str, JsonValue] | None = None,
) -> Evaluation:
    """Store an evaluation of an evaluator version run with params."""
    result = EvaluationResult(name=name, score=passed)
    stored = await setup.evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=setup.owner_id,
                evaluator_version_id=evaluator_version_id,
                session_id=session_id,
                name=result.name,
                data_type=result.data_type,
                score=result.score,
                evaluator_params=params or {},
                params_hash=hash_params(params or {}),
            )
        ],
        None,
    )
    return stored[0]


async def test_create_and_get(setup: Setup) -> None:
    """Round-trip every expected channel and set the timestamps."""
    session_id = await _create_session(setup)
    stored = await setup.repository.create(
        EvaluatorExpectation(
            owner_id=setup.owner_id,
            evaluator_id=setup.evaluator_id,
            session_id=session_id,
            name="accuracy",
            score=0.8,
            value="good",
            passed=True,
            tolerance=0.1,
            note="clear case",
        )
    )
    assert stored.created is not None
    loaded = await setup.repository.get(stored.id)
    assert loaded == stored
    assert loaded.score == 0.8
    assert loaded.value == "good"
    assert loaded.passed is True
    assert loaded.tolerance == 0.1
    assert loaded.note == "clear case"


async def test_create_rejects_a_duplicate_session_and_name(setup: Setup) -> None:
    """Allow one expectation per evaluator, session, and name."""
    session_id = await _create_session(setup)
    await setup.repository.create(_expectation(setup, session_id))
    await setup.repository.create(_expectation(setup, session_id, name="tone"))
    with pytest.raises(DuplicateEvaluatorExpectation):
        await setup.repository.create(_expectation(setup, session_id))


async def test_create_translates_missing_references(setup: Setup) -> None:
    """Translate the foreign key violations into the domain errors."""
    if not setup.is_sql:
        pytest.skip("The fake repository holds no foreign keys")
    session_id = await _create_session(setup)
    with pytest.raises(SessionNotFound):
        await setup.repository.create(_expectation(setup, uuid.uuid4()))
    missing_evaluator = _expectation(setup, session_id).model_copy(
        update={"evaluator_id": uuid.uuid4()}
    )
    with pytest.raises(PluginNotFound):
        await setup.repository.create(missing_evaluator)


async def test_update_and_delete(setup: Setup) -> None:
    """Persist a changed expected result, then remove the expectation."""
    session_id = await _create_session(setup)
    stored = await setup.repository.create(_expectation(setup, session_id))
    changed = stored.update_expected(score=0.5, value=None, passed=None, tolerance=0.2)
    changed.update_note("revised")
    changed.update_status(ExpectationStatus.PROPOSED)
    updated = await setup.repository.update(changed)
    assert updated.status is ExpectationStatus.PROPOSED
    assert updated.score == 0.5
    assert updated.passed is None
    assert updated.tolerance == 0.2
    assert updated.note == "revised"
    await setup.repository.delete(stored.id)
    with pytest.raises(EvaluatorExpectationNotFound):
        await setup.repository.get(stored.id)
    with pytest.raises(EvaluatorExpectationNotFound):
        await setup.repository.delete(stored.id)


async def test_update_persists_the_source(setup: Setup) -> None:
    """Store a person as the source of a labeled hidden proposal."""
    session_id = await _create_session(setup)
    proposal = _expectation(setup, session_id).model_copy(
        update={
            "status": ExpectationStatus.PROPOSED,
            "source": ExpectationSource.AGENT,
            "split": ExpectationSplit.TEST,
        }
    )
    stored = await setup.repository.create(proposal)
    await setup.repository.update(
        stored.replace_hidden_proposal(
            score=None, value=None, passed=False, tolerance=None, note=None
        )
    )
    reloaded = await setup.repository.get(stored.id)
    assert reloaded.source is ExpectationSource.HUMAN
    assert reloaded.status is ExpectationStatus.CONFIRMED
    assert reloaded.passed is False


async def test_query_is_scoped_to_the_evaluator(setup: Setup) -> None:
    """List only the filter's evaluator, narrowed by the expression."""
    first = await _create_session(setup, 1)
    second = await _create_session(setup, 2)
    other = await setup.plugins.create(
        Plugin(owner_id=setup.owner_id, kind=PluginKind.EVALUATOR, name="tone")
    )
    await setup.repository.create(_expectation(setup, first))
    await setup.repository.create(_expectation(setup, second))
    await setup.repository.create(
        _expectation(setup, first).model_copy(update={"evaluator_id": other.id})
    )
    items, next_cursor = await setup.repository.query(
        EvaluatorExpectationFilter(evaluator_id=setup.evaluator_id)
    )
    assert next_cursor is None
    assert {item.session_id for item in items} == {first, second}
    items, _ = await setup.repository.query(
        EvaluatorExpectationFilter(
            evaluator_id=setup.evaluator_id,
            expression=FilterCondition(
                field="session_id", op=FilterOp.EQ, value=second
            ),
        )
    )
    assert [item.session_id for item in items] == [second]


async def test_get_session_split(setup: Setup) -> None:
    """Return the session's earliest set, scoped to the evaluator."""
    mixed = await _create_session(setup, 1)
    single = await _create_session(setup, 2)
    empty = await _create_session(setup, 3)
    other = await setup.plugins.create(
        Plugin(owner_id=setup.owner_id, kind=PluginKind.EVALUATOR, name="tone")
    )
    # Sessions stored before sets were kept per session can hold several.
    for name, split in (
        ("accuracy", ExpectationSplit.TEST),
        ("tone", ExpectationSplit.TRAIN),
        ("polite", ExpectationSplit.TRAIN),
    ):
        await setup.repository.create(
            _expectation(setup, mixed, name=name).model_copy(update={"split": split})
        )
    await setup.repository.create(
        _expectation(setup, single).model_copy(update={"split": ExpectationSplit.TRAIN})
    )
    await setup.repository.create(
        _expectation(setup, empty).model_copy(
            update={"evaluator_id": other.id, "split": ExpectationSplit.TEST}
        )
    )
    get = setup.repository.get_session_split
    assert await get(setup.evaluator_id, mixed) is ExpectationSplit.TEST
    assert await get(setup.evaluator_id, single) is ExpectationSplit.TRAIN
    assert await get(setup.evaluator_id, empty) is None


async def test_list_unscored_sessions(setup: Setup) -> None:
    """Leave out sessions the version scored, whatever the evaluation name."""
    first = await _create_session(setup, 1)
    second = await _create_session(setup, 2)
    await setup.repository.create(_expectation(setup, first))
    await setup.repository.create(_expectation(setup, first, name="tone"))
    await setup.repository.create(_expectation(setup, second))
    version = await setup.plugins.create_version(setup.evaluator_id, SOURCE, None)
    other_version = await setup.plugins.create_version(setup.evaluator_id, SOURCE, None)
    third = await _create_session(setup, 3)
    fourth = await _create_session(setup, 4)
    await setup.repository.create(
        _expectation(setup, third).model_copy(update={"split": ExpectationSplit.TEST})
    )
    await setup.repository.create(
        _expectation(setup, fourth).model_copy(
            update={"status": ExpectationStatus.PROPOSED}
        )
    )
    unscored = await setup.repository.list_unscored_sessions(
        setup.evaluator_id, version.id, ExpectationSplit.VALIDATION
    )
    assert unscored == sorted([(first, setup.agent_id), (second, setup.agent_id)])
    assert await setup.repository.list_unscored_sessions(
        setup.evaluator_id, version.id, ExpectationSplit.TEST
    ) == [(third, setup.agent_id)]
    await _score(setup, version.id, first, True, name="other")
    await _score(setup, other_version.id, second, True)
    unscored = await setup.repository.list_unscored_sessions(
        setup.evaluator_id, version.id, ExpectationSplit.VALIDATION
    )
    assert unscored == [(second, setup.agent_id)]
    await _score(setup, version.id, second, True, params={"strict": True})
    unscored = await setup.repository.list_unscored_sessions(
        setup.evaluator_id, version.id, ExpectationSplit.VALIDATION
    )
    assert unscored == [(second, setup.agent_id)]


async def test_list_calibration_pairs(setup: Setup) -> None:
    """Pair each expectation of every set with the newest evaluation of its name."""
    first = await _create_session(setup, 1)
    second = await _create_session(setup, 2)
    scored = await setup.repository.create(_expectation(setup, first))
    unscored = await setup.repository.create(_expectation(setup, second))
    version = await setup.plugins.create_version(setup.evaluator_id, SOURCE, None)
    other_version = await setup.plugins.create_version(setup.evaluator_id, SOURCE, None)
    await _score(setup, version.id, first, False)
    newest = await _score(setup, version.id, first, True)
    await _score(setup, version.id, first, False, params={"strict": True})
    await _score(setup, version.id, second, True, params={"strict": True})
    await _score(setup, version.id, first, False, name="tone")
    await _score(setup, other_version.id, second, True)
    third = await _create_session(setup, 3)
    await setup.repository.create(
        _expectation(setup, third).model_copy(update={"split": ExpectationSplit.TEST})
    )
    pairs = await setup.repository.list_calibration_pairs(
        setup.evaluator_id, version.id
    )
    assert [pair.expectation.id for pair in pairs[:2]] == [scored.id, unscored.id]
    assert [pair.expectation.split for pair in pairs] == [
        ExpectationSplit.VALIDATION,
        ExpectationSplit.VALIDATION,
        ExpectationSplit.TEST,
    ]
    assert pairs[2].evaluation is None
    assert pairs[0].evaluation is not None
    assert pairs[0].evaluation.id == newest.id
    assert pairs[1].evaluation is None


async def test_scoring_counts_only_tasks_without_params(setup: Setup) -> None:
    """Skip and report sessions only while a task without params scores them."""
    if not setup.is_sql:
        pytest.skip("The fake stores no tasks")
    assert isinstance(setup.repository, SQLEvaluatorExpectationRepository)
    session = setup.repository._session
    first = await _create_session(setup, 1)
    second = await _create_session(setup, 2)
    third = await _create_session(setup, 3)
    for session_id in (first, second, third):
        await setup.repository.create(_expectation(setup, session_id))
    version = await setup.plugins.create_version(setup.evaluator_id, SOURCE, None)
    jobs = SQLJobRepository(session)
    tasks = SQLTaskRepository(session)
    default_job = await jobs.create(
        Job(owner_id=setup.owner_id, kind=JobKind.EVALUATION)
    )
    params_job = await jobs.create(
        Job(owner_id=setup.owner_id, kind=JobKind.EVALUATION)
    )
    await tasks.create(
        EvaluationTask(
            job_id=default_job.id,
            plugin_version_id=version.id,
            input_session_id=first,
        )
    )
    await tasks.create(
        EvaluationTask(
            job_id=params_job.id,
            plugin_version_id=version.id,
            input_session_id=second,
            params={"strict": True},
        )
    )
    assert await setup.repository.list_unscored_sessions(
        setup.evaluator_id, version.id, ExpectationSplit.VALIDATION
    ) == sorted([(second, setup.agent_id), (third, setup.agent_id)])
    assert await setup.repository.list_scoring_job_ids(
        setup.evaluator_id, version.id, ExpectationSplit.VALIDATION
    ) == [default_job.id]
    assert (
        await setup.repository.list_scoring_job_ids(
            setup.evaluator_id, version.id, ExpectationSplit.TEST
        )
        == []
    )


@pytest.fixture
async def stored_expectation() -> AsyncGenerator[
    tuple[AsyncSession, AsyncEngine, EvaluatorExpectation], None
]:
    """Provide a committed Postgres expectation expecting a score and a verdict."""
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
        stored_session = await SQLSessionRepository(session, engine).create(
            Session(owner_id=owner.id, agent_id=agent.id, number=1, origin="recorded")
        )
        expectation = await SQLEvaluatorExpectationRepository(session).create(
            EvaluatorExpectation(
                owner_id=owner.id,
                evaluator_id=evaluator.id,
                session_id=stored_session.id,
                name="accuracy",
                score=0.8,
                passed=True,
                tolerance=0.1,
            )
        )
        await session.commit()
        yield session, engine, expectation


@pytest.mark.parametrize(
    "assignments",
    ["score = NULL, tolerance = NULL, passed = NULL", "score = NULL"],
)
async def test_database_rejects_an_invalid_expected_result(
    stored_expectation: tuple[AsyncSession, AsyncEngine, EvaluatorExpectation],
    assignments: str,
) -> None:
    """Refuse a row without an outcome, or with a tolerance but no score."""
    session, _, expectation = stored_expectation
    with pytest.raises(IntegrityError):
        await session.execute(
            text(f"UPDATE evaluator_expectation SET {assignments} WHERE id = :id"),
            {"id": expectation.id},
        )


async def test_exclusive_get_locks_the_row(
    stored_expectation: tuple[AsyncSession, AsyncEngine, EvaluatorExpectation],
) -> None:
    """Hold the row so a concurrent update waits for the first to commit."""
    session, engine, expectation = stored_expectation
    await SQLEvaluatorExpectationRepository(session).get(expectation.id, exclusive=True)
    async with AsyncSession(engine) as other:
        with pytest.raises(DBAPIError, match="could not obtain lock"):
            await other.execute(
                text(
                    "SELECT id FROM evaluator_expectation WHERE id = :id "
                    "FOR UPDATE NOWAIT"
                ),
                {"id": expectation.id},
            )
    await session.rollback()
