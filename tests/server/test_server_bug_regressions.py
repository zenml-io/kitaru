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
"""Regression tests for server repository and service bug fixes."""

import uuid

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.evaluation_repository import (
    SQLEvaluationRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.experiment import (
    ExperimentCreate,
    ExperimentUpdate,
)
from kitaru.server.application.models.plugin import EvaluatorConfigInput
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.evaluation import Evaluation, EvaluationNameConflict
from kitaru.server.domain.experiment import Experiment
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru.server.domain.session import Session
from kitaru_test_support import (
    build_replay_services,
    create_agent,
    create_plugin,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


async def _create_owner_agent_and_session(
    session: AsyncSession, engine: AsyncEngine
) -> tuple[uuid.UUID, uuid.UUID]:
    account = await SQLAccountRepository(session).create(
        Account(name=f"owner-{uuid.uuid4().hex[:8]}")
    )
    agent = await SQLAgentRepository(session).create(
        Agent(owner_id=account.id, name=f"agent-{uuid.uuid4().hex[:8]}")
    )
    stored_session = await SQLSessionRepository(session, engine).create(
        Session(
            owner_id=account.id,
            agent_id=agent.id,
            number=1,
            origin=SessionOrigin.RECORDED,
        )
    )
    return account.id, stored_session.id


async def test_create_session_evaluations_reports_actual_conflicting_name() -> None:
    """Report the conflicting evaluation name when a later item in a batch collides."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner_id, session_id = await _create_owner_agent_and_session(session, engine)
        repository = SQLEvaluationRepository(session)
        await repository.create_session_evaluations(
            session_id,
            [
                Evaluation(
                    owner_id=owner_id,
                    session_id=session_id,
                    name="existing_metric",
                    data_type=EvaluationDataType.FLOAT,
                    score=0.5,
                )
            ],
        )

        with pytest.raises(EvaluationNameConflict, match="existing_metric"):
            await repository.create_session_evaluations(
                session_id,
                [
                    Evaluation(
                        owner_id=owner_id,
                        session_id=session_id,
                        name="new_metric",
                        data_type=EvaluationDataType.FLOAT,
                        score=0.9,
                    ),
                    Evaluation(
                        owner_id=owner_id,
                        session_id=session_id,
                        name="existing_metric",
                        data_type=EvaluationDataType.FLOAT,
                        score=0.8,
                    ),
                ],
            )


async def test_update_experiment_acquires_exclusive_row_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lock the experiment row exclusively in update_experiment."""
    services = build_replay_services()
    service = services.experiment_service
    agent = await create_agent(services.agents, ACTOR.account.id)
    plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.EVALUATOR, name="accuracy"
    )
    await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-eval==1.0.0", entrypoint="pkg:run"),
        display_version=None,
    )
    created, _ = await service.create_experiment(
        ExperimentCreate(
            name="exp1",
            agent_id=agent.id,
            evaluators=[EvaluatorConfigInput(evaluator="accuracy")],
        ),
        actor=ACTOR,
    )
    exclusive_flags: list[bool] = []
    original_get = services.experiments.get

    async def recording_get(
        experiment_id: uuid.UUID, exclusive: bool = False
    ) -> Experiment:
        exclusive_flags.append(exclusive)
        return await original_get(experiment_id, exclusive=exclusive)

    monkeypatch.setattr(services.experiments, "get", recording_get)
    await service.update_experiment(
        created.id, ExperimentUpdate(name="exp1-renamed"), actor=ACTOR
    )
    assert exclusive_flags == [True]
