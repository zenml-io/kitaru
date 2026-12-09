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
"""Contract tests for bulk session evaluation loading."""

import uuid
from collections.abc import AsyncGenerator

import pytest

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
from kitaru.server.adapters.db.repositories.plugin_repository import SQLPluginRepository
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.plugin import PackagePluginSource, Plugin, PluginKind
from kitaru.server.domain.session import Session
from kitaru_test_support import FakeEvaluationRepository, FakePluginRepository

PluginSetup = tuple[PluginRepository, EvaluationRepository, uuid.UUID, list[uuid.UUID]]
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


@pytest.fixture(params=["fake", "postgres"])
async def plugin_setup(
    request: pytest.FixtureRequest,
) -> AsyncGenerator[PluginSetup, None]:
    """Yield fake or PostgreSQL repositories with two sessions ready to score."""
    if request.param == "fake":
        plugins = FakePluginRepository()
        evaluations = FakeEvaluationRepository(plugin_repository=plugins)
        yield plugins, evaluations, uuid.uuid4(), [uuid.uuid4(), uuid.uuid4()]
        return

    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        account = await SQLAccountRepository(session).create(
            Account(name=f"owner-{uuid.uuid4().hex[:8]}")
        )
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=account.id, name=f"agent-{uuid.uuid4().hex[:8]}")
        )
        sessions = SQLSessionRepository(session, engine)
        first = await sessions.create(
            Session(
                owner_id=account.id,
                agent_id=agent.id,
                number=1,
                origin=SessionOrigin.RECORDED,
            )
        )
        second = await sessions.create(
            Session(
                owner_id=account.id,
                agent_id=agent.id,
                number=2,
                origin=SessionOrigin.RECORDED,
            )
        )
        yield (
            SQLPluginRepository(session),
            SQLEvaluationRepository(session),
            account.id,
            [first.id, second.id],
        )


async def test_list_by_session_ids_empty_returns_empty(
    plugin_setup: PluginSetup,
) -> None:
    """An empty session id sequence returns an empty list."""
    _, repository, _, _ = plugin_setup
    assert await repository.list_by_session_ids([]) == []


async def test_list_by_session_ids_orders_newest_first_with_evaluator(
    plugin_setup: PluginSetup,
) -> None:
    """Load evaluations across sessions newest first with evaluator metadata."""
    plugins, repository, owner_id, session_ids = plugin_setup
    first_session_id, second_session_id = session_ids
    plugin = await plugins.create(
        Plugin(owner_id=owner_id, kind=PluginKind.EVALUATOR, name="accuracy")
    )
    version = await plugins.create_version(plugin.id, SOURCE, display_version="v1")

    [first_eval] = await repository.create_task_evaluations(
        [
            Evaluation(
                owner_id=owner_id,
                session_id=first_session_id,
                name="first",
                data_type=EvaluationDataType.FLOAT,
                score=0.4,
                evaluator_version_id=version.id,
            )
        ],
        replay_id=None,
    )
    [second_eval] = await repository.create_session_evaluations(
        first_session_id,
        [
            Evaluation(
                owner_id=owner_id,
                session_id=first_session_id,
                name="second",
                data_type=EvaluationDataType.FLOAT,
                score=0.9,
            )
        ],
    )
    [other_eval] = await repository.create_session_evaluations(
        second_session_id,
        [
            Evaluation(
                owner_id=owner_id,
                session_id=second_session_id,
                name="other",
                data_type=EvaluationDataType.FLOAT,
                score=0.7,
            )
        ],
    )

    items = await repository.list_by_session_ids([first_session_id])

    assert [item.evaluation.id for item in items] == [second_eval.id, first_eval.id]
    assert (items[0].evaluator_name, items[0].evaluator_version) == (None, None)
    assert (items[1].evaluator_name, items[1].evaluator_version) == ("accuracy", 1)

    all_items = await repository.list_by_session_ids(
        [first_session_id, second_session_id]
    )
    assert [item.evaluation.id for item in all_items] == [
        other_eval.id,
        second_eval.id,
        first_eval.id,
    ]
