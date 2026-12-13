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
"""PostgreSQL tests for session number allocation."""

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent


async def test_allocate_session_numbers_roll_back_with_the_transaction_pg() -> None:
    """Leave no gap when the transaction that bumped the counter rolls back."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, _engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="assistant")
        )
        await session.commit()

        repository = SQLSessionRepository(session)
        assert await repository.allocate_session_numbers(agent.id, 3) == 3
        await session.rollback()
        assert await repository.allocate_session_numbers(agent.id, 2) == 2
        assert await repository.allocate_session_number(agent.id) == 3
