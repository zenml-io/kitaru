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
"""Contract tests for ignore_args session node repository queries."""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.session_node_repository import (
    SQLSessionNodeRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.session_node_repository import (
    SessionNodeRepository,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.session import Session
from kitaru.server.domain.session_node import SessionNode
from kitaru_test_support import (
    FakeSessionNodeRepository,
    FakeSessionRepository,
    create_session,
)

RepoSetup = tuple[SessionNodeRepository, uuid.UUID]


@pytest.fixture(params=["fake", "postgres"])
async def repo_setup(
    request: pytest.FixtureRequest,
) -> AsyncGenerator[RepoSetup, None]:
    """Provide both fake and PostgreSQL session node repositories."""
    if request.param == "fake":
        sessions = FakeSessionRepository()
        created = await create_session(sessions, uuid.uuid4(), agent_id=uuid.uuid4())
        yield FakeSessionNodeRepository(), created.id
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="assistant")
        )
        created = await SQLSessionRepository(session, engine).create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                number=1,
                origin=SessionOrigin.RECORDED,
            )
        )
        yield SQLSessionNodeRepository(session), created.id


def _tool_node(
    session_id: uuid.UUID,
    index: int,
    *,
    tool_name: str = "escalate",
    status: NodeStatus = NodeStatus.COMPLETED,
    inputs: dict[str, object] | None = None,
    outputs: dict[str, object] | None = None,
    attributes: dict[str, object] | None = None,
    with_cache_key: bool = True,
) -> SessionNode:
    resolved_inputs = inputs if inputs is not None else {"index": index}
    return SessionNode(
        session_id=session_id,
        external_id=f"call-{index}",
        node_type=NodeType.TOOL_CALL,
        name=tool_name,
        status=status,
        started_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=index),
        tool_name=tool_name,
        cache_key=(
            compute_tool_cache_key(tool_name, resolved_inputs)
            if with_cache_key
            else None
        ),
        inputs=Payload.from_json(resolved_inputs),
        outputs=Payload.from_json(outputs or {"out": index}),
        attributes=Payload.from_json(attributes or {"flag": index}),
    )


async def test_list_finished_tool_calls_pages_defers_outputs_and_loads_winner(
    repo_setup: RepoSetup,
) -> None:
    """Candidate pages defer outputs/attributes; winner load defers inputs."""
    repo, session_id = repo_setup
    nodes = [
        _tool_node(session_id, 0, status=NodeStatus.COMPLETED),
        _tool_node(session_id, 1, status=NodeStatus.FAILED),
        _tool_node(session_id, 2, status=NodeStatus.IN_PROGRESS),
        _tool_node(session_id, 3, status=NodeStatus.COMPLETED, with_cache_key=False),
        _tool_node(session_id, 4, tool_name="other", status=NodeStatus.COMPLETED),
        _tool_node(session_id, 5, status=NodeStatus.COMPLETED),
    ]
    await repo.upsert_batch(session_id, nodes)

    page_1 = await repo.list_finished_tool_calls_in_session(
        session_id, "escalate", offset=0, limit=2
    )
    page_2 = await repo.list_finished_tool_calls_in_session(
        session_id, "escalate", offset=2, limit=2
    )
    assert [n.external_id for n in page_1] == ["call-0", "call-1"]
    assert [n.external_id for n in page_2] == ["call-5"]
    for candidate in [*page_1, *page_2]:
        assert candidate.inputs is not None
        assert candidate.outputs is None
        assert candidate.attributes is None

    newest = await repo.list_finished_tool_calls_in_session(
        session_id,
        "escalate",
        offset=0,
        limit=2,
        completed_only=True,
        newest_first=True,
    )
    assert [n.external_id for n in newest] == ["call-5", "call-0"]

    winner = await repo.get_tool_lookup_node(session_id, page_2[0].id)
    assert winner is not None
    assert winner.inputs is None
    assert winner.outputs is not None and winner.outputs.value == {"out": 5}
    assert winner.attributes is not None and winner.attributes.value == {"flag": 5}
