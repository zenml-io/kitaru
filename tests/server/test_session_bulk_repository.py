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
"""Contract tests for the bulk row methods of the session repositories."""

import json
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime

import pytest

from conftest import pg_session_with_engine, postgres_available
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
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.models.session_node import SessionNodeFilter
from kitaru.server.application.session_bulk_rows import (
    NODE_COLUMNS,
    SESSION_COLUMNS,
    SESSION_ID_INDEX,
    SESSION_NUMBER_INDEX,
    BulkParseContext,
    ParsedSession,
    parse_session_line,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru_test_support import FakeSessionNodeRepository, FakeSessionRepository

Setup = tuple[SessionRepository, SessionNodeRepository, uuid.UUID, uuid.UUID]

_TASK_ID_INDEX = SESSION_COLUMNS.index("task_id")
_IMPORT_ID_INDEX = SESSION_COLUMNS.index("import_id")


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each session and node repository pair with an owner and an agent."""
    if request.param == "fake":
        sessions = FakeSessionRepository()
        yield (
            sessions,
            FakeSessionNodeRepository(sessions=sessions),
            uuid.uuid4(),
            uuid.uuid4(),
        )
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, _engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="assistant")
        )
        yield (
            SQLSessionRepository(session),
            SQLSessionNodeRepository(session),
            owner.id,
            agent.id,
        )


def _build_rows(
    setup: Setup, number: int, external_id: str, node_count: int = 2
) -> ParsedSession:
    """Build the rows of a session line with llm call nodes."""
    _, _, owner_id, agent_id = setup
    context = BulkParseContext(
        owner_id=owner_id,
        agent_id=agent_id,
        agent_version_id=None,
        task_id=uuid.uuid4(),
        import_id=uuid.uuid4(),
        payload_threshold_bytes=1000,
        now=datetime.now(UTC),
    )
    line = {
        "line": 1,
        "session": {
            "origin": "imported",
            "status": "completed",
            "name": external_id,
            "external_id": external_id,
            "imported_from": "acme",
            "inputs": {"question": "q"},
            "outputs": None,
            "metadata": {"source": "test"},
        },
        "nodes": [
            {
                "external_id": f"{external_id}-{index}",
                "parent_external_id": f"{external_id}-0" if index else None,
                "links": [{"external_id": f"{external_id}-0", "kind": "follows"}]
                if index
                else [],
                "node_type": "llm_call",
                "name": f"call-{index}",
                "status": "completed",
                "inputs": {"messages": [index]},
                "outputs": "ok",
                "attributes": None,
                "model_params": {"temperature": 0.5},
                "tokens": {"input_tokens": 2, "output_tokens": 3},
                "cost": "0.25",
            }
            for index in range(node_count)
        ],
    }
    parsed = parse_session_line(json.dumps(line).encode(), context)
    assert parsed is not None
    parsed.session[SESSION_NUMBER_INDEX] = number
    # The rows name no task or import, which the tables only reference.
    parsed.session[_TASK_ID_INDEX] = None
    parsed.session[_IMPORT_ID_INDEX] = None
    return parsed


async def test_copy_rows_stores_the_sessions(setup: Setup) -> None:
    """Store each row as a session and report the stored ids."""
    sessions, _, _, _ = setup
    first = _build_rows(setup, 1, "first")
    second = _build_rows(setup, 2, "second")
    created = await sessions.copy_rows(SESSION_COLUMNS, [first.session, second.session])
    assert created == {
        first.session[SESSION_ID_INDEX],
        second.session[SESSION_ID_INDEX],
    }
    stored = await sessions.get(first.session[SESSION_ID_INDEX], include_payloads=True)
    assert stored.number == 1
    assert stored.external_id == "first"
    assert stored.imported_from == "acme"
    assert stored.metadata == {"source": "test"}
    assert stored.llm_call_count == 2
    assert stored.cost is not None
    assert str(stored.cost) == "0.50"
    assert stored.tokens is not None
    assert stored.tokens.input_tokens == 4
    assert stored.inputs is not None
    assert stored.inputs.value == {"question": "q"}
    assert stored.created is not None
    assert stored.updated is not None


async def test_copy_rows_without_rows_stores_nothing(setup: Setup) -> None:
    """Return no ids for no rows."""
    sessions, _, _, _ = setup
    assert await sessions.copy_rows(SESSION_COLUMNS, []) == set()


async def test_copy_rows_skips_an_existing_external_id(setup: Setup) -> None:
    """Leave out a session whose source identity is registered already."""
    sessions, _, _, _ = setup
    existing = _build_rows(setup, 1, "same")
    await sessions.copy_rows(SESSION_COLUMNS, [existing.session])
    repeat = _build_rows(setup, 2, "same")
    fresh = _build_rows(setup, 3, "fresh")
    created = await sessions.copy_rows(SESSION_COLUMNS, [repeat.session, fresh.session])
    assert created == {fresh.session[SESSION_ID_INDEX]}


async def test_copy_rows_keeps_the_first_of_two_duplicates_in_a_batch(
    setup: Setup,
) -> None:
    """Store the lower session number of two rows with one source identity."""
    sessions, _, _, _ = setup
    first = _build_rows(setup, 1, "twin")
    second = _build_rows(setup, 2, "twin")
    created = await sessions.copy_rows(SESSION_COLUMNS, [second.session, first.session])
    assert created == {first.session[SESSION_ID_INDEX]}


async def test_copy_rows_runs_twice_in_one_transaction(setup: Setup) -> None:
    """Store two consecutive batches, the first leaves nothing behind."""
    sessions, _, _, _ = setup
    first = _build_rows(setup, 1, "one")
    second = _build_rows(setup, 2, "two")
    assert await sessions.copy_rows(SESSION_COLUMNS, [first.session]) == {
        first.session[SESSION_ID_INDEX]
    }
    assert await sessions.copy_rows(SESSION_COLUMNS, [second.session]) == {
        second.session[SESSION_ID_INDEX]
    }


async def test_insert_rows_stores_the_nodes(setup: Setup) -> None:
    """Store node rows with their relations, usage, and payloads."""
    sessions, nodes, _, _ = setup
    parsed = _build_rows(setup, 1, "tree", node_count=3)
    await sessions.copy_rows(SESSION_COLUMNS, [parsed.session])
    await nodes.insert_rows(NODE_COLUMNS, parsed.nodes)
    stored, _ = await nodes.query(
        SessionNodeFilter(
            session_id=parsed.session[SESSION_ID_INDEX], include_payloads=True
        )
    )
    assert sorted(node.external_id for node in stored) == [
        "tree-0",
        "tree-1",
        "tree-2",
    ]
    child = next(node for node in stored if node.external_id == "tree-1")
    assert child.parent_external_id == "tree-0"
    assert [link.external_id for link in child.links] == ["tree-0"]
    assert child.model_params == {"temperature": 0.5}
    assert child.tokens is not None
    assert child.tokens.output_tokens == 3
    assert str(child.cost) == "0.25"
    assert child.inputs is not None
    assert child.inputs.value == {"messages": [1]}


async def test_insert_rows_without_rows_stores_nothing(setup: Setup) -> None:
    """Accept an empty batch."""
    _, nodes, _, _ = setup
    await nodes.insert_rows(NODE_COLUMNS, [])
