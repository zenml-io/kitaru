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
"""Shared helpers for client SDK tests.

Not named conftest.py: a second conftest.py under tests/client would collide
with tests/conftest.py in sys.modules, since neither directory is a package.
"""

import uuid
from datetime import UTC, datetime
from typing import Any

from kitaru.api_models.v1.agent import AgentCreateRequest, AgentResponse
from kitaru.api_models.v1.agent_version import (
    AgentCapabilities,
    AgentVersionResponse,
    RunSpec,
)
from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayResponse,
    ReplayStatus,
)
from kitaru.api_models.v1.session import SessionCreateRequest, SessionOrigin
from kitaru.client.api_client import KitaruAPIClient


async def create_sdk_agent(api_client: KitaruAPIClient) -> uuid.UUID:
    """Create an agent with a unique name through the SDK."""
    agent = await api_client.agents.create(
        AgentCreateRequest(name=f"assistant-{uuid.uuid4().hex[:8]}")
    )
    return agent.id


async def create_sdk_session(
    api_client: KitaruAPIClient, agent_id: uuid.UUID
) -> uuid.UUID:
    """Create a recorded session on the given agent through the SDK."""
    session = await api_client.sessions.create(
        SessionCreateRequest(
            agent_id=agent_id,
            origin=SessionOrigin.RECORDED,
            inputs=None,
            outputs=None,
        )
    )
    return session.id


def build_agent_response(**overrides: Any) -> AgentResponse:
    """Build an agent response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "owner_id": uuid.uuid4(),
        "created": now,
        "updated": now,
        "name": "assistant",
        "description": None,
        "latest_version": 1,
    }
    values.update(overrides)
    return AgentResponse(**values)


def build_agent_version_response(**overrides: Any) -> AgentVersionResponse:
    """Build an agent version response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "owner_id": uuid.uuid4(),
        "created": now,
        "updated": now,
        "agent_id": uuid.uuid4(),
        "version": 1,
        "display_version": None,
        "description": None,
        "run_spec": RunSpec(command="python agent.py"),
        "capabilities": AgentCapabilities(),
    }
    values.update(overrides)
    return AgentVersionResponse(**values)


def build_replay_response(**overrides: Any) -> ReplayResponse:
    """Build a replay response with sensible defaults."""
    now = datetime.now(UTC)
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "job_id": uuid.uuid4(),
        "experiment_run_id": None,
        "baseline_session_id": uuid.uuid4(),
        "result_session_id": None,
        "override": None,
        "tool_policy": {"default": {"type": "passthrough"}, "tools": {}},
        "evaluators": [{"evaluator": "accuracy", "version": 1, "params": {}}],
        "evaluate_baselines": False,
        "baseline_evaluation_mode": BaselineEvaluationMode.NONE,
        "status": ReplayStatus.PENDING,
        "error": None,
        "created": now,
        "updated": now,
    }
    values.update(overrides)
    return ReplayResponse(**values)
