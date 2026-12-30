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
"""Shared replay and importer-adapter test helpers."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayResponse,
    ReplayStatus,
)
from kitaru.api_models.v1.replay_config import (
    PassthroughConfig,
    ReplayOverride,
    ToolPolicy,
)
from kitaru.api_models.v1.session import SessionCreateRequest
from kitaru.api_models.v1.session_node import SessionIngestRequest


def make_replay_response(
    *,
    override: ReplayOverride | None = None,
    tool_policy: ToolPolicy | None = None,
    default: Any | None = None,
    tools: dict[str, Any] | None = None,
) -> ReplayResponse:
    """Build a pending ReplayResponse with deterministic default fields."""
    now = datetime.now(UTC)
    resolved_policy = tool_policy or ToolPolicy(
        default=default or PassthroughConfig(),
        tools=tools or {},
    )
    return ReplayResponse(
        id=uuid.uuid4(),
        job_id=uuid.uuid4(),
        experiment_run_id=None,
        baseline_session_id=uuid.uuid4(),
        result_session_id=None,
        override=override,
        tool_policy=resolved_policy,
        evaluators=[],
        evaluate_baselines=False,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        status=ReplayStatus.PENDING,
        error=None,
        created=now,
        updated=now,
    )


class FakeSessionsResource:
    """Session API fake recording create and ingest calls."""

    def __init__(self) -> None:
        self.session_id = uuid.uuid4()
        self.created: list[SessionCreateRequest] = []
        self.ingested: list[SessionIngestRequest] = []

    async def create(self, request: SessionCreateRequest) -> Any:
        self.created.append(request)
        return SimpleNamespace(id=self.session_id)

    async def ingest(self, request: SessionIngestRequest) -> Any:
        self.ingested.append(request)
        return SimpleNamespace(id=self.session_id)


class FakeImporterClient:
    """API client fake carrying the fake sessions resource."""

    def __init__(self) -> None:
        self.sessions = FakeSessionsResource()

    async def __aenter__(self) -> "FakeImporterClient":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None
