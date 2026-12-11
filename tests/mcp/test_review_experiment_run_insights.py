#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""MCP review-manage contracts for experiment-run-linked insights."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

from kitaru.api_models.v1.insight import (
    InsightFinding,
    InsightInput,
    InsightResponse,
)
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.review import InsightsCreate
from kitaru.mcp.settings import CapabilityMode, MCPSettings
from kitaru.mcp.tools.review import handle_review_manage


async def test_review_create_insights_forwards_experiment_run_id() -> None:
    """`create_insights` forwards `experiment_run_id` to the SDK client."""
    received: list[tuple[uuid.UUID, uuid.UUID | None]] = []
    agent_id = uuid.uuid4()
    run_id = uuid.uuid4()
    now = datetime(2026, 3, 25, 12, 0, tzinfo=UTC)

    async def create_insights(
        received_agent_id: uuid.UUID,
        _insights: object,
        *,
        idempotency_key: str | None = None,
        experiment_run_id: uuid.UUID | None = None,
    ) -> list[InsightResponse]:
        _ = idempotency_key
        received.append((received_agent_id, experiment_run_id))
        return [
            InsightResponse(
                id=uuid.uuid4(),
                owner_id=uuid.uuid4(),
                agent_id=received_agent_id,
                experiment_run_id=experiment_run_id,
                name="run-latency-regressed",
                title="Latency regressed",
                summary=None,
                status="new",
                findings=[
                    InsightFinding(
                        id="finding-1",
                        title="Latency rose",
                        body="P95 doubled.",
                    )
                ],
                metadata={},
                created=now,
                updated=now,
            )
        ]

    client = SimpleNamespace(insights=SimpleNamespace(create=create_insights))
    state = MCPServerState(MCPSettings(mode=CapabilityMode.STANDARD), cast(Any, client))

    result = cast(
        list[InsightResponse],
        await handle_review_manage(
            state,
            InsightsCreate(
                operation="create_insights",
                agent_id=agent_id,
                experiment_run_id=run_id,
                insights=[
                    InsightInput(
                        name="run-latency-regressed",
                        title="Latency regressed",
                        findings=[
                            InsightFinding(
                                id="finding-1",
                                title="Latency rose",
                                body="P95 doubled.",
                            )
                        ],
                    )
                ],
            ),
        ),
    )

    assert received == [(agent_id, run_id)]
    assert result[0].experiment_run_id == run_id
