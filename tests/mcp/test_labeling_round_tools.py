#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""MCP labeling round actions and reads."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import TypeAdapter, ValidationError

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundResponse,
    CalibrationLabelingRoundStatus,
    CalibrationLabelingRoundStopReason,
)
from kitaru.mcp.errors import MCPToolError, success_result
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import EvaluatorsManageResult
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.settings import MCPSettings
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.redaction import to_json_data

NOW = datetime(2026, 12, 22, tzinfo=UTC)
EVALUATOR_ID = uuid.uuid4()
ROUND_ID = uuid.uuid4()


def _get_state(client: object) -> MCPServerState:
    return MCPServerState(MCPSettings(), cast(Any, client))


def _round(
    status: CalibrationLabelingRoundStatus = CalibrationLabelingRoundStatus.RUNNING,
) -> CalibrationLabelingRoundResponse:
    ended = status is not CalibrationLabelingRoundStatus.RUNNING
    return CalibrationLabelingRoundResponse(
        id=ROUND_ID,
        owner_id=uuid.uuid4(),
        created=NOW,
        updated=NOW,
        evaluator_id=EVALUATOR_ID,
        target=5,
        status=status,
        stop_reason=CalibrationLabelingRoundStopReason.STOPPED_BY_USER
        if status is CalibrationLabelingRoundStatus.STOPPED
        else None,
        finished_at=NOW if ended else None,
        proposed=2,
        confirmed=1,
        should_stop=ended,
    )


async def _manage(client: object, payload: dict[str, Any]) -> dict[str, Any]:
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(payload)
    data = await handle_evaluators_manage(_get_state(client), request)
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    return envelope.model_dump(mode="json")["data"]["labeling_round"]


async def test_start_stop_and_complete() -> None:
    """Start a round with its target, then stop and complete it by id."""
    calls: list[tuple[str, Any]] = []

    async def start(evaluator_id: uuid.UUID, request: Any):
        calls.append(("start", (evaluator_id, request.target)))
        return _round()

    async def stop(evaluator_id: uuid.UUID, round_id: uuid.UUID):
        calls.append(("stop", (evaluator_id, round_id)))
        return _round(CalibrationLabelingRoundStatus.STOPPED)

    async def done(evaluator_id: uuid.UUID, round_id: uuid.UUID):
        calls.append(("done", (evaluator_id, round_id)))
        return _round(CalibrationLabelingRoundStatus.STOPPED)

    client = SimpleNamespace(
        labeling_rounds=SimpleNamespace(start=start, stop=stop, done=done)
    )
    started = await _manage(
        client,
        {
            "operation": "start_labeling_round",
            "evaluator_id": str(EVALUATOR_ID),
            "target": 5,
        },
    )
    assert (started["proposed"], started["should_stop"]) == (2, False)
    for operation in ("stop_labeling_round", "complete_labeling_round"):
        ended = await _manage(
            client,
            {
                "operation": operation,
                "evaluator_id": str(EVALUATOR_ID),
                "round_id": str(ROUND_ID),
            },
        )
        assert ended["should_stop"] is True
    assert calls == [
        ("start", (EVALUATOR_ID, 5)),
        ("stop", (EVALUATOR_ID, ROUND_ID)),
        ("done", (EVALUATOR_ID, ROUND_ID)),
    ]


async def test_get_reads_a_round_or_the_newest() -> None:
    """Read a round by id, the newest without one, and fail when there is none."""
    items: list[CalibrationLabelingRoundResponse] = [_round()]

    async def get(evaluator_id: uuid.UUID, round_id: uuid.UUID):
        assert round_id == ROUND_ID
        return _round(CalibrationLabelingRoundStatus.STOPPED)

    async def get_latest(evaluator_id: uuid.UUID):
        return items[0] if items else None

    client = SimpleNamespace(
        labeling_rounds=SimpleNamespace(get=get, get_latest=get_latest)
    )
    payload = {"operation": "get_labeling_round", "evaluator_id": str(EVALUATOR_ID)}
    assert (await _manage(client, payload))["should_stop"] is False
    by_id = await _manage(client, {**payload, "round_id": str(ROUND_ID)})
    assert by_id["should_stop"] is True

    items.clear()
    with pytest.raises(MCPToolError, match="no labeling round"):
        await _manage(client, payload)


def test_action_fields_are_checked() -> None:
    """Require a target to start and a round id afterwards."""
    adapter = TypeAdapter(EvaluatorsManageRequest)
    with pytest.raises(ValidationError, match="target is required"):
        adapter.validate_python(
            {"operation": "start_labeling_round", "evaluator_id": str(EVALUATOR_ID)}
        )
    with pytest.raises(ValidationError, match="less than or equal to 10000"):
        adapter.validate_python(
            {
                "operation": "start_labeling_round",
                "evaluator_id": str(EVALUATOR_ID),
                "target": 10001,
            }
        )
    with pytest.raises(ValidationError, match="requires round_id"):
        adapter.validate_python(
            {"operation": "stop_labeling_round", "evaluator_id": str(EVALUATOR_ID)}
        )
    with pytest.raises(ValidationError, match="only for, start"):
        adapter.validate_python(
            {
                "operation": "complete_labeling_round",
                "evaluator_id": str(EVALUATOR_ID),
                "round_id": str(ROUND_ID),
                "target": 3,
            }
        )
