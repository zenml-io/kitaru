"""MCP auto-calibration steps and reads, with test results withheld."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import TypeAdapter, ValidationError

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunAction,
    CalibrationAutoRunReason,
    CalibrationAutoRunResponse,
    CalibrationAutoRunStatus,
    CalibrationAutoRunStepResponse,
    CalibrationAutoRunStopReason,
    CalibrationAutoRunTestResponse,
)
from kitaru.api_models.v1.evaluator_expectation import CalibrationRunStatus
from kitaru.mcp.errors import success_result
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import EvaluatorsManageResult, RegistryReadResult
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.models.registry import RegistryReadRequest
from kitaru.mcp.settings import MCPSettings
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.mcp.tools.registry import handle_registry_read
from kitaru.redaction import to_json_data

NOW = datetime(2026, 12, 21, tzinfo=UTC)
EVALUATOR_ID = uuid.uuid4()
AUTO_RUN_ID = uuid.uuid4()


def _get_state(client: object) -> MCPServerState:
    return MCPServerState(MCPSettings(), cast(Any, client))


def _stopped_auto_run() -> CalibrationAutoRunResponse:
    return CalibrationAutoRunResponse(
        id=AUTO_RUN_ID,
        owner_id=uuid.uuid4(),
        created=NOW,
        updated=NOW,
        evaluator_id=EVALUATOR_ID,
        start_version=1,
        status=CalibrationAutoRunStatus.COMPLETED,
        max_rounds=5,
        target_agreement=0.9,
        rounds_done=1,
        best_version=2,
        stop_reason=CalibrationAutoRunStopReason.TARGET_REACHED,
        rounds=[],
        test=CalibrationAutoRunTestResponse(
            run_id=uuid.uuid4(),
            version=2,
            status=CalibrationRunStatus.COMPLETED,
            matches=7,
            labels=9,
            agreement=7 / 9,
        ),
        generalizes=False,
    )


async def test_next_step_withholds_the_test_agreement() -> None:
    """Report a version and hide how the best version scored on test."""
    requests: list[Any] = []

    async def next_step(evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, request: Any):
        requests.append((evaluator_id, auto_run_id, request))
        return CalibrationAutoRunStepResponse(
            action=CalibrationAutoRunAction.STOP,
            reason=CalibrationAutoRunReason.TARGET_REACHED,
            round=1,
            base_version=2,
            auto_run=_stopped_auto_run(),
        )

    client = SimpleNamespace(calibration_auto_runs=SimpleNamespace(next=next_step))
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "next_auto_calibration",
            "evaluator_id": str(EVALUATOR_ID),
            "auto_run_id": str(AUTO_RUN_ID),
            "version": 2,
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    assert requests[0][2].version == 2
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    step = envelope.model_dump(mode="json")["data"]["auto_calibration"]
    assert (step["action"], step["base_version"]) == ("stop", 2)
    auto_run = step["auto_run"]
    assert auto_run["test"]["status"] == "completed"
    assert auto_run["test"]["matches"] is None
    assert auto_run["test"]["agreement"] is None
    assert auto_run["generalizes"] is None
    assert auto_run["test_results_withheld"] is True


async def test_get_reads_the_newest_auto_run_without_test_results() -> None:
    """Read the newest auto run when no id is given."""

    async def list_runs(evaluator_id: uuid.UUID, params: Any):
        assert params.size == 1
        return Page[CalibrationAutoRunResponse](
            items=[_stopped_auto_run()], next_cursor=None
        )

    async def get_evaluator(evaluator_id: uuid.UUID) -> Any:
        return SimpleNamespace(id=evaluator_id, name="accuracy")

    client = SimpleNamespace(
        calibration_auto_runs=SimpleNamespace(list=list_runs),
        evaluators=SimpleNamespace(get=get_evaluator),
    )
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_auto_calibration",
            "evaluator_reference": str(EVALUATOR_ID),
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    envelope = success_result(RegistryReadResult, to_json_data(data))
    auto_run = envelope.model_dump(mode="json")["data"]["auto_calibration"]
    assert auto_run["id"] == str(AUTO_RUN_ID)
    assert auto_run["test"]["labels"] is None


async def test_finish_withholds_the_test_agreement() -> None:
    """Finish a run by auto_run_id and hide how the best version scored on test."""
    calls: list[tuple[uuid.UUID, uuid.UUID]] = []

    async def finish(evaluator_id: uuid.UUID, auto_run_id: uuid.UUID):
        calls.append((evaluator_id, auto_run_id))
        return _stopped_auto_run().model_copy(
            update={"stop_reason": CalibrationAutoRunStopReason.FINISHED_BY_USER}
        )

    client = SimpleNamespace(calibration_auto_runs=SimpleNamespace(finish=finish))
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "finish_auto_calibration",
            "evaluator_id": str(EVALUATOR_ID),
            "auto_run_id": str(AUTO_RUN_ID),
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    assert calls == [(EVALUATOR_ID, AUTO_RUN_ID)]
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    auto_run = envelope.model_dump(mode="json")["data"]["auto_calibration"]
    assert auto_run["stop_reason"] == "finished_by_user"
    assert auto_run["test"]["agreement"] is None
    assert auto_run["generalizes"] is None


def test_action_fields_are_checked() -> None:
    """Require an auto run id after start and keep settings to start."""
    adapter = TypeAdapter(EvaluatorsManageRequest)
    with pytest.raises(ValidationError, match="auto_run_id is required"):
        adapter.validate_python(
            {"operation": "next_auto_calibration", "evaluator_id": str(EVALUATOR_ID)}
        )
    with pytest.raises(ValidationError, match="only for start"):
        adapter.validate_python(
            {
                "operation": "next_auto_calibration",
                "evaluator_id": str(EVALUATOR_ID),
                "auto_run_id": str(AUTO_RUN_ID),
                "max_rounds": 3,
            }
        )
    with pytest.raises(ValidationError, match="takes no version"):
        adapter.validate_python(
            {
                "operation": "finish_auto_calibration",
                "evaluator_id": str(EVALUATOR_ID),
                "auto_run_id": str(AUTO_RUN_ID),
                "version": 3,
            }
        )
    with pytest.raises(ValidationError, match="takes no version"):
        adapter.validate_python(
            {
                "operation": "pause_auto_calibration",
                "evaluator_id": str(EVALUATOR_ID),
                "auto_run_id": str(AUTO_RUN_ID),
                "version": 3,
            }
        )
