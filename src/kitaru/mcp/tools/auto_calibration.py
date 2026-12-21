#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Auto-calibration reads and steps, with test results withheld."""

from pydantic import JsonValue

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunNextRequest,
    CalibrationAutoRunResponse,
)
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import AutoCalibrationRead
from kitaru.mcp.models.evaluators import AutoCalibrationAction
from kitaru.mcp.models.registry import RegistryGetAutoCalibrationRequest
from kitaru.mcp.references import ParentKind, resolve_parent


def _dump_auto_run(auto_run: CalibrationAutoRunResponse) -> dict[str, JsonValue]:
    """Dump an auto run without its test agreement.

    An agent that sees how its versions score on the held-out test set can
    tune the next auto run to it, so only the test status stays visible.
    """
    dumped = auto_run.model_dump(mode="json")
    test = dumped.get("test")
    if isinstance(test, dict):
        test.update(matches=None, labels=None, agreement=None)
        dumped["test_results_withheld"] = True
    dumped["generalizes"] = None
    return dumped


async def handle_auto_calibration_action(
    state: MCPServerState, request: AutoCalibrationAction
) -> AutoCalibrationRead:
    """Start, step, pause, resume, or finish an auto-calibration."""
    resource = state.client.calibration_auto_runs
    evaluator_id = request.evaluator_id
    if request.operation == "start_auto_calibration":
        fields: dict[str, object] = {}
        if request.version is not None:
            fields["version"] = request.version
        if request.max_rounds is not None:
            fields["max_rounds"] = request.max_rounds
        if request.target_agreement is not None:
            fields["target_agreement"] = request.target_agreement
        auto_run = await resource.start(
            evaluator_id,
            CalibrationAutoRunCreateRequest.model_validate(fields),
            idempotency_key=request.idempotency_key,
        )
        return AutoCalibrationRead(auto_calibration=_dump_auto_run(auto_run))
    auto_run_id = request.auto_run_id
    assert auto_run_id is not None
    if request.operation == "pause_auto_calibration":
        auto_run = await resource.pause(evaluator_id, auto_run_id)
        return AutoCalibrationRead(auto_calibration=_dump_auto_run(auto_run))
    if request.operation == "finish_auto_calibration":
        auto_run = await resource.finish(evaluator_id, auto_run_id)
        return AutoCalibrationRead(auto_calibration=_dump_auto_run(auto_run))
    if request.operation == "resume_auto_calibration":
        step = await resource.resume(evaluator_id, auto_run_id)
    else:
        step = await resource.next(
            evaluator_id,
            auto_run_id,
            CalibrationAutoRunNextRequest(version=request.version)
            if request.version is not None
            else None,
        )
    dumped = step.model_dump(mode="json", exclude={"auto_run"})
    dumped["auto_run"] = _dump_auto_run(step.auto_run)
    return AutoCalibrationRead(auto_calibration=dumped)


async def read_auto_calibration(
    state: MCPServerState, request: RegistryGetAutoCalibrationRequest
) -> AutoCalibrationRead:
    """Read an auto-calibration or its start checks."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    resource = state.client.calibration_auto_runs
    if request.operation == "preflight_auto_calibration":
        preflight = await resource.preflight(
            evaluator.id, version=request.version, max_rounds=request.max_rounds
        )
        return AutoCalibrationRead(auto_calibration=preflight.model_dump(mode="json"))
    if request.auto_run_id is not None:
        auto_run = await resource.get(evaluator.id, request.auto_run_id)
    else:
        page = await resource.list(evaluator.id, CalibrationAutoRunListParams(size=1))
        if not page.items:
            raise MCPToolError("not_found", "The evaluator has no auto-calibration.")
        auto_run = page.items[0]
    return AutoCalibrationRead(auto_calibration=_dump_auto_run(auto_run))
