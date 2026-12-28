#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Calibration page handlers: open an evaluator, pass the page's requests on."""

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluator import EvaluatorResponse
from kitaru.client.exceptions import APIError
from kitaru.mcp.calibration_page import is_allowed_request, read_calibration_page
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.links import get_dashboard_info
from kitaru.mcp.models.calibration import (
    CalibrationPageAnswer,
    CalibrationPageRead,
    CalibrationPageWrite,
    CalibrationWindowData,
    CalibrationWindowRequest,
)
from kitaru.mcp.models.common import ToolSuccessPayload
from kitaru.mcp.references import ParentKind, resolve_parent
from kitaru.mcp.settings import CapabilityMode


async def handle_calibration_window(
    state: MCPServerState, request: CalibrationWindowRequest
) -> ToolSuccessPayload:
    """Find the evaluator the page opens on."""
    if read_calibration_page() is None:
        raise MCPToolError(
            "unsupported", "This Kitaru install does not include the calibration page."
        )
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator
    )
    if not isinstance(evaluator, EvaluatorResponse):
        raise MCPToolError("conflict", "The reference resolved to another resource.")
    _, dashboard, warnings = await get_dashboard_info(
        state, warning="The Kitaru UI links for sessions could not be resolved."
    )
    data = CalibrationWindowData(
        evaluator_id=evaluator.id,
        evaluator_name=evaluator.name,
        agent_id=evaluator.agent_id,
        calibrate=request.calibrate,
        can_write=state.settings.mode.rank >= CapabilityMode.STANDARD.rank,
        session_url=f"{dashboard}/sessions/{{session_id}}" if dashboard else None,
    )
    text = f"Opened {evaluator.name} ({evaluator.id}) for the person to work in."
    if not data.can_write:
        text += " This server is read-only, so nothing can be saved in it."
    return ToolSuccessPayload(data=data, text=text, warnings=warnings)


async def handle_calibration_read(
    state: MCPServerState, request: CalibrationPageRead
) -> ToolSuccessPayload:
    """Pass one read of the page to Kitaru."""
    return await _send(state, "GET", request.path)


async def handle_calibration_write(
    state: MCPServerState, request: CalibrationPageWrite
) -> ToolSuccessPayload:
    """Pass one change made in the page to Kitaru."""
    return await _send(state, request.method, request.path, request.body)


async def _send(
    state: MCPServerState, method: str, path: str, body: JsonValue = None
) -> ToolSuccessPayload:
    if not is_allowed_request(method, path):
        raise MCPToolError(
            "invalid_arguments", "The calibration page cannot send this request."
        )
    try:
        response = await state.client.request(method, path, json=body)
    except APIError as error:
        # The page words a refused request itself, as in the dashboard.
        answer = CalibrationPageAnswer(
            status=error.status_code,
            content_type="application/json",
            body={"detail": error.detail, "code": error.code},
        )
    else:
        content_type = response.headers.get("Content-Type", "text/plain")
        is_json = content_type.startswith("application/json") and response.content
        # Parsed, so that masking a credential cannot break the JSON around it.
        answer = CalibrationPageAnswer(
            status=response.status_code,
            content_type=content_type,
            body=response.json() if is_json else response.text,
        )
    return ToolSuccessPayload(data=answer, text=f"{method} {answer.status}")
