#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Calibration page contracts."""

import uuid
from typing import Literal

from pydantic import Field

from kitaru.api_models.v1.base import JsonValue
from kitaru.mcp.models.common import MCPModel, ToolResult


class CalibrationWindowRequest(MCPModel):
    """Open an evaluator's page."""

    evaluator: str = Field(min_length=1, description="Evaluator name or UUID.")
    calibrate: bool = Field(
        default=False,
        description="Open the calibration steps instead of the evaluator's page.",
    )


class CalibrationWindowData(MCPModel):
    """The evaluator the page shows."""

    evaluator_id: uuid.UUID
    evaluator_name: str
    agent_id: uuid.UUID | None
    calibrate: bool
    can_write: bool
    session_url: str | None = Field(
        description="Dashboard URL of a session, with `{session_id}` for its id."
    )


class CalibrationPageRead(MCPModel):
    """One read of the calibration page."""

    path: str = Field(min_length=1, max_length=8000)


class CalibrationPageWrite(MCPModel):
    """One change made in the calibration page."""

    method: Literal["POST", "PATCH", "DELETE"]
    path: str = Field(min_length=1, max_length=8000)
    body: JsonValue = None


class CalibrationPageAnswer(MCPModel):
    """The Kitaru server's answer to the page."""

    status: int
    content_type: str
    body: JsonValue = Field(
        description="Parsed JSON for a JSON content type, else the text."
    )


class CalibrationWindowResult(ToolResult):
    """Calibration window result."""

    data: CalibrationWindowData | None = None


class CalibrationPageResult(ToolResult):
    """Calibration page request result."""

    data: CalibrationPageAnswer | None = None
