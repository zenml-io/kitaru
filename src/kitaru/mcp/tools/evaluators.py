#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Evaluator parent and version management handler."""

from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionUpdateRequest,
)
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.tools.plugins import manage_plugin


async def handle_evaluators_manage(
    state: MCPServerState, request: EvaluatorsManageRequest
) -> object:
    """Perform one evaluator parent or version mutation."""
    return await manage_plugin(
        state,
        request,
        resource=state.client.evaluators,
        create_request_type=EvaluatorCreateRequest,
        update_request_type=EvaluatorUpdateRequest,
        version_create_request_type=EvaluatorVersionCreateRequest,
        version_update_request_type=EvaluatorVersionUpdateRequest,
    )
