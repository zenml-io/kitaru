#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Analyzer parent and version management handler."""

from kitaru.api_models.v1.analyzer import (
    AnalyzerCreateRequest,
    AnalyzerUpdateRequest,
    AnalyzerVersionCreateRequest,
    AnalyzerVersionUpdateRequest,
)
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.analyzers import AnalyzersManageRequest
from kitaru.mcp.tools.plugins import manage_plugin


async def handle_analyzers_manage(
    state: MCPServerState, request: AnalyzersManageRequest
) -> object:
    """Perform one analyzer parent or version mutation."""
    return await manage_plugin(
        state,
        request,
        resource=state.client.analyzers,
        create_request_type=AnalyzerCreateRequest,
        update_request_type=AnalyzerUpdateRequest,
        version_create_request_type=AnalyzerVersionCreateRequest,
        version_update_request_type=AnalyzerVersionUpdateRequest,
    )
