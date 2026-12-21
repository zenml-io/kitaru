#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Checks on plugin sources an agent registers."""

from kitaru.api_models.v1.plugin import PluginSource, ScriptPluginSource
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState


async def check_script_blob(state: MCPServerState, source: PluginSource | None) -> None:
    """Require a script source's blob to resolve to exactly the named blob.

    Args:
        state: MCP server state.
        source: Plugin source, None when the request names none.

    Raises:
        MCPToolError: The blob id resolved to a different blob.
    """
    if not isinstance(source, ScriptPluginSource):
        return
    blob = await state.client.blobs.get(source.blob_id)
    if blob.id != source.blob_id:
        raise MCPToolError("conflict", "Script source resolved to a different blob.")
