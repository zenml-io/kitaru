#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Checks on plugin sources an agent registers."""

import ast
import uuid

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


async def get_script_source(
    state: MCPServerState, evaluator_id: uuid.UUID, version: int
) -> ScriptPluginSource:
    """Get the script source of an evaluator version.

    Args:
        state: MCP server state.
        evaluator_id: Evaluator holding the version.
        version: Version number.

    Raises:
        MCPToolError: The version runs a package instead of a script.

    Returns:
        The version's script source.
    """
    source = (await state.client.evaluators.get_version(evaluator_id, version)).source
    if not isinstance(source, ScriptPluginSource):
        raise MCPToolError(
            "invalid_arguments", f"Version {version} runs a package, not a script."
        )
    return source


async def upload_script(
    state: MCPServerState, evaluator_id: uuid.UUID, version: int, script: str
) -> ScriptPluginSource:
    """Upload script text, keeping the entrypoint of an evaluator version.

    Args:
        state: MCP server state.
        evaluator_id: Evaluator holding the version.
        version: Version whose entrypoint the script keeps.
        script: Full Python script.

    Raises:
        MCPToolError: The version runs a package, or the script is not valid Python.

    Returns:
        Source naming the uploaded script.
    """
    base = await get_script_source(state, evaluator_id, version)
    try:
        ast.parse(script)
    except (SyntaxError, ValueError) as error:
        raise MCPToolError(
            "invalid_arguments", f"The script is not valid Python: {error}"
        ) from error
    blob = await state.client.blobs.upload(
        script.encode(), media_type="text/x-python", filename="evaluator.py"
    )
    return ScriptPluginSource(blob_id=blob.id, entrypoint=base.entrypoint)
