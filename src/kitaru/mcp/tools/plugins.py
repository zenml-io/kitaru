#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shared plugin parent and version management helper."""

import uuid
from typing import Protocol, TypeVar

from kitaru.api_models.v1.analyzer import (
    AnalyzerCreateRequest,
    AnalyzerUpdateRequest,
    AnalyzerVersionCreateRequest,
    AnalyzerVersionUpdateRequest,
)
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.plugin import ScriptPluginSource
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.analyzers import (
    AnalyzerCreate,
    AnalyzersManageRequest,
    AnalyzerUpdate,
    AnalyzerVersionCreate,
    AnalyzerVersionUpdate,
)
from kitaru.mcp.models.evaluators import (
    EvaluatorCreate,
    EvaluatorsManageRequest,
    EvaluatorUpdate,
    EvaluatorVersionCreate,
)

CreateReqT = TypeVar("CreateReqT", AnalyzerCreateRequest, EvaluatorCreateRequest)
UpdateReqT = TypeVar("UpdateReqT", AnalyzerUpdateRequest, EvaluatorUpdateRequest)
VersionCreateReqT = TypeVar(
    "VersionCreateReqT", AnalyzerVersionCreateRequest, EvaluatorVersionCreateRequest
)
VersionUpdateReqT = TypeVar(
    "VersionUpdateReqT", AnalyzerVersionUpdateRequest, EvaluatorVersionUpdateRequest
)

_CreateReqContraT = TypeVar("_CreateReqContraT", contravariant=True)
_UpdateReqContraT = TypeVar("_UpdateReqContraT", contravariant=True)
_VersionCreateReqContraT = TypeVar("_VersionCreateReqContraT", contravariant=True)
_VersionUpdateReqContraT = TypeVar("_VersionUpdateReqContraT", contravariant=True)


class PluginManageResource(
    Protocol[
        _CreateReqContraT,
        _UpdateReqContraT,
        _VersionCreateReqContraT,
        _VersionUpdateReqContraT,
    ]
):
    """Client resource supporting plugin parent and version mutations."""

    async def create(
        self, request: _CreateReqContraT, /, idempotency_key: str | None = None
    ) -> object:
        """Create a plugin parent."""
        ...

    async def update(
        self, plugin_id: uuid.UUID, request: _UpdateReqContraT, /
    ) -> object:
        """Update a plugin parent."""
        ...

    async def create_version(
        self,
        plugin_id: uuid.UUID,
        request: _VersionCreateReqContraT,
        /,
        idempotency_key: str | None = None,
    ) -> object:
        """Create a plugin version."""
        ...

    async def update_version(
        self,
        plugin_id: uuid.UUID,
        version: int,
        request: _VersionUpdateReqContraT,
        /,
    ) -> object:
        """Update a plugin version."""
        ...


async def manage_plugin(
    state: MCPServerState,
    request: AnalyzersManageRequest | EvaluatorsManageRequest,
    *,
    resource: PluginManageResource[
        CreateReqT, UpdateReqT, VersionCreateReqT, VersionUpdateReqT
    ],
    create_request_type: type[CreateReqT],
    update_request_type: type[UpdateReqT],
    version_create_request_type: type[VersionCreateReqT],
    version_update_request_type: type[VersionUpdateReqT],
) -> object:
    """Perform one plugin parent or version mutation.

    Args:
        state: Active MCP server state.
        request: Validated plugin management request.
        resource: Client resource for the target plugin kind.
        create_request_type: API request model for parent creation.
        update_request_type: API request model for parent updates.
        version_create_request_type: API request model for version creation.
        version_update_request_type: API request model for version updates.

    Raises:
        MCPToolError: A script source blob resolved to a different blob id.

    Returns:
        Created or updated plugin parent or version response.
    """
    if isinstance(request, AnalyzerCreate | EvaluatorCreate):
        return await resource.create(
            create_request_type(
                name=request.name,
                description=request.description,
                provider=request.provider,
                metadata=request.metadata,
                connection_schema=request.connection_schema,
            ),
            idempotency_key=request.idempotency_key,
        )
    if isinstance(request, AnalyzerUpdate | EvaluatorUpdate):
        parent_id = (
            request.analyzer_id
            if isinstance(request, AnalyzerUpdate)
            else request.evaluator_id
        )
        values = request.model_dump(
            include={"description", "metadata", "connection_schema"},
            exclude_unset=True,
        )
        if request.clear_description:
            values["description"] = None
        if request.clear_connection_schema:
            values["connection_schema"] = None
        return await resource.update(
            parent_id, update_request_type.model_validate(values)
        )
    if isinstance(request, AnalyzerVersionCreate | EvaluatorVersionCreate):
        parent_id = (
            request.analyzer_id
            if isinstance(request, AnalyzerVersionCreate)
            else request.evaluator_id
        )
        source = request.source
        if isinstance(source, ScriptPluginSource):
            blob = await state.client.blobs.get(source.blob_id)
            if blob.id != source.blob_id:
                raise MCPToolError(
                    "conflict", "Script source resolved to a different blob."
                )
        return await resource.create_version(
            parent_id,
            version_create_request_type(
                source=source, display_version=request.display_version
            ),
            idempotency_key=request.idempotency_key,
        )
    parent_id = (
        request.analyzer_id
        if isinstance(request, AnalyzerVersionUpdate)
        else request.evaluator_id
    )
    display_version = None if request.clear_display_version else request.display_version
    return await resource.update_version(
        parent_id,
        request.version,
        version_update_request_type(display_version=display_version),
    )
