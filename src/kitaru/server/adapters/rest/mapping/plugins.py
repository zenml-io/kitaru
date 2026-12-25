#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Shared evaluator and importer DTO conversions.

Evaluators and importers are both plugin resources, one ``PluginService``
bound to a different ``PluginKind``. The field-for-field mapping is
identical modulo the response class, so both routers share these functions
instead of duplicating them.
"""

from typing import Any, TypeVar

from kitaru.api_models.v1.analyzer import (
    AnalyzerCreateRequest,
    AnalyzerUpdateRequest,
    AnalyzerVersionResponse,
    AnalyzerVersionUpdateRequest,
)
from kitaru.api_models.v1.base import ListParams, TimestampedResponseModel
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorDraftCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionResponse,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.filter import Filter
from kitaru.api_models.v1.importer import (
    ImporterCreateRequest,
    ImporterUpdateRequest,
    ImporterVersionResponse,
    ImporterVersionUpdateRequest,
)
from kitaru.api_models.v1.plugin import PackagePluginSource as WirePackagePluginSource
from kitaru.api_models.v1.plugin import PluginSource as WirePluginSource
from kitaru.api_models.v1.plugin import ScriptPluginSource as WireScriptPluginSource
from kitaru.server.adapters.rest.mapping.filtering import filter_to_expression
from kitaru.server.application.models.plugin import (
    AnalyzerFilter,
    EvaluatorFilter,
    ImporterFilter,
    PluginCreate,
    PluginDraftCreate,
    PluginFilter,
    PluginUpdate,
    PluginVersionUpdate,
)
from kitaru.server.domain.plugin import (
    PackagePluginSource as DomainPackagePluginSource,
)
from kitaru.server.domain.plugin import Plugin, PluginKind, PluginVersion
from kitaru.server.domain.plugin import PluginSource as DomainPluginSource
from kitaru.server.domain.plugin import (
    ScriptPluginSource as DomainScriptPluginSource,
)

PluginResponseT = TypeVar("PluginResponseT", bound=TimestampedResponseModel)
PluginVersionResponseT = TypeVar(
    "PluginVersionResponseT", bound=TimestampedResponseModel
)

# A plugin version exposes its parent under a resource-specific field name,
# keyed by response class rather than branched on kind.
_VERSION_PARENT_FIELD: dict[type, str] = {
    EvaluatorVersionResponse: "evaluator_id",
    ImporterVersionResponse: "importer_id",
    AnalyzerVersionResponse: "analyzer_id",
}
_FILTER_CLASS: dict[PluginKind, type[PluginFilter]] = {
    PluginKind.EVALUATOR: EvaluatorFilter,
    PluginKind.IMPORTER: ImporterFilter,
    PluginKind.ANALYZER: AnalyzerFilter,
}


def plugin_source_to_domain(source: WirePluginSource) -> DomainPluginSource:
    """Convert a wire plugin source to its domain value object.

    Args:
        source: Wire plugin source.

    Returns:
        Domain plugin source.
    """
    if isinstance(source, WireScriptPluginSource):
        return DomainScriptPluginSource(
            blob_id=source.blob_id,
            entrypoint=source.entrypoint,
        )
    return DomainPackagePluginSource(
        requirement=source.requirement,
        entrypoint=source.entrypoint,
    )


def plugin_source_to_wire(source: DomainPluginSource) -> WirePluginSource:
    """Convert a domain plugin source to its wire value object.

    Args:
        source: Domain plugin source.

    Returns:
        Wire plugin source.
    """
    if isinstance(source, DomainScriptPluginSource):
        return WireScriptPluginSource(
            blob_id=source.blob_id,
            entrypoint=source.entrypoint,
        )
    return WirePackagePluginSource(
        requirement=source.requirement,
        entrypoint=source.entrypoint,
    )


def plugin_to_response(
    plugin: Plugin, response_class: type[PluginResponseT]
) -> PluginResponseT:
    """Convert a plugin entity to its response DTO.

    Args:
        plugin: Stored plugin.
        response_class: ``EvaluatorResponse`` or ``ImporterResponse``.

    Returns:
        Plugin response.
    """
    assert plugin.created is not None
    assert plugin.updated is not None
    fields: dict[str, Any] = {
        "id": plugin.id,
        "owner_id": plugin.owner_id,
        "name": plugin.name,
        "description": plugin.description,
        "logo_url": plugin.logo_url,
        "provider": plugin.provider,
        "metadata": plugin.metadata,
        "connection_schema": plugin.connection_schema,
        "latest_version": plugin.latest_version,
        "created": plugin.created,
        "updated": plugin.updated,
    }
    if plugin.kind is PluginKind.EVALUATOR:
        fields["agent_id"] = plugin.agent_id
        fields["current_version"] = plugin.current_version
    return response_class(**fields)


def plugin_version_to_response(
    version: PluginVersion, response_class: type[PluginVersionResponseT]
) -> PluginVersionResponseT:
    """Convert a plugin version entity to its response DTO.

    Args:
        version: Stored plugin version.
        response_class: ``EvaluatorVersionResponse`` or
            ``ImporterVersionResponse``.

    Returns:
        Plugin version response.
    """
    assert version.created is not None
    assert version.updated is not None
    fields: dict[str, Any] = {
        "id": version.id,
        _VERSION_PARENT_FIELD[response_class]: version.plugin_id,
        "version": version.version,
        "display_version": version.display_version,
        "description": version.description,
        "source": plugin_source_to_wire(version.source),
        "created": version.created,
        "updated": version.updated,
    }
    if issubclass(response_class, EvaluatorVersionResponse):
        # Pre-spec servers still running during a rolling upgrade can register
        # a version without a spec, which reads as having inferred nothing yet.
        spec = version.spec
        origin = version.spec_origin
        if spec is None or origin is None:
            spec = EvaluatorSpec(results=[])
            origin = EvaluatorSpecOrigin.INFERRED
        fields["spec"] = spec
        fields["spec_origin"] = origin
        fields["method"] = spec.get_method()
        fields["calibrated_from"] = version.calibrated_from
        fields["state"] = version.state
        fields["change_request"] = version.change_request
        fields["decision_note"] = version.decision_note
    return response_class(**fields)


def plugin_list_params_to_filter(
    params: ListParams,
    kind: PluginKind,
    filter_: Filter | None,
) -> PluginFilter:
    """Convert list params to the application plugin filter.

    Args:
        params: List params carrying pagination.
        kind: Plugin kind this listing is scoped to.
        filter_: Filter expression, when present on the wire params.

    Returns:
        Evaluator, importer, or analyzer filter, scoped to the given kind.
    """
    expression = filter_to_expression(filter_) if filter_ is not None else None
    return _FILTER_CLASS[kind](
        kind=kind,
        expression=expression,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def plugin_create_to_command(
    body: EvaluatorCreateRequest | ImporterCreateRequest | AnalyzerCreateRequest,
) -> PluginCreate:
    """Convert an evaluator, importer, or analyzer create request to a plugin command.

    Args:
        body: Evaluator, importer, or analyzer create request.

    Returns:
        Create command.
    """
    # Read agent_id off evaluator requests only.
    agent_id = body.agent_id if isinstance(body, EvaluatorCreateRequest) else None
    return PluginCreate(
        name=body.name,
        description=body.description,
        provider=body.provider,
        logo_url=body.logo_url,
        metadata=body.metadata,
        connection_schema=body.connection_schema,
        agent_id=agent_id,
    )


def plugin_version_update_to_command(
    body: EvaluatorVersionUpdateRequest
    | ImporterVersionUpdateRequest
    | AnalyzerVersionUpdateRequest,
) -> PluginVersionUpdate:
    """Convert a plugin version update request, preserving omitted fields.

    Args:
        body: Evaluator, importer, or analyzer version update request.

    Returns:
        Plugin version update command.
    """
    fields = body.model_dump(exclude_unset=True, exclude={"source", "spec"})
    if isinstance(body, EvaluatorVersionUpdateRequest):
        if body.source is not None:
            fields["source"] = plugin_source_to_domain(body.source)
        if body.spec is not None:
            fields["spec"] = body.spec
    return PluginVersionUpdate(**fields)


def evaluator_draft_create_to_command(
    body: EvaluatorDraftCreateRequest,
) -> PluginDraftCreate:
    """Convert an evaluator draft create request to a draft command.

    Args:
        body: Evaluator draft create request.

    Returns:
        Draft create command.
    """
    return PluginDraftCreate(
        calibrated_from=body.calibrated_from,
        source=plugin_source_to_domain(body.source)
        if body.source is not None
        else None,
        spec=body.spec,
        display_version=body.display_version,
        description=body.description,
    )


def plugin_update_to_command(
    body: EvaluatorUpdateRequest | ImporterUpdateRequest | AnalyzerUpdateRequest,
) -> PluginUpdate:
    """Convert an evaluator, importer, or analyzer update request to a plugin command.

    Args:
        body: Evaluator, importer, or analyzer update request.

    Returns:
        Plugin update command.
    """
    return PluginUpdate(**body.model_dump(exclude_unset=True))
