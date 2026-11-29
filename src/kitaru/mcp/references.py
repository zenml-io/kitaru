#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""MCP-local bounded reference resolution."""

import uuid
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, TypeVar, cast

from kitaru.api_models.v1.agent import AgentListParams, AgentResponse
from kitaru.api_models.v1.analyzer import (
    AnalyzerListParams,
    AnalyzerResponse,
    AnalyzerVersionResponse,
)
from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.cohort import CohortListParams, CohortResponse
from kitaru.api_models.v1.connection import ConnectionListParams, ConnectionResponse
from kitaru.api_models.v1.evaluator import (
    EvaluatorListParams,
    EvaluatorResponse,
    EvaluatorVersionResponse,
)
from kitaru.api_models.v1.experiment import ExperimentListParams, ExperimentResponse
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.importer import (
    ImporterListParams,
    ImporterResponse,
    ImporterVersionResponse,
)
from kitaru.client.exceptions import (
    AmbiguousReferenceError,
    InvalidReferenceError,
    ReferenceNotFoundError,
)
from kitaru.client.references import (
    NamedResource,
    resolve_named_resource,
)
from kitaru.client.resources.agents import AgentsResource
from kitaru.client.resources.analyzers import AnalyzersResource
from kitaru.client.resources.cohorts import CohortsResource
from kitaru.client.resources.evaluators import EvaluatorsResource
from kitaru.client.resources.experiments import ExperimentsResource
from kitaru.client.resources.importers import ImportersResource

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class ParentKind(StrEnum):
    """Parent resource families supporting UUID-or-name lookup."""

    AGENT = "agent"
    ANALYZER = "analyzer"
    COHORT = "cohort"
    EXPERIMENT = "experiment"
    IMPORTER = "importer"
    EVALUATOR = "evaluator"


class PluginKind(StrEnum):
    """Plugin families addressed by parent and version number."""

    IMPORTER = "importer"
    EVALUATOR = "evaluator"
    ANALYZER = "analyzer"


@dataclass(slots=True)
class ReferenceResolutionError(Exception):
    """Expected bounded-reference failure."""

    code: str
    message: str
    details: dict[str, JsonValue] | None = None

    def __post_init__(self) -> None:
        """Initialize the `Exception` base with the error message."""
        Exception.__init__(self, self.message)


ParentResponse = (
    AgentResponse
    | CohortResponse
    | ExperimentResponse
    | ImporterResponse
    | EvaluatorResponse
    | AnalyzerResponse
)
ParentResource = (
    AgentsResource
    | CohortsResource
    | ExperimentsResource
    | ImportersResource
    | EvaluatorsResource
    | AnalyzersResource
)
PluginVersionResponse = (
    ImporterVersionResponse | EvaluatorVersionResponse | AnalyzerVersionResponse
)
NamedResponse = ParentResponse | ConnectionResponse
NamedT = TypeVar("NamedT", bound=NamedResponse)
ListParamsT = TypeVar("ListParamsT", bound=FilterableListParams)


async def resolve_parent(
    client: "KitaruAPIClient", kind: ParentKind, reference: str
) -> ParentResponse:
    """Resolve one parent with one direct get or one bounded list."""
    resource: ParentResource
    if kind is ParentKind.AGENT:
        resource = client.agents
    elif kind is ParentKind.COHORT:
        resource = client.cohorts
    elif kind is ParentKind.EXPERIMENT:
        resource = client.experiments
    elif kind is ParentKind.IMPORTER:
        resource = client.importers
    elif kind is ParentKind.EVALUATOR:
        resource = client.evaluators
    else:
        resource = client.analyzers
    return await _resolve_parent_resource(resource, kind, reference)


async def resolve_connection(
    client: "KitaruAPIClient", reference: str
) -> ConnectionResponse:
    """Resolve one connection with one direct get or one bounded list."""
    return await _resolve_named(
        client.connections,
        reference,
        label="Connection",
        params_type=ConnectionListParams,
    )


async def resolve_plugin_version(
    client: "KitaruAPIClient",
    kind: PluginKind,
    parent_id: uuid.UUID,
    version: int,
) -> PluginVersionResponse:
    """Resolve one plugin version through its direct endpoint."""
    if kind is PluginKind.IMPORTER:
        return await client.importers.get_version(parent_id, version)
    if kind is PluginKind.EVALUATOR:
        return await client.evaluators.get_version(parent_id, version)
    return await client.analyzers.get_version(parent_id, version)


async def _resolve_parent_resource(
    resource: ParentResource, kind: ParentKind, reference: str
) -> ParentResponse:
    label = kind.value.title()
    if kind is ParentKind.AGENT:
        return await _resolve_named(
            cast(AgentsResource, resource),
            reference,
            label=label,
            params_type=AgentListParams,
        )
    if kind is ParentKind.COHORT:
        return await _resolve_named(
            cast(CohortsResource, resource),
            reference,
            label=label,
            params_type=CohortListParams,
        )
    if kind is ParentKind.EXPERIMENT:
        return await _resolve_named(
            cast(ExperimentsResource, resource),
            reference,
            label=label,
            params_type=ExperimentListParams,
        )
    if kind is ParentKind.IMPORTER:
        return await _resolve_named(
            cast(ImportersResource, resource),
            reference,
            label=label,
            params_type=ImporterListParams,
        )
    if kind is ParentKind.EVALUATOR:
        return await _resolve_named(
            cast(EvaluatorsResource, resource),
            reference,
            label=label,
            params_type=EvaluatorListParams,
        )
    return await _resolve_named(
        cast(AnalyzersResource, resource),
        reference,
        label=label,
        params_type=AnalyzerListParams,
    )


async def _resolve_named(
    resource: NamedResource[NamedT, ListParamsT],
    reference: str,
    *,
    label: str,
    params_type: type[ListParamsT],
) -> NamedT:
    try:
        return await resolve_named_resource(
            resource,
            reference,
            label=label,
            params_type=params_type,
        )
    except InvalidReferenceError as error:
        raise ReferenceResolutionError("invalid_arguments", str(error)) from error
    except ReferenceNotFoundError as error:
        raise ReferenceResolutionError("not_found", error.detail) from error
    except AmbiguousReferenceError as error:
        raise ReferenceResolutionError(
            "conflict",
            str(error),
            details={"ids": [str(conflict_id) for conflict_id in error.ids]},
        ) from error
