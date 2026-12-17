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
"""Bounded UUID-or-name reference lookup for CLI commands."""

import uuid
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from kitaru.api_models.v1.agent import AgentListParams
from kitaru.api_models.v1.analyzer import AnalyzerListParams
from kitaru.api_models.v1.cohort import CohortListParams
from kitaru.api_models.v1.connection import ConnectionListParams
from kitaru.api_models.v1.evaluator import EvaluatorListParams
from kitaru.api_models.v1.experiment import ExperimentListParams
from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.importer import ImporterListParams
from kitaru.client.exceptions import (
    AmbiguousReferenceError,
    InvalidReferenceError,
    ReferenceNotFoundError,
)
from kitaru.client.references import resolve_named_resource


class ParentKind(StrEnum):
    """Parent resource families supporting bounded reference lookup."""

    AGENT = "agent"
    ANALYZER = "analyzer"
    COHORT = "cohort"
    CONNECTION = "connection"
    EXPERIMENT = "experiment"
    IMPORTER = "importer"
    EVALUATOR = "evaluator"


@dataclass(slots=True)
class ReferenceResolutionError(Exception):
    """Expected bounded-reference failure before CLI rendering."""

    code: str
    message: str
    details: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        """Initialize the base exception message."""
        Exception.__init__(self, self.message)


async def resolve_parent(client: Any, kind: ParentKind, reference: str) -> Any:
    """Resolve one parent through a client resource."""
    resource = getattr(client, f"{kind.value}s")
    return await resolve_parent_resource(resource, kind, reference)


async def resolve_parent_resource(
    resource: Any,
    kind: ParentKind,
    reference: str,
    *,
    agent_id: uuid.UUID | None = None,
) -> Any:
    """Resolve one parent with one direct get or one size-two list request."""
    params_type = {
        ParentKind.AGENT: AgentListParams,
        ParentKind.ANALYZER: AnalyzerListParams,
        ParentKind.COHORT: CohortListParams,
        ParentKind.CONNECTION: ConnectionListParams,
        ParentKind.EXPERIMENT: ExperimentListParams,
        ParentKind.IMPORTER: ImporterListParams,
        ParentKind.EVALUATOR: EvaluatorListParams,
    }[kind]
    extra_filter = (
        FilterCondition(field="agent_id", op=FilterOp.EQ, value=str(agent_id))
        if agent_id is not None
        else None
    )
    try:
        return await resolve_named_resource(
            resource,
            reference,
            label=kind.value.title(),
            params_type=params_type,
            extra_filter=extra_filter,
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
