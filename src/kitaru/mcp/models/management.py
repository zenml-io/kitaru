#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Strict cohort and experiment management inputs."""

import uuid
from typing import Annotated, Literal

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.replay_config import ReplayOverride, ToolPolicy
from kitaru.mcp.models.common import (
    IDEMPOTENCY_KEY_DESCRIPTION,
    MCPModel,
    validate_display_version_update,
    validate_sparse_update,
)


class EvaluatorSelection(MCPModel):
    """Exact evaluator parent/version selection for a mutation."""

    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    params: dict[str, JsonValue] = Field(default_factory=dict)


class CohortCreate(MCPModel):
    """Create a cohort."""

    operation: Literal["create"]
    agent_id: uuid.UUID
    name: str = Field(min_length=1)
    description: str | None = None
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )


class CohortUpdate(MCPModel):
    """Sparsely update cohort metadata."""

    operation: Literal["update"]
    cohort_id: uuid.UUID
    name: str | None = None
    description: str | None = None
    clear_description: bool = False
    metadata: dict[str, JsonValue] | None = None

    @model_validator(mode="after")
    def _validate_update(self) -> "CohortUpdate":
        validate_sparse_update(
            self,
            resource_label="cohort",
            clearable=("description",),
            non_nullable=("name", "metadata"),
        )
        return self


class CohortVersionCreate(MCPModel):
    """Create a cohort version from ordered membership changes."""

    operation: Literal["create_version"]
    cohort_id: uuid.UUID
    baseline_id: uuid.UUID | None = None
    add_session_ids: list[uuid.UUID] = Field(default_factory=list)
    remove_session_ids: list[uuid.UUID] = Field(default_factory=list)
    display_version: str | None = None
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )

    @model_validator(mode="after")
    def _validate_membership(self) -> "CohortVersionCreate":
        if len(set(self.add_session_ids)) != len(self.add_session_ids):
            raise ValueError("add_session_ids must be unique")
        if len(set(self.remove_session_ids)) != len(self.remove_session_ids):
            raise ValueError("remove_session_ids must be unique")
        if set(self.add_session_ids) & set(self.remove_session_ids):
            raise ValueError("a session cannot be both added and removed")
        return self


class CohortVersionUpdate(MCPModel):
    """Set or clear a cohort version display label."""

    operation: Literal["update_version"]
    version_id: uuid.UUID
    display_version: str | None = None
    clear_display_version: bool = False

    @model_validator(mode="after")
    def _validate_update(self) -> "CohortVersionUpdate":
        validate_display_version_update(
            self.display_version, self.clear_display_version
        )
        return self


CohortsManageRequest = Annotated[
    CohortCreate | CohortUpdate | CohortVersionCreate | CohortVersionUpdate,
    Field(discriminator="operation"),
]


class ExperimentCreate(MCPModel):
    """Create an experiment with exact evaluator selections."""

    operation: Literal["create"]
    agent_id: uuid.UUID
    name: str = Field(min_length=1)
    description: str | None = None
    override: ReplayOverride | None = None
    tool_policy: ToolPolicy | None = None
    evaluators: list[EvaluatorSelection] = Field(min_length=1, max_length=10)
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )


class ExperimentUpdate(MCPModel):
    """Sparsely update an experiment."""

    operation: Literal["update"]
    experiment_id: uuid.UUID
    name: str | None = None
    description: str | None = None
    clear_description: bool = False
    override: ReplayOverride | None = None
    clear_override: bool = False
    tool_policy: ToolPolicy | None = None
    clear_tool_policy: bool = False
    evaluators: list[EvaluatorSelection] | None = Field(
        default=None, min_length=1, max_length=10
    )

    @model_validator(mode="after")
    def _validate_update(self) -> "ExperimentUpdate":
        validate_sparse_update(
            self,
            resource_label="experiment",
            clearable=("description", "override", "tool_policy"),
            non_nullable=("name", "evaluators"),
        )
        return self


ExperimentsManageRequest = Annotated[
    ExperimentCreate | ExperimentUpdate,
    Field(discriminator="operation"),
]
