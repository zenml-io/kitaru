#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Strict evaluator parent and version management inputs."""

import uuid
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.plugin import PluginSource
from kitaru.mcp.models.common import (
    IDEMPOTENCY_KEY_DESCRIPTION,
    MCPModel,
    validate_display_version_update,
    validate_plugin_source,
    validate_sparse_update,
)


class EvaluatorCreate(MCPModel):
    """Create an evaluator parent."""

    operation: Literal["create"]
    name: str = Field(min_length=1)
    description: str | None = None
    provider: str | None = None
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    connection_schema: dict[str, JsonValue] | None = None
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )


class EvaluatorUpdate(MCPModel):
    """Sparsely update an evaluator parent."""

    operation: Literal["update"]
    evaluator_id: uuid.UUID
    description: str | None = None
    clear_description: bool = False
    metadata: dict[str, JsonValue] | None = None
    connection_schema: dict[str, JsonValue] | None = None
    clear_connection_schema: bool = False

    @model_validator(mode="after")
    def _validate_update(self) -> "EvaluatorUpdate":
        validate_sparse_update(
            self,
            resource_label="evaluator",
            clearable=("description", "connection_schema"),
            non_nullable=("metadata",),
        )
        return self


class EvaluatorVersionCreate(MCPModel):
    """Create a version from an existing blob or exact package pin."""

    operation: Literal["create_version"]
    evaluator_id: uuid.UUID
    source: PluginSource
    display_version: str | None = None
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )

    @field_validator("source")
    @classmethod
    def _validate_source(cls, value: PluginSource) -> PluginSource:
        return validate_plugin_source(value)


class EvaluatorVersionUpdate(MCPModel):
    """Set or clear one evaluator version display label."""

    operation: Literal["update_version"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    display_version: str | None = None
    clear_display_version: bool = False

    @model_validator(mode="after")
    def _validate_update(self) -> "EvaluatorVersionUpdate":
        validate_display_version_update(
            self.display_version, self.clear_display_version
        )
        return self


EvaluatorsManageRequest = Annotated[
    EvaluatorCreate | EvaluatorUpdate | EvaluatorVersionCreate | EvaluatorVersionUpdate,
    Field(discriminator="operation"),
]
