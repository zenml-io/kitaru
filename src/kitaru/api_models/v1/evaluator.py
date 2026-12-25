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
"""Evaluator API models."""

import uuid

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import (
    JsonValue,
    RequestModel,
    TimestampedResponseModel,
)
from kitaru.api_models.v1.evaluator_spec import (
    DeclaredEvaluatorSpec,
    EvaluatorMethod,
    EvaluatorSpec,
    EvaluatorSpecOrigin,
)
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.plugin import PluginSource, PluginVersionState


class EvaluatorCreateRequest(RequestModel):
    """Evaluator create request."""

    name: str = Field(description="Evaluator name.")
    description: str | None = Field(default=None, description="Evaluator description.")
    provider: str | None = Field(
        default=None, description="External service this evaluator calls."
    )
    logo_url: str | None = Field(default=None, description="Evaluator logo URL.")
    metadata: dict[str, JsonValue] = Field(
        default_factory=dict, description="Arbitrary metadata."
    )
    connection_schema: dict[str, JsonValue] | None = Field(
        default=None,
        description="JSON Schema of the connection values this evaluator reads.",
    )
    agent_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Id of the agent this evaluator is scoped to, null for a global evaluator."
        ),
    )


class EvaluatorUpdateRequest(RequestModel):
    """Evaluator update request."""

    description: str | None = Field(
        default=None, description="New evaluator description."
    )
    logo_url: str | None = Field(default=None, description="New logo URL.")
    metadata: dict[str, JsonValue] | None = Field(
        default=None, description="New metadata."
    )
    connection_schema: dict[str, JsonValue] | None = Field(
        default=None, description="New connection schema."
    )


class EvaluatorListParams(FilterableListParams):
    """Evaluator list params."""


class EvaluatorResponse(TimestampedResponseModel):
    """Evaluator response."""

    owner_id: uuid.UUID | None = Field(
        description="Id of the owning account, null for a default plugin."
    )
    id: uuid.UUID = Field(description="Evaluator id.")
    name: str = Field(description="Evaluator name.")
    description: str | None = Field(description="Evaluator description.")
    provider: str | None = Field(description="External service this evaluator calls.")
    logo_url: str | None = Field(description="Evaluator logo URL.")
    metadata: dict[str, JsonValue] = Field(description="Arbitrary metadata.")
    connection_schema: dict[str, JsonValue] | None = Field(
        description="JSON Schema of the connection values this evaluator reads."
    )
    latest_version: int = Field(
        description="Highest version number created for this evaluator."
    )
    current_version: int = Field(
        default=0,
        description=(
            "Version runs use when none is named, 0 before the first accepted version."
        ),
    )
    agent_id: uuid.UUID | None = Field(
        description="Id of the agent this evaluator is scoped to, null for a "
        "global evaluator."
    )


class EvaluatorVersionCreateRequest(RequestModel):
    """Evaluator version create request."""

    source: PluginSource = Field(description="Evaluator code to load.")
    display_version: str | None = Field(
        default=None, description="Human-readable designator."
    )
    description: str | None = Field(
        default=None, description="What changed in this version, as Markdown."
    )
    spec: DeclaredEvaluatorSpec = Field(description="Results the version returns.")
    calibrated_from: int | None = Field(
        default=None,
        ge=1,
        description="Version it was calibrated from.",
    )


class EvaluatorDraftCreateRequest(RequestModel):
    """Evaluator draft create request."""

    calibrated_from: int = Field(
        ge=1, description="Version the draft starts from and improves on."
    )
    source: PluginSource | None = Field(
        default=None,
        description="Evaluator code to load, an omitted value copies the base's.",
    )
    spec: DeclaredEvaluatorSpec | None = Field(
        default=None,
        description="Results the draft returns, an omitted value copies the base's.",
    )
    display_version: str | None = Field(
        default=None, description="Human-readable designator."
    )
    description: str | None = Field(
        default=None, description="What changed in this version, as Markdown."
    )


class EvaluatorChangeRequest(RequestModel):
    """Evaluator draft change request."""

    request: str = Field(
        min_length=1,
        max_length=4000,
        description="Changes the person asks for in the draft.",
    )


class EvaluatorVersionDecisionRequest(RequestModel):
    """Evaluator version reject or discard request."""

    note: str | None = Field(
        default=None,
        min_length=1,
        max_length=4000,
        description="Why the version is turned down.",
    )


class EvaluatorVersionUpdateRequest(RequestModel):
    """Evaluator version update request."""

    display_version: str | None = Field(
        default=None, description="New human-readable designator."
    )
    description: str | None = Field(
        default=None, description="New version description, null clears it."
    )
    decision_note: str | None = Field(
        default=None,
        min_length=1,
        max_length=4000,
        description="Why the version was turned down, null clears it. Only for "
        "a rejected or discarded version.",
    )
    source: PluginSource | None = Field(
        default=None,
        description="New evaluator code, only while the version is a draft.",
    )
    spec: DeclaredEvaluatorSpec | None = Field(
        default=None,
        description="New declared results, only while the version is a draft.",
    )

    @model_validator(mode="after")
    def _check_no_null_code(self) -> "EvaluatorVersionUpdateRequest":
        """Reject an explicit null source or spec, since neither can be cleared.

        Raises:
            ValueError: source or spec is set to null.

        Returns:
            The validated request.
        """
        if "source" in self.model_fields_set and self.source is None:
            raise ValueError("source cannot be null")
        if "spec" in self.model_fields_set and self.spec is None:
            raise ValueError("spec cannot be null")
        return self


class EvaluatorVersionAcceptRequest(RequestModel):
    """Evaluator version accept request."""

    rollback: bool = Field(
        default=False,
        description=(
            "Confirm replacing the current version with one that was not "
            "drafted from it, such as an older accepted or rejected version."
        ),
    )
    expected_current_version: int | None = Field(
        default=None,
        ge=0,
        description="Current version number the caller read; the accept is "
        "refused with 409 when another decision changed it since.",
    )


class EvaluatorVersionResponse(TimestampedResponseModel):
    """Evaluator version response."""

    id: uuid.UUID = Field(description="Evaluator version id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator this version belongs to.")
    version: int = Field(description="Server-assigned version number.")
    display_version: str | None = Field(description="Human-readable designator.")
    description: str | None = Field(
        default=None, description="What changed in this version, as Markdown."
    )
    source: PluginSource = Field(description="Evaluator code to load.")
    spec: EvaluatorSpec = Field(description="Results the version returns.")
    spec_origin: EvaluatorSpecOrigin = Field(
        description="declared, or inferred from stored results."
    )
    method: EvaluatorMethod = Field(description="Derived from result methods.")
    calibrated_from: int | None = Field(
        default=None,
        description="Version it was calibrated from.",
    )
    state: PluginVersionState = Field(
        default=PluginVersionState.ACCEPTED, description="Lifecycle state."
    )
    change_request: str | None = Field(
        default=None,
        description="Changes a person asked for while the draft is being "
        "written again, cleared when it is marked ready.",
    )
    decision_note: str | None = Field(
        default=None,
        description="Why the version was rejected or discarded.",
    )
