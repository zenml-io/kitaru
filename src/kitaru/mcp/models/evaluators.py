#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Strict evaluator parent and version management inputs."""

import uuid
from typing import Annotated, Literal, Self

from packaging.requirements import InvalidRequirement, Requirement
from pydantic import Field, field_validator, model_validator

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.calibration_labeling_round import MAX_LABELING_ROUND_TARGET
from kitaru.api_models.v1.evaluator_spec import DeclaredEvaluatorSpec
from kitaru.api_models.v1.plugin import (
    PluginSource,
    ScriptPluginSource,
)
from kitaru.mcp.models.common import IDEMPOTENCY_KEY_DESCRIPTION, MCPModel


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
        if (
            "description" in self.model_fields_set
            and self.description is None
            and not self.clear_description
        ):
            raise ValueError("description cannot be null without clear_description")
        if self.description is not None and self.clear_description:
            raise ValueError("description and clear_description conflict")
        if "metadata" in self.model_fields_set and self.metadata is None:
            raise ValueError("metadata cannot be null")
        if (
            "connection_schema" in self.model_fields_set
            and self.connection_schema is None
            and not self.clear_connection_schema
        ):
            raise ValueError(
                "connection_schema cannot be null without clear_connection_schema"
            )
        if self.connection_schema is not None and self.clear_connection_schema:
            raise ValueError("connection_schema and clear_connection_schema conflict")
        if not (
            {"description", "metadata", "connection_schema"} & self.model_fields_set
        ) and not (self.clear_description or self.clear_connection_schema):
            raise ValueError("evaluator update must change at least one field")
        return self


SPEC_DESCRIPTION = (
    'Results the version returns, as {"results": [...]}. Each result has '
    "name (or name_pattern such as {question}), types (bool, float, str, "
    "categorical), verdict (always, never, sometimes), method (code or "
    "model), description, and optionally labels, min_score, max_score, "
    "provider, model, required."
)


def _check_spec(value: dict[str, JsonValue] | None) -> dict[str, JsonValue] | None:
    """Validate a JSON spec object against the declared spec model."""
    if value is not None:
        DeclaredEvaluatorSpec.model_validate(value)
    return value


def _check_source(value: PluginSource | None) -> PluginSource | None:
    """Require a package source to be one exact pin."""
    if value is None or isinstance(value, ScriptPluginSource):
        return value
    if len(value.requirement) > 255:
        raise ValueError("package requirement must be at most 255 characters")
    try:
        parsed = Requirement(value.requirement)
    except InvalidRequirement as error:
        raise ValueError("package requirement must be valid PEP 508") from error
    specifiers = list(parsed.specifier)
    pinned = (
        parsed.url is None
        and parsed.marker is None
        and len(specifiers) == 1
        and specifiers[0].operator == "=="
        and "*" not in specifiers[0].version
    )
    if not pinned:
        raise ValueError(
            "package requirement must be exactly pinned with one == version"
        )
    return value


class EvaluatorVersionCreate(MCPModel):
    """Create a version from an existing blob or exact package pin."""

    operation: Literal["create_version"]
    evaluator_id: uuid.UUID
    source: PluginSource
    # A JSON object keeps the full spec schema out of the tool's discovery
    # payload; the validator below still checks it against DeclaredEvaluatorSpec.
    spec: dict[str, JsonValue] = Field(description=SPEC_DESCRIPTION)
    display_version: str | None = None
    calibrated_from: int | None = Field(default=None, ge=1)
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )

    _validate_spec = field_validator("spec")(_check_spec)
    _validate_source = field_validator("source")(_check_source)


class EvaluatorDraftAction(MCPModel):
    """Write or decide on a draft version.

    create_draft: start the next version from version, in writing state,
    copying its source and spec unless given. update_draft: edit a writing or
    draft version in place; description null clears it. mark_ready: writing
    to draft. accept_version: make a tested version current; rollback true
    confirms replacing the current version with one not drafted from it.
    reject_version: reject a version that has run. discard_version: discard
    a writing or draft version that never ran; it can never run or be
    accepted. Accepting and rejecting are a person's decisions: call
    accept_version or reject_version only when asked. note says why a
    version is rejected or discarded.
    """

    operation: Literal[
        "create_draft",
        "update_draft",
        "mark_ready",
        "accept_version",
        "reject_version",
        "discard_version",
    ]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    source: PluginSource | None = None
    script: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "Full new script text, uploaded for you, instead of source. Start "
            "from kitaru_registry_read get_version_script. When its SPEC "
            "changed, pass spec too: the script's SPEC is not read."
        ),
    )
    spec: dict[str, JsonValue] | None = None
    description: str | None = None
    note: str | None = Field(default=None, min_length=1, max_length=4000)
    rollback: bool = False
    idempotency_key: str | None = None

    _validate_spec = field_validator("spec")(_check_spec)
    _validate_source = field_validator("source")(_check_source)

    @model_validator(mode="after")
    def _validate_fields(self) -> "EvaluatorDraftAction":
        # A null description is an edit that clears it; source and spec cannot
        # be cleared, so only a value counts for them.
        edits = (
            self.source is not None
            or self.script is not None
            or self.spec is not None
            or "description" in self.model_fields_set
        )
        if self.source is not None and self.script is not None:
            raise ValueError("give source or script, not both")
        if self.operation == "update_draft" and not edits:
            raise ValueError(
                "update_draft must change source, script, spec, or description"
            )
        writes = self.operation in ("create_draft", "update_draft")
        if not writes and edits:
            raise ValueError(
                f"{self.operation} takes no source, script, spec, or description"
            )
        if self.rollback and self.operation != "accept_version":
            raise ValueError("only accept_version takes rollback")
        if self.note is not None and self.operation not in (
            "reject_version",
            "discard_version",
        ):
            raise ValueError("only reject_version and discard_version take note")
        return self


class EvaluatorVersionUpdate(MCPModel):
    """Set or clear one evaluator version display label."""

    operation: Literal["update_version"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    display_version: str | None = None
    clear_display_version: bool = False

    @model_validator(mode="after")
    def _validate_update(self) -> "EvaluatorVersionUpdate":
        if (self.display_version is None) == (not self.clear_display_version):
            raise ValueError(
                "exactly one of display_version or clear_display_version is required"
            )
        return self


class LabelingRoundAction(MCPModel):
    """Start (target) before proposing; get, halt on should_stop; then complete."""

    operation: Literal[
        "start_labeling_round",
        "get_labeling_round",
        "complete_labeling_round",
        "stop_labeling_round",
    ]
    evaluator_id: uuid.UUID
    round_id: uuid.UUID | None = None
    target: int | None = Field(default=None, ge=1, le=MAX_LABELING_ROUND_TARGET)

    @model_validator(mode="after")
    def _validate_fields(self) -> "LabelingRoundAction":
        starts = self.operation == "start_labeling_round"
        if starts != (self.target is not None):
            raise ValueError(
                "target is required for, and only for, start_labeling_round"
            )
        if self.operation in ("complete_labeling_round", "stop_labeling_round") and (
            self.round_id is None
        ):
            raise ValueError(f"{self.operation} requires round_id")
        return self


class ExpectationCreate(MCPModel):
    """Propose an expected result for a person to confirm."""

    operation: Literal["create_expectation"]
    evaluator_id: uuid.UUID
    session_id: uuid.UUID
    name: str = Field(min_length=1)
    passed: bool | None = None
    value: str | None = None
    score: float | None = None
    tolerance: float | None = Field(default=None, ge=0)
    note: str | None = Field(
        default=None, description="Why this is the expected result, for the reviewer."
    )
    split: Literal["train", "validation"] | None = Field(
        default=None, description="The session's set. Omit to let the server pick."
    )


class _RootCauseReferenceInput(MCPModel):
    """Root cause named by id or title."""

    root_cause_id: uuid.UUID | None = None
    title: str | None = Field(default=None, min_length=1, max_length=200)

    @model_validator(mode="after")
    def _validate_reference(self) -> Self:
        if (self.root_cause_id is None) == (self.title is None):
            raise ValueError("Set exactly one of root_cause_id or title")
        return self


class RootCauseGroupInput(_RootCauseReferenceInput):
    """Disagreements of one root cause, by id or title."""

    description: str | None = None
    expectation_ids: list[uuid.UUID]


class RootCauseAssign(MCPModel):
    """Group a train or validation run's disagreements by root cause.

    A title reuses or creates a root cause, and created ones are
    agent-written. replace drops the run's other assignments first.
    """

    operation: Literal["assign_root_causes"]
    evaluator_id: uuid.UUID
    run_id: uuid.UUID
    root_causes: list[RootCauseGroupInput] = Field(max_length=1000)
    unassign_expectation_ids: list[uuid.UUID] = Field(
        default_factory=list, max_length=1000
    )
    replace: bool = False


class RootCauseUpdate(MCPModel):
    """Rename a root cause or change its description; it becomes agent-written."""

    operation: Literal["update_root_cause"]
    evaluator_id: uuid.UUID
    root_cause_id: uuid.UUID
    title: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = None
    clear_description: bool = False

    @model_validator(mode="after")
    def _validate_fields(self) -> "RootCauseUpdate":
        if (
            self.title is None
            and self.description is None
            and not self.clear_description
        ):
            raise ValueError("update_root_cause must change title or description")
        if self.clear_description and self.description is not None:
            raise ValueError("clear_description conflicts with description")
        return self


class VersionChangeInput(_RootCauseReferenceInput):
    """One-line change for a root cause by id or title; null clears it."""

    change: str | None = Field(max_length=500)


class VersionChangesSet(MCPModel):
    """Set or clear a writing or draft version's change line per root cause."""

    operation: Literal["set_version_changes"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    changes: list[VersionChangeInput] = Field(min_length=1, max_length=1000)


EvaluatorsManageRequest = Annotated[
    EvaluatorCreate
    | EvaluatorUpdate
    | EvaluatorVersionCreate
    | EvaluatorVersionUpdate
    | EvaluatorDraftAction
    | ExpectationCreate
    | RootCauseAssign
    | RootCauseUpdate
    | VersionChangesSet
    | LabelingRoundAction,
    Field(discriminator="operation"),
]
