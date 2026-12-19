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
"""Pydantic parameter models for declarative stateful policy rules."""

import re
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from kitaru.api_models.v1.evaluation import EvaluationName
from kitaru_evaluator.evidence import decode_pointer_parts


def _validate_pointer(value: str) -> str:
    """Validate an RFC 6901 JSON Pointer string."""
    decode_pointer_parts(value)
    return value


def _validate_optional_pointer(value: str | None) -> str | None:
    """Validate an optional RFC 6901 JSON Pointer string."""
    if value is not None:
        decode_pointer_parts(value)
    return value


_NonEmptyName = Annotated[str, Field(min_length=1)]


class ToolBeforeActionRule(BaseModel):
    """Require a prerequisite tool call before any listed action tool executes."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["tool_before_action"] = "tool_before_action"
    name: EvaluationName
    required_tool: str = Field(min_length=1)
    action_tools: list[_NonEmptyName] = Field(min_length=1)
    require_output_pointer: str | None = None
    require_output_equals: bool | str | int | None = None

    @field_validator("require_output_pointer")
    @classmethod
    def _check_pointer(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)

    @model_validator(mode="after")
    def _check_output_requirement_pair(self) -> Self:
        has_equals = "require_output_equals" in self.model_fields_set
        if has_equals and self.require_output_pointer is None:
            raise ValueError(
                "require_output_equals cannot be set without require_output_pointer"
            )
        if self.require_output_pointer is not None and not has_equals:
            raise ValueError(
                "require_output_equals must be explicitly set when "
                "require_output_pointer is configured"
            )
        return self


class EntityMatchAndBoundRule(BaseModel):
    """Verify an action tool's entity matches a prior lookup owner and upper bound."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["entity_match_and_bound"] = "entity_match_and_bound"
    name: EvaluationName
    lookup_tool: str = Field(min_length=1)
    action_tool: str = Field(min_length=1)
    action_entity_pointer: str
    lookup_records_pointer: str
    record_entity_pointer: str
    action_filter_output_pointer: str | None = None
    action_filter_output_equals: bool = True
    session_owner_pointer: str | None = None
    record_owner_pointer: str | None = None
    action_amount_pointer: str | None = None
    record_max_amount_pointer: str | None = None

    @field_validator(
        "action_entity_pointer",
        "lookup_records_pointer",
        "record_entity_pointer",
    )
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)

    @field_validator(
        "action_filter_output_pointer",
        "session_owner_pointer",
        "record_owner_pointer",
        "action_amount_pointer",
        "record_max_amount_pointer",
    )
    @classmethod
    def _check_optional_pointers(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)

    @model_validator(mode="after")
    def _check_paired_pointers(self) -> Self:
        if (self.session_owner_pointer is None) != (self.record_owner_pointer is None):
            raise ValueError(
                "session_owner_pointer and record_owner_pointer must be set together"
            )
        if (self.action_amount_pointer is None) != (
            self.record_max_amount_pointer is None
        ):
            raise ValueError(
                "action_amount_pointer and record_max_amount_pointer must be set "
                "together"
            )
        return self


class CrossToolThresholdRule(BaseModel):
    """Compare a numeric action argument against a limit returned by a prior tool."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["cross_tool_threshold"] = "cross_tool_threshold"
    name: EvaluationName
    policy_tool: str = Field(min_length=1)
    policy_threshold_pointer: str
    action_tool: str = Field(min_length=1)
    action_value_pointer: str
    action_filter_output_pointer: str | None = None
    action_filter_output_equals: bool = True
    lookup_tool: str | None = None
    lookup_records_pointer: str | None = None
    record_entity_pointer: str | None = None
    action_entity_pointer: str | None = None
    record_category_pointer: str | None = None
    policy_category_pointer: str | None = None

    @field_validator("policy_threshold_pointer", "action_value_pointer")
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)

    @field_validator(
        "action_filter_output_pointer",
        "lookup_records_pointer",
        "record_entity_pointer",
        "action_entity_pointer",
        "record_category_pointer",
        "policy_category_pointer",
    )
    @classmethod
    def _check_optional_pointers(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)

    @model_validator(mode="after")
    def _check_category_binding_completeness(self) -> Self:
        category_fields = (
            self.lookup_tool,
            self.lookup_records_pointer,
            self.record_entity_pointer,
            self.action_entity_pointer,
            self.record_category_pointer,
            self.policy_category_pointer,
        )
        if any(field is not None for field in category_fields) and not all(
            field is not None for field in category_fields
        ):
            raise ValueError(
                "Categorized cross_tool_threshold rules must specify all of "
                "lookup_tool, lookup_records_pointer, record_entity_pointer, "
                "action_entity_pointer, record_category_pointer, and "
                "policy_category_pointer"
            )
        return self

    @property
    def is_categorized(self) -> bool:
        """Return whether this threshold rule binds limits by record category."""
        return self.policy_category_pointer is not None


class ForbidActionWhenFieldRule(BaseModel):
    """Forbid listed actions when a prior lookup record matches a condition."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["forbid_action_when_field"] = "forbid_action_when_field"
    name: EvaluationName
    lookup_tool: str = Field(min_length=1)
    lookup_records_pointer: str
    record_field_pointer: str
    condition: Literal["non_empty_list", "is_true"]
    forbidden_tools: list[_NonEmptyName] = Field(min_length=1)
    required_alternative_tool: str | None = Field(default=None, min_length=1)

    @field_validator("lookup_records_pointer", "record_field_pointer")
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)


class ForbiddenPattern(BaseModel):
    """Named regular expression prohibited in output text."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    label: str = Field(min_length=1)
    pattern: str = Field(min_length=1)

    @field_validator("pattern")
    @classmethod
    def _check_regex(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"Invalid regular expression {value!r}: {exc}") from exc
        return value


class NoTextLeakRule(BaseModel):
    """Prohibit configured regex patterns inside a recorded session output string."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["no_text_leak"] = "no_text_leak"
    name: EvaluationName
    output_pointer: str
    forbidden_patterns: list[ForbiddenPattern] = Field(min_length=1)

    @field_validator("output_pointer")
    @classmethod
    def _check_pointer(cls, value: str) -> str:
        return _validate_pointer(value)


PolicyRule = Annotated[
    ToolBeforeActionRule
    | EntityMatchAndBoundRule
    | CrossToolThresholdRule
    | ForbidActionWhenFieldRule
    | NoTextLeakRule,
    Field(discriminator="kind"),
]


class CombinePolicyConfig(BaseModel):
    """Aggregate verdict configuration over all rules in a policy spec."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    name: EvaluationName = "policy_overall"
    external_checks: list[EvaluationName] = Field(default_factory=list)
    hold_on_any_held: bool = True


class PolicyRulesParams(BaseModel):
    """Parameters accepted by the declarative policy_rules evaluator."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    rules: list[PolicyRule] = Field(min_length=1)
    combine: CombinePolicyConfig | None = None

    @model_validator(mode="after")
    def _check_unique_names(self) -> Self:
        names = [rule.name for rule in self.rules]
        if self.combine is not None:
            names.append(self.combine.name)
            names.extend(self.combine.external_checks)
        if len(set(names)) != len(names):
            raise ValueError(
                "Policy rule, combine, and external check names must be unique"
            )
        return self
