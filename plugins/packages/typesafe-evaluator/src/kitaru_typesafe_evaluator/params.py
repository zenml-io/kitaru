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
"""Params accepted by the judge evaluator."""

import re
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from kitaru.api_models.v1.evaluation import EvaluationName

# jev rejects more than 255 choice options and more than 10 score levels.
MAX_CHOICE_OPTIONS = 255
MAX_SCORE_LEVELS = 10
# TypeSafe advises never acting on a choice whose confidence is under 0.5.
DEFAULT_CHOICE_DECISIVE_AT = 0.5
_INVALID_POINTER_ESCAPE = re.compile(r"~(?:[^01]|$)")
_NonEmptyName = Annotated[str, Field(min_length=1)]


def _validate_json_pointer(pointer: str) -> str:
    """Validate an RFC 6901 JSON Pointer string."""
    if pointer == "":
        return pointer
    if not pointer.startswith("/") or _INVALID_POINTER_ESCAPE.search(pointer):
        raise ValueError(f"Invalid RFC 6901 JSON Pointer: {pointer!r}")
    return pointer


class _Question(BaseModel):
    """Fields shared by every question type."""

    model_config = ConfigDict(extra="forbid")

    instructions: str = Field(min_length=1)

    def to_wire(self) -> dict[str, Any]:
        """Build the question object jev receives."""
        return self.model_dump(include={"type", "instructions", "criteria"})


class NoulQuestion(_Question):
    """Yes/no question answered with the probability of yes."""

    type: Literal["noul"]
    pass_when: Literal["yes", "no"] | None = None
    decisive_at: float = Field(default=0.8, gt=0.5, le=1.0)


class ChoiceQuestion(_Question):
    """Question answered with one label from a fixed set."""

    type: Literal["choice"]
    criteria: dict[str, str | None] = Field(min_length=2, max_length=MAX_CHOICE_OPTIONS)
    pass_when: list[str] | None = Field(default=None, min_length=1)
    decisive_at: float = Field(default=DEFAULT_CHOICE_DECISIVE_AT, ge=0.5, le=1.0)

    @model_validator(mode="after")
    def _check_pass_when_labels(self) -> Self:
        unknown = set(self.pass_when or []) - set(self.criteria)
        if unknown:
            raise ValueError(
                f"pass_when names labels missing from criteria: {sorted(unknown)}"
            )
        return self


class ScoreQuestion(_Question):
    """Question answered with a position on ordered levels."""

    type: Literal["score"]
    criteria: list[str] = Field(min_length=2, max_length=MAX_SCORE_LEVELS)


Question = Annotated[
    NoulQuestion | ChoiceQuestion | ScoreQuestion, Field(discriminator="type")
]


class WhenCondition(BaseModel):
    """Deterministic precondition checked before sending state to jev."""

    model_config = ConfigDict(extra="forbid")

    any_tool_called: list[_NonEmptyName] = Field(default_factory=list)
    pointer_exists: list[str] = Field(default_factory=list)
    pointer_equals: dict[str, Any] = Field(default_factory=dict)

    @field_validator("pointer_exists")
    @classmethod
    def _validate_exists_pointers(cls, value: list[str]) -> list[str]:
        for pointer in value:
            _validate_json_pointer(pointer)
        return value

    @field_validator("pointer_equals")
    @classmethod
    def _validate_equals_pointers(cls, value: dict[str, Any]) -> dict[str, Any]:
        for pointer in value:
            _validate_json_pointer(pointer)
        return value

    @model_validator(mode="after")
    def _check_non_empty(self) -> Self:
        if not (self.any_tool_called or self.pointer_exists or self.pointer_equals):
            raise ValueError(
                "when must specify at least one of any_tool_called, "
                "pointer_exists, or pointer_equals"
            )
        return self


class JudgeParams(BaseModel):
    """Params block of one judge run."""

    model_config = ConfigDict(extra="forbid")

    state: Literal["outcome", "full"] = "outcome"
    include: list[str] | None = Field(default=None, min_length=1)
    model: str | None = None
    require_evidence: list[str] = Field(default_factory=list)
    when: WhenCondition | None = None
    questions: dict[EvaluationName, Question] = Field(min_length=1)

    @field_validator("require_evidence")
    @classmethod
    def _validate_evidence_pointers(cls, value: list[str]) -> list[str]:
        for pointer in value:
            if pointer == "":
                raise ValueError(
                    "require_evidence pointers must target a field and cannot be empty"
                )
            _validate_json_pointer(pointer)
        return value
