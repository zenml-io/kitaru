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
"""Evaluator spec API models: the results an evaluator version returns."""

import re
from enum import StrEnum
from typing import Literal, Self

from pydantic import Field, field_validator, model_validator

from kitaru.api_models.v1.base import FiniteFloat, JsonValue, PlainStr, RequestModel
from kitaru.api_models.v1.evaluation import EvaluationDataType, EvaluationName

SPEC_VERSION = 1
# Error code of the HTTP 409 a task completion gets when results break the spec.
EVALUATOR_SPEC_VIOLATION_CODE = "evaluator_spec_violation"
MAX_RESULTS = 500
MAX_LABELS = 255

# A placeholder stands for one or more characters of an evaluation name,
# for example `numeric_rule.{rule}` or `{question}`.
_PLACEHOLDER = re.compile(r"\{[A-Za-z_][A-Za-z0-9_]*\}")
_NAME_CHARS = r"[A-Za-z0-9_.-]+"
_LITERAL_PART = re.compile(r"^[A-Za-z0-9_.-]*$")
_NAME_CHARS_ONLY = re.compile(r"[A-Za-z0-9_.-]+")


class EvaluatorSpecOrigin(StrEnum):
    """Spec origin."""

    DECLARED = "declared"
    INFERRED = "inferred"


class ResultVerdict(StrEnum):
    """Whether a result sets passed."""

    ALWAYS = "always"
    NEVER = "never"
    SOMETIMES = "sometimes"


class ResultMethod(StrEnum):
    """How a result is computed."""

    CODE = "code"
    MODEL = "model"


class EvaluatorMethod(StrEnum):
    """How an evaluator computes results."""

    DETERMINISTIC = "deterministic"
    MODEL_JUDGE = "model_judge"
    HYBRID = "hybrid"
    UNKNOWN = "unknown"


def compile_name_pattern(pattern: str) -> re.Pattern[str]:
    """Compile a result name pattern into a full-match regular expression.

    Args:
        pattern: Name pattern with `{placeholder}` parts.

    Raises:
        ValueError: The pattern has no placeholder, or a literal part holds
            a character an evaluation name cannot contain.

    Returns:
        Regular expression matching the names the pattern covers.
    """
    literals = _PLACEHOLDER.split(pattern)
    if len(literals) < 2:
        raise ValueError(f"Name pattern '{pattern}' has no {{placeholder}}")
    for literal in literals:
        if not _LITERAL_PART.fullmatch(literal):
            raise ValueError(
                f"Name pattern '{pattern}' holds a character evaluation names "
                "cannot contain"
            )
    return re.compile(_NAME_CHARS.join(re.escape(literal) for literal in literals))


def match_name_pattern(pattern: str, name: str) -> bool:
    """Tell whether a name matches a result name pattern, in linear time.

    A regular expression of adjacent greedy placeholders backtracks
    exponentially on names that almost match, so the literal parts are
    found in order instead. Taking each literal's earliest occurrence leaves
    the most room for the rest.

    Args:
        pattern: Valid name pattern with `{placeholder}` parts.
        name: Name to check.

    Returns:
        Whether every placeholder covers at least one name character and the
        literal parts appear in order around them.
    """
    if not _NAME_CHARS_ONLY.fullmatch(name):
        return False
    first, *middle, last = _PLACEHOLDER.split(pattern)
    if not name.startswith(first):
        return False
    position = len(first)
    for literal in middle:
        found = name.find(literal, position + 1)
        if found < 0:
            return False
        position = found + len(literal)
    return name.endswith(last) and len(name) - len(last) > position


class EvaluatorResultSpec(RequestModel):
    """One returned result."""

    name: EvaluationName | None = Field(default=None, description="Exact result name.")
    name_pattern: PlainStr | None = Field(
        default=None,
        description="Name pattern with {placeholder} parts, instead of name.",
    )
    types: list[EvaluationDataType] = Field(
        min_length=1, description="Allowed data types."
    )
    labels: list[PlainStr] | None = Field(
        default=None,
        max_length=MAX_LABELS,
        description="Allowed str or categorical labels, null for any.",
    )
    min_score: FiniteFloat | None = Field(
        default=None,
        description="Fixed lowest score, checked for float results only.",
    )
    max_score: FiniteFloat | None = Field(
        default=None,
        description="Fixed highest score, checked for float results only.",
    )
    target_score: FiniteFloat | None = Field(
        default=None, description="Float score to reach."
    )
    verdict: ResultVerdict = Field(description="Whether the result sets passed.")
    method: ResultMethod | None = Field(
        default=None, description="How the result is computed."
    )
    provider: PlainStr | None = Field(
        default=None, description="Provider of a model result."
    )
    model: PlainStr | None = Field(default=None, description="Model of a model result.")
    required: bool = Field(default=False, description="Returned by every run.")
    description: str | None = Field(default=None, description="Meaning of the result.")

    @model_validator(mode="after")
    def _check_shape(self) -> Self:
        """Check that the name, labels, range, and model fit together.

        Raises:
            ValueError: Name and pattern are both or neither set, the pattern
                is invalid, a pattern result is required, labels sit on a
                result that is neither str nor categorical, a range sits on a
                result that is not float, the range is inverted, labels repeat,
                or a model is named on a result not computed by a model.

        Returns:
            The validated result spec.
        """
        if (self.name is None) == (self.name_pattern is None):
            raise ValueError("Exactly one of name and name_pattern must be set")
        if self.name_pattern is not None:
            compile_name_pattern(self.name_pattern)
            if self.required:
                raise ValueError("A name_pattern result cannot be required")
        if len(set(self.types)) != len(self.types):
            raise ValueError("types must not repeat")
        if self.labels is not None:
            if not {EvaluationDataType.STR, EvaluationDataType.CATEGORICAL} & set(
                self.types
            ):
                raise ValueError("labels require a str or categorical type")
            if len(set(self.labels)) != len(self.labels):
                raise ValueError("labels must not repeat")
        has_range = any(
            value is not None
            for value in (self.min_score, self.max_score, self.target_score)
        )
        if has_range and EvaluationDataType.FLOAT not in self.types:
            raise ValueError(
                "min_score, max_score, and target_score require the float type"
            )
        if (
            self.min_score is not None
            and self.max_score is not None
            and self.min_score > self.max_score
        ):
            raise ValueError("min_score must not exceed max_score")
        if (self.provider is not None or self.model is not None) and (
            self.method is not ResultMethod.MODEL
        ):
            raise ValueError("provider and model require method model")
        return self

    @property
    def label(self) -> str:
        """Name or name pattern, for messages.

        Returns:
            The exact name, else the pattern.
        """
        return self.name if self.name is not None else str(self.name_pattern)

    def matches_name(self, name: str) -> bool:
        """Check whether a result name falls under this spec.

        Args:
            name: Result name to check.

        Returns:
            Whether the name equals the exact name or matches the pattern.
        """
        if self.name is not None:
            return name == self.name
        assert self.name_pattern is not None
        return match_name_pattern(self.name_pattern, name)


class EvaluatorSpec(RequestModel):
    """Results of an evaluator version."""

    spec_version: Literal[1] = Field(
        default=SPEC_VERSION, description="Spec format version."
    )
    params_schema: dict[str, JsonValue] | None = Field(
        default=None, description="JSON Schema of accepted params."
    )
    results: list[EvaluatorResultSpec] = Field(
        max_length=MAX_RESULTS, description="Returned results."
    )

    @model_validator(mode="after")
    def _check_results(self) -> Self:
        """Check that exact result names and identical patterns do not repeat.

        Raises:
            ValueError: Two results share an exact name, or two patterns are
                equal and allow an overlapping data type.

        Returns:
            The validated spec.
        """
        names: set[str] = set()
        patterns: dict[str, set[EvaluationDataType]] = {}
        for result in self.results:
            if result.name is not None:
                if result.name in names:
                    raise ValueError(f"Result name '{result.name}' appears twice")
                names.add(result.name)
                continue
            assert result.name_pattern is not None
            taken = patterns.setdefault(result.name_pattern, set())
            if taken & set(result.types):
                raise ValueError(
                    f"Name pattern '{result.name_pattern}' appears twice with "
                    "an overlapping type"
                )
            taken.update(result.types)
        return self

    def get_method(self) -> EvaluatorMethod:
        """Derive how the evaluator computes its results.

        Returns:
            Deterministic when every result is code, model judge when every
            result is a model, hybrid for a mix, unknown when any result has
            no method or there are no results.
        """
        methods = {result.method for result in self.results}
        if not methods or None in methods:
            return EvaluatorMethod.UNKNOWN
        if methods == {ResultMethod.CODE}:
            return EvaluatorMethod.DETERMINISTIC
        if methods == {ResultMethod.MODEL}:
            return EvaluatorMethod.MODEL_JUDGE
        return EvaluatorMethod.HYBRID

    def find_result_specs(self, name: str) -> list[EvaluatorResultSpec]:
        """Find the result specs a result name falls under, exact names first.

        Args:
            name: Result name to look up.

        Returns:
            The exact-name spec when one exists, else every matching pattern.
        """
        for result in self.results:
            if result.name == name:
                return [result]
        return [result for result in self.results if result.matches_name(name)]


class DeclaredResultSpec(EvaluatorResultSpec):
    """One returned result with how it is computed and what it means."""

    # Narrowing the optional fields is what makes them required in a declared
    # spec; the model is validated whole at construction.
    method: ResultMethod = Field(  # ty: ignore[incompatible-mutable-override]
        description="How the result is computed."
    )
    description: str = Field(  # ty: ignore[incompatible-mutable-override]
        min_length=1, description="Meaning of the result."
    )

    @field_validator("description")
    @classmethod
    def _check_description(cls, value: str) -> str:
        """Reject a description made only of whitespace.

        Args:
            value: Description to check.

        Raises:
            ValueError: The description is blank.

        Returns:
            The description.
        """
        if not value.strip():
            raise ValueError("description must not be blank")
        return value


class DeclaredEvaluatorSpec(EvaluatorSpec):
    """Results an evaluator version declares at registration."""

    results: list[DeclaredResultSpec] = Field(  # ty: ignore[incompatible-attribute-override]
        min_length=1, max_length=MAX_RESULTS, description="Returned results."
    )
