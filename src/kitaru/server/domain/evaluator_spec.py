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
"""Evaluator spec rules: what a declared spec holds and how results must fit it."""

from collections.abc import Iterable

from kitaru.api_models.v1.evaluation import EvaluationDataType, EvaluationResult
from kitaru.api_models.v1.evaluator_spec import (
    EvaluatorResultSpec,
    EvaluatorSpec,
    ResultVerdict,
)
from kitaru.server.domain.base import ValidationError


class InvalidEvaluatorSpec(ValidationError):
    """Raised when a declared evaluator spec is incomplete."""


class EvaluatorSpecRequired(ValidationError):
    """Raised when an evaluator version is registered without a spec."""

    def __init__(self) -> None:
        """Initialize the error."""
        super().__init__(
            "An evaluator version requires a spec declaring the results it returns"
        )


class EvaluatorSpecNotAllowed(ValidationError):
    """Raised when a version of a plugin other than an evaluator carries a spec."""

    def __init__(self, kind: str) -> None:
        """Initialize the error.

        Args:
            kind: Plugin kind of the version.
        """
        super().__init__(f"A {kind} version does not take a spec")


def check_declared_spec(spec: EvaluatorSpec) -> None:
    """Require a declared spec to name its results and how each is computed.

    Args:
        spec: Spec to check.

    Raises:
        InvalidEvaluatorSpec: The spec declares no result, or a result lacks a
            method or a description.
    """
    if not spec.results:
        raise InvalidEvaluatorSpec("A spec must declare at least one result")
    for result in spec.results:
        if result.method is None:
            raise InvalidEvaluatorSpec(
                f"Result '{result.label}' must declare its method"
            )
        if not (result.description or "").strip():
            raise InvalidEvaluatorSpec(
                f"Result '{result.label}' must declare a description"
            )


def _get_fit_violation(
    result: EvaluationResult, result_spec: EvaluatorResultSpec
) -> str | None:
    """Describe how a result breaks one result spec of its type.

    Args:
        result: Result to check.
        result_spec: Spec the result falls under.

    Returns:
        A message naming the first broken rule, None when the result fits.
    """
    if result_spec.verdict is ResultVerdict.ALWAYS and result.passed is None:
        return f"Result '{result.name}' must set passed"
    if result_spec.verdict is ResultVerdict.NEVER and result.passed is not None:
        return f"Result '{result.name}' must not set passed"
    if (
        result_spec.labels is not None
        and result.data_type in (EvaluationDataType.STR, EvaluationDataType.CATEGORICAL)
        and result.value not in result_spec.labels
    ):
        return (
            f"Result '{result.name}' carries the label '{result.value}', "
            f"which is not one of {result_spec.labels}"
        )
    if result.data_type is EvaluationDataType.FLOAT and isinstance(
        result.score, float | int
    ):
        if result_spec.min_score is not None and result.score < result_spec.min_score:
            return (
                f"Result '{result.name}' scores {result.score}, below the "
                f"declared minimum {result_spec.min_score}"
            )
        if result_spec.max_score is not None and result.score > result_spec.max_score:
            return (
                f"Result '{result.name}' scores {result.score}, above the "
                f"declared maximum {result_spec.max_score}"
            )
    return None


def find_result_violations(
    spec: EvaluatorSpec, results: Iterable[EvaluationResult]
) -> list[str]:
    """List every way a run's results break the spec.

    A result fits when its name falls under a result spec that allows its
    data type, and it meets that spec's verdict, label, and range rules.
    Every required result must be present.

    Args:
        spec: Spec of the evaluator version that ran.
        results: Results the run returned.

    Returns:
        One message per violation, empty when the results fit.
    """
    violations: list[str] = []
    returned: set[str] = set()
    for result in results:
        returned.add(result.name)
        candidates = spec.find_result_specs(result.name)
        if not candidates:
            violations.append(f"Result '{result.name}' is not declared in the spec")
            continue
        typed = [item for item in candidates if result.data_type in item.types]
        if not typed:
            allowed = sorted({kind.value for item in candidates for kind in item.types})
            violations.append(
                f"Result '{result.name}' carries type {result.data_type.value}, "
                f"the spec allows {allowed}"
            )
            continue
        fits = [_get_fit_violation(result, item) for item in typed]
        if None not in fits:
            violations.append(str(fits[0]))
    for result_spec in spec.results:
        if result_spec.required and result_spec.name not in returned:
            violations.append(f"Required result '{result_spec.name}' is missing")
    return violations
