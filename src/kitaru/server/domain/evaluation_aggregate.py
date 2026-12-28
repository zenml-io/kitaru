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
"""Evaluation aggregate value objects and statistics."""

import json
import uuid
from collections import Counter
from collections.abc import Iterable
from itertools import chain
from typing import Never, Self

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.server.domain.base import DomainModel
from kitaru.server.domain.evaluation import Evaluation

MAX_STR_VALUE_LENGTH = 100
MAX_STR_DISTINCT_VALUES = 50


def _reject_json_constant(token: str) -> Never:
    """Reject non-standard JSON constants such as NaN and Infinity.

    Args:
        token: Non-standard JSON constant token encountered during parsing.

    Raises:
        ValueError: Always raised to enforce RFC 8259 JSON syntax.
    """
    raise ValueError(f"Unsupported JSON constant: {token}")


def _is_json_container(value: str) -> bool:
    """Check whether a string parses as a strict JSON object or array.

    Args:
        value: String value to inspect.

    Returns:
        True when the string is a serialized JSON object or array.
    """
    stripped = value.strip()
    if not (
        (stripped.startswith("{") and stripped.endswith("}"))
        or (stripped.startswith("[") and stripped.endswith("]"))
    ):
        return False
    try:
        parsed = json.loads(stripped, parse_constant=_reject_json_constant)
    except ValueError:
        return False
    return isinstance(parsed, (dict, list))


def _is_countable_str_value(value: str) -> bool:
    """Check whether a string value qualifies as a discrete label.

    Args:
        value: String value to check.

    Returns:
        True when the string is short, single-line printable text and not a
        serialized JSON object or array.
    """
    if len(value) > MAX_STR_VALUE_LENGTH:
        return False
    if not value.isprintable():
        return False
    return not _is_json_container(value)


def _can_count_values(
    data_type: EvaluationDataType, evaluations: Iterable[Evaluation]
) -> bool:
    """Check whether a group of evaluations should populate value counts.

    Args:
        data_type: Shared evaluation data type.
        evaluations: Evaluations belonging to the group.

    Returns:
        True for categorical groups and bounded, label-like string groups.
    """
    if data_type is EvaluationDataType.CATEGORICAL:
        return True
    if data_type is not EvaluationDataType.STR:
        return False
    distinct: set[str] = set()
    for evaluation in evaluations:
        if evaluation.value is None:
            continue
        if not _is_countable_str_value(evaluation.value):
            return False
        distinct.add(evaluation.value)
        if len(distinct) > MAX_STR_DISTINCT_VALUES:
            return False
    return True


def _get_shared_value(values: list[float | None]) -> float | None:
    """Get the value shared by every row, if none are missing.

    Args:
        values: Optional values to compare.

    Returns:
        Shared value, or None when values differ or any are missing.
    """
    if not values or any(value is None for value in values):
        return None
    first = values[0]
    return first if all(value == first for value in values) else None


class EvaluationStats(DomainModel):
    """Statistics over evaluations sharing a name, evaluator, and data type."""

    count: int
    mean: float | None = None
    min: float | None = None
    max: float | None = None
    pass_rate: float | None = None
    value_counts: dict[str, int] | None = None
    min_score: float | None = None
    max_score: float | None = None
    target_score: float | None = None

    @classmethod
    def _build(
        cls,
        data_type: EvaluationDataType,
        evaluations: list[Evaluation],
        *,
        count_values: bool,
    ) -> Self:
        """Build statistics for one side of an aggregate group.

        Args:
            data_type: Shared evaluation data type.
            evaluations: Evaluations to aggregate.
            count_values: Whether to populate per-value counts.

        Returns:
            Statistics over the evaluations.
        """
        scores = [
            float(evaluation.score)
            for evaluation in evaluations
            if evaluation.score is not None
        ]
        flags = [
            evaluation.passed
            for evaluation in evaluations
            if evaluation.passed is not None
        ]
        values = [
            evaluation.value
            for evaluation in evaluations
            if evaluation.value is not None
        ]
        scorable = data_type in (EvaluationDataType.FLOAT, EvaluationDataType.BOOL)
        return cls(
            count=len(evaluations),
            mean=sum(scores) / len(scores) if scorable and scores else None,
            min=min(scores) if scorable and scores else None,
            max=max(scores) if scorable and scores else None,
            pass_rate=sum(flags) / len(flags) if flags else None,
            value_counts=dict(Counter(values)) if count_values else None,
            min_score=_get_shared_value(
                [evaluation.min_score for evaluation in evaluations]
            ),
            max_score=_get_shared_value(
                [evaluation.max_score for evaluation in evaluations]
            ),
            target_score=_get_shared_value(
                [evaluation.target_score for evaluation in evaluations]
            ),
        )

    @classmethod
    def aggregate(
        cls, data_type: EvaluationDataType, evaluations: list[Evaluation]
    ) -> Self:
        """Calculate statistics for a group of evaluations.

        Args:
            data_type: Shared evaluation data type.
            evaluations: Evaluations to aggregate.

        Returns:
            Statistics over the evaluations.
        """
        return cls._build(
            data_type,
            evaluations,
            count_values=_can_count_values(data_type, evaluations),
        )

    @classmethod
    def aggregate_pair(
        cls,
        data_type: EvaluationDataType,
        baseline_evaluations: list[Evaluation],
        result_evaluations: list[Evaluation],
    ) -> tuple[Self, Self]:
        """Calculate baseline and result statistics with one shared count rule.

        Args:
            data_type: Shared evaluation data type.
            baseline_evaluations: Baseline evaluations in the group.
            result_evaluations: Result evaluations in the group.

        Returns:
            Pair of baseline and result statistics.
        """
        count_values = _can_count_values(
            data_type, chain(baseline_evaluations, result_evaluations)
        )
        return (
            cls._build(data_type, baseline_evaluations, count_values=count_values),
            cls._build(data_type, result_evaluations, count_values=count_values),
        )

    @classmethod
    def aggregate_with_paired(
        cls,
        data_type: EvaluationDataType,
        baseline_evaluations: list[Evaluation],
        result_evaluations: list[Evaluation],
        paired_baseline_evaluations: list[Evaluation],
        paired_result_evaluations: list[Evaluation],
    ) -> tuple[Self, Self, Self, Self]:
        """Calculate whole-run and paired statistics with one shared count rule.

        Args:
            data_type: Shared evaluation data type.
            baseline_evaluations: All baseline evaluations in the group.
            result_evaluations: All result evaluations in the group.
            paired_baseline_evaluations: Baseline evaluations from replays
                scored on both sides.
            paired_result_evaluations: Result evaluations from replays scored
                on both sides.

        Returns:
            Whole-run baseline, whole-run result, paired baseline, and paired
            result statistics.
        """
        count_values = _can_count_values(
            data_type, chain(baseline_evaluations, result_evaluations)
        )
        return (
            cls._build(data_type, baseline_evaluations, count_values=count_values),
            cls._build(data_type, result_evaluations, count_values=count_values),
            cls._build(
                data_type, paired_baseline_evaluations, count_values=count_values
            ),
            cls._build(data_type, paired_result_evaluations, count_values=count_values),
        )


class PairedEvaluationStats(DomainModel):
    """Statistics over replays that hold an evaluation on both sides."""

    baseline: EvaluationStats
    result: EvaluationStats


class ReplayEvaluations(DomainModel):
    """A replay's baseline and result evaluations for one aggregate group."""

    replay_id: uuid.UUID
    baseline: Evaluation | None = None
    result: Evaluation | None = None


class EvaluationAggregate(DomainModel):
    """Baseline and result statistics with recent replay evaluations."""

    name: str
    evaluator_version_id: uuid.UUID | None
    evaluator_name: str | None
    evaluator_version: int | None
    data_type: EvaluationDataType
    baseline: EvaluationStats
    result: EvaluationStats
    paired: PairedEvaluationStats
    replays: list[ReplayEvaluations]
