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
"""Evaluation API models."""

import re
import uuid
from enum import StrEnum
from typing import Annotated, Any, Self

from pydantic import (
    AfterValidator,
    Field,
    SerializerFunctionWrapHandler,
    WithJsonSchema,
    WrapSerializer,
    field_validator,
    model_validator,
)

from kitaru.api_models.v1.base import (
    FiniteFloat,
    JsonValue,
    OwnedResponseModel,
    RequestModel,
)
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.plugin import EvaluatorConfig

MAX_NAME_LENGTH = 255

_NAME_PATTERN = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9_.-]*[A-Za-z0-9])?$")


def _validate_evaluation_name(value: str) -> str:
    """Validate an evaluation name against the restricted character set.

    Args:
        value: Name to validate.

    Raises:
        ValueError: The name is empty, too long, or outside the character set.

    Returns:
        Validated name.
    """
    if not value or len(value) > MAX_NAME_LENGTH:
        raise ValueError(f"Name must be 1-{MAX_NAME_LENGTH} characters")
    if not _NAME_PATTERN.fullmatch(value):
        raise ValueError(
            "Name must contain only letters, digits, '_', '.', '-', and must "
            "start and end with a letter or digit"
        )
    return value


EvaluationName = Annotated[str, AfterValidator(_validate_evaluation_name)]


def _serialize_evaluation_score(
    value: float | bool,
    handler: SerializerFunctionWrapHandler,
) -> Any:  # Return Any so Pydantic skips a float | bool return serializer on <=2.8.
    """Serialize bool scores as JSON booleans across Pydantic 2.x versions.

    Pydantic <= 2.8 walks ``float | bool`` union serializers in order and
    matches ``bool`` (an ``int`` subclass) on the float branch, emitting
    ``1.0`` or ``0.0`` instead of ``true`` or ``false``. The ``Any`` return
    annotation is load-bearing: annotating ``float | bool`` makes Pydantic
    re-serialize the return value through the same union serializer.

    Args:
        value: Validated score value.
        handler: Default Pydantic wrap serializer handler.

    Returns:
        Boolean scores unchanged, or float scores delegated to ``handler``.
    """
    if isinstance(value, bool):
        return value
    return handler(value)


EvaluationScore = Annotated[
    FiniteFloat | bool,
    WrapSerializer(_serialize_evaluation_score, when_used="json"),
    WithJsonSchema(
        {"anyOf": [{"type": "number"}, {"type": "boolean"}]},
        mode="serialization",
    ),
]


class EvaluationDataType(StrEnum):
    """Data type an evaluation result carries."""

    FLOAT = "float"
    BOOL = "bool"
    STR = "str"
    CATEGORICAL = "categorical"


class EvaluationResult(RequestModel):
    """Evaluation result."""

    name: EvaluationName = Field(description="Evaluation name.")
    score: EvaluationScore | None = Field(
        default=None, description="Numeric or boolean score."
    )
    value: str | None = Field(default=None, description="Label or string value.")
    explanation: str | None = Field(default=None, description="Free-form explanation.")
    passed: bool | None = Field(default=None, description="Pass or fail verdict.")
    min_score: FiniteFloat | None = Field(
        default=None, description="Lower bound of the score scale."
    )
    max_score: FiniteFloat | None = Field(
        default=None, description="Upper bound of the score scale."
    )
    target_score: FiniteFloat | None = Field(default=None, description="Score to beat.")

    def __init__(self, value: float | bool | str | None = None, **data: Any) -> None:
        """Route a single positional score or value by type.

        Args:
            value: Positional score, bool or float routes to score and str
                routes to value.
            data: Remaining fields, passed as keywords.
        """
        if isinstance(value, str):
            data.setdefault("value", value)
        elif value is not None:
            data.setdefault("score", value)
        super().__init__(**data)

    @model_validator(mode="after")
    def _check_score_or_value(self) -> Self:
        """Require at least one of score or value, and scale fields only on float.

        Raises:
            ValueError: Neither score nor value is set, or a scale field is
                set on a result whose data_type is not float.

        Returns:
            The validated result.
        """
        if self.score is None and self.value is None:
            raise ValueError("At least one of score or value must be set")
        if self.data_type is not EvaluationDataType.FLOAT and (
            self.min_score is not None
            or self.max_score is not None
            or self.target_score is not None
        ):
            raise ValueError(
                "min_score, max_score, and target_score require data_type float"
            )
        return self

    @property
    def data_type(self) -> EvaluationDataType:
        """Data type derived from which of score and value are set.

        Returns:
            Derived data type.
        """
        if self.score is not None and self.value is not None:
            return EvaluationDataType.CATEGORICAL
        if self.score is not None:
            if isinstance(self.score, bool):
                return EvaluationDataType.BOOL
            return EvaluationDataType.FLOAT
        return EvaluationDataType.STR


class EvaluationBatchCreateRequest(RequestModel):
    """Evaluation batch create request."""

    input_session_ids: list[uuid.UUID] = Field(
        default_factory=list,
        description="Sessions to score, all belonging to one agent.",
    )
    cohort_version_id: uuid.UUID | None = Field(
        default=None, description="Cohort version whose sessions are scored."
    )
    evaluators: list[EvaluatorConfig] = Field(
        min_length=1, description="Evaluators run against every session."
    )

    @field_validator("input_session_ids")
    @classmethod
    def _check_unique(cls, value: list[uuid.UUID]) -> list[uuid.UUID]:
        """Reject duplicate session ids.

        Args:
            value: Session ids to check.

        Raises:
            ValueError: A session id appears more than once.

        Returns:
            Validated session ids.
        """
        if len(set(value)) != len(value):
            raise ValueError("input_session_ids must not contain duplicates")
        return value

    @model_validator(mode="after")
    def _check_session_source(self) -> Self:
        """Require exactly one of input_session_ids and cohort_version_id.

        Raises:
            ValueError: Both or neither are set.

        Returns:
            The validated request.
        """
        if bool(self.input_session_ids) == (self.cohort_version_id is not None):
            raise ValueError(
                "Exactly one of input_session_ids and cohort_version_id must be set"
            )
        return self


class EvaluationListParams(FilterableListParams):
    """Evaluation list params."""


class EvaluationResponse(OwnedResponseModel):
    """Evaluation response."""

    id: uuid.UUID = Field(description="Evaluation id.")
    evaluator_version_id: uuid.UUID | None = Field(
        default=None, description="Evaluator version that produced the result."
    )
    evaluator_name: str | None = Field(
        default=None, description="Name of the evaluator that produced the result."
    )
    evaluator_version: int | None = Field(
        default=None, description="Version of the evaluator that produced the result."
    )
    evaluator_params: dict[str, JsonValue] | None = Field(
        default=None, description="Params the evaluator ran with."
    )
    session_id: uuid.UUID = Field(description="Session being scored.")
    task_id: uuid.UUID | None = Field(
        default=None, description="Evaluator task that produced the result."
    )
    name: str = Field(description="Evaluation name.")
    data_type: EvaluationDataType = Field(description="Data type of the result.")
    score: EvaluationScore | None = Field(
        default=None, description="Numeric or boolean score."
    )
    value: str | None = Field(default=None, description="Label or string value.")
    explanation: str | None = Field(default=None, description="Free-form explanation.")
    passed: bool | None = Field(default=None, description="Pass or fail verdict.")
    min_score: FiniteFloat | None = Field(
        default=None, description="Lower bound of the score scale."
    )
    max_score: FiniteFloat | None = Field(
        default=None, description="Upper bound of the score scale."
    )
    target_score: FiniteFloat | None = Field(default=None, description="Score to beat.")
