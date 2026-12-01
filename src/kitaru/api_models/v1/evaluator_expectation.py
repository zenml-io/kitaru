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
"""Evaluator expectation API models."""

import uuid
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import (
    FiniteFloat,
    JsonValue,
    OwnedResponseModel,
    RequestModel,
)
from kitaru.api_models.v1.evaluation import EvaluationName
from kitaru.api_models.v1.filter import FilterableListParams


class ExpectationAgreement(StrEnum):
    """Agreement between an expectation and an evaluation."""

    MATCH = "match"
    MISMATCH = "mismatch"
    INCOMPARABLE = "incomparable"


class ExpectationStatus(StrEnum):
    """Whether a person has confirmed an expectation."""

    PROPOSED = "proposed"
    CONFIRMED = "confirmed"


class ExpectationSource(StrEnum):
    """Who wrote an expectation's expected result first."""

    HUMAN = "human"
    AGENT = "agent"


class ExpectationSplit(StrEnum):
    """Set an expectation belongs to."""

    TRAIN = "train"
    VALIDATION = "validation"
    TEST = "test"


class ExpectationChange(StrEnum):
    """How an expectation's agreement changed between two evaluator versions."""

    FIXED = "fixed"
    REGRESSED = "regressed"
    STILL_WRONG = "still_wrong"
    STILL_RIGHT = "still_right"
    NEWLY_SCORED = "newly_scored"


class EvaluatorExpectationCreateRequest(RequestModel):
    """Evaluator expectation create request."""

    session_id: uuid.UUID = Field(description="Session the expectation is for.")
    name: EvaluationName = Field(description="Evaluation name.")
    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, ge=0, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus = Field(
        default=ExpectationStatus.CONFIRMED,
        description="Whether a person has confirmed the expected result.",
    )
    source: ExpectationSource = Field(
        default=ExpectationSource.HUMAN,
        description="Who wrote the expected result.",
    )
    split: ExpectationSplit | None = Field(
        default=None, description="Set, an omitted value is assigned at random."
    )

    @model_validator(mode="after")
    def _check_expected(self) -> Self:
        """Require an expected result, and a score alongside a tolerance.

        Raises:
            ValueError: None of score, value, and passed is set, or tolerance
                is set without a score.

        Returns:
            The validated request.
        """
        if self.score is None and self.value is None and self.passed is None:
            raise ValueError("At least one of score, value, or passed must be set")
        if self.tolerance is not None and self.score is None:
            raise ValueError("tolerance requires a score")
        return self


class EvaluatorExpectationUpdateRequest(RequestModel):
    """Evaluator expectation update request."""

    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, ge=0, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus | None = Field(
        default=None,
        description=(
            "Whether a person has confirmed the expected result, a changed "
            "expected result is confirmed unless this says otherwise."
        ),
    )
    split: ExpectationSplit | None = Field(default=None, description="Set.")


class EvaluatorExpectationConfirmRequest(RequestModel):
    """Evaluator expectation confirm request."""

    expectation_ids: list[uuid.UUID] = Field(
        min_length=1, description="Expectations to confirm."
    )


class EvaluatorExpectationListParams(FilterableListParams):
    """Evaluator expectation list params."""


class EvaluatorExpectationResponse(OwnedResponseModel):
    """Evaluator expectation response."""

    id: uuid.UUID = Field(description="Evaluator expectation id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator the expectation is for.")
    session_id: uuid.UUID = Field(description="Session the expectation is for.")
    name: str = Field(description="Evaluation name.")
    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus = Field(
        description="Whether a person has confirmed the expected result."
    )
    source: ExpectationSource = Field(
        description="Who wrote the expected result first."
    )
    split: ExpectationSplit = Field(description="Set.")


class EvaluatorCalibrationCreateRequest(RequestModel):
    """Evaluator calibration create request."""

    split: ExpectationSplit = Field(
        default=ExpectationSplit.VALIDATION, description="Set to score."
    )
    params: dict[str, JsonValue] = Field(
        default_factory=dict, description="Parameters passed to the evaluator."
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Credential connection, an omitted value resolves to the provider's "
            "default."
        ),
    )
