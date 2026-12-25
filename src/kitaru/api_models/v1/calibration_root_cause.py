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
"""Calibration root cause and evaluator version change API models."""

import uuid
from typing import Annotated, Self

from pydantic import Field, StringConstraints, model_validator

from kitaru.api_models.v1.base import (
    ListParams,
    OwnedResponseModel,
    RequestModel,
    ResponseModel,
)
from kitaru.api_models.v1.evaluator_expectation import ExpectationSource

MAX_ROOT_CAUSE_TITLE_LENGTH = 200
MAX_ROOT_CAUSE_DESCRIPTION_LENGTH = 4000
MAX_VERSION_CHANGE_LENGTH = 500
MAX_ROOT_CAUSE_BATCH_SIZE = 1000

RootCauseTitle = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=MAX_ROOT_CAUSE_TITLE_LENGTH
    ),
]
RootCauseDescription = Annotated[
    str, StringConstraints(max_length=MAX_ROOT_CAUSE_DESCRIPTION_LENGTH)
]
VersionChangeText = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=MAX_VERSION_CHANGE_LENGTH
    ),
]


class CalibrationRootCauseCreateRequest(RequestModel):
    """Calibration root cause create request."""

    title: RootCauseTitle = Field(
        description="Short title, unique within the evaluator."
    )
    description: RootCauseDescription | None = Field(
        default=None, description="Longer explanation."
    )
    source: ExpectationSource = Field(
        default=ExpectationSource.HUMAN, description="Who wrote the root cause."
    )


class CalibrationRootCauseUpdateRequest(RequestModel):
    """Calibration root cause update request."""

    title: RootCauseTitle | None = Field(
        default=None, description="Short title, unique within the evaluator."
    )
    description: RootCauseDescription | None = Field(
        default=None, description="Longer explanation, null clears it."
    )
    source: ExpectationSource | None = Field(
        default=None,
        description="Who wrote the root cause, set by whoever edits its text. "
        "Omitted keeps it.",
    )


class CalibrationRootCauseListParams(ListParams):
    """Calibration root cause list params."""


class CalibrationRootCauseResponse(OwnedResponseModel):
    """Calibration root cause response."""

    id: uuid.UUID = Field(description="Root cause id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator the root cause is for.")
    title: str = Field(description="Short title.")
    description: str | None = Field(default=None, description="Longer explanation.")
    source: ExpectationSource = Field(description="Who wrote the root cause.")


class _RootCauseReference(RequestModel):
    """Existing root cause by id, or a root cause by title."""

    root_cause_id: uuid.UUID | None = Field(
        default=None, description="Existing root cause of the evaluator."
    )
    title: RootCauseTitle | None = Field(
        default=None, description="Title of the root cause, when no id is given."
    )

    @model_validator(mode="after")
    def _check_reference(self) -> Self:
        """Require exactly one of root_cause_id and title.

        Raises:
            ValueError: Both or neither are set.

        Returns:
            The validated request.
        """
        if (self.root_cause_id is None) == (self.title is None):
            raise ValueError("Set exactly one of root_cause_id or title")
        return self


class CalibrationRootCauseGroup(_RootCauseReference):
    """Disagreements of a calibration run to assign to one root cause."""

    title: RootCauseTitle | None = Field(
        default=None,
        description=(
            "Title of the root cause when no id is given: an existing root cause "
            "with this title is reused, otherwise one is created."
        ),
    )
    description: RootCauseDescription | None = Field(
        default=None, description="Longer explanation for a root cause created here."
    )
    expectation_ids: list[uuid.UUID] = Field(
        max_length=MAX_ROOT_CAUSE_BATCH_SIZE,
        description="Disagreeing expectations of the run's snapshot.",
    )


class CalibrationRootCauseAssignRequest(RequestModel):
    """Calibration root cause assign request."""

    root_causes: list[CalibrationRootCauseGroup] = Field(
        default_factory=list,
        max_length=MAX_ROOT_CAUSE_BATCH_SIZE,
        description=(
            "Root causes with the disagreements to assign to them. An "
            "expectation already assigned in the run moves to the new root "
            "cause."
        ),
    )
    unassign_expectation_ids: list[uuid.UUID] = Field(
        default_factory=list,
        max_length=MAX_ROOT_CAUSE_BATCH_SIZE,
        description="Expectations whose assignment in the run is removed.",
    )
    replace: bool = Field(
        default=False,
        description="Remove every other assignment of the run first.",
    )
    source: ExpectationSource = Field(
        default=ExpectationSource.HUMAN,
        description="Who wrote the root causes created by this request.",
    )

    @model_validator(mode="after")
    def _check_expectations(self) -> Self:
        """Require each expectation to appear at most once.

        Raises:
            ValueError: An expectation is listed twice.

        Returns:
            The validated request.
        """
        ids = [
            *(item for group in self.root_causes for item in group.expectation_ids),
            *self.unassign_expectation_ids,
        ]
        if len(ids) != len(set(ids)):
            raise ValueError("Each expectation may appear only once")
        return self


class CalibrationRootCauseAssignment(ResponseModel):
    """Disagreement of a calibration run assigned to a root cause."""

    expectation_id: uuid.UUID = Field(description="Evaluator expectation id.")
    root_cause_id: uuid.UUID = Field(description="Root cause id.")


class CalibrationRootCauseAssignmentsResponse(ResponseModel):
    """Calibration root cause assignments response."""

    run_id: uuid.UUID = Field(description="Calibration run id.")
    assignments: list[CalibrationRootCauseAssignment] = Field(
        description="Assignments of the run in expectation id order."
    )
    root_causes: list[CalibrationRootCauseResponse] = Field(
        description="Root causes the assignments name, in title order."
    )


class EvaluatorVersionChangeItem(_RootCauseReference):
    """Change line of an evaluator version for one root cause."""

    title: RootCauseTitle | None = Field(
        default=None,
        description="Title of an existing root cause, when no id is given.",
    )
    change: VersionChangeText | None = Field(
        description="One-line description of the change, null clears it."
    )


class EvaluatorVersionChangesUpdateRequest(RequestModel):
    """Evaluator version changes update request."""

    changes: list[EvaluatorVersionChangeItem] = Field(
        min_length=1,
        max_length=MAX_ROOT_CAUSE_BATCH_SIZE,
        description="Change lines to set or clear, one per root cause.",
    )


class EvaluatorVersionChangeResponse(ResponseModel):
    """Evaluator version change response."""

    root_cause_id: uuid.UUID = Field(description="Root cause the change addresses.")
    root_cause_title: str = Field(description="Title of the root cause.")
    change: str = Field(description="One-line description of the change.")


class EvaluatorVersionChangesResponse(ResponseModel):
    """Evaluator version changes response."""

    evaluator_id: uuid.UUID = Field(description="Evaluator id.")
    version: int = Field(description="Version number.")
    editable: bool = Field(
        description="Whether the change lines may still change, until the version runs."
    )
    changes: list[EvaluatorVersionChangeResponse] = Field(
        description="Change lines in root cause title order."
    )
