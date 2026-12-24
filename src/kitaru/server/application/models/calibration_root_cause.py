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
"""Calibration root cause filter and command models."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import ExpectationSource
from kitaru.base import FrozenModel
from kitaru.server.base import ListFilter


class CalibrationRootCauseFilter(ListFilter):
    """Calibration root cause list filter."""

    evaluator_id: uuid.UUID


class CalibrationRootCauseUpdate(FrozenModel):
    """Calibration root cause update command."""

    title: str | None = None
    description: str | None = None
    source: ExpectationSource | None = None


class RootCauseReference(FrozenModel):
    """Root cause named by id, or by title within the evaluator."""

    root_cause_id: uuid.UUID | None = None
    title: str | None = None


class CalibrationRootCauseGroup(RootCauseReference):
    """Disagreements of a calibration run to assign to one root cause."""

    description: str | None = None
    expectation_ids: list[uuid.UUID]


class CalibrationRootCauseAssign(FrozenModel):
    """Calibration root cause assign command."""

    groups: list[CalibrationRootCauseGroup]
    unassign_expectation_ids: list[uuid.UUID]
    replace: bool = False
    source: ExpectationSource = ExpectationSource.HUMAN


class EvaluatorVersionChangeSet(RootCauseReference):
    """Change line to set or, without a change, clear for one root cause."""

    change: str | None = None
