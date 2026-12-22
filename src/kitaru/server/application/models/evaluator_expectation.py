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
"""Evaluator expectation filter and command models."""

import uuid
from collections.abc import Mapping
from typing import ClassVar

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.base import FrozenModel
from kitaru.server.base import ListFilter
from kitaru.server.filtering import EQUALITY_OPS, STRING_OPS, FilterField


class EvaluatorExpectationFilter(ListFilter):
    """Evaluator expectation list filter."""

    evaluator_id: uuid.UUID

    filterable_fields: ClassVar[Mapping[str, FilterField]] = {
        "id": FilterField(value_type=uuid.UUID, ops=EQUALITY_OPS),
        "session_id": FilterField(value_type=uuid.UUID, ops=EQUALITY_OPS),
        "name": FilterField(value_type=str, ops=STRING_OPS),
        "status": FilterField(value_type=ExpectationStatus, ops=EQUALITY_OPS),
        "source": FilterField(value_type=ExpectationSource, ops=EQUALITY_OPS),
        "split": FilterField(value_type=ExpectationSplit, ops=EQUALITY_OPS),
    }


class EvaluatorExpectationCreate(FrozenModel):
    """Evaluator expectation create command."""

    session_id: uuid.UUID
    name: str
    score: float | None = None
    value: str | None = None
    passed: bool | None = None
    tolerance: float | None = None
    note: str | None = None
    status: ExpectationStatus = ExpectationStatus.CONFIRMED
    source: ExpectationSource = ExpectationSource.HUMAN
    split: ExpectationSplit | None = None


class EvaluatorExpectationUpdate(FrozenModel):
    """Evaluator expectation update command."""

    score: float | None = None
    value: str | None = None
    passed: bool | None = None
    tolerance: float | None = None
    note: str | None = None
    status: ExpectationStatus | None = None
    split: ExpectationSplit | None = None


class CalibrationBacklog(FrozenModel):
    """Expected sessions of one set an evaluator version has not scored yet."""

    evaluator_name: str
    unscored_session_ids: dict[uuid.UUID, list[uuid.UUID]]
    """Ids of the sessions neither scored nor being scored, by agent id."""
    scoring_job_ids: list[uuid.UUID]
    """Ids of the jobs still scoring sessions of the set."""
