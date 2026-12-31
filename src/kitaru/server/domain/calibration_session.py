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
"""Sessions a person can label for an evaluator."""

import uuid
from datetime import datetime

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    SessionLabelStatus,
    SessionVerdict,
)
from kitaru.server.domain.base import DomainModel


class CalibrationSession(DomainModel):
    """Session of an evaluator's labeling pool with its label and verdict."""

    session_id: uuid.UUID
    title: str | None
    number: int
    created: datetime
    split: ExpectationSplit | None
    label_status: SessionLabelStatus
    verdict: SessionVerdict | None


class CalibrationSessionCounts(DomainModel):
    """Counts over every session of a labeling pool matching a filter."""

    total: int = 0
    labeled: int = 0
    unlabeled: int = 0
    passed: int = 0
    failed: int = 0


class CalibrationSessionPage(DomainModel):
    """Page of a labeling pool with counts over every matching session."""

    items: list[CalibrationSession]
    next_cursor: str | None
    counts: CalibrationSessionCounts
