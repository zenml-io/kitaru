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
"""Calibration auto run filter and command models."""

import uuid

from pydantic import Field

from kitaru.api_models.v1.calibration_auto_run import (
    DEFAULT_MAX_ROUNDS,
    MAX_ROUNDS_LIMIT,
)
from kitaru.base import FrozenModel
from kitaru.server.base import ListFilter


class CalibrationAutoRunFilter(ListFilter):
    """Calibration auto run list filter."""

    evaluator_id: uuid.UUID


class CalibrationAutoRunCreate(FrozenModel):
    """Fields for starting a calibration auto run."""

    version: int | None = Field(default=None, ge=1)
    max_rounds: int = Field(default=DEFAULT_MAX_ROUNDS, ge=1, le=MAX_ROUNDS_LIMIT)
    target_agreement: float | None = Field(default=None, gt=0, le=1)
    connection_id: uuid.UUID | None = None
