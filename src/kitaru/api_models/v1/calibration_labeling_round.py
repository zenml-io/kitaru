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
"""Calibration labeling round API models."""

import uuid
from datetime import datetime
from enum import StrEnum

from pydantic import Field

from kitaru.api_models.v1.base import (
    ListParams,
    OwnedResponseModel,
    RequestModel,
)

MAX_LABELING_ROUND_TARGET = 10000


class CalibrationLabelingRoundStatus(StrEnum):
    """Status of a calibration labeling round."""

    RUNNING = "running"
    STOPPED = "stopped"
    DONE = "done"


class CalibrationLabelingRoundStopReason(StrEnum):
    """Why a calibration labeling round ended."""

    STOPPED_BY_USER = "stopped_by_user"
    DONE = "done"


class CalibrationLabelingRoundCreateRequest(RequestModel):
    """Calibration labeling round create request."""

    target: int = Field(
        ge=1,
        le=MAX_LABELING_ROUND_TARGET,
        description="Number of sessions the agent plans to propose labels for.",
    )


class CalibrationLabelingRoundListParams(ListParams):
    """Calibration labeling round list params."""


class CalibrationLabelingRoundResponse(OwnedResponseModel):
    """Calibration labeling round response."""

    id: uuid.UUID = Field(description="Labeling round id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator the labels are for.")
    target: int = Field(
        description="Number of sessions the agent plans to propose labels for."
    )
    status: CalibrationLabelingRoundStatus = Field(description="Status.")
    stop_reason: CalibrationLabelingRoundStopReason | None = Field(
        default=None, description="Why the round ended."
    )
    finished_at: datetime | None = Field(
        default=None, description="When the round stopped or was done."
    )
    proposed: int = Field(
        description="Expectations of the evaluator created while the round ran, "
        "proposed or confirmed, in any set, hidden test proposals included."
    )
    confirmed: int = Field(description="Those of the proposed that are confirmed.")
    should_stop: bool = Field(
        description="Whether the agent stops proposing labels, true once the "
        "round is no longer running."
    )
