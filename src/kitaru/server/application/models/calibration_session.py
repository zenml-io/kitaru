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
"""Calibration session filter models."""

import uuid

from pydantic import Field

from kitaru.api_models.v1.evaluator_expectation import SessionVerdict
from kitaru.server.base import ListFilter

MAX_CALIBRATION_SESSION_PAGE_SIZE = 200


class CalibrationSessionFilter(ListFilter):
    """Filter of the sessions a person can label for an evaluator."""

    size: int = Field(default=50, ge=1, le=MAX_CALIBRATION_SESSION_PAGE_SIZE)
    agent_id: uuid.UUID | None = None
    verdict: SessionVerdict | None = None
    tag: str | None = None
    labeled: bool | None = None
