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
"""Calibration session mappings."""

from kitaru.api_models.v1.ui import (
    CalibrationSessionCountsResponse,
    CalibrationSessionListParams,
    CalibrationSessionPageResponse,
    CalibrationSessionResponse,
)
from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.domain.calibration_session import (
    CalibrationSession,
    CalibrationSessionPage,
)


def calibration_session_list_params_to_filter(
    params: CalibrationSessionListParams,
) -> CalibrationSessionFilter:
    """Convert calibration session list params to the application filter.

    Args:
        params: Calibration session list params.

    Returns:
        Calibration session filter.
    """
    return CalibrationSessionFilter(
        cursor=params.cursor,
        size=params.size,
        agent_id=params.agent_id,
        verdict=params.verdict,
        tag=params.tag,
        labeled=params.labeled,
    )


def calibration_session_to_response(
    session: CalibrationSession,
) -> CalibrationSessionResponse:
    """Map a calibration session to its response.

    Args:
        session: Calibration session.

    Returns:
        Calibration session response.
    """
    return CalibrationSessionResponse(
        session_id=session.session_id,
        title=session.title,
        number=session.number,
        created=session.created,
        split=session.split,
        label_status=session.label_status,
        verdict=session.verdict,
    )


def calibration_session_page_to_response(
    page: CalibrationSessionPage,
) -> CalibrationSessionPageResponse:
    """Map a calibration session page to its response.

    Args:
        page: Calibration session page.

    Returns:
        Calibration session page response.
    """
    return CalibrationSessionPageResponse(
        items=[calibration_session_to_response(item) for item in page.items],
        next_cursor=page.next_cursor,
        counts=CalibrationSessionCountsResponse(
            total=page.counts.total,
            labeled=page.counts.labeled,
            unlabeled=page.counts.unlabeled,
            passed=page.counts.passed,
            failed=page.counts.failed,
        ),
    )
