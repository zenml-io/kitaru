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
"""Calibration labeling round DTO and filter conversions."""

import uuid

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundListParams,
    CalibrationLabelingRoundResponse,
)
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.domain.calibration_labeling_round import (
    CalibrationLabelingRoundReport,
)


def labeling_round_list_params_to_filter(
    evaluator_id: uuid.UUID, params: CalibrationLabelingRoundListParams
) -> CalibrationLabelingRoundFilter:
    """Convert labeling round list params to the application filter.

    Args:
        evaluator_id: Id of the evaluator.
        params: Labeling round list params.

    Returns:
        Labeling round filter.
    """
    return CalibrationLabelingRoundFilter(
        evaluator_id=evaluator_id,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def labeling_round_to_response(
    report: CalibrationLabelingRoundReport,
) -> CalibrationLabelingRoundResponse:
    """Convert a labeling round report to its response DTO.

    Args:
        report: Labeling round report.

    Returns:
        Labeling round response.
    """
    labeling_round = report.labeling_round
    assert labeling_round.created is not None
    assert labeling_round.updated is not None
    return CalibrationLabelingRoundResponse(
        id=labeling_round.id,
        owner_id=labeling_round.owner_id,
        evaluator_id=labeling_round.evaluator_id,
        target=labeling_round.target,
        status=labeling_round.status,
        stop_reason=labeling_round.stop_reason,
        finished_at=labeling_round.finished_at,
        proposed=report.progress.proposed,
        confirmed=report.progress.confirmed,
        should_stop=labeling_round.should_stop,
        created=labeling_round.created,
        updated=labeling_round.updated,
    )
