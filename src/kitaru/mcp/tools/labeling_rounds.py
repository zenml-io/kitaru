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
"""Labeling round actions."""

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundCreateRequest,
    CalibrationLabelingRoundResponse,
)
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import LabelingRoundRead
from kitaru.mcp.models.evaluators import LabelingRoundAction


async def handle_labeling_round_action(
    state: MCPServerState, request: LabelingRoundAction
) -> LabelingRoundRead:
    """Start, read, complete, or stop a labeling round.

    Reading without a round id returns the newest round, the active one
    while it runs.
    """
    resource = state.client.labeling_rounds
    evaluator_id = request.evaluator_id
    round_id = request.round_id
    labeling_round: CalibrationLabelingRoundResponse | None
    if request.operation == "start_labeling_round":
        assert request.target is not None
        labeling_round = await resource.start(
            evaluator_id, CalibrationLabelingRoundCreateRequest(target=request.target)
        )
    elif request.operation == "get_labeling_round":
        labeling_round = (
            await resource.get(evaluator_id, round_id)
            if round_id is not None
            else await resource.get_latest(evaluator_id)
        )
        if labeling_round is None:
            raise MCPToolError("not_found", "The evaluator has no labeling round.")
    else:
        assert round_id is not None
        if request.operation == "stop_labeling_round":
            labeling_round = await resource.stop(evaluator_id, round_id)
        else:
            labeling_round = await resource.done(evaluator_id, round_id)
    return LabelingRoundRead(labeling_round=labeling_round.model_dump(mode="json"))
