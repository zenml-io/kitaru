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
"""Labeling round commands."""

import uuid

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundCreateRequest,
    CalibrationLabelingRoundListParams,
)
from kitaru.cli import invocation_context, registration
from kitaru.cli.command_registry import (
    ASSET_READ_ERRORS,
    ASSET_WRITE_ERRORS,
    EVALUATOR_PARAMETER,
    IDEMPOTENCY_KEY_PARAMETER,
    LIST_PARAMETERS,
    build_spec,
    evaluator_labeling_round_app,
    register_command,
)
from kitaru.cli.output import CommandResult
from kitaru.cli.schema import CommandSpec, ParameterSpec

_LABEL = "Evaluator"
_ROUND_ID = ParameterSpec("ROUND_ID", "UUID", "argument", True, "Labeling round id.")


def _build_end_spec(action: str, description: str) -> CommandSpec:
    """Build the contract of a command that ends a labeling round."""
    return build_spec(
        ("evaluator", "labeling-round", action),
        description,
        parameters=(EVALUATOR_PARAMETER, _ROUND_ID),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    )


@register_command(
    evaluator_labeling_round_app,
    build_spec(
        ("evaluator", "labeling-round", "start"),
        "Start a round of proposing expected results.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec(
                "--target",
                "integer",
                "option",
                True,
                "Number of sessions to propose labels for.",
            ),
            IDEMPOTENCY_KEY_PARAMETER,
        ),
        read_only=False,
        side_effects=("creates_remote_state",),
        idempotency="idempotency_key",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_labeling_round_start(
    evaluator: str, /, *, target: int, idempotency_key: str | None = None
) -> CommandResult:
    """Start a labeling round of an evaluator."""
    request = CalibrationLabelingRoundCreateRequest(target=target)
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        labeling_round = await client.labeling_rounds.start(
            parent.id, request, idempotency_key=idempotency_key
        )
    return CommandResult(item=labeling_round.model_dump(mode="json"))


@register_command(
    evaluator_labeling_round_app,
    build_spec(
        ("evaluator", "labeling-round", "get"),
        "Show a labeling round's progress and whether to stop.",
        parameters=(EVALUATOR_PARAMETER, _ROUND_ID),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_labeling_round_get(
    evaluator: str, round_id: uuid.UUID, /
) -> CommandResult:
    """Read a labeling round."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        labeling_round = await client.labeling_rounds.get(parent.id, round_id)
    return CommandResult(item=labeling_round.model_dump(mode="json"))


@register_command(
    evaluator_labeling_round_app,
    _build_end_spec("stop", "Stop a labeling round; the agent stops proposing."),
)
async def evaluator_labeling_round_stop(
    evaluator: str, round_id: uuid.UUID, /
) -> CommandResult:
    """Stop a labeling round."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        labeling_round = await client.labeling_rounds.stop(parent.id, round_id)
    return CommandResult(item=labeling_round.model_dump(mode="json"))


@register_command(
    evaluator_labeling_round_app,
    _build_end_spec("done", "Mark a labeling round done."),
)
async def evaluator_labeling_round_done(
    evaluator: str, round_id: uuid.UUID, /
) -> CommandResult:
    """Mark a labeling round done."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        labeling_round = await client.labeling_rounds.done(parent.id, round_id)
    return CommandResult(item=labeling_round.model_dump(mode="json"))


@register_command(
    evaluator_labeling_round_app,
    build_spec(
        ("evaluator", "labeling-round", "list"),
        "List an evaluator's labeling rounds, newest first.",
        parameters=(EVALUATOR_PARAMETER, *LIST_PARAMETERS[:2]),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_labeling_round_list(
    evaluator: str, /, *, size: int = 20, cursor: str | None = None
) -> CommandResult:
    """List one page of an evaluator's labeling rounds."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        page = await client.labeling_rounds.list(
            parent.id, CalibrationLabelingRoundListParams(size=size, cursor=cursor)
        )
    return registration.page_result(page, size=size)
