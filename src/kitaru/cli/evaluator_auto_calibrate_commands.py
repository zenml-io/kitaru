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
"""Auto-calibrate commands."""

import uuid
from typing import Any

from kitaru.api_models.v1.calibration_auto_run import (
    DEFAULT_MAX_ROUNDS,
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunNextRequest,
    CalibrationAutoRunResponse,
    CalibrationAutoRunStepResponse,
)
from kitaru.cli import invocation_context, registration
from kitaru.cli.command_registry import (
    ASSET_READ_ERRORS,
    ASSET_WRITE_ERRORS,
    EVALUATOR_PARAMETER,
    IDEMPOTENCY_KEY_PARAMETER,
    LIST_PARAMETERS,
    build_spec,
    evaluator_auto_calibrate_app,
    register_command,
)
from kitaru.cli.output import CommandResult
from kitaru.cli.schema import CommandSpec, ParameterSpec
from kitaru.client.held_out import withhold_test_results

_LABEL = "Evaluator"
_AUTO_RUN_ID = ParameterSpec(
    "AUTO_RUN_ID", "UUID", "argument", True, "Auto-calibration id."
)
_VERSION = ParameterSpec(
    "--version",
    "integer",
    "option",
    False,
    "Version to start from; defaults to the current version.",
)
_MAX_ROUNDS = ParameterSpec(
    "--max-rounds", "integer", "option", False, "Most new versions to write and test."
)


def _dump_auto_run(auto_run: CalibrationAutoRunResponse) -> dict[str, Any]:
    """Dump an auto run without its test agreement, which only the UI shows."""
    return withhold_test_results(auto_run).model_dump(mode="json")


def _dump_step(step: CalibrationAutoRunStepResponse) -> dict[str, Any]:
    """Dump a step without the auto run's test agreement."""
    return step.model_copy(
        update={"auto_run": withhold_test_results(step.auto_run)}
    ).model_dump(mode="json")


def _build_write_spec(action: str, description: str) -> CommandSpec:
    """Build the contract of one auto-calibration step command."""
    return build_spec(
        ("evaluator", "auto-calibrate", action),
        description,
        parameters=(EVALUATOR_PARAMETER, _AUTO_RUN_ID)
        + (
            (
                ParameterSpec(
                    "--version",
                    "integer",
                    "option",
                    False,
                    "Version written this round, once calibrated on train and "
                    "validation.",
                ),
            )
            if action == "next"
            else ()
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    )


@register_command(
    evaluator_auto_calibrate_app,
    build_spec(
        ("evaluator", "auto-calibrate", "preflight"),
        "Check whether auto-calibration may start and estimate its scorings.",
        parameters=(EVALUATOR_PARAMETER, _VERSION, _MAX_ROUNDS),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_auto_calibrate_preflight(
    evaluator: str,
    /,
    *,
    version: int | None = None,
    max_rounds: int = DEFAULT_MAX_ROUNDS,
) -> CommandResult:
    """Check the start conditions and estimate the session scorings."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        preflight = await client.calibration_auto_runs.preflight(
            parent.id, version=version, max_rounds=max_rounds
        )
    return CommandResult(item=preflight.model_dump(mode="json"))


@register_command(
    evaluator_auto_calibrate_app,
    build_spec(
        ("evaluator", "auto-calibrate", "start"),
        "Start auto-calibration from a calibrated version.",
        parameters=(
            EVALUATOR_PARAMETER,
            _VERSION,
            _MAX_ROUNDS,
            ParameterSpec(
                "--target",
                "number",
                "option",
                False,
                "Validation agreement, as a fraction, that stops the run early.",
            ),
            IDEMPOTENCY_KEY_PARAMETER,
        ),
        read_only=False,
        side_effects=("creates_remote_state",),
        idempotency="idempotency_key",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_auto_calibrate_start(
    evaluator: str,
    /,
    *,
    version: int | None = None,
    max_rounds: int = DEFAULT_MAX_ROUNDS,
    target: float | None = None,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Start an auto-calibration of an evaluator."""
    fields: dict[str, object] = {"max_rounds": max_rounds}
    if version is not None:
        fields["version"] = version
    if target is not None:
        fields["target_agreement"] = target
    request = CalibrationAutoRunCreateRequest.model_validate(fields)
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        auto_run = await client.calibration_auto_runs.start(
            parent.id, request, idempotency_key=idempotency_key
        )
    return CommandResult(item=_dump_auto_run(auto_run))


@register_command(
    evaluator_auto_calibrate_app,
    _build_write_spec("next", "Report a round's version and get the next step."),
)
async def evaluator_auto_calibrate_next(
    evaluator: str, auto_run_id: uuid.UUID, /, *, version: int | None = None
) -> CommandResult:
    """Report the round's version and print the next instruction."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        step = await client.calibration_auto_runs.next(
            parent.id,
            auto_run_id,
            CalibrationAutoRunNextRequest(version=version)
            if version is not None
            else None,
        )
    return CommandResult(item=_dump_step(step))


@register_command(
    evaluator_auto_calibrate_app,
    _build_write_spec("pause", "Pause auto-calibration after the current step."),
)
async def evaluator_auto_calibrate_pause(
    evaluator: str, auto_run_id: uuid.UUID, /
) -> CommandResult:
    """Pause an auto-calibration."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        auto_run = await client.calibration_auto_runs.pause(parent.id, auto_run_id)
    return CommandResult(item=_dump_auto_run(auto_run))


@register_command(
    evaluator_auto_calibrate_app,
    _build_write_spec("resume", "Resume a paused auto-calibration."),
)
async def evaluator_auto_calibrate_resume(
    evaluator: str, auto_run_id: uuid.UUID, /
) -> CommandResult:
    """Resume an auto-calibration and print the instruction to continue."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        step = await client.calibration_auto_runs.resume(parent.id, auto_run_id)
    return CommandResult(item=_dump_step(step))


@register_command(
    evaluator_auto_calibrate_app,
    _build_write_spec(
        "finish", "Stop auto-calibration now and test its best version so far."
    ),
)
async def evaluator_auto_calibrate_finish(
    evaluator: str, auto_run_id: uuid.UUID, /
) -> CommandResult:
    """Finish an auto-calibration with its best version so far."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        auto_run = await client.calibration_auto_runs.finish(parent.id, auto_run_id)
    return CommandResult(item=_dump_auto_run(auto_run))


@register_command(
    evaluator_auto_calibrate_app,
    build_spec(
        ("evaluator", "auto-calibrate", "get"),
        "Show an auto-calibration's rounds, best version, and test status.",
        parameters=(EVALUATOR_PARAMETER, _AUTO_RUN_ID),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_auto_calibrate_get(
    evaluator: str, auto_run_id: uuid.UUID, /
) -> CommandResult:
    """Read an auto-calibration."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        auto_run = await client.calibration_auto_runs.get(parent.id, auto_run_id)
    return CommandResult(item=_dump_auto_run(auto_run))


@register_command(
    evaluator_auto_calibrate_app,
    build_spec(
        ("evaluator", "auto-calibrate", "list"),
        "List an evaluator's auto-calibrations, newest first.",
        parameters=(EVALUATOR_PARAMETER, *LIST_PARAMETERS[:2]),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_auto_calibrate_list(
    evaluator: str, /, *, size: int = 20, cursor: str | None = None
) -> CommandResult:
    """List one page of an evaluator's auto-calibrations."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        page = await client.calibration_auto_runs.list(
            parent.id, CalibrationAutoRunListParams(size=size, cursor=cursor)
        )
    return registration.page_result(
        page.model_copy(
            update={"items": [withhold_test_results(item) for item in page.items]}
        ),
        size=size,
    )
