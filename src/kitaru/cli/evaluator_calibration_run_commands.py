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
"""Calibration run commands."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunListParams,
    ExpectationSplit,
)
from kitaru.cli import evaluator_calibration, invocation_context, registration
from kitaru.cli.command_registry import (
    ASSET_READ_ERRORS,
    EVALUATOR_PARAMETER,
    LIST_PARAMETERS,
    build_spec,
    evaluator_calibration_runs_app,
    register_command,
)
from kitaru.cli.output import CommandResult
from kitaru.cli.schema import ParameterSpec

_RUN_ID = ParameterSpec("RUN_ID", "UUID", "argument", True, "Calibration run id.")
_LABEL = "Evaluator"


@register_command(
    evaluator_calibration_runs_app,
    build_spec(
        ("evaluator", "calibration", "runs", "list"),
        "List an evaluator's calibration runs, newest first.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec(
                "--version", "integer", "option", False, "Only this version."
            ),
            ParameterSpec(
                "--split",
                "train|validation",
                "option",
                False,
                "Only this set. Test runs are listed without label changes, "
                "and their results are only shown in the Kitaru UI.",
            ),
            *LIST_PARAMETERS[:2],
        ),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_calibration_runs_list(
    evaluator: str,
    /,
    *,
    version: int | None = None,
    split: ExpectationSplit | None = None,
    size: int = 20,
    cursor: str | None = None,
) -> CommandResult:
    """List one page of an evaluator's calibration runs."""
    evaluator_calibration.reject_test_split(split)
    params = CalibrationRunListParams(size=size, cursor=cursor)
    if version is not None:
        params.version = version
    if split is not None:
        params.split = split
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        page = await client.evaluators.list_calibration_runs(parent.id, params)
    # A test run's label changes would hint at its held-out labels.
    items = [
        run.model_copy(update={"label_changes": None})
        if run.split is ExpectationSplit.TEST
        else run
        for run in page.items
    ]
    return registration.page_result(page.model_copy(update={"items": items}), size=size)


@register_command(
    evaluator_calibration_runs_app,
    build_spec(
        ("evaluator", "calibration", "runs", "get"),
        "Show a run and its results against the labels it scored.",
        parameters=(
            EVALUATOR_PARAMETER,
            _RUN_ID,
            ParameterSpec("--name", "string", "option", False, "Only this result."),
        ),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_calibration_runs_get(
    evaluator: str, run_id: uuid.UUID, /, *, name: str | None = None
) -> CommandResult:
    """Read a calibration run and its results frozen at its start."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        run = await client.evaluators.get_calibration_run(parent.id, run_id)
        evaluator_calibration.reject_test_split(run.split)
        calibration = await client.evaluators.get_calibration_run_calibration(
            parent.id, run_id, name=name
        )
    return CommandResult(
        item={
            "run": run.model_dump(mode="json"),
            "calibration": evaluator_calibration.get_split_calibration(
                calibration, run.split
            ),
        }
    )


@register_command(
    evaluator_calibration_runs_app,
    build_spec(
        ("evaluator", "calibration", "runs", "changes"),
        "List the labels a run scored differently from the previous run.",
        parameters=(EVALUATOR_PARAMETER, _RUN_ID),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_calibration_runs_changes(
    evaluator: str, run_id: uuid.UUID, /
) -> CommandResult:
    """List how a run's labels differ from the previous run's."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        run = await client.evaluators.get_calibration_run(parent.id, run_id)
        evaluator_calibration.reject_test_split(run.split)
        changes = await client.evaluators.list_calibration_run_label_changes(
            parent.id, run_id
        )
    return CommandResult(item=changes.model_dump(mode="json"))
