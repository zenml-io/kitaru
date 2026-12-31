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
"""Evaluator expectation, source download, and calibration commands."""

import uuid
from pathlib import Path
from typing import Annotated, Any

from cyclopts import Parameter

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.cli import evaluator_calibration
from kitaru.cli.command_registry import (
    ASSET_READ_ERRORS,
    ASSET_WRITE_ERRORS,
    EVALUATOR_PARAMETER,
    IDEMPOTENCY_KEY_PARAMETER,
    JOB_WAIT_ERRORS,
    LIST_PARAMETERS,
    WAIT_PARAMETERS,
    build_spec,
    evaluator_calibration_app,
    evaluator_expectation_app,
    evaluator_version_app,
    register_command,
)
from kitaru.cli.output import CommandResult
from kitaru.cli.schema import ParameterSpec

_EVALUATOR_VERSION = ParameterSpec(
    "EVALUATOR@VERSION",
    "reference",
    "argument",
    True,
    "Exact EVALUATOR@VERSION reference, or EVALUATOR@latest.",
)
_SPLIT = ParameterSpec(
    "--split",
    "train|validation|test",
    "option",
    True,
    "Set to work on. There is no default, so a set is always chosen on purpose.",
)
_READ_SPLIT = ParameterSpec(
    "--split",
    "train|validation",
    "option",
    True,
    "Set to read. Test results are only shown in the Kitaru UI, so they stay "
    "a fair final check.",
)
_EXPECTED_PARAMETERS = (
    ParameterSpec("--passed/--failed", "boolean", "option", False, "Verdict."),
    ParameterSpec("--value", "string", "option", False, "Expected label."),
    ParameterSpec("--score", "float", "option", False, "Expected score."),
    ParameterSpec(
        "--tolerance",
        "float",
        "option",
        False,
        "Allowed distance from --score.",
    ),
    ParameterSpec("--note", "string", "option", False, "Free-form note."),
)
_PARAMS = ParameterSpec(
    "--params", "JSON object", "option", False, "Parameters passed to the evaluator."
)


@register_command(
    evaluator_expectation_app,
    build_spec(
        ("evaluator", "expectation", "list"),
        "List an evaluator's expectations in one set.",
        parameters=(
            EVALUATOR_PARAMETER,
            _READ_SPLIT,
            ParameterSpec(
                "--status", "proposed|confirmed", "option", False, "Only this status."
            ),
            ParameterSpec("--name", "string", "option", False, "Only this result."),
            *LIST_PARAMETERS[:2],
        ),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_expectation_list(
    evaluator: str,
    /,
    *,
    split: ExpectationSplit,
    status: ExpectationStatus | None = None,
    name: str | None = None,
    size: int = 20,
    cursor: str | None = None,
) -> CommandResult:
    """List one page of an evaluator's expectations in one set."""
    return await evaluator_calibration.list_expectations(
        evaluator, split=split, status=status, name=name, size=size, cursor=cursor
    )


@register_command(
    evaluator_expectation_app,
    build_spec(
        ("evaluator", "expectation", "create"),
        "Record the result an evaluator should return for a session.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("--session", "UUID", "option", True, "Session."),
            ParameterSpec("--name", "string", "option", True, "Result name."),
            *_EXPECTED_PARAMETERS,
            ParameterSpec(
                "--split",
                "train|validation|test",
                "option",
                False,
                (
                    "Set. A session keeps one set for all its expectations; "
                    "omitted uses the session's set, or one the server picks if new."
                ),
            ),
            ParameterSpec(
                "--status",
                "proposed|confirmed",
                "option",
                False,
                "Defaults to proposed; a person confirms it separately.",
            ),
            ParameterSpec(
                "--source", "human|agent", "option", False, "Who wrote it first."
            ),
        ),
        read_only=False,
        side_effects=("creates_remote_state",),
        idempotency="non_idempotent_remote_create",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_expectation_create(
    evaluator: str,
    /,
    *,
    session: uuid.UUID,
    name: str,
    passed: Annotated[bool | None, Parameter(negative="--failed")] = None,
    value: str | None = None,
    score: float | None = None,
    tolerance: float | None = None,
    note: str | None = None,
    split: ExpectationSplit | None = None,
    status: ExpectationStatus = ExpectationStatus.PROPOSED,
    source: ExpectationSource = ExpectationSource.HUMAN,
) -> CommandResult:
    """Create one expectation of an evaluator."""
    return await evaluator_calibration.create_expectation(
        evaluator,
        session_id=session,
        name=name,
        passed=passed,
        value=value,
        score=score,
        tolerance=tolerance,
        note=note,
        split=split,
        status=status,
        source=source,
    )


@register_command(
    evaluator_expectation_app,
    build_spec(
        ("evaluator", "expectation", "update"),
        "Update selected fields of one expectation.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("EXPECTATION", "UUID", "argument", True, "Expectation."),
            *_EXPECTED_PARAMETERS,
            ParameterSpec(
                "--status",
                "proposed|confirmed",
                "option",
                False,
                "New status. Changing the expected result defaults to proposed; "
                "a person confirms it in the Kitaru UI.",
            ),
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_expectation_update(
    evaluator: str,
    expectation: uuid.UUID,
    /,
    *,
    passed: Annotated[bool | None, Parameter(negative="--failed")] = None,
    value: str | None = None,
    score: float | None = None,
    tolerance: float | None = None,
    note: str | None = None,
    status: ExpectationStatus | None = None,
) -> CommandResult:
    """Update selected fields of one expectation."""
    fields: dict[str, Any] = {
        field: item
        for field, item in (
            ("passed", passed),
            ("value", value),
            ("score", score),
            ("tolerance", tolerance),
            ("note", note),
            ("status", status),
        )
        if item is not None
    }
    return await evaluator_calibration.update_expectation(
        evaluator, expectation, fields=fields
    )


@register_command(
    evaluator_expectation_app,
    build_spec(
        ("evaluator", "expectation", "confirm"),
        "Confirm proposed expectations as a person's judgment.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("EXPECTATION", "UUID[]", "argument", True, "Expectations."),
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_expectation_confirm(
    evaluator: str, expectation: list[uuid.UUID], /
) -> CommandResult:
    """Confirm proposed expectations of an evaluator."""
    return await evaluator_calibration.confirm_expectations(evaluator, expectation)


@register_command(
    evaluator_version_app,
    build_spec(
        ("evaluator", "version", "download"),
        "Write a script-backed evaluator version's source to a local file.",
        parameters=(
            _EVALUATOR_VERSION,
            ParameterSpec("--to", "path", "option", True, "Target .py file."),
            ParameterSpec(
                "--force", "boolean", "option", False, "Overwrite the target file."
            ),
        ),
        side_effects=("writes_local_file",),
        idempotency="conflict_unless_force",
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_version_download(
    evaluator_version: str, /, *, to: Path, force: bool = False
) -> CommandResult:
    """Download one evaluator version's script source."""
    return await evaluator_calibration.download_version_source(
        evaluator_version, to=to, force=force
    )


@register_command(
    evaluator_calibration_app,
    build_spec(
        ("evaluator", "calibration", "get"),
        "Show how an evaluator version agrees with one set's expectations.",
        parameters=(
            _EVALUATOR_VERSION,
            _READ_SPLIT,
            ParameterSpec("--name", "string", "option", False, "Only this result."),
            ParameterSpec(
                "--compare-to",
                "integer",
                "option",
                False,
                "Version to compare with; omitted picks the newest earlier one.",
            ),
        ),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_calibration_get(
    evaluator_version: str,
    /,
    *,
    split: ExpectationSplit,
    name: str | None = None,
    compare_to: int | None = None,
) -> CommandResult:
    """Read one set's calibration of an evaluator version."""
    return await evaluator_calibration.get_calibration(
        evaluator_version, split=split, name=name, compare_to=compare_to
    )


@register_command(
    evaluator_calibration_app,
    build_spec(
        ("evaluator", "calibration", "run"),
        "Score a registered version on one set's unscored expected sessions.",
        parameters=(
            _EVALUATOR_VERSION,
            _SPLIT,
            ParameterSpec(
                "--connection", "UUID", "option", False, "Credential connection."
            ),
            *WAIT_PARAMETERS,
            IDEMPOTENCY_KEY_PARAMETER,
        ),
        read_only=False,
        side_effects=("creates_remote_state",),
        idempotency="non_idempotent_job_created_per_request",
        errors=(*ASSET_WRITE_ERRORS, *JOB_WAIT_ERRORS),
        streams=True,
    ),
)
async def evaluator_calibration_run(
    evaluator_version: str,
    /,
    *,
    split: ExpectationSplit,
    connection: uuid.UUID | None = None,
    wait: bool = False,
    interval: float | None = None,
    timeout: float | None = None,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Start calibration of a registered evaluator version."""
    return await evaluator_calibration.run_calibration(
        evaluator_version,
        split=split,
        connection=connection,
        wait=wait,
        interval=interval,
        timeout=timeout,
        idempotency_key=idempotency_key,
    )


@register_command(
    evaluator_calibration_app,
    build_spec(
        ("evaluator", "calibration", "local"),
        "Score a local evaluator file on one set without registering it.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("--script", "path", "option", True, "Evaluator script."),
            ParameterSpec(
                "--entrypoint", "string", "option", True, "Script attribute."
            ),
            _READ_SPLIT,
            _PARAMS,
            ParameterSpec(
                "--compare-to",
                "integer",
                "option",
                False,
                "Registered version whose stored agreement to show alongside.",
            ),
            ParameterSpec(
                "--timeout",
                "positive float",
                "option",
                False,
                "Seconds before the local run is stopped (default 120).",
            ),
        ),
        side_effects=("executes_local_code",),
        errors=(*ASSET_READ_ERRORS, "timeout"),
    ),
)
async def evaluator_calibration_local(
    evaluator: str,
    /,
    *,
    script: Path,
    entrypoint: str,
    split: ExpectationSplit,
    params: str | None = None,
    compare_to: int | None = None,
    timeout: float = 120.0,
) -> CommandResult:
    """Score a local evaluator file against one set's expectations."""
    return await evaluator_calibration.calibrate_local(
        evaluator,
        script=script,
        entrypoint=entrypoint,
        split=split,
        params=params,
        compare_to=compare_to,
        timeout=timeout,
    )
