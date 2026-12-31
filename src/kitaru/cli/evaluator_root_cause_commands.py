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
"""Calibration root cause and evaluator version change commands."""

import uuid

from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseCreateRequest,
    CalibrationRootCauseListParams,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.api_models.v1.evaluator_expectation import ExpectationSource
from kitaru.cli import invocation_context, registration
from kitaru.cli.command_registry import (
    ASSET_READ_ERRORS,
    ASSET_WRITE_ERRORS,
    EVALUATOR_PARAMETER,
    IDEMPOTENCY_KEY_PARAMETER,
    LIST_PARAMETERS,
    build_spec,
    evaluator_root_cause_app,
    register_command,
)
from kitaru.cli.output import CLIError, CommandResult
from kitaru.cli.plugins import reject_set_and_clear
from kitaru.cli.schema import ParameterSpec

_LABEL = "Evaluator"
_ROOT_CAUSE_ID = ParameterSpec(
    "ROOT_CAUSE_ID", "UUID", "argument", True, "Root cause id."
)
_VERSION = ParameterSpec("VERSION", "integer", "argument", True, "Version number.")
_TITLE = ParameterSpec("--title", "string", "option", False, "Root cause title.")
_ROOT_CAUSE = ParameterSpec(
    "--root-cause", "UUID", "option", False, "Root cause id, instead of --title."
)
_SOURCE = ParameterSpec(
    "--source",
    "human|agent",
    "option",
    False,
    "Who wrote the root causes created; defaults to human.",
)


def _get_reference(
    title: str | None, root_cause: uuid.UUID | None
) -> dict[str, object]:
    """Name a root cause by exactly one of a title and an id.

    Args:
        title: Root cause title.
        root_cause: Root cause id.

    Raises:
        CLIError: Both or neither are given.

    Returns:
        Request fields naming the root cause.
    """
    if (title is None) == (root_cause is None):
        raise CLIError(
            "invalid_arguments", "Pass exactly one of --title or --root-cause."
        )
    return {"title": title} if title is not None else {"root_cause_id": root_cause}


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "list"),
        "List the root causes an evaluator's disagreements are grouped by.",
        parameters=(EVALUATOR_PARAMETER, *LIST_PARAMETERS[:2]),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_root_cause_list(
    evaluator: str, /, *, size: int = 20, cursor: str | None = None
) -> CommandResult:
    """List one page of an evaluator's root causes."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        page = await client.root_causes.list(
            parent.id, CalibrationRootCauseListParams(size=size, cursor=cursor)
        )
        return registration.page_result(page, size=size)


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "create"),
        "Create a root cause of an evaluator's disagreements.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("--title", "string", "option", True, "Root cause title."),
            ParameterSpec(
                "--description", "string", "option", False, "Longer explanation."
            ),
            _SOURCE,
            IDEMPOTENCY_KEY_PARAMETER,
        ),
        read_only=False,
        side_effects=("creates_remote_state",),
        idempotency="conflict on a repeated title",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_root_cause_create(
    evaluator: str,
    /,
    *,
    title: str,
    description: str | None = None,
    source: ExpectationSource = ExpectationSource.HUMAN,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Create one root cause."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        created = await client.root_causes.create(
            parent.id,
            CalibrationRootCauseCreateRequest(
                title=title, description=description, source=source
            ),
            idempotency_key=idempotency_key,
        )
    return CommandResult(item=created.model_dump(mode="json"))


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "update"),
        "Rename a root cause or change its description.",
        parameters=(
            EVALUATOR_PARAMETER,
            _ROOT_CAUSE_ID,
            _TITLE,
            ParameterSpec(
                "--description", "string", "option", False, "Longer explanation."
            ),
            ParameterSpec(
                "--clear-description",
                "boolean",
                "option",
                False,
                "Remove the description.",
            ),
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_root_cause_update(
    evaluator: str,
    root_cause_id: uuid.UUID,
    /,
    *,
    title: str | None = None,
    description: str | None = None,
    clear_description: bool = False,
) -> CommandResult:
    """Update one root cause."""
    reject_set_and_clear(description, clear_description, "description")
    fields: dict[str, object] = {}
    if title is not None:
        fields["title"] = title
    if description is not None or clear_description:
        fields["description"] = description
    if not fields:
        raise CLIError("invalid_arguments", "Pass --title or a description change.")
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        updated = await client.root_causes.update(
            parent.id,
            root_cause_id,
            CalibrationRootCauseUpdateRequest.model_validate(fields),
        )
    return CommandResult(item=updated.model_dump(mode="json"))


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "delete"),
        "Delete a root cause with its assignments and draft change lines.",
        parameters=(EVALUATOR_PARAMETER, _ROOT_CAUSE_ID),
        read_only=False,
        side_effects=("mutates_remote_state", "deletes_remote_state"),
        idempotency="not_found after first removal",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_root_cause_delete(
    evaluator: str, root_cause_id: uuid.UUID, /
) -> CommandResult:
    """Delete one root cause."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        await client.root_causes.delete(parent.id, root_cause_id)
    return CommandResult(item={"id": str(root_cause_id), "deleted": True})


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "assign"),
        "Assign disagreements of a calibration run to one root cause.",
        parameters=(
            EVALUATOR_PARAMETER,
            ParameterSpec("RUN_ID", "UUID", "argument", True, "Calibration run id."),
            ParameterSpec(
                "--title",
                "string",
                "option",
                False,
                "Root cause title, reused or created.",
            ),
            _ROOT_CAUSE,
            ParameterSpec(
                "--expectation",
                "UUID[]",
                "option",
                True,
                "Disagreeing expectation of the run; repeat for each.",
            ),
            _SOURCE,
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_root_cause_assign(
    evaluator: str,
    run_id: uuid.UUID,
    /,
    *,
    expectation: list[uuid.UUID],
    title: str | None = None,
    root_cause: uuid.UUID | None = None,
    source: ExpectationSource = ExpectationSource.HUMAN,
) -> CommandResult:
    """Assign disagreements of one run to one root cause."""
    group = {**_get_reference(title, root_cause), "expectation_ids": expectation}
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        result = await client.root_causes.assign(
            parent.id,
            run_id,
            CalibrationRootCauseAssignRequest.model_validate(
                {"root_causes": [group], "source": source}
            ),
        )
    return CommandResult(item=result.model_dump(mode="json"))


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "changes"),
        "Show the one-line change a version made for each root cause.",
        parameters=(EVALUATOR_PARAMETER, _VERSION),
        errors=ASSET_READ_ERRORS,
    ),
)
async def evaluator_root_cause_changes(
    evaluator: str, version: int, /
) -> CommandResult:
    """Show one version's change lines."""
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        changes = await client.root_causes.list_version_changes(parent.id, version)
    return CommandResult(item=changes.model_dump(mode="json"))


@register_command(
    evaluator_root_cause_app,
    build_spec(
        ("evaluator", "root-cause", "set-change"),
        "Set or clear a draft's one-line change for a root cause.",
        parameters=(
            EVALUATOR_PARAMETER,
            _VERSION,
            _TITLE,
            _ROOT_CAUSE,
            ParameterSpec(
                "--change", "string", "option", False, "One-line change to record."
            ),
            ParameterSpec(
                "--clear", "boolean", "option", False, "Remove the change line."
            ),
        ),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_root_cause_set_change(
    evaluator: str,
    version: int,
    /,
    *,
    title: str | None = None,
    root_cause: uuid.UUID | None = None,
    change: str | None = None,
    clear: bool = False,
) -> CommandResult:
    """Set or clear one change line of a draft."""
    if (change is None) != clear:
        raise CLIError("invalid_arguments", "Pass exactly one of --change or --clear.")
    item = {**_get_reference(title, root_cause), "change": change}
    async with invocation_context.open_asset_client() as client:
        parent = await registration.resolve_asset(client.evaluators, evaluator, _LABEL)
        changes = await client.root_causes.update_version_changes(
            parent.id,
            version,
            EvaluatorVersionChangesUpdateRequest.model_validate({"changes": [item]}),
        )
    return CommandResult(item=changes.model_dump(mode="json"))
