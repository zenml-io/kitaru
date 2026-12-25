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
"""Evaluator draft and version decision commands."""

from pathlib import Path
from typing import Any, Literal

from kitaru.api_models.v1.evaluator import (
    EvaluatorDraftCreateRequest,
    EvaluatorVersionDecisionRequest,
    EvaluatorVersionResponse,
    EvaluatorVersionUpdateRequest,
)
from kitaru.cli import invocation_context, registration
from kitaru.cli.command_registry import (
    ASSET_WRITE_ERRORS,
    IDEMPOTENCY_KEY_PARAMETER,
    build_spec,
    evaluator_version_app,
    register_command,
)
from kitaru.cli.output import CLIError, CommandResult
from kitaru.cli.plugins import EVALUATOR_SPEC_PARAMETER
from kitaru.cli.schema import CommandSpec, ParameterSpec
from kitaru.client.api_client import KitaruAPIClient

_LABEL = "Evaluator"
_EVALUATOR_VERSION = ParameterSpec(
    "EVALUATOR@VERSION",
    "reference",
    "argument",
    True,
    "Exact EVALUATOR@VERSION reference.",
)
_DRAFT_CODE_PARAMETERS = (
    ParameterSpec("--script", "path", "option", False, "Python script to upload."),
    ParameterSpec(
        "--package", "requirement", "option", False, "Pinned package requirement."
    ),
    ParameterSpec(
        "--entrypoint",
        "string",
        "option",
        False,
        "Script attribute or module reference, required with --script or --package.",
    ),
    EVALUATOR_SPEC_PARAMETER,
    ParameterSpec(
        "--version-description",
        "string",
        "option",
        False,
        "What changed in this version, as Markdown.",
    ),
)

Decision = Literal["ready", "accept", "reject", "discard"]


def _get_version_item(version: EvaluatorVersionResponse) -> dict[str, Any]:
    """Build the output item for one evaluator version."""
    return {
        "evaluator_id": str(version.evaluator_id),
        "evaluator_version_id": str(version.id),
        "version": version.version,
        "state": version.state.value,
        "calibrated_from": version.calibrated_from,
    }


async def _build_code_fields(
    client: KitaruAPIClient,
    *,
    script: Path | None,
    package: str | None,
    entrypoint: str | None,
    spec: Path | None,
    version_description: str | None,
) -> dict[str, Any]:
    """Upload a given script and build the draft code request fields.

    Args:
        client: API client.
        script: Python script to upload.
        package: Pinned package requirement.
        entrypoint: Script attribute or module reference.
        spec: Spec file.
        version_description: What changed in this version.

    Raises:
        CLIError: The code options are incomplete or invalid.

    Returns:
        Request fields for the source, spec, and description that were given.
    """
    fields: dict[str, Any] = {}
    if script is not None or package is not None:
        source = registration.prepare_plugin_source(
            script=script, package=package, entrypoint=entrypoint
        )
        fields["spec"] = registration.resolve_evaluator_spec(source, spec)
        fields["source"], _ = await registration.upload_plugin_source(client, source)
    elif entrypoint is not None:
        raise CLIError("invalid_arguments", "--entrypoint needs --script or --package.")
    elif spec is not None:
        fields["spec"] = registration.validate_evaluator_spec(
            registration.load_spec_document(spec, "Spec file")
        )
    if version_description is not None:
        fields["description"] = version_description
    return fields


@register_command(
    evaluator_version_app,
    build_spec(
        ("evaluator", "version", "draft"),
        "Start a draft of the next version from an existing version.",
        parameters=(
            ParameterSpec(
                "EVALUATOR@VERSION",
                "reference",
                "argument",
                True,
                "Version the draft starts from, as EVALUATOR@VERSION.",
            ),
            *_DRAFT_CODE_PARAMETERS,
            ParameterSpec(
                "--ready",
                "boolean",
                "option",
                False,
                "Mark the draft ready to run instead of leaving it in writing.",
            ),
            IDEMPOTENCY_KEY_PARAMETER,
        ),
        read_only=False,
        side_effects=("uploads_data", "creates_remote_state"),
        idempotency="non_idempotent_server_assigned_version",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_version_draft(
    evaluator_version: str,
    /,
    *,
    script: Path | None = None,
    package: str | None = None,
    entrypoint: str | None = None,
    spec: Path | None = None,
    version_description: str | None = None,
    ready: bool = False,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Start a draft of the next evaluator version."""
    async with invocation_context.open_asset_client() as client:
        evaluator, base = await registration.get_plugin_version(
            client.evaluators, evaluator_version, _LABEL
        )
        fields = await _build_code_fields(
            client,
            script=script,
            package=package,
            entrypoint=entrypoint,
            spec=spec,
            version_description=version_description,
        )
        draft = await client.evaluators.create_draft(
            evaluator.id,
            EvaluatorDraftCreateRequest(calibrated_from=base.version, **fields),
            idempotency_key=idempotency_key,
        )
        if ready:
            draft = await client.evaluators.mark_version_ready(
                evaluator.id, draft.version
            )
    return CommandResult(item=_get_version_item(draft))


@register_command(
    evaluator_version_app,
    build_spec(
        ("evaluator", "version", "edit"),
        "Change a draft's code, spec, or description in place.",
        parameters=(_EVALUATOR_VERSION, *_DRAFT_CODE_PARAMETERS),
        read_only=False,
        side_effects=("uploads_data", "mutates_remote_state"),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    ),
)
async def evaluator_version_edit(
    evaluator_version: str,
    /,
    *,
    script: Path | None = None,
    package: str | None = None,
    entrypoint: str | None = None,
    spec: Path | None = None,
    version_description: str | None = None,
) -> CommandResult:
    """Change a writing or draft evaluator version in place."""
    if all(
        option is None
        for option in (script, package, entrypoint, spec, version_description)
    ):
        raise CLIError(
            "invalid_arguments",
            "Pass --script, --package, --spec, or --version-description.",
        )
    async with invocation_context.open_asset_client() as client:
        evaluator, version = await registration.get_plugin_version(
            client.evaluators, evaluator_version, _LABEL
        )
        fields = await _build_code_fields(
            client,
            script=script,
            package=package,
            entrypoint=entrypoint,
            spec=spec,
            version_description=version_description,
        )
        updated = await client.evaluators.update_version(
            evaluator.id, version.version, EvaluatorVersionUpdateRequest(**fields)
        )
    return CommandResult(item=_get_version_item(updated))


_DECISION_NOTE = ParameterSpec(
    "--note", "string", "option", False, "Why the version is turned down."
)


async def _decide(
    evaluator_version: str,
    decision: Decision,
    rollback: bool = False,
    note: str | None = None,
) -> CommandResult:
    """Apply one lifecycle decision to an evaluator version."""
    async with invocation_context.open_asset_client() as client:
        evaluator, version = await registration.get_plugin_version(
            client.evaluators, evaluator_version, _LABEL
        )
        evaluators = client.evaluators
        if decision == "ready":
            result = await evaluators.mark_version_ready(evaluator.id, version.version)
        elif decision == "accept":
            result = await evaluators.accept_version(
                evaluator.id, version.version, rollback=rollback
            )
        elif decision == "reject":
            result = await evaluators.reject_version(
                evaluator.id, version.version, _build_decision_request(note)
            )
        else:
            result = await evaluators.discard_version(
                evaluator.id, version.version, _build_decision_request(note)
            )
    return CommandResult(item=_get_version_item(result))


def _build_decision_request(note: str | None) -> EvaluatorVersionDecisionRequest:
    """Build a decision request that leaves an omitted note unset."""
    if note is None:
        return EvaluatorVersionDecisionRequest()
    return EvaluatorVersionDecisionRequest(note=note)


def _build_decision_spec(
    action: str, description: str, *parameters: ParameterSpec
) -> CommandSpec:
    """Build the contract of one lifecycle decision command."""
    return build_spec(
        ("evaluator", "version", action),
        description,
        parameters=(_EVALUATOR_VERSION, *parameters),
        read_only=False,
        side_effects=("mutates_remote_state",),
        idempotency="idempotent",
        errors=ASSET_WRITE_ERRORS,
    )


@register_command(
    evaluator_version_app,
    _build_decision_spec(
        "ready",
        "Mark a draft being written as ready to run.",
    ),
)
async def evaluator_version_ready(evaluator_version: str, /) -> CommandResult:
    """Mark a draft being written as ready to run."""
    return await _decide(evaluator_version, "ready")


@register_command(
    evaluator_version_app,
    _build_decision_spec(
        "accept",
        "Accept a version that has run and make it the current version.",
        ParameterSpec(
            "--rollback",
            "boolean",
            "option",
            False,
            "Confirm replacing the current version with one not drafted from it, "
            "such as an older accepted version.",
        ),
    ),
)
async def evaluator_version_accept(
    evaluator_version: str, /, *, rollback: bool = False
) -> CommandResult:
    """Accept an evaluator version and make it current."""
    return await _decide(evaluator_version, "accept", rollback=rollback)


@register_command(
    evaluator_version_app,
    _build_decision_spec(
        "reject",
        "Reject a version that has run, keeping it in the history.",
        _DECISION_NOTE,
    ),
)
async def evaluator_version_reject(
    evaluator_version: str, /, *, note: str | None = None
) -> CommandResult:
    """Reject an evaluator version that has run."""
    return await _decide(evaluator_version, "reject", note=note)


@register_command(
    evaluator_version_app,
    _build_decision_spec(
        "discard",
        "Discard a draft that never ran, keeping it in the history.",
        _DECISION_NOTE,
    ),
)
async def evaluator_version_discard(
    evaluator_version: str, /, *, note: str | None = None
) -> CommandResult:
    """Discard an evaluator draft that never ran."""
    return await _decide(evaluator_version, "discard", note=note)
