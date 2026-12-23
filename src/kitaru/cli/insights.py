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
"""Insight CLI commands."""

import json
import uuid
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from kitaru.api_models.v1.filter import AndFilter, FilterCondition, FilterOp
from kitaru.api_models.v1.insight import (
    InsightInput,
    InsightListParams,
    InsightStatus,
    InsightUpdateRequest,
)
from kitaru.cli.input_files import read_utf8_file
from kitaru.cli.output import CLIError, CommandResult, describe_validation_error
from kitaru.cli.registration import list_params, page_result, resolve_asset
from kitaru.cli.workspace_push_references import PUSH_METADATA_KEY


def _parse_insight_input(value: str) -> InsightInput:
    """Parse one ``InsightInput``-shaped JSON object."""
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise CLIError(
            "invalid_arguments", f"--insight is not valid JSON: {error}"
        ) from error
    if not isinstance(parsed, dict):
        raise CLIError("invalid_arguments", "--insight must contain a JSON object.")
    return InsightInput.model_validate(parsed)


def _validate_insight_file_item(item: object, number: int) -> InsightInput:
    """Validate one insight from ``--insight-file``, naming it in errors."""
    if not isinstance(item, dict):
        raise CLIError(
            "invalid_arguments", f"--insight-file item {number} must be a JSON object."
        )
    try:
        return InsightInput.model_validate(item)
    except ValidationError as error:
        location, message = describe_validation_error(error)
        raise CLIError(
            "invalid_arguments",
            f"--insight-file item {number} has invalid {location}: {message}.",
        ) from None


def _parse_insight_file(path: Path) -> list[InsightInput]:
    """Parse one insight object or an array of insight objects from a file."""
    try:
        parsed = json.loads(read_utf8_file(path, "--insight-file"))
    except json.JSONDecodeError as error:
        raise CLIError(
            "invalid_arguments", f"--insight-file is not valid JSON: {error}"
        ) from error
    if not isinstance(parsed, (dict, list)):
        raise CLIError(
            "invalid_arguments",
            "--insight-file must contain a JSON object or an array of objects.",
        )
    items = parsed if isinstance(parsed, list) else [parsed]
    return [
        _validate_insight_file_item(item, number)
        for number, item in enumerate(items, start=1)
    ]


async def create_insights(
    client: Any,
    *,
    agent: str,
    insight: list[str] | None = None,
    insight_file: Path | None = None,
    experiment_run_id: uuid.UUID | None = None,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Create one or more structured insight reports for one agent."""
    if insight_file is not None:
        if insight:
            raise CLIError(
                "invalid_arguments", "Use either --insight or --insight-file, not both."
            )
        parsed = _parse_insight_file(insight_file)
    else:
        parsed = [_parse_insight_input(value) for value in insight or []]
    if not parsed:
        raise CLIError(
            "invalid_arguments",
            "Provide at least one --insight or a nonempty --insight-file.",
        )
    resolved_agent = await resolve_asset(client.agents, agent, "Agent")
    created = await client.insights.create(
        resolved_agent.id,
        parsed,
        idempotency_key=idempotency_key,
        experiment_run_id=experiment_run_id,
    )
    next_actions = (
        [f"kitaru insight list --experiment-run {experiment_run_id}"]
        if experiment_run_id is not None
        else [f"kitaru insight list --agent {resolved_agent.id}"]
    )
    return CommandResult(
        items=[item.model_dump(mode="json") for item in created],
        next_actions=next_actions,
    )


async def list_insights(
    client: Any,
    *,
    size: int,
    cursor: str | None,
    sort: str,
    filter: str | None,
    agent: str | None,
    name: str | None,
    status: InsightStatus | None,
    source_provider: str | None,
    experiment: str | None = None,
    experiment_run_id: uuid.UUID | None = None,
) -> CommandResult:
    """List one server page of insights."""
    params = list_params("insight", size=size, cursor=cursor, sort=sort, filter=filter)
    assert isinstance(params, InsightListParams)
    conditions = []
    if params.filter is not None:
        conditions.append(params.filter)
    resolved_agent_id: uuid.UUID | None = None
    if agent is not None:
        resolved_agent = await resolve_asset(client.agents, agent, "Agent")
        resolved_agent_id = resolved_agent.id
        conditions.append(
            FilterCondition(
                field="agent_id", op=FilterOp.EQ, value=str(resolved_agent_id)
            )
        )
    if name is not None:
        conditions.append(FilterCondition(field="name", op=FilterOp.EQ, value=name))
    if status is not None:
        conditions.append(FilterCondition(field="status", op=FilterOp.EQ, value=status))
    if source_provider is not None:
        conditions.append(
            FilterCondition(
                field="source_provider", op=FilterOp.EQ, value=source_provider
            )
        )
    if experiment is not None:
        resolved_experiment = await resolve_asset(
            client.experiments, experiment, "Experiment", agent_id=resolved_agent_id
        )
        conditions.append(
            FilterCondition(
                field="experiment_id",
                op=FilterOp.EQ,
                value=str(resolved_experiment.id),
            )
        )
    if experiment_run_id is not None:
        conditions.append(
            FilterCondition(
                field="experiment_run_id",
                op=FilterOp.EQ,
                value=str(experiment_run_id),
            )
        )
    if conditions:
        expression = (
            conditions[0]
            if len(conditions) == 1
            else AndFilter.model_validate({"and": conditions})
        )
        params = params.model_copy(update={"filter": expression})
    return page_result(await client.insights.list(params), size=size)


async def get_insight(client: Any, insight_id: uuid.UUID) -> CommandResult:
    """Get one insight by UUID."""
    insight = await client.insights.get(insight_id)
    return CommandResult(item=insight.model_dump(mode="json"))


async def update_insight(
    client: Any,
    insight_id: uuid.UUID,
    *,
    title: str | None,
    summary: str | None,
    clear_summary: bool,
    status: InsightStatus | None,
    insight_file: Path | None = None,
) -> CommandResult:
    """Update selected insight fields or replace report content from a file."""
    if insight_file is not None and (
        title is not None or summary is not None or clear_summary
    ):
        raise CLIError(
            "invalid_arguments",
            "--insight-file cannot be combined with --title, --summary, or "
            "--clear-summary.",
        )
    if summary is not None and clear_summary:
        raise CLIError(
            "invalid_arguments",
            "--summary and --clear-summary cannot be used together.",
        )
    fields: dict[str, Any] = {}
    if insight_file is not None:
        items = _parse_insight_file(insight_file)
        if len(items) != 1:
            raise CLIError(
                "invalid_arguments",
                "--insight-file must contain exactly one insight object.",
            )
        parsed = items[0]
        metadata = dict(parsed.metadata)
        if PUSH_METADATA_KEY not in metadata:
            existing = await client.insights.get(insight_id)
            if PUSH_METADATA_KEY in existing.metadata:
                metadata[PUSH_METADATA_KEY] = existing.metadata[PUSH_METADATA_KEY]
        fields = {
            "name": parsed.name,
            "title": parsed.title,
            "summary": parsed.summary,
            "source_provider": parsed.source_provider,
            "coverage": parsed.coverage,
            "highlight": parsed.highlight,
            "next_step": parsed.next_step,
            "findings": parsed.findings,
            "suggested_questions": parsed.suggested_questions,
            "metadata": metadata,
        }
    else:
        if title is not None:
            fields["title"] = title
        if summary is not None:
            fields["summary"] = summary
        elif clear_summary:
            fields["summary"] = None
    if status is not None:
        fields["status"] = status
    if not fields:
        raise CLIError("invalid_arguments", "Select at least one insight update.")
    insight = await client.insights.update(insight_id, InsightUpdateRequest(**fields))
    return CommandResult(item=insight.model_dump(mode="json"))


async def delete_insight(
    client: Any, insight_id: uuid.UUID, *, force: bool
) -> CommandResult:
    """Delete an insight."""
    if not force:
        raise CLIError("invalid_arguments", "Deleting an insight requires --force.")
    await client.insights.delete(insight_id)
    return CommandResult(item={"id": str(insight_id), "deleted": True})
