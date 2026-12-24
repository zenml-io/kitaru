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
"""Experiment-run lifecycle CLI commands."""

import asyncio
import math
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateParams,
    ExperimentRunCreateRequest,
    ExperimentRunJobsListParams,
    ExperimentRunListParams,
    ExperimentRunResponse,
    ExperimentRunStatus,
)
from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.replay import BaselineEvaluationMode
from kitaru.cli.filters import and_filters
from kitaru.cli.links import resolve_dashboard_links
from kitaru.cli.output import CLIError, CommandResult, emit_event
from kitaru.cli.receipts import get_wait_settings
from kitaru.cli.redaction import redact_data
from kitaru.cli.registration import (
    build_list_params,
    get_agent_version,
    list_params,
    page_result,
    resolve_asset,
)
from kitaru.cli.schema import ParameterSpec
from kitaru.cli.task_diagnostics import get_task_diagnostics
from kitaru.client.dashboard_urls import get_experiment_run_url

GET_PARAMETERS = (
    ParameterSpec("RUN", "UUID", "argument", True, "Experiment-run ID."),
    ParameterSpec(
        "--aggregate",
        "boolean",
        "option",
        False,
        "Include pinned baseline and result evaluation aggregates.",
    ),
    ParameterSpec(
        "--group-by",
        "string",
        "option",
        False,
        "Group evaluation aggregates by baseline session 'tag' or "
        "'metadata.<key>' (requires --aggregate).",
    ),
)

_TERMINAL_STATUSES = {
    ExperimentRunStatus.COMPLETED,
    ExperimentRunStatus.FAILED,
    ExperimentRunStatus.CANCELED,
}


def _experiment_identity(experiment: Any) -> dict[str, Any]:
    """Return the bounded experiment identity used in run receipts."""
    return {"id": str(experiment.id), "name": experiment.name}


def _cohort_version_identity(version: Any) -> dict[str, Any]:
    """Return the bounded cohort-version identity used in run receipts."""
    return {
        "id": str(version.id),
        "cohort_id": str(version.cohort_id),
        "version": version.version,
    }


def _agent_version_identity(agent: Any, version: Any) -> dict[str, Any]:
    """Return the bounded agent-version identity used in run receipts."""
    return {
        "id": str(agent.id),
        "name": agent.name,
        "version_id": str(version.id),
        "version": version.version,
    }


def _run_receipt(
    run: ExperimentRunResponse,
    *,
    experiment: Mapping[str, Any],
    cohort_version: Mapping[str, Any],
    agent_version: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the stable bounded experiment-run receipt."""
    return {
        "operation": "experiment_run",
        "terminal": run.status in _TERMINAL_STATUSES,
        "experiment": dict(experiment),
        "cohort_version": dict(cohort_version),
        "agent_version": dict(agent_version),
        "run": run.model_dump(mode="json"),
    }


async def _get_run_identities(
    client: Any, run: ExperimentRunResponse
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Load the exact related resources needed for a watch receipt."""
    experiment = await client.experiments.get(run.experiment_id)
    cohort_version = await client.cohort_versions.get(run.cohort_version_id)
    agent_version = await client.agent_versions.get(run.agent_version_id)
    agent = await client.agents.get(agent_version.agent_id)
    return (
        _experiment_identity(experiment),
        _cohort_version_identity(cohort_version),
        _agent_version_identity(agent, agent_version),
    )


async def poll_run(
    client: Any,
    run_id: uuid.UUID,
    *,
    interval: float,
    timeout: float | None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    initial_run: ExperimentRunResponse | None = None,
) -> ExperimentRunResponse:
    """Poll an experiment run until it settles, emitting meaningful changes."""
    if not math.isfinite(interval) or interval <= 0:
        raise CLIError("invalid_arguments", "--interval must be positive and finite.")
    if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
        raise CLIError("invalid_arguments", "--timeout must be positive and finite.")

    deadline = None if timeout is None else clock() + timeout
    previous = (
        None
        if initial_run is None
        else initial_run.model_dump(mode="json", exclude={"updated"})
    )

    previous_diagnostics: dict[str, Any] | None = None
    latest_diagnostics: dict[str, Any] | None = None
    while True:
        if deadline is None:
            run: ExperimentRunResponse = await client.experiment_runs.get(run_id)
        else:
            remaining = deadline - clock()
            if remaining <= 0:
                raise _get_poll_timeout(run_id, previous, latest_diagnostics)
            try:
                run = await asyncio.wait_for(
                    client.experiment_runs.get(run_id), timeout=remaining
                )
            except TimeoutError as error:
                raise _get_poll_timeout(run_id, previous, latest_diagnostics) from error

        item = run.model_dump(mode="json")
        fingerprint = dict(item)
        fingerprint.pop("updated", None)
        if fingerprint != previous:
            emit_event("snapshot", item)
            previous = fingerprint

        if run.status in _TERMINAL_STATUSES:
            return run

        diagnostics, warnings = await get_task_diagnostics(
            client,
            experiment_run_id=run_id,
            timeout=5.0 if deadline is None else deadline - clock(),
        )
        diagnostic_item = {
            "experiment_run_id": str(run_id),
            "task_diagnostics": diagnostics.model_dump(mode="json")
            if diagnostics
            else None,
            "warnings": warnings,
        }
        latest_diagnostics = {
            "task_diagnostics": diagnostic_item["task_diagnostics"],
            "warnings": warnings,
        }
        if diagnostic_item != previous_diagnostics and (
            warnings or previous_diagnostics is not None
        ):
            emit_event("diagnostics", diagnostic_item)
        previous_diagnostics = (
            diagnostic_item if warnings or previous_diagnostics is not None else None
        )

        if deadline is None:
            await sleep(interval)
        else:
            remaining = deadline - clock()
            if remaining <= 0:
                raise _get_poll_timeout(run_id, previous, latest_diagnostics)
            try:
                await asyncio.wait_for(
                    sleep(min(interval, remaining)), timeout=remaining
                )
            except TimeoutError as error:
                raise _get_poll_timeout(run_id, previous, latest_diagnostics) from error


async def start_run(
    client: Any,
    experiment_reference: str,
    *,
    cohort_version_id: uuid.UUID,
    agent_reference: str,
    baseline_evaluation_mode: BaselineEvaluationMode,
    wait: bool,
    interval: float | None,
    timeout: float | None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Start one run and optionally wait locally for terminal settlement."""
    wait_settings = get_wait_settings(wait=wait, interval=interval, timeout=timeout)
    experiment = await resolve_asset(
        client.experiments, experiment_reference, "Experiment"
    )
    cohort_version = await client.cohort_versions.get(cohort_version_id)
    agent, agent_version = await get_agent_version(client, agent_reference)
    run = await client.experiments.start_run(
        experiment.id,
        ExperimentRunCreateRequest(
            cohort_version_id=cohort_version.id,
            agent_version_id=agent_version.id,
            baseline_evaluation_mode=baseline_evaluation_mode,
        ),
        idempotency_key=idempotency_key,
    )
    experiment_identity = _experiment_identity(experiment)
    cohort_version_identity = _cohort_version_identity(cohort_version)
    agent_version_identity = _agent_version_identity(agent, agent_version)
    receipt = _run_receipt(
        run,
        experiment=experiment_identity,
        cohort_version=cohort_version_identity,
        agent_version=agent_version_identity,
    )
    next_actions = [
        f"kitaru experiment run watch {run.id}",
        f"kitaru experiment run get {run.id}",
        f"kitaru experiment run jobs {run.id}",
        f"kitaru experiment run cancel {run.id}",
    ]
    if wait_settings is None:
        diagnostics, warnings = await get_task_diagnostics(
            client, experiment_run_id=run.id
        )
        receipt["task_diagnostics"] = (
            diagnostics.model_dump(mode="json") if diagnostics else None
        )
        links, link_warnings = await resolve_dashboard_links(
            client,
            lambda base: {
                "dashboard": get_experiment_run_url(base, run.experiment_id, run.number)
            },
            warning=(
                "Could not resolve a dashboard link because the server info "
                "request failed. The experiment run was started."
            ),
        )
        return CommandResult(
            warnings=[*warnings, *link_warnings],
            item=receipt,
            links=links,
            event="created",
            next_actions=next_actions,
        )

    emit_event("created", {**receipt, "next_actions": next_actions})
    settled = await poll_run(
        client,
        run.id,
        interval=wait_settings[0],
        timeout=wait_settings[1],
        clock=clock,
        sleep=sleep,
        initial_run=run,
    )
    terminal_receipt = _run_receipt(
        settled,
        experiment=experiment_identity,
        cohort_version=cohort_version_identity,
        agent_version=agent_version_identity,
    )
    result = _terminal_result(settled, terminal_receipt)
    links, link_warnings = await resolve_dashboard_links(
        client,
        lambda base: {
            "dashboard": get_experiment_run_url(
                base, settled.experiment_id, settled.number
            )
        },
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. The experiment run completed."
        ),
    )
    result.links = links
    result.warnings.extend(link_warnings)
    return result


async def list_runs(
    client: Any,
    *,
    experiment: str | None = None,
    size: int,
    cursor: str | None,
    sort: str,
    filter: str | None,
) -> CommandResult:
    """List one server page of experiment runs."""
    params = list_params(
        "experiment_run", size=size, cursor=cursor, sort=sort, filter=filter
    )
    assert isinstance(params, ExperimentRunListParams)
    if experiment is not None:
        resolved = await resolve_asset(client.experiments, experiment, "Experiment")
        experiment_filter = FilterCondition(
            field="experiment_id", op=FilterOp.EQ, value=str(resolved.id)
        )
        params = params.model_copy(
            update={"filter": and_filters(params.filter, experiment_filter)}
        )
    return page_result(await client.experiment_runs.list(params), size=size)


def _redact_metadata_group_keys(
    aggregates: list[dict[str, Any]], group_by: str | None
) -> None:
    """Apply key-aware credential redaction to metadata group labels."""
    if not group_by or not group_by.startswith("metadata."):
        return
    path = group_by.removeprefix("metadata.")
    segments = [path, *path.split(".")]
    for aggregate in aggregates:
        for group in aggregate.get("groups") or ():
            key_value = group.get("key")
            if key_value is None:
                continue
            redacted = key_value
            for segment in segments:
                redacted = redact_data({segment: redacted})[segment]
            group["key"] = redacted


async def get_run(
    client: Any,
    run_id: uuid.UUID,
    *,
    aggregate: bool = False,
    group_by: str | None = None,
) -> CommandResult:
    """Get one experiment run without mapping its terminal status to an error."""
    if group_by is not None and not aggregate:
        raise CLIError(
            "invalid_arguments",
            "--group-by requires --aggregate.",
            hint="Pass --aggregate alongside --group-by.",
        )
    aggregate_params = (
        EvaluationAggregateParams(group_by=group_by)
        if aggregate and group_by is not None
        else None
    )
    run = await client.experiment_runs.get(run_id)
    item = run.model_dump(mode="json")
    if aggregate:
        evaluations = await client.experiment_runs.get_evaluation_aggregates(
            run_id, aggregate_params
        )
        serialized = [evaluation.model_dump(mode="json") for evaluation in evaluations]
        _redact_metadata_group_keys(serialized, group_by)
        item["evaluation_aggregates"] = serialized
    links, warnings = await resolve_dashboard_links(
        client,
        lambda base: {
            "dashboard": get_experiment_run_url(base, run.experiment_id, run.number)
        },
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. The experiment run read succeeded."
        ),
    )
    return CommandResult(item=item, links=links, warnings=warnings)


async def list_run_jobs(
    client: Any,
    run_id: uuid.UUID,
    *,
    size: int,
    cursor: str | None,
    sort: str,
    filter: str | None,
) -> CommandResult:
    """List one page of jobs backing an experiment run."""
    params = build_list_params(
        ExperimentRunJobsListParams,
        size=size,
        cursor=cursor,
        sort=sort,
        filter=filter,
    )
    return page_result(
        await client.experiment_runs.list_jobs(run_id, params), size=size
    )


async def watch_run(
    client: Any,
    run_id: uuid.UUID,
    *,
    interval: float,
    timeout: float | None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> CommandResult:
    """Watch one run and map its terminal state through the receipt contract."""
    run = await poll_run(
        client,
        run_id,
        interval=interval,
        timeout=timeout,
        clock=clock,
        sleep=sleep,
    )
    (
        experiment_identity,
        cohort_version_identity,
        agent_version_identity,
    ) = await _get_run_identities(client, run)
    receipt = _run_receipt(
        run,
        experiment=experiment_identity,
        cohort_version=cohort_version_identity,
        agent_version=agent_version_identity,
    )
    result = _terminal_result(run, receipt)
    links, link_warnings = await resolve_dashboard_links(
        client,
        lambda base: {
            "dashboard": get_experiment_run_url(base, run.experiment_id, run.number)
        },
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. The experiment run completed."
        ),
    )
    result.links = links
    result.warnings.extend(link_warnings)
    return result


async def cancel_run(client: Any, run_id: uuid.UUID) -> CommandResult:
    """Request cancellation once without waiting for run settlement."""
    run = await client.experiment_runs.cancel(run_id)
    item = run.model_dump(mode="json")
    item["cancellation_requested"] = True
    next_action = (
        f"kitaru experiment run get {run_id}"
        if run.status is ExperimentRunStatus.CANCELED
        else f"kitaru experiment run watch {run_id}"
    )
    links, warnings = await resolve_dashboard_links(
        client,
        lambda base: {
            "dashboard": get_experiment_run_url(base, run.experiment_id, run.number)
        },
        warning=(
            "Could not resolve a dashboard link because the server info "
            "request failed. Cancellation was requested."
        ),
    )
    return CommandResult(
        item=item,
        links=links,
        warnings=warnings,
        next_actions=[next_action],
    )


async def delete_run(client: Any, run_id: uuid.UUID, *, force: bool) -> CommandResult:
    """Delete one run and all of its jobs and tasks immediately."""
    if not force:
        raise CLIError(
            "invalid_arguments", "Deleting an experiment run requires --force."
        )
    run = await client.experiment_runs.get(run_id)
    await client.experiment_runs.delete(run_id)
    return CommandResult(
        item={
            "id": str(run_id),
            "deleted": True,
            "status": run.status.value,
        }
    )


def _terminal_result(
    run: ExperimentRunResponse, receipt: dict[str, Any]
) -> CommandResult:
    """Return a completed receipt or raise the stable remote terminal error."""
    next_actions = [
        f"kitaru experiment run get {run.id}",
        f"kitaru experiment run jobs {run.id}",
    ]
    if run.status is ExperimentRunStatus.COMPLETED:
        return CommandResult(
            item=receipt,
            event="terminal",
            next_actions=next_actions,
        )
    if run.status is ExperimentRunStatus.FAILED:
        kind = "remote_failed"
    elif run.status is ExperimentRunStatus.CANCELED:
        kind = "remote_canceled"
    else:
        raise ValueError("_terminal_result requires a terminal experiment run")

    emit_event("terminal", receipt)
    raise CLIError(
        kind,
        f"Experiment run {run.id} settled as {run.status.value}.",
        details={"receipt": receipt, "next_actions": next_actions},
    )


def _get_poll_timeout(
    run_id: uuid.UUID,
    previous: dict[str, Any] | None,
    diagnostics: dict[str, Any] | None = None,
) -> CLIError:
    """Build the recoverable local run polling-timeout error."""
    return CLIError(
        "timeout",
        f"Timed out waiting for experiment run {run_id}; remote work continues.",
        details={
            **(diagnostics or {}),
            "run_id": str(run_id),
            "last_status": previous["status"] if previous is not None else None,
            "remote_continues": True,
        },
        hint=f"Keep waiting with `kitaru experiment run watch {run_id}`.",
    )
