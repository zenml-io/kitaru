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
"""Evaluator expectation, source download, and calibration CLI operations."""

import asyncio
import json
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationResponse,
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationListParams,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationAgreement,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
    is_within_tolerance,
    normalize_label,
)
from kitaru.api_models.v1.filter import AndFilter, FilterCondition, FilterOp
from kitaru.api_models.v1.job import JobStatus
from kitaru.api_models.v1.plugin import ScriptPluginSource
from kitaru.api_models.v1.task import TaskResponse, TaskStatus
from kitaru.cli import files, invocation_context, receipts, registration, scaffold
from kitaru.cli.output import CLIError, CommandResult, emit_event
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.held_out import (
    TEST_RESULTS_IN_UI_ONLY,
    withhold_validation_mistakes,
)
from kitaru.task.evaluator import SessionView

_LABEL = "Evaluator"
# Bound parallel session downloads so a large set does not flood the server.
_SESSION_FETCH_CONCURRENCY = 8


_EXPECTED_FIELDS = frozenset({"passed", "value", "score", "tolerance"})
_CHANGE_AWAITS_PERSON = (
    "The changed label is a suggestion now and does not count until a person "
    "confirms it in the Kitaru UI."
)


def reject_test_split(split: ExpectationSplit | None) -> None:
    """Refuse to read the held-out test set's labels or results.

    Raises:
        CLIError: The set is the test set.
    """
    if split is ExpectationSplit.TEST:
        raise CLIError("invalid_arguments", TEST_RESULTS_IN_UI_ONLY)


async def _resolve_evaluator(client: KitaruAPIClient, reference: str) -> Any:
    """Resolve an evaluator parent from a bare UUID or name reference."""
    return await registration.resolve_asset(client.evaluators, reference, _LABEL)


def _build_expectation_filter(
    split: ExpectationSplit,
    status: ExpectationStatus | None,
    name: str | None,
) -> FilterCondition | AndFilter:
    """Build a filter selecting one set and optionally a status and name."""
    conditions = [FilterCondition(field="split", op=FilterOp.EQ, value=split.value)]
    if status is not None:
        conditions.append(
            FilterCondition(field="status", op=FilterOp.EQ, value=status.value)
        )
    if name is not None:
        conditions.append(FilterCondition(field="name", op=FilterOp.EQ, value=name))
    if len(conditions) == 1:
        return conditions[0]
    return AndFilter.model_validate({"and": conditions})


async def list_expectations(
    reference: str,
    *,
    split: ExpectationSplit,
    status: ExpectationStatus | None,
    name: str | None,
    size: int,
    cursor: str | None,
) -> CommandResult:
    """List one page of an evaluator's expectations in one set."""
    reject_test_split(split)
    params = EvaluatorExpectationListParams(
        size=size,
        cursor=cursor,
        filter=_build_expectation_filter(split, status, name),
    )
    async with invocation_context.open_asset_client() as client:
        evaluator = await _resolve_evaluator(client, reference)
        page = await client.evaluators.list_expectations(evaluator.id, params)
        return registration.page_result(page, size=size)


async def create_expectation(
    reference: str,
    *,
    session_id: uuid.UUID,
    name: str,
    passed: bool | None,
    value: str | None,
    score: float | None,
    tolerance: float | None,
    note: str | None,
    split: ExpectationSplit | None,
    status: ExpectationStatus,
    source: ExpectationSource,
) -> CommandResult:
    """Create one expectation of an evaluator for a session."""
    request = EvaluatorExpectationCreateRequest(
        session_id=session_id,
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
    async with invocation_context.open_asset_client() as client:
        evaluator = await _resolve_evaluator(client, reference)
        created = await client.evaluators.create_expectation(evaluator.id, request)
        return CommandResult(item=created.model_dump(mode="json"))


async def update_expectation(
    reference: str,
    expectation_id: uuid.UUID,
    *,
    fields: dict[str, Any],
) -> CommandResult:
    """Update the given fields of one expectation.

    A changed expected result becomes a proposal unless a status is given.
    """
    if not fields:
        raise CLIError("invalid_arguments", "Supply at least one field to update.")
    suggests = "status" not in fields and not _EXPECTED_FIELDS.isdisjoint(fields)
    if suggests:
        fields = {**fields, "status": ExpectationStatus.PROPOSED}
    request = EvaluatorExpectationUpdateRequest.model_validate(fields)
    async with invocation_context.open_asset_client() as client:
        evaluator = await _resolve_evaluator(client, reference)
        if suggests:
            await _reject_test_suggestion(client, evaluator.id, expectation_id)
        updated = await client.evaluators.update_expectation(
            evaluator.id, expectation_id, request
        )
        return CommandResult(
            item=updated.model_dump(mode="json"),
            warnings=[_CHANGE_AWAITS_PERSON] if suggests else [],
            next_actions=[
                f"Ask the person to open Calibrate on evaluator {evaluator.name} in "
                "the Kitaru UI and confirm the suggestion under Labels."
            ]
            if suggests
            else [],
        )


async def _reject_test_suggestion(
    client: KitaruAPIClient, evaluator_id: uuid.UUID, expectation_id: uuid.UUID
) -> None:
    """Refuse to turn a test label into a suggestion.

    Raises:
        CLIError: The expectation is in the test set.
    """
    page = await client.evaluators.list_expectations(
        evaluator_id,
        EvaluatorExpectationListParams(
            size=1,
            filter=FilterCondition(
                field="id", op=FilterOp.EQ, value=str(expectation_id)
            ),
        ),
    )
    # A test proposal is hidden from people, so it would silently take the
    # place of the answer they gave.
    if any(item.split is ExpectationSplit.TEST for item in page.items):
        raise CLIError(
            "invalid_arguments", "Test labels are only changed in the Kitaru UI."
        )


async def confirm_expectations(
    reference: str, expectation_ids: list[uuid.UUID]
) -> CommandResult:
    """Confirm proposed expectations of an evaluator."""
    request = EvaluatorExpectationConfirmRequest(expectation_ids=expectation_ids)
    async with invocation_context.open_asset_client() as client:
        evaluator = await _resolve_evaluator(client, reference)
        confirmed = await client.evaluators.confirm_expectations(evaluator.id, request)
        return CommandResult(items=[item.model_dump(mode="json") for item in confirmed])


async def download_version_source(
    reference: str, *, to: Path, force: bool
) -> CommandResult:
    """Write a script-backed evaluator version's source to a local file."""
    async with invocation_context.open_asset_client() as client:
        _, version = await registration.get_plugin_version(
            client.evaluators, reference, _LABEL
        )
        source = version.source
        if not isinstance(source, ScriptPluginSource):
            raise CLIError(
                "invalid_arguments",
                f"Version {version.version} is package-backed; install "
                f"{source.requirement} to read its source.",
            )
        content = await client.blobs.download(source.blob_id)
    files.check_writable_target(to, force=force, label="File")
    to.parent.mkdir(parents=True, exist_ok=True)
    files.write_atomically(to, content)
    return CommandResult(
        item={
            "path": str(to),
            "entrypoint": source.entrypoint,
            "evaluator_version_id": str(version.id),
            "version": version.version,
            "spec": version.spec.model_dump(mode="json"),
        }
    )


def get_split_calibration(
    calibration: EvaluatorCalibrationResponse, split: ExpectationSplit
) -> dict[str, Any]:
    """Flatten a calibration the server already limited to one set.

    Args:
        calibration: Calibration of one set.
        split: The set the calibration covers.

    Returns:
        The set's summary, change counts, per-version summaries, and rows.
        Validation rows leave out the compared labels.
    """
    [current] = calibration.splits
    item = {
        "version": calibration.version,
        "compared_version": calibration.compared_version,
        "split": split.value,
        "names": calibration.names,
        "summary": current.summary.model_dump(mode="json"),
        "compared_summary": current.compared_summary.model_dump(mode="json")
        if current.compared_summary is not None
        else None,
        "changes": current.changes.model_dump(mode="json")
        if current.changes is not None
        else None,
        "difference": current.difference,
        "labels_needed": current.labels_needed,
        "root_causes": [cause.model_dump(mode="json") for cause in current.root_causes],
        "unassigned_disagreements": current.unassigned_disagreements,
        "versions": [
            {
                "version": version.version,
                "summary": entry.summary.model_dump(mode="json"),
            }
            for version in calibration.versions
            for entry in version.splits
        ],
        "rows": [row.model_dump(mode="json") for row in calibration.rows],
        "truncated": calibration.truncated,
    }
    return withhold_validation_mistakes(item, split)


async def get_calibration(
    reference: str,
    *,
    split: ExpectationSplit,
    name: str | None,
    compare_to: int | None,
) -> CommandResult:
    """Read one set's calibration of an evaluator version."""
    reject_test_split(split)
    async with invocation_context.open_asset_client() as client:
        evaluator, version = await registration.get_plugin_version(
            client.evaluators, reference, _LABEL
        )
        calibration = await client.evaluators.get_calibration(
            evaluator.id, version.version, name, split, compare_to
        )
    return CommandResult(item=get_split_calibration(calibration, split))


def _get_failed_task_entries(tasks: list[TaskResponse]) -> list[dict[str, Any]]:
    """Describe the tasks of a job that did not complete."""
    return [
        {
            "id": str(task.id),
            "input_session_id": str(task.input_session_id),
            "status": task.status.value,
            "error": receipts.truncate_diagnostic(task.error),
        }
        for task in tasks
        if task.status is not TaskStatus.COMPLETED
    ]


def _get_unscored_warnings(
    calibration: EvaluatorCalibrationResponse, split: ExpectationSplit
) -> list[str]:
    """Warn about confirmed expectations of a set no job scores."""
    [current] = calibration.splits
    unscored = current.summary.labeled - current.summary.scored
    if unscored <= 0:
        return []
    return [
        f"{unscored} confirmed expectation(s) in the {split.value} set have no "
        f"evaluation from version {calibration.version} and no job is scoring "
        "them. The version may not return their result names, or their "
        "scoring failed."
    ]


async def run_calibration(
    reference: str,
    *,
    split: ExpectationSplit,
    connection: uuid.UUID | None,
    wait: bool,
    interval: float | None,
    timeout: float | None,
    idempotency_key: str | None,
) -> CommandResult:
    """Score a version on one set's unscored expected sessions."""
    wait_settings = receipts.get_wait_settings(
        wait=wait, interval=interval, timeout=timeout
    )
    request = EvaluatorCalibrationCreateRequest(split=split, connection_id=connection)
    async with invocation_context.open_asset_client() as client:
        evaluator, version = await registration.get_plugin_version(
            client.evaluators, reference, _LABEL
        )
        run = await client.evaluators.calibrate_version(
            evaluator.id, version.version, request, idempotency_key=idempotency_key
        )
        created = [job.model_dump(mode="json") for job in run.jobs]
        in_flight = [job.model_dump(mode="json") for job in run.in_flight_jobs]
        held_out = split is ExpectationSplit.TEST
        if wait_settings is None:
            if held_out:
                return CommandResult(
                    item={"jobs": created, "in_flight_jobs": in_flight},
                    warnings=[TEST_RESULTS_IN_UI_ONLY],
                )
            warnings: list[str] = []
            if not run.jobs and not run.in_flight_jobs:
                calibration = await client.evaluators.get_calibration(
                    evaluator.id, version.version, None, split, None
                )
                warnings = _get_unscored_warnings(calibration, split)
            return CommandResult(
                item={"jobs": created, "in_flight_jobs": in_flight},
                warnings=warnings,
                next_actions=[
                    f"kitaru evaluator calibration get {reference} "
                    f"--split {split.value}"
                ],
            )
        emit_event("created", {"jobs": created, "in_flight_jobs": in_flight})
        interval, timeout = wait_settings
        # Share one deadline so --timeout bounds the whole batch, not each job.
        deadline = time.monotonic() + timeout
        settled = []
        for job in [*run.jobs, *run.in_flight_jobs]:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise receipts.get_wait_timeout(job.id, last_status=job.status.value)
            settled.append(
                await receipts.wait_for_terminal_tasks(
                    client,
                    job.id,
                    interval=interval,
                    timeout=remaining,
                    initial_job=job,
                )
            )
        calibration = (
            None
            if held_out
            else await client.evaluators.get_calibration(
                evaluator.id, version.version, None, split, None
            )
        )
    settled_created, settled_in_flight = (
        settled[: len(run.jobs)],
        settled[len(run.jobs) :],
    )
    receipt = {
        "operation": "calibration",
        "terminal": True,
        "jobs": [job.model_dump(mode="json") for job, _ in settled_created],
        "in_flight_jobs": [job.model_dump(mode="json") for job, _ in settled_in_flight],
        **(
            get_split_calibration(calibration, split)
            if calibration is not None
            else {"split": split.value}
        ),
    }
    # Only jobs this run created fail it: an earlier job can also hold tasks
    # of other evaluators or sessions, and the unscored warning still covers
    # the expectations its failures left without an evaluation.
    for job, tasks in settled_created:
        if job.status in {JobStatus.FAILED, JobStatus.CANCELED}:
            error = receipts.terminal_job_error(
                job, {**receipt, "failed_tasks": _get_failed_task_entries(tasks)}
            )
            error.details["next_actions"] = [f"kitaru job get {job.id} --tasks"]
            raise error
    return CommandResult(
        item=receipt,
        warnings=_get_unscored_warnings(calibration, split)
        if calibration is not None
        else [TEST_RESULTS_IN_UI_ONLY],
    )


def _get_verdict(result: dict[str, Any]) -> bool | None:
    """Get the pass or fail verdict a serialized evaluation result carries."""
    if result.get("passed") is not None:
        return result["passed"]
    score = result.get("score")
    return score if isinstance(score, bool) else None


def get_agreement(
    expectation: EvaluatorExpectationResponse, result: dict[str, Any]
) -> ExpectationAgreement:
    """Compare a serialized evaluation result with an expectation.

    The first channel both sides fill decides, in the order verdict, label,
    score, the same rule server calibration applies.

    Args:
        expectation: Expectation to compare against.
        result: Serialized evaluation result of the same name.

    Returns:
        Agreement on the first shared channel, incomparable when none is
        shared.
    """
    verdict = _get_verdict(result)
    score = result.get("score")
    if expectation.passed is not None and verdict is not None:
        agrees = expectation.passed == verdict
    elif expectation.value is not None and result.get("value") is not None:
        agrees = normalize_label(expectation.value) == normalize_label(result["value"])
    elif (
        expectation.score is not None
        and score is not None
        and not isinstance(score, bool)
    ):
        agrees = is_within_tolerance(
            expectation.score, score, expectation.tolerance or 0.0
        )
    else:
        return ExpectationAgreement.INCOMPARABLE
    return ExpectationAgreement.MATCH if agrees else ExpectationAgreement.MISMATCH


def summarize_local_calibration(
    expectations: list[EvaluatorExpectationResponse],
    scored: dict[str, Any],
) -> dict[str, Any]:
    """Compare local results with expectations and summarize the agreement.

    Args:
        expectations: Confirmed expectations of one set.
        scored: Results or an error per session id, as the runner wrote them.

    Returns:
        Counts, agreement, and one row per expectation, mismatches first.
    """
    rows: list[dict[str, Any]] = []
    for expectation in expectations:
        outcome = scored.get(str(expectation.session_id), {})
        results = {item["name"]: item for item in outcome.get("results", [])}
        result = results.get(expectation.name)
        rows.append(
            {
                "expectation_id": str(expectation.id),
                "session_id": str(expectation.session_id),
                "name": expectation.name,
                "expected": {
                    "passed": expectation.passed,
                    "value": expectation.value,
                    "score": expectation.score,
                    "tolerance": expectation.tolerance,
                },
                "returned": result,
                "error": outcome.get("error"),
                "agreement": get_agreement(expectation, result).value
                if result is not None
                else None,
            }
        )
    order = {
        ExpectationAgreement.MISMATCH.value: 0,
        ExpectationAgreement.INCOMPARABLE.value: 1,
        None: 2,
        ExpectationAgreement.MATCH.value: 3,
    }
    rows.sort(key=lambda row: (order[row["agreement"]], row["session_id"]))
    agreements = [row["agreement"] for row in rows]
    matches = agreements.count(ExpectationAgreement.MATCH.value)
    compared = matches + agreements.count(ExpectationAgreement.MISMATCH.value)
    return {
        "labeled": len(rows),
        "scored": len(rows) - agreements.count(None),
        "compared": compared,
        "matches": matches,
        "incomparable": agreements.count(ExpectationAgreement.INCOMPARABLE.value),
        "errors": sum(row["error"] is not None for row in rows),
        "agreement": matches / compared if compared else None,
        "rows": rows,
    }


async def calibrate_local(
    reference: str,
    *,
    script: Path,
    entrypoint: str,
    split: ExpectationSplit,
    params: str | None,
    compare_to: int | None,
    timeout: float,
) -> CommandResult:
    """Score a local evaluator file on one set's confirmed expectations."""
    reject_test_split(split)
    registration.validate_script_source(script, entrypoint)
    parsed_params = registration.parse_json_object(params, option="--params")
    async with invocation_context.open_asset_client() as client:
        evaluator = await _resolve_evaluator(client, reference)
        list_params = EvaluatorExpectationListParams(
            size=1000,
            filter=_build_expectation_filter(split, ExpectationStatus.CONFIRMED, None),
        )
        expectations = [
            item
            async for item in client.evaluators.iter_expectations(
                evaluator.id, list_params
            )
        ]
        fetches = asyncio.Semaphore(_SESSION_FETCH_CONCURRENCY)

        async def fetch_view(session_id: uuid.UUID) -> dict[str, Any]:
            async with fetches:
                full = await client.sessions.get_with_nodes(session_id)
            return SessionView(session=full.session, nodes=full.nodes).model_dump(
                mode="json"
            )

        async def get_compared_summary() -> dict[str, Any] | None:
            if compare_to is None:
                return None
            calibration = await client.evaluators.get_calibration(
                evaluator.id, compare_to, None, split, None
            )
            return calibration.splits[0].summary.model_dump(mode="json")

        session_ids = sorted({item.session_id for item in expectations}, key=str)
        views, compared_summary = await asyncio.gather(
            asyncio.gather(*(fetch_view(session_id) for session_id in session_ids)),
            get_compared_summary(),
        )

    with tempfile.TemporaryDirectory(prefix="kitaru-calibration-") as temporary:
        sessions_path = Path(temporary) / "sessions.json"
        sessions_path.write_text(json.dumps(views), encoding="utf-8")
        outcome = scaffold.run_plugin_process(
            [
                str(script),
                entrypoint,
                "--sessions",
                str(sessions_path),
                "--params",
                json.dumps(parsed_params),
            ],
            timeout=timeout,
            module="kitaru.cli.calibration_runner",
        )
    summary = summarize_local_calibration(expectations, outcome["sessions"])
    return CommandResult(
        item=withhold_validation_mistakes(
            {
                "evaluator_id": str(evaluator.id),
                "script": str(script),
                "entrypoint": entrypoint,
                "split": split.value,
                **summary,
                "compared_version": compare_to,
                "compared_summary": compared_summary,
                "stdout": outcome.get("stdout", ""),
                "stderr": outcome.get("stderr", ""),
            },
            split,
        ),
        warnings=[
            "This command executed local code in a child process; it is not a sandbox."
        ],
    )
