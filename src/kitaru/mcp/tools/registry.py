#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Bounded registry-read handler."""

from typing import Any, TypeVar

from pydantic import JsonValue

from kitaru.api_models.v1.agent import AgentListParams
from kitaru.api_models.v1.agent_version import AgentVersionListParams
from kitaru.api_models.v1.analyzer import AnalyzerListParams
from kitaru.api_models.v1.base import ListParams, Page, ResponseModel
from kitaru.api_models.v1.calibration_root_cause import CalibrationRootCauseListParams
from kitaru.api_models.v1.cohort import CohortListParams
from kitaru.api_models.v1.cohort_version import CohortVersionListParams
from kitaru.api_models.v1.evaluator import EvaluatorListParams
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunListParams,
    EvaluatorExpectationListParams,
    ExpectationSplit,
)
from kitaru.api_models.v1.experiment import ExperimentListParams
from kitaru.api_models.v1.filter import AndFilter, FilterCondition, FilterOp
from kitaru.api_models.v1.importer import ImporterListParams
from kitaru.api_models.v1.tag import TagListParams
from kitaru.api_models.v1.worker import WorkerListParams
from kitaru.client.held_out import withhold_validation_mistakes
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import (
    CalibrationRead,
    CalibrationRunPage,
    CalibrationRunRead,
    ExpectationPage,
    PageData,
    PageMetadata,
    RegistryItem,
    RootCausePage,
    VersionChangesRead,
    VersionScriptRead,
)
from kitaru.mcp.models.registry import (
    RegistryGetCalibrationRequest,
    RegistryGetCalibrationRunRequest,
    RegistryGetRequest,
    RegistryGetVersionChangesRequest,
    RegistryGetVersionRequest,
    RegistryGetVersionScriptRequest,
    RegistryGetWorkerRequest,
    RegistryListCalibrationRunsRequest,
    RegistryListExpectationsRequest,
    RegistryListRequest,
    RegistryListRootCausesRequest,
    RegistryListVersionsRequest,
    RegistryReadRequest,
)
from kitaru.mcp.references import (
    ParentKind,
    PluginKind,
    resolve_parent,
    resolve_plugin_version,
)
from kitaru.mcp.tools.params import build_list_params
from kitaru.mcp.tools.sources import get_script_source


async def handle_registry_read(
    state: MCPServerState, request: RegistryReadRequest
) -> object:
    """Execute one bounded registry operation."""
    client = state.client
    if isinstance(request, RegistryGetCalibrationRequest):
        return await _get_calibration(state, request)
    if isinstance(request, RegistryListExpectationsRequest):
        return await _list_expectations(state, request)
    if isinstance(request, RegistryListCalibrationRunsRequest):
        return await _list_calibration_runs(state, request)
    if isinstance(request, RegistryGetCalibrationRunRequest):
        return await _get_calibration_run(state, request)
    if isinstance(request, RegistryListRootCausesRequest):
        return await _list_root_causes(state, request)
    if isinstance(request, RegistryGetVersionChangesRequest):
        return await _get_version_changes(state, request)
    if isinstance(request, RegistryGetVersionScriptRequest):
        return await _get_version_script(state, request)
    if isinstance(request, RegistryGetWorkerRequest):
        return await client.workers.get(request.worker_id)
    if isinstance(request, RegistryGetRequest):
        return await resolve_parent(client, request.kind, request.reference)
    if isinstance(request, RegistryListRequest):
        if request.kind == "tag":
            page = await client.tags.list(build_list_params(TagListParams, request))
        elif request.kind == "worker":
            page = await client.workers.list(
                build_list_params(WorkerListParams, request)
            )
        elif request.kind is ParentKind.AGENT:
            page = await client.agents.list(build_list_params(AgentListParams, request))
        elif request.kind is ParentKind.COHORT:
            page = await client.cohorts.list(
                build_list_params(CohortListParams, request)
            )
        elif request.kind is ParentKind.EXPERIMENT:
            page = await client.experiments.list(
                build_list_params(ExperimentListParams, request)
            )
        elif request.kind is ParentKind.IMPORTER:
            page = await client.importers.list(
                build_list_params(ImporterListParams, request)
            )
        elif request.kind is ParentKind.EVALUATOR:
            page = await client.evaluators.list(
                build_list_params(EvaluatorListParams, request)
            )
        else:
            page = await client.analyzers.list(
                build_list_params(AnalyzerListParams, request)
            )
        return build_page_data(page, request.size, PageData[RegistryItem])
    if isinstance(request, RegistryListVersionsRequest):
        kind = ParentKind(request.kind)
        parent = await resolve_parent(client, kind, request.parent_reference)
        if request.kind == "agent":
            page = await client.agents.list_versions(
                parent.id, build_list_params(AgentVersionListParams, request)
            )
        elif request.kind == "cohort":
            page = await client.cohorts.list_versions(
                parent.id, build_list_params(CohortVersionListParams, request)
            )
        elif request.kind == "importer":
            page = await client.importers.list_versions(
                parent.id, build_list_params(ListParams, request, with_filter=False)
            )
        elif request.kind == "evaluator":
            page = await client.evaluators.list_versions(
                parent.id, build_list_params(ListParams, request, with_filter=False)
            )
        else:
            page = await client.analyzers.list_versions(
                parent.id, build_list_params(ListParams, request, with_filter=False)
            )
        return build_page_data(page, request.size, PageData[RegistryItem])
    return await _get_version(state, request)


async def _get_version(
    state: MCPServerState, request: RegistryGetVersionRequest
) -> object:
    if request.kind in {"agent", "cohort"}:
        if (
            request.version_id is None
            or request.parent_reference is not None
            or request.version is not None
        ):
            raise MCPToolError(
                "invalid_arguments",
                "Agent and cohort versions require only version_id.",
            )
        resource = (
            state.client.agent_versions
            if request.kind == "agent"
            else state.client.cohort_versions
        )
        return await resource.get(request.version_id)
    if (
        request.parent_reference is None
        or request.version is None
        or request.version_id is not None
    ):
        raise MCPToolError(
            "invalid_arguments",
            "Plugin versions require parent_reference and version only.",
        )
    parent_kind = ParentKind(request.kind)
    parent = await resolve_parent(state.client, parent_kind, request.parent_reference)
    return await resolve_plugin_version(
        state.client, PluginKind(request.kind), parent.id, request.version
    )


def _drop_test_splits(item: JsonValue) -> None:
    """Drop the test set's entry from a dumped summary's split list.

    Args:
        item: Dumped calibration or version summary, changed in place.
    """
    if isinstance(item, dict) and isinstance(splits := item.get("splits"), list):
        item["splits"] = [
            entry
            for entry in splits
            if not (isinstance(entry, dict) and entry.get("split") == "test")
        ]


def _withhold_test_results(calibration: dict[str, JsonValue]) -> None:
    """Drop the test set's summaries from a dumped calibration.

    Args:
        calibration: Dumped calibration, changed in place.
    """
    _drop_test_splits(calibration)
    versions = calibration.get("versions")
    for version in versions if isinstance(versions, list) else []:
        _drop_test_splits(version)
    calibration["test_results_withheld"] = True


def _withhold_validation_mistakes(
    calibration: dict[str, Any], split: ExpectationSplit
) -> dict[str, Any]:
    """Leave out which validation labels a version got wrong, and their causes.

    Args:
        calibration: Dumped calibration.
        split: The set its rows cover.

    Returns:
        The calibration with its counts.
    """
    for entry in calibration.get("splits", []):
        if entry.get("split") == "validation" and "root_causes" in entry:
            entry["root_causes"] = []
    return withhold_validation_mistakes(calibration, split)


async def _get_calibration(
    state: MCPServerState, request: RegistryGetCalibrationRequest
) -> CalibrationRead:
    """Read one train or validation calibration of an evaluator version.

    Summaries of the test set are withheld, and so are the validation labels
    the version got wrong.
    """
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    calibration = await state.client.evaluators.get_calibration(
        evaluator.id,
        request.version,
        split=ExpectationSplit(request.split),
        compare_to=request.compare_to,
    )
    dumped = calibration.model_dump(mode="json")
    # An agent that sees how its versions score on the held-out test set can
    # pick the one that fits it, which voids the test agreement.
    _withhold_test_results(dumped)
    return CalibrationRead(
        calibration=_withhold_validation_mistakes(
            dumped, ExpectationSplit(request.split)
        )
    )


async def _list_calibration_runs(
    state: MCPServerState, request: RegistryListCalibrationRunsRequest
) -> CalibrationRunPage:
    """List one page of an evaluator's calibration runs."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    page = await state.client.evaluators.list_calibration_runs(
        evaluator.id,
        CalibrationRunListParams(
            size=request.size,
            cursor=request.cursor,
            sort=request.sort,
            version=request.version,
            split=ExpectationSplit(request.split) if request.split else None,
        ),
    )
    # A test run's label changes would hint at its held-out labels.
    runs = [
        item.model_copy(update={"label_changes": None})
        if item.split is ExpectationSplit.TEST
        else item
        for item in page.items
    ]
    return CalibrationRunPage(
        runs=[item.model_dump(mode="json") for item in runs],
        page=PageMetadata(
            size=request.size,
            next_cursor=page.next_cursor,
            has_more=page.next_cursor is not None,
        ),
    )


async def _get_calibration_run(
    state: MCPServerState, request: RegistryGetCalibrationRunRequest
) -> CalibrationRunRead:
    """Read one train or validation calibration run's results and label changes.

    Raises:
        MCPToolError: The run scored the test set.
    """
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    resource = state.client.evaluators
    run = await resource.get_calibration_run(evaluator.id, request.run_id)
    # Test results and labels are held out, so an agent cannot tune an
    # evaluator to them.
    if run.split is ExpectationSplit.TEST:
        raise MCPToolError(
            "permission_denied",
            "Agents cannot read test set calibration runs; a person reads them "
            "from the Kitaru UI or CLI.",
            recovery="Read a train or validation run.",
        )
    calibration = (
        await resource.get_calibration_run_calibration(
            evaluator.id, request.run_id, name=request.name
        )
    ).model_dump(mode="json")
    _withhold_test_results(calibration)
    calibration = _withhold_validation_mistakes(calibration, run.split)
    changes = await resource.list_calibration_run_label_changes(
        evaluator.id, request.run_id
    )
    return CalibrationRunRead(
        run=run.model_dump(mode="json"),
        calibration=calibration,
        label_changes=changes.model_dump(mode="json"),
    )


async def _list_root_causes(
    state: MCPServerState, request: RegistryListRootCausesRequest
) -> RootCausePage:
    """List one page of an evaluator's root causes."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    page = await state.client.root_causes.list(
        evaluator.id,
        CalibrationRootCauseListParams(
            size=request.size, cursor=request.cursor, sort=request.sort
        ),
    )
    return RootCausePage(
        root_causes=[item.model_dump(mode="json") for item in page.items],
        page=PageMetadata(
            size=request.size,
            next_cursor=page.next_cursor,
            has_more=page.next_cursor is not None,
        ),
    )


async def _get_version_changes(
    state: MCPServerState, request: RegistryGetVersionChangesRequest
) -> VersionChangesRead:
    """Read an evaluator version's change line per root cause."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    changes = await state.client.root_causes.list_version_changes(
        evaluator.id, request.version
    )
    return VersionChangesRead(changes=changes.model_dump(mode="json"))


async def _get_version_script(
    state: MCPServerState, request: RegistryGetVersionScriptRequest
) -> VersionScriptRead:
    """Read the script of a script-backed evaluator version."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    source = await get_script_source(state, evaluator.id, request.version)
    content = await state.client.blobs.download(source.blob_id)
    try:
        script = content.decode("utf-8")
    except UnicodeDecodeError as error:
        raise MCPToolError(
            "unsupported", f"The script of version {request.version} is not UTF-8 text."
        ) from error
    return VersionScriptRead(script=script, entrypoint=source.entrypoint)


async def _list_expectations(
    state: MCPServerState, request: RegistryListExpectationsRequest
) -> ExpectationPage:
    """List one page of an evaluator's expected results in one set."""
    evaluator = await resolve_parent(
        state.client, ParentKind.EVALUATOR, request.evaluator_reference
    )
    conditions = [FilterCondition(field="split", op=FilterOp.EQ, value=request.split)]
    if request.status is not None:
        conditions.append(
            FilterCondition(field="status", op=FilterOp.EQ, value=request.status)
        )
    if request.name is not None:
        conditions.append(
            FilterCondition(field="name", op=FilterOp.EQ, value=request.name)
        )
    page = await state.client.evaluators.list_expectations(
        evaluator.id,
        EvaluatorExpectationListParams(
            size=request.size,
            cursor=request.cursor,
            sort=request.sort,
            filter=(
                conditions[0]
                if len(conditions) == 1
                else AndFilter.model_validate({"and": conditions})
            ),
        ),
    )
    return ExpectationPage(
        expectations=[item.model_dump(mode="json") for item in page.items],
        page=PageMetadata(
            size=request.size,
            next_cursor=page.next_cursor,
            has_more=page.next_cursor is not None,
        ),
    )


PageItemT = TypeVar("PageItemT", bound=ResponseModel)
PageSourceT = TypeVar("PageSourceT", bound=ResponseModel)


def build_page_data(
    page: Page[PageSourceT],
    requested_size: int,
    page_data_type: type[PageData[PageItemT]],
) -> PageData[PageItemT]:
    """Build a page using the result envelope's concrete item types."""
    return page_data_type(
        items=page.items,
        page=PageMetadata(
            size=requested_size,
            next_cursor=page.next_cursor,
            has_more=page.next_cursor is not None,
        ),
    )
