#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Calibration workbench handlers: capability-gated view, reads, and human writes."""

import asyncio
import uuid
from collections.abc import Sequence
from typing import cast

import httpx
from packaging.version import InvalidVersion, Version

from kitaru.api_models.v1.agent import AgentListParams
from kitaru.api_models.v1.base import JsonValue, ListParams
from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunPreflightResponse,
    CalibrationAutoRunResponse,
)
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseListParams,
    EvaluatorVersionChangesResponse,
)
from kitaru.api_models.v1.evaluation import EvaluationListParams
from kitaru.api_models.v1.evaluator import (
    EvaluatorListParams,
    EvaluatorResponse,
    EvaluatorVersionResponse,
)
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunListParams,
    CalibrationRunResponse,
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationResponse,
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationListParams,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.filter import AndFilter, FilterCondition, FilterOp
from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.api_models.v1.plugin import ScriptPluginSource
from kitaru.api_models.v1.session_node import SessionNodeListParams
from kitaru.api_models.v1.ui import (
    CalibrationSessionListParams,
    CalibrationSessionPageResponse,
    EvaluatorCalibrationStatusResponse,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.dashboard_urls import (
    get_dashboard_base_url,
    validate_dashboard_base_url,
)
from kitaru.client.exceptions import APIError, InvalidServerResponseError
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.calibration_view import (
    CalibrationAcceptVersion,
    CalibrationAutoRunControl,
    CalibrationCapabilityContext,
    CalibrationConfirmExpectations,
    CalibrationDataRequest,
    CalibrationDeleteExpectation,
    CalibrationDiscardVersion,
    CalibrationEvaluatorsListRead,
    CalibrationRejectVersion,
    CalibrationSaveExpectation,
    CalibrationSessionDetailRead,
    CalibrationSessionsRead,
    CalibrationStartRun,
    CalibrationVersionDiffRead,
    CalibrationViewOpened,
    CalibrationViewRequest,
    CalibrationWorkbenchRead,
    CalibrationWriteRequest,
)
from kitaru.mcp.models.common import MCPModel, ToolSuccessPayload
from kitaru.mcp.references import ParentKind, resolve_parent
from kitaru.mcp.settings import CapabilityMode
from kitaru.mcp.tools.calibration_transcript import (
    build_session_transcript,
    build_version_diff,
)
from kitaru.mcp.tools.calibration_view_text import (
    build_result_needs_list,
    describe_calibration_view,
    describe_result_needs,
)

MIN_CALIBRATION_VERSION = Version("0.32.0")
DEFAULT_BRAND_URL = "https://kitaru.ai"
MAX_VERSIONS_LISTED = 100
MAX_EXPECTATIONS_READ = 500
MAX_RUNS_READ = 50
MAX_SESSION_NODES = 100
_INFO_TIMEOUT_MAX_SECONDS = 5.0


def is_calibration_version_supported(server_version: str | None) -> bool:
    """Return whether a Kitaru server version provides the 0.32.0 calibration APIs."""
    if not server_version:
        return False
    try:
        parsed = Version(server_version)
    except InvalidVersion:
        return False
    return parsed >= MIN_CALIBRATION_VERSION


async def _fetch_server_info_and_dashboard(
    state: MCPServerState,
) -> tuple[ServerInfoResponse | None, str | None, list[str]]:
    """Read server info directly so headless 0.32.0 servers still verify cleanly."""
    try:
        timeout = min(_INFO_TIMEOUT_MAX_SECONDS, state.settings.handler_timeout * 0.25)
        remaining = state.get_remaining_handler_time()
        if remaining is not None:
            timeout = min(timeout, remaining - 0.02)
        if timeout <= 0:
            return None, None, ["Server version metadata could not be resolved."]
        async with asyncio.timeout(timeout):
            info = await state.client.info.get()
    except (
        APIError,
        InvalidServerResponseError,
        httpx.HTTPError,
        TimeoutError,
        ValueError,
    ):
        return None, None, ["Server version metadata could not be resolved."]

    dashboard_url: str | None = None
    warnings: list[str] = []
    base = get_dashboard_base_url(info, state.client.base_url)
    if base is not None:
        try:
            dashboard_url = validate_dashboard_base_url(base)
        except ValueError:
            warnings.append("Dashboard URL could not be validated.")
    return info, dashboard_url, warnings


def build_capability_context(
    state: MCPServerState,
    info: ServerInfoResponse | None,
    dashboard_url: str | None,
) -> CalibrationCapabilityContext:
    """Build the shared capability envelope from server info and MCP settings."""
    server_version = info.version if info is not None else None
    calibration_supported = is_calibration_version_supported(server_version)
    is_pro = bool(
        info is not None
        and (
            info.auth_scheme is AuthScheme.CONTROL_PLANE
            or bool(info.control_plane_api_url)
        )
    )
    # `stateless` distinguishes a multi-tenant hosted MCP runtime from a local
    # stdio MCP process connected to a Pro server.
    hosted = bool(state.settings.stateless)
    can_write = state.settings.mode.rank >= CapabilityMode.STANDARD.rank
    access_level = state.settings.mode.value
    return CalibrationCapabilityContext(
        is_pro=is_pro,
        server_version=server_version,
        features={
            "calibration": calibration_supported,
            "calibration_write": calibration_supported and can_write,
            "auto_calibration": calibration_supported,
        },
        access_level=access_level,
        can_write=can_write,
        hosted=hosted,
        multi_workspace=hosted,
        dashboard_url=dashboard_url,
        brand_url=dashboard_url or DEFAULT_BRAND_URL,
    )


async def handle_calibration_view(
    state: MCPServerState, request: CalibrationViewRequest
) -> ToolSuccessPayload:
    """Open the evaluator calibration workbench with capability-true gating."""
    info, dashboard_url, warnings = await _fetch_server_info_and_dashboard(state)
    context = build_capability_context(state, info, dashboard_url)
    if not context.features["calibration"]:
        reason = _get_unsupported_reason(context.server_version)
        opened = CalibrationViewOpened(
            supported=False,
            unsupported_reason=reason,
            context=context,
            tab=request.tab,
        )
        return ToolSuccessPayload(
            data=_dump(opened),
            warnings=warnings,
            text=describe_calibration_view(opened),
        )

    evaluator = await _resolve_evaluator(state.client, request.evaluator_id)
    selected_version = _pick_selected_version(evaluator, request.version)
    status = (
        await _fetch_version_or_evaluator_status(
            state.client, evaluator.id, selected_version
        )
        if selected_version is not None
        else None
    )
    results = build_result_needs_list(status.results) if status is not None else []
    proposed_count = sum(item.proposed for item in results)
    # Held-out test scores and individual expectations are omitted here so the
    # model never tunes against the test set; the app iframe reads them through
    # the app-only `kitaru_calibration_data` tool.
    opened = CalibrationViewOpened(
        supported=True,
        context=context,
        evaluator_id=evaluator.id,
        evaluator_name=evaluator.name,
        evaluator_description=evaluator.description,
        agent_id=evaluator.agent_id,
        current_version=evaluator.current_version,
        latest_version=evaluator.latest_version,
        selected_version=selected_version,
        tab=request.tab,
        state=status.state.value if status is not None else None,
        proposed_count=proposed_count,
        results=results,
        activity=status.activity.model_dump(mode="json") if status else None,
    )
    return ToolSuccessPayload(
        data=_dump(opened),
        warnings=warnings,
        text=describe_calibration_view(opened),
    )


async def handle_calibration_data(
    state: MCPServerState, request: CalibrationDataRequest
) -> dict[str, JsonValue]:
    """Read evaluator calibration workbench data for the app UI."""
    context, _ = await _require_calibration_support(state)
    client = state.client
    if isinstance(request, CalibrationEvaluatorsListRead):
        return await _list_evaluators_with_status(client, request.size, context)
    if isinstance(request, CalibrationWorkbenchRead):
        return await _load_workbench(client, request, context)
    if isinstance(request, CalibrationSessionsRead):
        return await _load_calibration_sessions(client, request)
    if isinstance(request, CalibrationSessionDetailRead):
        return await _load_session_detail(client, request)
    return await _load_version_diff(client, request)


async def handle_calibration_write(
    state: MCPServerState, request: CalibrationWriteRequest
) -> dict[str, JsonValue]:
    """Execute one human-triggered calibration mutation from the app UI."""
    context, _ = await _require_calibration_support(state)
    if not context.can_write:
        raise MCPToolError(
            "permission_denied",
            "Calibration writes require standard or destructive MCP mode.",
            recovery="Start the Kitaru MCP server with --mode standard or use "
            "a workspace connection with write access.",
        )
    client = state.client
    if isinstance(request, CalibrationConfirmExpectations):
        confirmed = await client.evaluators.confirm_expectations(
            request.evaluator_id,
            EvaluatorExpectationConfirmRequest(expectation_ids=request.expectation_ids),
            idempotency_key=request.idempotency_key,
        )
        return {
            "operation": request.operation,
            "expectations": [item.model_dump(mode="json") for item in confirmed],
        }
    if isinstance(request, CalibrationSaveExpectation):
        saved = await _save_human_expectation(client, request)
        return {
            "operation": request.operation,
            "expectation": saved.model_dump(mode="json"),
        }
    if isinstance(request, CalibrationDeleteExpectation):
        await _delete_visible_expectation(client, request)
        return {
            "operation": request.operation,
            "expectation_id": str(request.expectation_id),
            "deleted": True,
        }
    if isinstance(request, CalibrationAcceptVersion):
        accepted = await _accept_version_with_conflict_detail(client, request)
        return {
            "operation": request.operation,
            "version": accepted.model_dump(mode="json"),
        }
    if isinstance(request, CalibrationRejectVersion):
        rejected = await client.evaluators.reject_version(
            request.evaluator_id, request.version
        )
        return {
            "operation": request.operation,
            "version": rejected.model_dump(mode="json"),
        }
    if isinstance(request, CalibrationDiscardVersion):
        discarded = await client.evaluators.discard_version(
            request.evaluator_id, request.version
        )
        return {
            "operation": request.operation,
            "version": discarded.model_dump(mode="json"),
        }
    if isinstance(request, CalibrationStartRun):
        started = await client.evaluators.calibrate_version(
            request.evaluator_id,
            request.version,
            EvaluatorCalibrationCreateRequest(split=request.split),
            idempotency_key=request.idempotency_key,
        )
        return {
            "operation": request.operation,
            "result": started.model_dump(mode="json"),
        }
    return await _control_auto_run(client, request)


async def _require_calibration_support(
    state: MCPServerState,
) -> tuple[CalibrationCapabilityContext, list[str]]:
    info, dashboard_url, warnings = await _fetch_server_info_and_dashboard(state)
    context = build_capability_context(state, info, dashboard_url)
    if not context.features["calibration"]:
        raise MCPToolError(
            "unsupported_server_version",
            _get_unsupported_reason(context.server_version),
            recovery="Upgrade the Kitaru server to 0.32.0 or newer.",
        )
    return context, warnings


def _get_unsupported_reason(server_version: str | None) -> str:
    if server_version:
        return (
            "Evaluator calibration requires Kitaru server 0.32.0 or newer "
            f"(connected to {server_version})."
        )
    return (
        "Evaluator calibration requires Kitaru server 0.32.0 or newer, "
        "and the server version could not be verified."
    )


async def _resolve_evaluator(
    client: KitaruAPIClient, reference: str | None
) -> EvaluatorResponse:
    if reference is not None:
        return cast(
            EvaluatorResponse,
            await resolve_parent(client, ParentKind.EVALUATOR, reference),
        )
    page = await client.evaluators.list(
        EvaluatorListParams(size=1, sort="created:desc")
    )
    if not page.items:
        raise MCPToolError(
            "not_found",
            "No evaluator exists in this workspace yet.",
            recovery="Register an evaluator first, then open the calibration "
            "workbench.",
        )
    return page.items[0]


def _pick_selected_version(
    evaluator: EvaluatorResponse, requested: int | None
) -> int | None:
    if requested is not None:
        return requested
    if evaluator.current_version > 0:
        return evaluator.current_version
    if evaluator.latest_version > 0:
        return evaluator.latest_version
    return None


async def _fetch_batch_calibration_statuses(
    client: KitaruAPIClient, evaluator_ids: Sequence[uuid.UUID]
) -> list[EvaluatorCalibrationStatusResponse]:
    if not evaluator_ids:
        return []
    response = await client.request(
        "GET",
        "/api/v1/ui/evaluators/calibration-status",
        params={"evaluator_id": [str(item) for item in evaluator_ids]},
    )
    return [
        EvaluatorCalibrationStatusResponse.model_validate(item)
        for item in response.json()
    ]


async def _fetch_version_or_evaluator_status(
    client: KitaruAPIClient, evaluator_id: uuid.UUID, version: int
) -> EvaluatorCalibrationStatusResponse | None:
    try:
        response = await client.request(
            "GET",
            f"/api/v1/ui/evaluators/{evaluator_id}/versions/{version}/calibration-status",
        )
        return EvaluatorCalibrationStatusResponse.model_validate(response.json())
    except APIError as error:
        if error.status_code != 404:
            raise
    # Older 0.32 preview servers without per-version status fall back cleanly to
    # the batch status endpoint.
    statuses = await _fetch_batch_calibration_statuses(client, [evaluator_id])
    return statuses[0] if statuses else None


async def _fetch_ui_calibration(
    client: KitaruAPIClient,
    evaluator_id: uuid.UUID,
    version: int,
    *,
    name: str | None = None,
    split: ExpectationSplit | None = None,
    compare_to: int | None = None,
) -> EvaluatorCalibrationResponse:
    params: dict[str, str | int] = {"version": version}
    if name is not None:
        params["name"] = name
    if split is not None:
        params["split"] = split.value
    if compare_to is not None:
        params["compare_to"] = compare_to
    response = await client.request(
        "GET",
        f"/api/v1/ui/evaluators/{evaluator_id}/calibration",
        params=params,
    )
    return EvaluatorCalibrationResponse.model_validate(response.json())


async def _list_evaluators_with_status(
    client: KitaruAPIClient,
    size: int,
    context: CalibrationCapabilityContext,
) -> dict[str, JsonValue]:
    page = await client.evaluators.list(
        EvaluatorListParams(size=size, sort="created:desc")
    )
    statuses_by_id: dict[uuid.UUID, EvaluatorCalibrationStatusResponse] = {}
    if page.items:
        statuses = await _fetch_batch_calibration_statuses(
            client, [item.id for item in page.items]
        )
        statuses_by_id = {item.evaluator_id: item for item in statuses}
    evaluators: list[dict[str, JsonValue]] = []
    for item in page.items:
        status = statuses_by_id.get(item.id)
        entry: dict[str, JsonValue] = {
            "id": str(item.id),
            "name": item.name,
            "description": item.description,
            "agent_id": str(item.agent_id) if item.agent_id else None,
            "current_version": item.current_version,
            "latest_version": item.latest_version,
        }
        if status is not None:
            entry["status"] = _dump_status(status)
        evaluators.append(entry)
    return {
        "context": _dump(context),
        "evaluators": evaluators,
        "truncated": page.next_cursor is not None,
    }


async def _load_workbench(
    client: KitaruAPIClient,
    request: CalibrationWorkbenchRead,
    context: CalibrationCapabilityContext,
) -> dict[str, JsonValue]:
    (
        evaluator,
        versions_page,
        expectations_page,
        root_causes_page,
        auto_runs_page,
    ) = await asyncio.gather(
        client.evaluators.get(request.evaluator_id),
        client.evaluators.list_versions(
            request.evaluator_id, ListParams(size=MAX_VERSIONS_LISTED)
        ),
        client.evaluators.list_expectations(
            request.evaluator_id,
            EvaluatorExpectationListParams(size=MAX_EXPECTATIONS_READ),
        ),
        client.root_causes.list(
            request.evaluator_id, CalibrationRootCauseListParams(size=200)
        ),
        client.calibration_auto_runs.list(
            request.evaluator_id, CalibrationAutoRunListParams(size=1)
        ),
    )
    versions = sorted(versions_page.items, key=lambda item: item.version, reverse=True)
    selected_version, versions = await _resolve_workbench_version(
        client, evaluator, versions, request.version
    )
    newest_auto_run = auto_runs_page.items[0] if auto_runs_page.items else None

    if selected_version is None:
        return {
            "context": _dump(context),
            "evaluator": evaluator.model_dump(mode="json"),
            "versions": [item.model_dump(mode="json") for item in versions],
            "selected_version": None,
            "status": None,
            "calibration": None,
            "expectations": [
                item.model_dump(mode="json") for item in expectations_page.items
            ],
            "expectations_truncated": expectations_page.next_cursor is not None,
            "runs": [],
            "root_causes": [
                item.model_dump(mode="json") for item in root_causes_page.items
            ],
            "version_changes": None,
            "auto_run": _dump_optional(newest_auto_run),
            "auto_run_preflight": None,
        }

    status, calibration, runs_page, version_changes, preflight = await asyncio.gather(
        _fetch_version_or_evaluator_status(client, evaluator.id, selected_version),
        _fetch_ui_calibration(
            client,
            evaluator.id,
            selected_version,
            name=request.name,
            split=request.split,
            compare_to=request.compare_to,
        ),
        client.evaluators.list_calibration_runs(
            evaluator.id,
            CalibrationRunListParams(size=MAX_RUNS_READ, version=selected_version),
        ),
        _safe_version_changes(client, evaluator.id, selected_version),
        _safe_auto_run_preflight(client, evaluator.id, selected_version),
    )

    return {
        "context": _dump(context),
        "evaluator": evaluator.model_dump(mode="json"),
        "versions": [item.model_dump(mode="json") for item in versions],
        "selected_version": selected_version,
        "status": _dump_status(status) if status is not None else None,
        "calibration": calibration.model_dump(mode="json"),
        "expectations": [
            item.model_dump(mode="json") for item in expectations_page.items
        ],
        "expectations_truncated": expectations_page.next_cursor is not None,
        "runs": [_dump_run(item) for item in runs_page.items],
        "root_causes": [
            item.model_dump(mode="json") for item in root_causes_page.items
        ],
        "version_changes": _dump_optional(version_changes),
        "auto_run": _dump_optional(newest_auto_run),
        "auto_run_preflight": _dump_optional(preflight),
    }


async def _resolve_workbench_version(
    client: KitaruAPIClient,
    evaluator: EvaluatorResponse,
    versions: list[EvaluatorVersionResponse],
    requested: int | None,
) -> tuple[int | None, list[EvaluatorVersionResponse]]:
    numbers = {item.version for item in versions}
    if requested is not None:
        if requested not in numbers:
            fetched = await client.evaluators.get_version(evaluator.id, requested)
            versions = sorted(
                [*versions, fetched], key=lambda item: item.version, reverse=True
            )
        return requested, versions
    if evaluator.current_version in numbers:
        return evaluator.current_version, versions
    if evaluator.current_version > 0:
        try:
            fetched = await client.evaluators.get_version(
                evaluator.id, evaluator.current_version
            )
            versions = sorted(
                [*versions, fetched], key=lambda item: item.version, reverse=True
            )
            return fetched.version, versions
        except APIError as error:
            if error.status_code != 404:
                raise
    return (versions[0].version if versions else None), versions


async def _load_calibration_sessions(
    client: KitaruAPIClient, request: CalibrationSessionsRead
) -> dict[str, JsonValue]:
    evaluator = await client.evaluators.get(request.evaluator_id)
    agent_id = request.agent_id or evaluator.agent_id
    if agent_id is None:
        agents = await client.agents.list(AgentListParams(size=50, sort="created:desc"))
        return {
            "needs_agent": True,
            "agents": [
                {"id": str(agent.id), "name": agent.name} for agent in agents.items
            ],
            "items": [],
            "next_cursor": None,
            "counts": {"total": 0, "labeled": 0, "pass": 0, "fail": 0},
        }
    params = CalibrationSessionListParams(
        size=request.size,
        cursor=request.cursor,
        agent_id=agent_id,
        verdict=request.verdict,
        labeled=request.labeled,
    )
    response = await client.request(
        "GET",
        f"/api/v1/ui/evaluators/{request.evaluator_id}/calibration-sessions",
        params=params.model_dump(mode="json", exclude_none=True, exclude_unset=True),
    )
    page = CalibrationSessionPageResponse.model_validate(response.json())
    dumped = page.model_dump(mode="json", by_alias=True)
    dumped["needs_agent"] = False
    dumped["agent_id"] = str(agent_id)
    return dumped


async def _load_session_detail(
    client: KitaruAPIClient, request: CalibrationSessionDetailRead
) -> dict[str, JsonValue]:
    target_version_id: uuid.UUID | None = None
    version_num = request.version
    if version_num is None:
        evaluator = await client.evaluators.get(request.evaluator_id)
        version_num = evaluator.current_version or evaluator.latest_version or None
    if version_num is not None:
        try:
            version_obj = await client.evaluators.get_version(
                request.evaluator_id, version_num
            )
            target_version_id = version_obj.id
        except APIError as error:
            if error.status_code != 404:
                raise

    eval_coro = (
        client.evaluations.list(
            EvaluationListParams(
                size=100,
                filter=AndFilter.model_validate(
                    {
                        "and": [
                            FilterCondition(
                                field="session_id",
                                op=FilterOp.EQ,
                                value=str(request.session_id),
                            ),
                            FilterCondition(
                                field="evaluator_version_id",
                                op=FilterOp.EQ,
                                value=str(target_version_id),
                            ),
                        ]
                    }
                ),
            )
        )
        if target_version_id is not None
        else asyncio.sleep(0, result=None)
    )

    session, nodes_page, expectations_page, evaluations_page = await asyncio.gather(
        client.sessions.get(request.session_id),
        client.sessions.list_nodes(
            request.session_id,
            SessionNodeListParams(size=MAX_SESSION_NODES, include_payloads=True),
        ),
        client.evaluators.list_expectations(
            request.evaluator_id,
            EvaluatorExpectationListParams(
                size=100,
                filter=FilterCondition(
                    field="session_id", op=FilterOp.EQ, value=str(request.session_id)
                ),
            ),
        ),
        eval_coro,
    )
    transcript = build_session_transcript(
        session,
        nodes_page.items,
        truncated=nodes_page.next_cursor is not None,
    )
    evaluations = evaluations_page.items if evaluations_page is not None else []
    return {
        "session": {
            "id": str(session.id),
            "number": session.number,
            "name": session.name,
            "status": session.status.value,
            "error": session.error,
            "llm_call_count": session.llm_call_count,
            "tool_call_count": session.tool_call_count,
            "created": session.created.isoformat(),
        },
        "transcript": transcript,
        "nodes_truncated": nodes_page.next_cursor is not None,
        "expectations": [
            item.model_dump(mode="json") for item in expectations_page.items
        ],
        "evaluations": [item.model_dump(mode="json") for item in evaluations],
    }


async def _load_version_diff(
    client: KitaruAPIClient, request: CalibrationVersionDiffRead
) -> dict[str, JsonValue]:
    target = await client.evaluators.get_version(request.evaluator_id, request.version)
    base_number = (
        request.base_version
        if request.base_version is not None
        else target.calibrated_from
    )
    if base_number is None and target.version > 1:
        base_number = target.version - 1
    base: EvaluatorVersionResponse | None = None
    if base_number is not None and base_number != target.version:
        try:
            base = await client.evaluators.get_version(
                request.evaluator_id, base_number
            )
        except APIError as error:
            if error.status_code != 404:
                raise
    target_text, base_text = await asyncio.gather(
        _download_script_text(client, target),
        _download_script_text(client, base)
        if base is not None
        else asyncio.sleep(0, result=None),
    )
    return build_version_diff(target, base, target_text, base_text)


async def _download_script_text(
    client: KitaruAPIClient, version: EvaluatorVersionResponse
) -> str | None:
    if not isinstance(version.source, ScriptPluginSource):
        return None
    raw = await client.blobs.download(version.source.blob_id)
    return raw.decode("utf-8", errors="replace")


async def _save_human_expectation(
    client: KitaruAPIClient, request: CalibrationSaveExpectation
) -> EvaluatorExpectationResponse:
    if request.expectation_id is None:
        fields = request.model_dump(
            include={
                "session_id",
                "name",
                "passed",
                "value",
                "score",
                "tolerance",
                "note",
            },
            exclude_none=True,
        )
        create_request = EvaluatorExpectationCreateRequest(
            **fields,
            status=ExpectationStatus.CONFIRMED,
            source=ExpectationSource.HUMAN,
        )
        return await client.evaluators.create_expectation(
            request.evaluator_id,
            create_request,
            idempotency_key=request.idempotency_key,
        )
    # Preserve explicit nulls on PATCH so switching result channels or clearing
    # an earlier reviewer/agent note clears the server field instead of leaving
    # the prior value behind.
    update_fields = request.model_dump(
        include={"passed", "value", "score", "tolerance", "note"},
        exclude_unset=True,
    )
    update_request = EvaluatorExpectationUpdateRequest(
        **update_fields,
        status=ExpectationStatus.CONFIRMED,
    )
    return await client.evaluators.update_expectation(
        request.evaluator_id, request.expectation_id, update_request
    )


async def _delete_visible_expectation(
    client: KitaruAPIClient, request: CalibrationDeleteExpectation
) -> None:
    # Hidden Test proposals cannot be rejected unseen; check before deleting.
    page = await client.evaluators.list_expectations(
        request.evaluator_id,
        EvaluatorExpectationListParams(
            size=1,
            filter=FilterCondition(
                field="id", op=FilterOp.EQ, value=str(request.expectation_id)
            ),
        ),
    )
    if page.items and page.items[0].proposal_hidden:
        raise MCPToolError(
            "conflict",
            "Hidden Test proposals cannot be rejected unseen. Label the session "
            "directly instead.",
        )
    await client.evaluators.delete_expectation(
        request.evaluator_id, request.expectation_id
    )


async def _accept_version_with_conflict_detail(
    client: KitaruAPIClient, request: CalibrationAcceptVersion
) -> EvaluatorVersionResponse:
    try:
        return await client.evaluators.accept_version(
            request.evaluator_id,
            request.version,
            rollback=request.rollback,
            expected_current_version=request.expected_current_version,
        )
    except APIError as error:
        if error.status_code == 409:
            detail = error.detail if isinstance(error.detail, str) else ""
            lowered = detail.lower()
            is_rollback = "rollback" in lowered
            # Match the server's StalePluginCurrentVersion message ("The current
            # version of plugin ... is now X, not Y.") as well as generic wording.
            is_stale = "current" in lowered and (
                "is now" in lowered
                or "changed" in lowered
                or "stale" in lowered
                or "expected" in lowered
            )
            raise MCPToolError(
                "conflict",
                detail
                or "Accepting this version conflicts with the evaluator's current "
                "state.",
                details={"needs_rollback": is_rollback, "stale_version": is_stale},
                recovery=(
                    "Confirm rollback to replace the current version."
                    if is_rollback
                    else "Refresh the workbench to see the latest current version "
                    "before accepting."
                ),
            ) from error
        raise


async def _control_auto_run(
    client: KitaruAPIClient, request: CalibrationAutoRunControl
) -> dict[str, JsonValue]:
    resource = client.calibration_auto_runs
    if request.action == "start":
        fields: dict[str, object] = {}
        if request.version is not None:
            fields["version"] = request.version
        if request.max_rounds is not None:
            fields["max_rounds"] = request.max_rounds
        if request.target_agreement is not None:
            fields["target_agreement"] = request.target_agreement
        started = await resource.start(
            request.evaluator_id,
            CalibrationAutoRunCreateRequest.model_validate(fields),
            idempotency_key=request.idempotency_key,
        )
        return {
            "operation": request.operation,
            "action": request.action,
            "auto_run": started.model_dump(mode="json"),
        }
    auto_run_id = cast(uuid.UUID, request.auto_run_id)
    if request.action == "pause":
        paused = await resource.pause(request.evaluator_id, auto_run_id)
        return {
            "operation": request.operation,
            "action": request.action,
            "auto_run": paused.model_dump(mode="json"),
        }
    if request.action == "finish":
        finished = await resource.finish(request.evaluator_id, auto_run_id)
        return {
            "operation": request.operation,
            "action": request.action,
            "auto_run": finished.model_dump(mode="json"),
        }
    resumed = await resource.resume(request.evaluator_id, auto_run_id)
    return {
        "operation": request.operation,
        "action": request.action,
        "auto_run": resumed.auto_run.model_dump(mode="json"),
        "instruction": resumed.model_dump(mode="json", exclude={"auto_run"}),
    }


async def _safe_version_changes(
    client: KitaruAPIClient, evaluator_id: uuid.UUID, version: int
) -> EvaluatorVersionChangesResponse | None:
    try:
        return await client.root_causes.list_version_changes(evaluator_id, version)
    except APIError as error:
        if error.status_code == 404:
            return None
        raise


async def _safe_auto_run_preflight(
    client: KitaruAPIClient, evaluator_id: uuid.UUID, version: int
) -> CalibrationAutoRunPreflightResponse | None:
    try:
        return await client.calibration_auto_runs.preflight(
            evaluator_id, version=version
        )
    except APIError as error:
        if error.status_code in (404, 409):
            return None
        raise


def _dump_status(status: EvaluatorCalibrationStatusResponse) -> dict[str, JsonValue]:
    dumped = status.model_dump(mode="json")
    results_dumped = cast(list[dict[str, JsonValue]], dumped["results"])
    for item, result_dict in zip(status.results, results_dumped, strict=True):
        result_dict["needs"] = describe_result_needs(item)
    return dumped


def _dump_run(run: CalibrationRunResponse) -> dict[str, JsonValue]:
    return run.model_dump(mode="json")


def _dump_optional(model: object | None) -> dict[str, JsonValue] | None:
    if model is None:
        return None
    if isinstance(
        model,
        (
            CalibrationAutoRunResponse,
            CalibrationAutoRunPreflightResponse,
            EvaluatorVersionChangesResponse,
        ),
    ):
        return model.model_dump(mode="json")
    return None


def _dump(model: MCPModel) -> dict[str, JsonValue]:
    return model.model_dump(mode="json", exclude_none=True)
