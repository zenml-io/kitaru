#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Capability-filtered public MCP tool registry."""

import inspect
import logging
import warnings
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import cache
from typing import Any, cast

from mcp.server import MCPServer
from mcp.server.apps import client_supports_apps
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.tools import Tool
from mcp.types import CallToolResult, ToolAnnotations
from pydantic import BaseModel, ConfigDict, ValidationError, create_model

from kitaru.mcp.apps import (
    CALIBRATION_VIEW_URI,
    CALIBRATION_WINDOW_URI,
    EXPERIMENT_VIEW_URI,
    FAILURE_MATRIX_URI,
    SESSION_VIEWER_URI,
    ui_meta,
)
from kitaru.mcp.errors import (
    MCPOutputValidationError,
    MCPToolError,
    error_result,
    protocol_result,
    success_result,
)
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.activity import ActivityReadRequest
from kitaru.mcp.models.analyzers import AnalyzersManageRequest
from kitaru.mcp.models.calibration import (
    CalibrationPageRead,
    CalibrationPageResult,
    CalibrationPageWrite,
    CalibrationWindowRequest,
    CalibrationWindowResult,
)
from kitaru.mcp.models.calibration_view import (
    CalibrationDataRequest,
    CalibrationDataResult,
    CalibrationViewRequest,
    CalibrationViewResult,
    CalibrationWriteRequest,
    CalibrationWriteResult,
)
from kitaru.mcp.models.common import (
    ActivityReadResult,
    AnalyzersManageResult,
    CohortsManageResult,
    ConnectionReadResult,
    ConnectionsManageResult,
    DeleteResult,
    EvaluatorsManageResult,
    ExperimentsManageResult,
    RegistryReadResult,
    ReviewManageResult,
    ReviewReadResult,
    SessionImportResult,
    ToolResult,
    ToolSuccessPayload,
    WorkflowCancelResult,
    WorkflowStartResult,
)
from kitaru.mcp.models.connections import (
    ConnectionReadRequest,
    ConnectionsManageRequest,
)
from kitaru.mcp.models.docs import DocsSearchRequest, DocsSearchResult
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.models.experiment_view import (
    ExperimentDataRequest,
    ExperimentDataResult,
    ExperimentViewRequest,
    ExperimentViewResult,
)
from kitaru.mcp.models.failure_matrix import (
    FailureCellRequest,
    FailureCellResult,
    FailureMatrixRequest,
    FailureMatrixResult,
)
from kitaru.mcp.models.feedback import FeedbackDraftRequest, FeedbackDraftResult
from kitaru.mcp.models.management import CohortsManageRequest, ExperimentsManageRequest
from kitaru.mcp.models.registry import RegistryReadRequest
from kitaru.mcp.models.review import ReviewManageRequest, ReviewReadRequest
from kitaru.mcp.models.sessions import SessionReadRequest, SessionReadResult
from kitaru.mcp.models.viewer import (
    SessionViewRequest,
    SessionViewResult,
    ViewerReadRequest,
    ViewerReadResult,
    ViewerWriteRequest,
    ViewerWriteResult,
)
from kitaru.mcp.models.workflows import (
    DeleteRequest,
    SessionImportRequest,
    WorkflowCancelRequest,
    WorkflowStartRequest,
)
from kitaru.mcp.redaction import to_json_data
from kitaru.mcp.settings import CapabilityMode
from kitaru.mcp.tools.activity import handle_activity_read
from kitaru.mcp.tools.analyzers import handle_analyzers_manage
from kitaru.mcp.tools.calibration import (
    handle_calibration_read,
    handle_calibration_window,
    handle_calibration_write,
)
from kitaru.mcp.tools.calibration_view import (
    handle_calibration_data,
    handle_calibration_view,
)
from kitaru.mcp.tools.calibration_view import (
    handle_calibration_write as handle_calibration_view_write,
)
from kitaru.mcp.tools.cohorts import handle_cohorts_manage
from kitaru.mcp.tools.connections import (
    handle_connection_read,
    handle_connections_manage,
)
from kitaru.mcp.tools.destructive import handle_delete, handle_workflow_cancel
from kitaru.mcp.tools.docs import handle_docs_search
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.mcp.tools.experiment_view import (
    handle_experiment_data,
    handle_experiment_view,
)
from kitaru.mcp.tools.experiments import handle_experiments_manage
from kitaru.mcp.tools.failure_matrix import handle_failure_cell, handle_failure_matrix
from kitaru.mcp.tools.feedback import handle_feedback_draft
from kitaru.mcp.tools.registry import handle_registry_read
from kitaru.mcp.tools.review import handle_review_manage, handle_review_read
from kitaru.mcp.tools.sessions import handle_session_read
from kitaru.mcp.tools.viewer import (
    handle_session_view,
    handle_viewer_read,
    handle_viewer_write,
)
from kitaru.mcp.tools.workflow_start import handle_workflow_start
from kitaru.mcp.tools.workflows import handle_session_import

logger = logging.getLogger("kitaru.mcp.registry")

ToolHandler = Callable[[MCPServerState, Any], Awaitable[object]]


@dataclass(frozen=True, slots=True, kw_only=True)
class ToolSpec:
    """One public tool and its minimum cumulative capability.

    Attributes:
        name: Tool name.
        minimum_mode: Lowest capability mode that lists the tool.
        description: Tool description.
        annotations: MCP tool annotations.
        request_type: The tool's `request` argument: a request model, or an
            annotated union of them.
        result_type: The tool's result envelope model.
        run: The tool's work, taking server state and the validated request
            model, whose validation holds the input checks. It returns
            the tool's data, or a `ToolSuccessPayload`, unredacted and without
            a result envelope, timeout, or concurrency bound, and raises on
            failure. `invoke_tool` adds those.
        meta: MCP `_meta` for the tool, if any.
        needs_server: Whether `run` uses the state's Kitaru client. A tool
            that does not runs without a server connection or sign-in.
        needs_apps: Whether the tool refuses a client that says it cannot show
            MCP Apps views, which would offer an app-only tool to the model.
    """

    name: str
    minimum_mode: CapabilityMode
    description: str
    annotations: ToolAnnotations
    request_type: Any
    result_type: type[ToolResult]
    run: ToolHandler
    meta: dict[str, Any] | None = None
    needs_server: bool = True
    needs_apps: bool = False

    def validate_request(self, request: object) -> Any:
        """Validate a raw `request` argument into `request_type`.

        Validation is the same as the MCP server's: its errors name each
        refused field, under `request`, and never show the refused input.

        Args:
            request: The tool call's `request` argument, as sent.

        Returns:
            The request, an instance of `request_type`.

        Raises:
            ValidationError: The request is invalid.
        """
        arguments = _get_arguments_model(self.request_type)
        return arguments.model_validate({"request": request}).request


# Argument errors never show the refused input, which can be a secret the
# caller sent; each error still names its field.
_HIDDEN_INPUT = ConfigDict(hide_input_in_errors=True)


class _ToolArguments(BaseModel):
    model_config = _HIDDEN_INPUT

    request: Any


@cache
def _get_arguments_model(request_type: Any) -> type[_ToolArguments]:
    return create_model("ToolArguments", __base__=_ToolArguments, request=request_type)


async def invoke_tool(
    spec: ToolSpec,
    state: MCPServerState,
    request: object,
    *,
    passthrough: tuple[type[Exception], ...] = (),
) -> CallToolResult:
    """Run one tool and render its result as the Kitaru MCP server does.

    `spec.run` runs through `state.execute`, so the state's settings bound its
    time and concurrency. Its data is redacted, unless it returns a
    `ToolSuccessPayload` with `redact=False`, and wrapped in the tool's result
    envelope; warnings, links, and text are redacted either way. A failure
    becomes an error envelope, and its message is never logged, since a
    backend's message can echo a secret in a shape no redaction pattern knows:
    the log has the failure's type, or, for a result that fails validation, the
    locations of the invalid fields.

    Args:
        spec: The tool.
        state: Server state the tool runs with.
        request: The validated request, an instance of `spec.request_type`.
        passthrough: Exception types raised to the caller instead of being
            returned as an error envelope.

    Returns:
        The tool's structured result and its text.
    """
    text: str | None = None
    redacting = True
    try:
        data = await state.execute(lambda: spec.run(state, request))
        if isinstance(data, ToolSuccessPayload):
            redacting = data.redact
            envelope = success_result(
                spec.result_type,
                to_json_data(data.data),
                warnings=data.warnings,
                links=data.links,
            )
            text = data.text
        else:
            envelope = success_result(spec.result_type, to_json_data(data))
    except passthrough:
        raise
    # Handlers marshal their own request payloads and raise `MCPToolError` when a
    # payload is invalid, so a `ValidationError` here comes from the remote
    # response or from the result envelope.
    except ValidationError as error:
        # Log only locations: error inputs can carry unredacted response data.
        logger.debug(
            "Tool result failed output validation: %s",
            [detail["loc"] for detail in error.errors(include_url=False)],
        )
        envelope = error_result(spec.result_type, MCPOutputValidationError(error))
    except Exception as error:
        logger.debug("Tool handler raised %s", type(error).__name__)
        envelope = error_result(spec.result_type, error)
    return protocol_result(envelope, text, mask_credentials=redacting)


def _describe(text: str) -> str:
    return inspect.cleandoc(text)


def _annotations(
    *, read_only: bool, destructive: bool, idempotent: bool
) -> ToolAnnotations:
    return ToolAnnotations(
        read_only_hint=read_only,
        destructive_hint=destructive,
        idempotent_hint=idempotent,
        open_world_hint=True,
    )


_APP_ONLY_CALIBRATION_TOOLS = frozenset(
    {"kitaru_calibration_data", "kitaru_calibration_view_write"}
)


def _get_tool_function(spec: ToolSpec) -> Callable[..., Awaitable[CallToolResult]]:
    """Build the MCP tool function that runs `spec` with the server's state."""

    async def call_tool(request: object, context: Context) -> CallToolResult:
        # Enforce the app-only boundary server-side for calibration tools: hosts
        # that did not negotiate MCP Apps must never let the model read held-out
        # Test results or self-confirm agent proposals.
        if (
            spec.name in _APP_ONLY_CALIBRATION_TOOLS
            and context.request_context.session is not None
            and not client_supports_apps(context)
        ):
            return protocol_result(
                error_result(
                    spec.result_type,
                    MCPToolError(
                        "permission_denied",
                        f"{spec.name} is only available inside the interactive "
                        "Kitaru MCP App view.",
                        recovery="Open kitaru_calibration_view in an MCP "
                        "Apps-enabled host.",
                    ),
                )
            )
        # A stateless request can leave the client's capabilities out.
        if (
            spec.needs_apps
            and context.client_capabilities is not None
            and not client_supports_apps(context)
        ):
            refusal = MCPToolError("unsupported", "Only a Kitaru view can call this.")
            return protocol_result(error_result(spec.result_type, refusal))
        state = cast(MCPServerState, context.request_context.lifespan_context)
        return await invoke_tool(spec, state, request)

    # The MCP SDK builds the tool's schemas from the signature and finds the
    # context argument through the annotations.
    kind = inspect.Parameter.POSITIONAL_OR_KEYWORD
    parameters = [
        inspect.Parameter("request", kind, annotation=spec.request_type),
        inspect.Parameter("context", kind, annotation=Context),
    ]
    call_tool.__signature__ = inspect.Signature(  # ty: ignore[missing-attribute]
        parameters, return_annotation=spec.result_type
    )
    call_tool.__annotations__ = {
        "request": spec.request_type,
        "context": Context,
        "return": spec.result_type,
    }
    # The SDK names the input schema after the function.
    call_tool.__name__ = f"{spec.name.removeprefix('kitaru_')}_tool"
    return call_tool


TOOL_SPECS = (
    ToolSpec(
        name="kitaru_registry_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Read registry parents, versions, tags, and workers with bounded "
            "operations."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=RegistryReadRequest,
        result_type=RegistryReadResult,
        run=handle_registry_read,
    ),
    ToolSpec(
        name="kitaru_activity_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Read Kitaru sessions, runs, jobs, and bounded child pages.

        To read whole sessions as text rather than node pages, use
        `kitaru_session_read`.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ActivityReadRequest,
        result_type=ActivityReadResult,
        run=handle_activity_read,
    ),
    ToolSpec(
        name="kitaru_session_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Read whole sessions as compact transcripts, one node per line.

        Prefer this over paging `kitaru_activity_read` session nodes with payloads.

        Each model call shows only its new text, tool calls show short arguments and
        results, errors are never cut, and every cut ends in `[+N chars]`. Step
        numbers are node positions; pass `node` with `full` to read one node whole.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=SessionReadRequest,
        result_type=SessionReadResult,
        run=handle_session_read,
    ),
    ToolSpec(
        name="kitaru_review_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Read investigations, annotations, insights, and investigation sessions."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ReviewReadRequest,
        result_type=ReviewReadResult,
        run=handle_review_read,
    ),
    ToolSpec(
        name="kitaru_connection_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description="Read provider connections without their secret values.",
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ConnectionReadRequest,
        result_type=ConnectionReadResult,
        run=handle_connection_read,
    ),
    ToolSpec(
        name="kitaru_docs_search",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Search bundled Kitaru guides; return short excerpts and published "
            "source URLs."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=DocsSearchRequest,
        result_type=DocsSearchResult,
        run=handle_docs_search,
        needs_server=False,
    ),
    ToolSpec(
        name="kitaru_feedback_draft",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Draft a GitHub issue about a Kitaru bug, tool, or stale skill; send nothing.

        Use this when a Kitaru tool fails, returns something surprising, its
        description misled you, or a Kitaru skill disagrees with the installed CLI
        or MCP schema. Pass `target="skills"` for Kitaru agent skills
        (`zenml-io/kitaru-skills`); leave `"kitaru"` for Kitaru itself. Nothing is
        sent: show the user the drafted text and `issue_url` so they can review
        the prefilled issue and submit it themselves. Describe the tool or skill,
        arguments, and result; leave out session content the user has not agreed
        to share.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=FeedbackDraftRequest,
        result_type=FeedbackDraftResult,
        run=handle_feedback_draft,
        needs_server=False,
    ),
    ToolSpec(
        name="kitaru_failure_matrix",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Show where sessions first go wrong as an interactive transition matrix.

        Rows are the last step that went right and columns the first step that went
        wrong, counted over the sessions `filter` selects (for example an agent_id or
        cohort_version_id). Pass `compare_filter`, such as a replay's
        experiment_run_id, to compare two groups. A reviewer places a failure that
        raised no error by annotating the failing node with the value
        `{"first_failure": true, "note": "..."}`.

        The result's snapshot_id lets a cell drill into exactly these sessions; it
        is null on a server that keeps no matrix in memory.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=FailureMatrixRequest,
        result_type=FailureMatrixResult,
        run=handle_failure_matrix,
        meta=ui_meta(FAILURE_MATRIX_URI),
    ),
    ToolSpec(
        name="kitaru_failure_matrix_cell",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        List the sessions and repeated notes behind one transition matrix cell.

        On a server that keeps no matrix in memory, the matrix has no snapshot_id
        and the cell reads the sessions again.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=FailureCellRequest,
        result_type=FailureCellResult,
        run=handle_failure_cell,
        # Only the matrix view calls this; hosts keep it out of the model's tools.
        meta=ui_meta(FAILURE_MATRIX_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_session_view",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Open one session in an interactive trace viewer where a reviewer annotates it.

        Pass `session_id`, or `investigation_id` with `position` to review an
        investigation's sessions with its questions and verdicts. `viewer` picks the
        page: `default`, or a named custom viewer if this server enables custom
        viewers. The result names the session; the viewer page reads its payloads
        itself. Notes, answers, and verdicts the reviewer saves in the viewer go to
        Kitaru; read them back with `kitaru_review_read`.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=SessionViewRequest,
        result_type=SessionViewResult,
        run=handle_session_view,
        meta=ui_meta(SESSION_VIEWER_URI),
    ),
    ToolSpec(
        name="kitaru_viewer_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Read a session for a viewer page, a viewer's HTML, or more of its nodes."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ViewerReadRequest,
        result_type=ViewerReadResult,
        run=handle_viewer_read,
        # Only viewer pages call this and `kitaru_viewer_write`; hosts keep them
        # out of the model's tools so a saved note is one the reviewer wrote in
        # the page.
        meta=ui_meta(SESSION_VIEWER_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_experiment_view",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Show an experiment run's evaluation results as an interactive view.

        For each evaluation the run pinned, the result compares the recorded
        baseline sessions with the result sessions the replays produced: mean or
        pass rate on each side and the change. Pass `experiment_id` (id or name)
        for an experiment's newest run, `experiment_run_id` for one run, or
        nothing for the newest run anywhere. Pass `compare_run_id`, another run
        of the same experiment, to measure the opened run against it over the
        recordings both replayed.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ExperimentViewRequest,
        result_type=ExperimentViewResult,
        run=handle_experiment_view,
        meta=ui_meta(EXPERIMENT_VIEW_URI),
    ),
    ToolSpec(
        name="kitaru_experiment_data",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Read experiments, a run, or one replay's sessions and evaluations "
            "for the experiment view."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=ExperimentDataRequest,
        result_type=ExperimentDataResult,
        run=handle_experiment_data,
        # Only the experiment view calls this; hosts keep it out of the model's
        # tools.
        meta=ui_meta(EXPERIMENT_VIEW_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_calibration_view",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Open an evaluator's interactive calibration workbench.

        Shows version history, agreement with Wilson confidence intervals,
        what calibration needs next, disagreements grouped by root cause,
        session transcripts, and human review/labeling controls. Pass
        `evaluator_id` (id or name), optional `version`, and optional `tab`.
        Held-out Test-set agreement and labels stay inside the interactive view.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=CalibrationViewRequest,
        result_type=CalibrationViewResult,
        run=handle_calibration_view,
        meta=ui_meta(CALIBRATION_VIEW_URI),
    ),
    ToolSpec(
        name="kitaru_calibration_data",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=(
            "Read evaluators, calibration metrics, session transcripts, and "
            "version code diffs for the calibration workbench."
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=CalibrationDataRequest,
        result_type=CalibrationDataResult,
        run=handle_calibration_data,
        # Only the calibration workbench calls this; hosts keep it out of the
        # model's tools so held-out Test-set data never enters model context.
        meta=ui_meta(CALIBRATION_VIEW_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_calibration_window",
        minimum_mode=CapabilityMode.READ_ONLY,
        description=_describe(
            """
        Open an evaluator in Kitaru's own page, where the person calibrates it.

        They label sessions, confirm labels you proposed, read where the evaluator
        disagrees with the labels, and keep or use a new version. Set `calibrate`
        to open the calibration steps right away. The page saves to Kitaru and can
        send you a message asking for labels or a new version; read the state back
        with `kitaru_registry_read`.
        """
        ),
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=CalibrationWindowRequest,
        result_type=CalibrationWindowResult,
        run=handle_calibration_window,
        meta=ui_meta(CALIBRATION_WINDOW_URI),
    ),
    ToolSpec(
        name="kitaru_calibration_read",
        minimum_mode=CapabilityMode.READ_ONLY,
        description="Pass one read of the calibration page to Kitaru.",
        annotations=_annotations(read_only=True, destructive=False, idempotent=True),
        request_type=CalibrationPageRead,
        result_type=CalibrationPageResult,
        run=handle_calibration_read,
        # Only the page calls this and `kitaru_calibration_write`: they show the
        # Test labels agents must not see, and save labels as the person's.
        meta=ui_meta(CALIBRATION_WINDOW_URI, visibility=["app"]),
        needs_apps=True,
    ),
    ToolSpec(
        name="kitaru_cohorts_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Create or update cohorts and cohort versions by exact identifiers."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=CohortsManageRequest,
        result_type=CohortsManageResult,
        run=handle_cohorts_manage,
    ),
    ToolSpec(
        name="kitaru_experiments_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description="Create or update experiments with exact evaluator versions.",
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=ExperimentsManageRequest,
        result_type=ExperimentsManageResult,
        run=handle_experiments_manage,
    ),
    ToolSpec(
        name="kitaru_session_import",
        minimum_mode=CapabilityMode.STANDARD,
        description="Import sessions from one existing blob and return the queued job.",
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=SessionImportRequest,
        result_type=SessionImportResult,
        run=handle_session_import,
    ),
    ToolSpec(
        name="kitaru_review_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Create or update investigations, annotations, insights, tags, and tag "
            "links."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=ReviewManageRequest,
        result_type=ReviewManageResult,
        run=handle_review_manage,
    ),
    ToolSpec(
        name="kitaru_workflow_start",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Start an evaluation batch, an analysis, or an experiment run; return "
            "at once."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=WorkflowStartRequest,
        result_type=WorkflowStartResult,
        run=handle_workflow_start,
    ),
    ToolSpec(
        name="kitaru_evaluators_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Create or update evaluator parents and blob- or package-backed "
            "versions; write drafts and accept or reject versions; group "
            "calibration disagreements by root cause and record draft changes."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=EvaluatorsManageRequest,
        result_type=EvaluatorsManageResult,
        run=handle_evaluators_manage,
    ),
    ToolSpec(
        name="kitaru_analyzers_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Create or update analyzer parents and blob- or package-backed versions."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=AnalyzersManageRequest,
        result_type=AnalyzersManageResult,
        run=handle_analyzers_manage,
    ),
    ToolSpec(
        name="kitaru_connections_manage",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Create or update provider connections and select provider defaults."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=ConnectionsManageRequest,
        result_type=ConnectionsManageResult,
        run=handle_connections_manage,
    ),
    ToolSpec(
        name="kitaru_viewer_write",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Save a reviewer's note, investigation answer, edit, or session verdict."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=ViewerWriteRequest,
        result_type=ViewerWriteResult,
        run=handle_viewer_write,
        meta=ui_meta(SESSION_VIEWER_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_calibration_view_write",
        minimum_mode=CapabilityMode.STANDARD,
        description=(
            "Save a reviewer's calibration confirmation, human label, label "
            "deletion, version decision, calibration run, or auto-calibrate "
            "control from the calibration workbench."
        ),
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=CalibrationWriteRequest,
        result_type=CalibrationWriteResult,
        run=handle_calibration_view_write,
        # Human-driven mutations triggered only by explicit UI clicks in the
        # calibration workbench; hosts keep this out of the model's tools.
        meta=ui_meta(CALIBRATION_VIEW_URI, visibility=["app"]),
    ),
    ToolSpec(
        name="kitaru_calibration_write",
        minimum_mode=CapabilityMode.STANDARD,
        description="Pass one change made in the calibration page to Kitaru.",
        annotations=_annotations(read_only=False, destructive=False, idempotent=False),
        request_type=CalibrationPageWrite,
        result_type=CalibrationPageResult,
        run=handle_calibration_write,
        meta=ui_meta(CALIBRATION_WINDOW_URI, visibility=["app"]),
        needs_apps=True,
    ),
    ToolSpec(
        name="kitaru_workflow_cancel",
        minimum_mode=CapabilityMode.DESTRUCTIVE,
        description="Request cancellation of one exact job or experiment run.",
        annotations=_annotations(read_only=False, destructive=True, idempotent=False),
        request_type=WorkflowCancelRequest,
        result_type=WorkflowCancelResult,
        run=handle_workflow_cancel,
    ),
    ToolSpec(
        name="kitaru_delete",
        minimum_mode=CapabilityMode.DESTRUCTIVE,
        description="Delete one exact allowlisted resource or tag link.",
        annotations=_annotations(read_only=False, destructive=True, idempotent=False),
        request_type=DeleteRequest,
        result_type=DeleteResult,
        run=handle_delete,
    ),
)


def get_tool_specs(mode: CapabilityMode) -> tuple[ToolSpec, ...]:
    """Return only tools permitted by the selected mode before discovery."""
    return tuple(spec for spec in TOOL_SPECS if spec.minimum_mode.rank <= mode.rank)


def build_tools(mode: CapabilityMode) -> list[Tool]:
    """Build the public tools the mode permits, through SDK v2 public APIs.

    Their argument errors never show the refused input, which can be a secret
    the caller sent; each still names its field.
    """
    tools = []
    for spec in get_tool_specs(mode):
        tool = Tool.from_function(
            _get_tool_function(spec),
            name=spec.name,
            description=spec.description,
            annotations=spec.annotations,
            structured_output=True,
            meta=spec.meta,
        )
        # The SDK validates arguments, and renders their errors, with the
        # arguments model it builds for the tool; no public API configures that
        # model, so the setting `ToolSpec.validate_request` uses goes on it here.
        model = tool.fn_metadata.arg_model
        model.model_config = ConfigDict(**{**model.model_config, **_HIDDEN_INPUT})
        model.model_rebuild(force=True)
        tools.append(tool)
    return tools


def register_tools(server: MCPServer[Any], mode: CapabilityMode) -> None:
    """Add the public tools the mode permits to an existing server.

    Deprecated: tools added this way show refused inputs in their argument
    errors. Create the server with `MCPServer(tools=build_tools(mode))`.
    """
    warnings.warn(
        "register_tools is deprecated; create the server with "
        "MCPServer(tools=build_tools(mode)), whose tools hide refused inputs.",
        DeprecationWarning,
        stacklevel=2,
    )
    for spec in get_tool_specs(mode):
        server.add_tool(
            _get_tool_function(spec),
            name=spec.name,
            description=spec.description,
            annotations=spec.annotations,
            structured_output=True,
            meta=spec.meta,
        )
