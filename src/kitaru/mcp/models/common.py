#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shared strict MCP request and result models."""

import uuid
from typing import Generic, Literal, TypeVar

from packaging.requirements import InvalidRequirement, Requirement
from pydantic import BaseModel, ConfigDict, Field, model_validator

from kitaru.api_models.v1.agent import AgentResponse
from kitaru.api_models.v1.agent_version import AgentVersionResponse
from kitaru.api_models.v1.analyzer import AnalyzerResponse, AnalyzerVersionResponse
from kitaru.api_models.v1.annotation import AnnotationResponse
from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.cohort import CohortResponse
from kitaru.api_models.v1.cohort_version import CohortVersionResponse
from kitaru.api_models.v1.connection import ConnectionResponse
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.evaluator import EvaluatorResponse, EvaluatorVersionResponse
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.experiment_run import ExperimentRunResponse
from kitaru.api_models.v1.importer import ImporterResponse, ImporterVersionResponse
from kitaru.api_models.v1.imports import ImportResponse
from kitaru.api_models.v1.insight import InsightResponse
from kitaru.api_models.v1.investigation import (
    InvestigationResponse,
    InvestigationSessionResponse,
)
from kitaru.api_models.v1.job import JobResponse
from kitaru.api_models.v1.plugin import (
    AnalyzerConfig,
    PluginSource,
    ScriptPluginSource,
)
from kitaru.api_models.v1.replay import BaselineEvaluationMode, ReplayResponse
from kitaru.api_models.v1.session import SessionDetailResponse, SessionResponse
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.api_models.v1.tag import TagLinkResponse, TagResourceType, TagResponse
from kitaru.api_models.v1.task import TaskResponse
from kitaru.api_models.v1.worker import WorkerResponse


class MCPModel(BaseModel):
    """Strict base for every MCP-owned model."""

    model_config = ConfigDict(extra="forbid", protected_namespaces=())


def validate_sparse_update(
    model: BaseModel,
    *,
    resource_label: str,
    clearable: tuple[str, ...] = (),
    non_nullable: tuple[str, ...] = (),
) -> None:
    """Validate clearable, non-nullable, and non-empty fields on a sparse update.

    Args:
        model: Update model instance being validated.
        resource_label: Resource name used in the empty-update error message.
        clearable: Field names paired with ``clear_<field>`` boolean flags.
        non_nullable: Field names that cannot be explicitly set to ``None``.

    Raises:
        ValueError: A field is null without its clear flag, both set and
            cleared, explicitly null despite being non-nullable, or no field
            changed.
    """
    for field in clearable:
        value = getattr(model, field)
        clear = bool(getattr(model, f"clear_{field}"))
        if field in model.model_fields_set and value is None and not clear:
            raise ValueError(f"{field} cannot be null without clear_{field}")
        if value is not None and clear:
            raise ValueError(f"{field} and clear_{field} conflict")
    for field in non_nullable:
        if field in model.model_fields_set and getattr(model, field) is None:
            raise ValueError(f"{field} cannot be null")
    changed_fields = set(clearable) | set(non_nullable)
    if not (changed_fields & model.model_fields_set) and not any(
        bool(getattr(model, f"clear_{field}")) for field in clearable
    ):
        raise ValueError(f"{resource_label} update must change at least one field")


def validate_display_version_update(
    display_version: str | None, clear_display_version: bool
) -> None:
    """Validate that exactly one of display_version or clear_display_version is set.

    Args:
        display_version: Replacement display version string, if provided.
        clear_display_version: Whether to clear the existing display version.

    Raises:
        ValueError: Both or neither of display_version and clear_display_version
            were set.
    """
    if (display_version is None) == (not clear_display_version):
        raise ValueError(
            "exactly one of display_version or clear_display_version is required"
        )


def validate_plugin_source(value: PluginSource) -> PluginSource:
    """Validate that a package plugin source uses one exact PEP 508 ``==`` pin.

    Args:
        value: Script or package plugin source.

    Raises:
        ValueError: A package requirement exceeds 255 characters, is not valid
            PEP 508, or is not pinned with one exact ``==`` version specifier.

    Returns:
        Validated plugin source.
    """
    if isinstance(value, ScriptPluginSource):
        return value
    if len(value.requirement) > 255:
        raise ValueError("package requirement must be at most 255 characters")
    try:
        parsed = Requirement(value.requirement)
    except InvalidRequirement as error:
        raise ValueError("package requirement must be valid PEP 508") from error
    specifiers = list(parsed.specifier)
    pinned = (
        parsed.url is None
        and parsed.marker is None
        and len(specifiers) == 1
        and specifiers[0].operator == "=="
        and "*" not in specifiers[0].version
    )
    if not pinned:
        raise ValueError(
            "package requirement must be exactly pinned with one == version"
        )
    return value


IDEMPOTENCY_KEY_DESCRIPTION = (
    "Pass a fresh unique string per logical request. Reuse it only when "
    "retrying this exact call after a lost or failed response, so the retry "
    "returns the original result instead of acting twice."
)


class PageOptions(MCPModel):
    """Bounded one-page request options."""

    cursor: str | None = None
    size: int = Field(default=20, ge=1, le=100)
    sort: str = Field(default="created:desc", pattern=r"^[a-z][a-z0-9_]*:(asc|desc)$")


class PageMetadata(MCPModel):
    """Opaque one-page cursor metadata."""

    size: int
    next_cursor: str | None
    has_more: bool


PageItemT = TypeVar("PageItemT", bound=BaseModel)


class PageData(MCPModel, Generic[PageItemT]):
    """Canonical bounded page result."""

    items: list[PageItemT]
    page: PageMetadata


class ToolError(MCPModel):
    """Stable, bounded error returned by a tool handler."""

    code: str
    message: str
    retryable: bool = False
    details: dict[str, JsonValue] | None = None
    recovery: str | None = None


class ToolResult(MCPModel):
    """Versioned result envelope shared by all public tools."""

    schema_version: Literal["1"] = "1"
    ok: bool
    data: JsonValue | None = None
    warnings: list[str] = Field(default_factory=list)
    error: ToolError | None = None


class ToolSuccessPayload(MCPModel):
    """Handler data plus success metadata for the public result envelope."""

    data: object
    warnings: list[str] = Field(default_factory=list)
    links: dict[str, str] = Field(default_factory=dict)
    text: str | None = Field(
        default=None,
        description="Plain-language summary sent as the text result instead of "
        "the JSON envelope; the structured result keeps the full data.",
    )
    redact: bool = Field(
        default=True,
        description="Mask credential-shaped strings in `data`. Off only for data "
        "that comes from the user's own files rather than from Kitaru; warnings, "
        "links, and text are masked either way.",
    )


RegistryItem = (
    CohortResponse
    | ExperimentResponse
    | ImporterResponse
    | EvaluatorResponse
    | AnalyzerResponse
    | AgentVersionResponse
    | CohortVersionResponse
    | ImporterVersionResponse
    | EvaluatorVersionResponse
    | AnalyzerVersionResponse
    | AgentResponse
    | TagResponse
    | WorkerResponse
)


class RegistryReadResult(ToolResult):
    """Registry read result with domain-typed data."""

    data: RegistryItem | PageData[RegistryItem] | None = None


# Keep job activity output fully typed without repeating the API model's verbose
# field descriptions in the discovery schema. The literal mirrors JobKind while
# avoiding a separate enum definition in this already budget-constrained union.
class _MCPJob(JobResponse):
    # Paginated SDK reads contain JobResponse instances, not dictionaries.
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    kind: Literal["session_run", "import", "evaluation", "replay"]  # ty: ignore[incompatible-attribute-override]


ActivityItem = (
    SessionDetailResponse
    | SessionResponse
    | ReplayResponse
    | ImportResponse
    | EvaluationResponse
    | ExperimentRunResponse
    | SessionNodeResponse
    | TaskResponse
    | _MCPJob
)


class ActivityPageData(PageData[ActivityItem]):
    """Bounded page of activity records."""

    # Accept generic PageData instances as well as dictionaries.
    model_config = ConfigDict(from_attributes=True)


class ActivityReadResult(ToolResult):
    """Typed activity read result."""

    data: ActivityItem | ActivityPageData | None = None
    links: dict[Literal["inspect"], str] = Field(default_factory=dict)


ReviewItem = (
    InvestigationResponse
    | InvestigationSessionResponse
    | AnnotationResponse
    | InsightResponse
)


class ReviewReadResult(ToolResult):
    """Typed investigation, annotation, and insight read result."""

    data: ReviewItem | PageData[ReviewItem] | None = None
    links: dict[Literal["review"], str] = Field(default_factory=dict)


class ReviewManageResult(ToolResult):
    """Typed investigation, annotation, and insight management result."""

    data: ReviewItem | TagResponse | TagLinkResponse | list[InsightResponse] | None = (
        None
    )
    links: dict[Literal["review"], str] = Field(default_factory=dict)


class ConnectionReadResult(ToolResult):
    """Typed connection read result."""

    data: ConnectionResponse | PageData[ConnectionResponse] | None = None


class ConnectionsManageResult(ToolResult):
    """Connection management result."""

    data: ConnectionResponse | None = None


class CohortsManageResult(ToolResult):
    """Cohort management result."""

    data: CohortResponse | CohortVersionResponse | None = None


class ExperimentsManageResult(ToolResult):
    """Experiment management result."""

    data: ExperimentResponse | None = None


class EvaluatorsManageResult(ToolResult):
    """Evaluator parent or version management result."""

    data: EvaluatorResponse | EvaluatorVersionResponse | None = None


class AnalyzersManageResult(ToolResult):
    """Analyzer parent or version management result."""

    data: AnalyzerResponse | AnalyzerVersionResponse | None = None


class SessionImportReceipt(MCPModel):
    """Receipt for a blob-backed or provider-API import workflow."""

    operation: Literal["session_import"]
    idempotency: Literal["domain-deduplicated-only"]
    blob_id: uuid.UUID | None = None
    query: dict[str, JsonValue] | None = None
    importer_id: uuid.UUID
    importer_version_id: uuid.UUID
    agent_id: uuid.UUID
    agent_version_id: uuid.UUID
    import_id: uuid.UUID
    result: JobResponse

    @model_validator(mode="after")
    def _validate_source(self) -> "SessionImportReceipt":
        if (self.blob_id is None) == (self.query is None):
            raise ValueError("exactly one of blob_id or query must be set")
        return self


class SessionImportResult(ToolResult):
    """Session import result with an authoritative typed receipt."""

    data: SessionImportReceipt | None = None


class EvaluationSelectionReceipt(MCPModel):
    """Resolved evaluator identity used by an evaluation batch."""

    evaluator_id: uuid.UUID
    evaluator_version_id: uuid.UUID
    version: int


class EvaluationStartReceipt(MCPModel):
    """Immediate receipt for a queued evaluation batch."""

    operation: Literal["evaluation"]
    input_session_ids: list[uuid.UUID]
    evaluators: list[EvaluationSelectionReceipt]
    result: JobResponse


class AnalysisStartReceipt(MCPModel):
    """Immediate receipt for a queued analysis job."""

    operation: Literal["analysis"]
    agent_id: uuid.UUID
    filter: dict[str, JsonValue] | None
    analyzers: list[AnalyzerConfig]
    result: JobResponse


class ExperimentRunStartReceipt(MCPModel):
    """Immediate receipt for a started experiment run."""

    operation: Literal["experiment_run"]
    experiment_id: uuid.UUID
    cohort_version_id: uuid.UUID
    agent_version_id: uuid.UUID
    baseline_evaluation_mode: BaselineEvaluationMode
    result: ExperimentRunResponse


class WorkflowStartResult(ToolResult):
    """Workflow start result with an authoritative typed receipt."""

    data: (
        EvaluationStartReceipt | AnalysisStartReceipt | ExperimentRunStartReceipt | None
    ) = None


class WorkflowCancellationReceipt(MCPModel):
    """Authoritative cancellation response."""

    operation: Literal["job", "experiment_run"]
    id: uuid.UUID
    cancellation_requested: Literal[True]
    result: ExperimentRunResponse | JobResponse


class WorkflowCancelResult(ToolResult):
    """Workflow cancellation result."""

    data: WorkflowCancellationReceipt | None = None


DeleteKind = Literal[
    "cohort",
    "cohort_version",
    "connection",
    "experiment",
    "experiment_run",
    "insight",
    "investigation",
    "annotation",
    "evaluator",
    "tag",
]


class DeleteReceipt(MCPModel):
    """Receipt for one exact allowlisted deletion."""

    kind: DeleteKind
    id: uuid.UUID
    deleted: Literal[True]


class TagLinkDeleteReceipt(MCPModel):
    """Receipt for deleting one exact tag-to-resource link."""

    kind: Literal["tag_link"]
    tag_id: uuid.UUID
    resource_type: TagResourceType
    resource_id: uuid.UUID
    deleted: Literal[True]


class DeleteResult(ToolResult):
    """Allowlisted deletion result."""

    data: DeleteReceipt | TagLinkDeleteReceipt | None = None
