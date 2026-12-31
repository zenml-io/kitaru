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
"""Task lifecycle, claim, and spec API models."""

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import Field

from kitaru.api_models.v1.base import (
    JsonValue,
    PlainSerializedSecretStr,
    RequestModel,
    ResponseModel,
    TimestampedResponseModel,
)
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.hook import TaskHook
from kitaru.api_models.v1.import_preflight import (
    ImportPreflightBudget,
)
from kitaru.api_models.v1.imports import ImportQuery

# Label naming the provider whose credentials the claiming worker must hold.
REQUIRES_CREDENTIALS_LABEL = "kitaru/requires-credentials"


class TaskKind(StrEnum):
    """Kind of work a task runs."""

    AGENT = "agent"
    EVALUATOR = "evaluator"
    IMPORTER = "importer"
    ANALYZER = "analyzer"
    IMPORT_PREFLIGHT = "import_preflight"


class TaskWaitReason(StrEnum):
    """Why no live worker covers a pending task."""

    NO_LIVE_WORKERS = "no_live_workers"
    CLAIM_MISMATCH = "claim_mismatch"
    JOB_MISMATCH = "job_mismatch"
    SELECTOR_MISMATCH = "selector_mismatch"
    CREDENTIAL_MISMATCH = "credential_mismatch"


class TaskDiagnosticResponse(ResponseModel):
    """Pending tasks sharing worker requirements and coverage."""

    kind: TaskKind = Field(description="Task kind.")
    agent_version_id: uuid.UUID | None = Field(
        default=None, description="Required agent version."
    )
    labels: dict[str, str] = Field(description="Required task labels.")
    reasons: list[TaskWaitReason] = Field(
        description="Coverage mismatches; empty when a compatible worker exists."
    )
    task_count: int = Field(description="Pending tasks in this group.")
    task_ids: list[uuid.UUID] = Field(description="Up to three example task ids.")
    job_ids: list[uuid.UUID] = Field(description="Up to three example job ids.")


class TaskDiagnosticsResponse(ResponseModel):
    """Heartbeat-based coverage snapshot of pending work."""

    live_worker_count: int = Field(description="Workers with recent heartbeats.")
    pending_task_count: int = Field(description="Pending tasks examined.")
    groups: list[TaskDiagnosticResponse] = Field(
        description="Up to 100 groups of pending work."
    )
    truncated: bool = Field(description="Whether additional groups were omitted.")


class TaskOnFailure(StrEnum):
    """What a task's hard failure does to the rest of its job."""

    ABORT = "abort"
    CONTINUE = "continue"
    IGNORE = "ignore"


class TaskStatus(StrEnum):
    """Task status."""

    PENDING = "pending"
    CLAIMED = "claimed"
    RUNNING = "running"
    COMPLETED = "completed"
    SKIPPED = "skipped"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELED = "canceled"
    ABANDONED = "abandoned"


class TaskResponse(TimestampedResponseModel):
    """Task response."""

    id: uuid.UUID = Field(description="Task id.")
    job_id: uuid.UUID = Field(description="Owning job.")
    kind: TaskKind = Field(description="Kind of work the task runs.")
    status: TaskStatus = Field(description="Task status.")
    on_failure: TaskOnFailure = Field(
        description="Effect of a hard failure on the job."
    )
    attempt: int = Field(description="Current attempt number.")
    labels: dict[str, str] = Field(
        description="Labels matched by worker scope selectors."
    )
    agent_version_id: uuid.UUID | None = Field(
        default=None, description="Agent version run by an agent task."
    )
    plugin_version_id: uuid.UUID | None = Field(
        default=None,
        description="Plugin version run by an evaluator, analyzer, or import "
        "preflight task.",
    )
    input_session_id: uuid.UUID | None = Field(
        default=None, description="Input session for an evaluator task."
    )
    import_id: uuid.UUID | None = Field(
        default=None,
        description="Import run by an importer task or analyzed by an analysis task.",
    )
    agent_id: uuid.UUID | None = Field(
        default=None, description="Agent for an analysis or import preflight task."
    )
    worker_id: uuid.UUID | None = Field(
        default=None, description="Worker that claimed the task."
    )
    claimed_at: datetime | None = Field(
        default=None, description="Time the task was claimed."
    )
    heartbeat_at: datetime | None = Field(
        default=None, description="Time of the worker's last heartbeat."
    )
    cancel_requested_at: datetime | None = Field(
        default=None, description="Time cancellation was requested."
    )
    started_at: datetime | None = Field(
        default=None, description="Time execution started."
    )
    ended_at: datetime | None = Field(default=None, description="Time execution ended.")
    error: str | None = Field(default=None, description="Error from a failed task.")
    result: JsonValue = Field(
        description="Task result, diagnostic output on a non-completed task."
    )


class TaskUpdateRequest(RequestModel):
    """Task update request."""

    status: TaskStatus | None = Field(default=None, description="New task status.")
    error: str | None = Field(default=None, description="New error.")
    result: JsonValue | None = Field(
        default=None,
        description=(
            "New task result, or the partial result of a running import when "
            "status is omitted."
        ),
    )


class TaskListParams(FilterableListParams):
    """Task list params."""


class TaskClaimRequest(RequestModel):
    """Task claim request."""

    max_tasks: int = Field(
        ge=1, le=100, description="Maximum number of tasks to claim."
    )


class TaskRunSpec(ResponseModel):
    """Task run spec."""

    command: str = Field(description="Shell command to run.")
    working_dir: str | None = Field(default=None, description="Working directory.")
    env: dict[str, str] = Field(description="Process environment from the run spec.")


class ScriptPluginSpec(ResponseModel):
    """Script plugin spec."""

    type: Literal["script"] = Field(default="script")
    entrypoint: str = Field(description="Attribute in the file.")
    blob_id: uuid.UUID = Field(description="Blob holding the script.")
    sha256: str = Field(description="Blob content hash.")


class PackagePluginSpec(ResponseModel):
    """Package plugin spec."""

    type: Literal["package"] = Field(default="package")
    entrypoint: str = Field(description="Module and attribute, as module:attribute.")
    requirement: str = Field(description="Pinned PEP 508 requirement.")


PluginSpec = Annotated[
    ScriptPluginSpec | PackagePluginSpec, Field(discriminator="type")
]


class BlobImportSourceSpec(ResponseModel):
    """Blob import source spec."""

    type: Literal["blob"] = Field(default="blob")
    blob_id: uuid.UUID = Field(description="Blob holding the payload.")
    sha256: str = Field(description="Blob content hash.")


class ApiImportSourceSpec(ResponseModel):
    """API import source spec."""

    type: Literal["api"] = Field(default="api")
    query: ImportQuery = Field(
        description="Importer-defined selection of what to fetch."
    )


ImportSourceSpec = Annotated[
    BlobImportSourceSpec | ApiImportSourceSpec, Field(discriminator="type")
]


class AgentTaskDetails(ResponseModel):
    """Agent task details."""

    kind: Literal["agent"] = Field(default="agent")
    inputs: JsonValue = Field(description="Inputs passed to the agent's command.")
    replay_id: uuid.UUID | None = Field(
        default=None, description="Replay the task runs for."
    )


class EvaluationBaselineContext(ResponseModel):
    """Baseline identity and case metadata for evaluating a replay result."""

    session_id: uuid.UUID = Field(description="Baseline session.")
    metadata: dict[str, JsonValue] = Field(description="Baseline session metadata.")


class EvaluationTaskDetails(ResponseModel):
    """Evaluation task details."""

    kind: Literal["evaluator"] = Field(default="evaluator")
    evaluator_name: str = Field(description="Name the evaluator emits results under.")
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the evaluator."
    )
    plugin: PluginSpec = Field(description="Evaluator plugin to load.")
    input_session_id: uuid.UUID = Field(description="Session being scored.")
    baseline: EvaluationBaselineContext | None = Field(
        default=None,
        description="Baseline metadata when the scored session is a replay result.",
    )


class ImportTaskDetails(ResponseModel):
    """Import task details."""

    kind: Literal["importer"] = Field(default="importer")
    plugin: PluginSpec = Field(description="Importer plugin to load.")
    source: ImportSourceSpec = Field(description="Where the payload comes from.")
    provider: str | None = Field(
        default=None, description="Source system named on the import."
    )
    agent_id: uuid.UUID = Field(
        description="Agent imported sessions are created under."
    )
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the importer."
    )
    max_sessions: int | None = Field(
        default=None,
        description="Maximum number of sessions created by the import.",
    )


class ImportPreflightTaskDetails(ResponseModel):
    """Import preflight task details."""

    kind: Literal["import_preflight"] = Field(default="import_preflight")
    plugin: PluginSpec = Field(description="Importer plugin to load.")
    provider: str | None = Field(
        default=None, description="Source system the importer reads."
    )
    query: ImportQuery = Field(description="Provider selection to check.")
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the importer."
    )
    budget: ImportPreflightBudget = Field(description="Limits of a suggested window.")
    windows: list[int] = Field(
        default_factory=list, description="Look-back windows in seconds."
    )
    analyzer_session_cap: int | None = Field(
        default=None,
        description="Sessions the default insights analyzer reads, the newest "
        "first. None when it reads every session.",
    )


class AnalysisTaskDetails(ResponseModel):
    """Analysis task details."""

    kind: Literal["analyzer"] = Field(default="analyzer")
    analyzer_name: str = Field(description="Name the analyzer emits insights under.")
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the analyzer."
    )
    plugin: PluginSpec = Field(description="Analyzer plugin to load.")
    agent_id: uuid.UUID = Field(description="Agent the insights belong to.")
    import_id: uuid.UUID | None = Field(
        default=None,
        description="Import whose sessions are analyzed, unset with a session group.",
    )
    session_group_id: uuid.UUID | None = Field(
        default=None,
        description="Group of sessions analyzed, fixed when the task was created.",
    )


TaskDetails = Annotated[
    AgentTaskDetails
    | EvaluationTaskDetails
    | ImportTaskDetails
    | AnalysisTaskDetails
    | ImportPreflightTaskDetails,
    Field(discriminator="kind"),
]


class TaskSpecResponse(ResponseModel):
    """Task spec response."""

    task_id: uuid.UUID = Field(description="Task the spec belongs to.")
    kind: TaskKind = Field(description="Kind of work the task runs.")
    timeout_seconds: int = Field(description="Process timeout.")
    run: TaskRunSpec | None = Field(
        default=None,
        description="Command to run, unset for evaluator, importer, analyzer, and "
        "import preflight tasks.",
    )
    env: dict[str, str] = Field(description="Creator-set process environment extras.")
    secret_env: dict[str, str] = Field(
        description="Secrets merged into the process environment."
    )
    unset_env: list[str] = Field(
        default_factory=list,
        description="Inherited variables removed before the spec's values apply.",
    )
    hooks: list[TaskHook] = Field(
        default_factory=list, description="Hooks run around the task process."
    )
    details: TaskDetails = Field(description="Kind-specific task details.")


class TaskWithSpec(ResponseModel):
    """Task with spec."""

    task: TaskResponse = Field(description="Task.")
    spec: TaskSpecResponse = Field(description="Task spec.")
    token: PlainSerializedSecretStr = Field(
        description="Bearer token scoped to this task and attempt."
    )


class TaskClaimResponse(ResponseModel):
    """Task claim response."""

    tasks: list[TaskWithSpec] = Field(description="Claimed tasks.")
