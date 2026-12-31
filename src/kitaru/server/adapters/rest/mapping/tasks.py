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
"""Task DTO conversions."""

import uuid

from kitaru.api_models.v1.task import (
    AgentTaskDetails,
    AnalysisTaskDetails,
    ApiImportSourceSpec,
    BlobImportSourceSpec,
    EvaluationBaselineContext,
    EvaluationTaskDetails,
    ImportPreflightTaskDetails,
    ImportSourceSpec,
    ImportTaskDetails,
    PackagePluginSpec,
    PluginSpec,
    ScriptPluginSpec,
    TaskClaimResponse,
    TaskDetails,
    TaskDiagnosticResponse,
    TaskDiagnosticsResponse,
    TaskListParams,
    TaskResponse,
    TaskRunSpec,
    TaskSpecResponse,
    TaskUpdateRequest,
    TaskWithSpec,
)
from kitaru.server.adapters.rest.mapping.filtering import filter_to_expression
from kitaru.server.adapters.rest.mapping.hooks import hook_to_response
from kitaru.server.application.models.task import ClaimedTask, TaskFilter, TaskUpdate
from kitaru.server.domain.task import (
    AgentTask,
    AnalysisTask,
    EvaluationTask,
    ImportPreflightTask,
    ImportTask,
    Task,
    TaskSpec,
)
from kitaru.server.domain.task import (
    AgentTaskDetails as DomainAgentTaskDetails,
)
from kitaru.server.domain.task import (
    AnalysisTaskDetails as DomainAnalysisTaskDetails,
)
from kitaru.server.domain.task import (
    ApiImportSourceSpec as DomainApiSourceSpec,
)
from kitaru.server.domain.task import (
    BlobImportSourceSpec as DomainBlobSourceSpec,
)
from kitaru.server.domain.task import (
    EvaluationTaskDetails as DomainEvaluationTaskDetails,
)
from kitaru.server.domain.task import (
    ImportPreflightTaskDetails as DomainImportPreflightTaskDetails,
)
from kitaru.server.domain.task import (
    ImportTaskDetails as DomainImportTaskDetails,
)
from kitaru.server.domain.task import (
    PluginSpec as DomainPluginSpec,
)
from kitaru.server.domain.task import (
    ScriptPluginSpec as DomainScriptPluginSpec,
)
from kitaru.server.domain.task import (
    TaskRunSpec as DomainTaskRunSpec,
)
from kitaru.server.domain.task_diagnostics import TaskDiagnostics


def task_to_response(task: Task) -> TaskResponse:
    """Convert a task entity to its response DTO.

    Args:
        task: Stored task.

    Returns:
        Task response.
    """
    assert task.created is not None
    assert task.updated is not None
    return TaskResponse(
        id=task.id,
        job_id=task.job_id,
        kind=task.kind,
        status=task.status,
        on_failure=task.on_failure,
        attempt=task.attempt,
        labels=task.labels,
        agent_version_id=(
            task.agent_version_id if isinstance(task, AgentTask) else None
        ),
        plugin_version_id=(
            task.plugin_version_id
            if isinstance(task, (EvaluationTask, AnalysisTask, ImportPreflightTask))
            else None
        ),
        input_session_id=(
            task.input_session_id if isinstance(task, EvaluationTask) else None
        ),
        import_id=(
            task.import_id if isinstance(task, (ImportTask, AnalysisTask)) else None
        ),
        agent_id=(
            task.agent_id
            if isinstance(task, (AnalysisTask, ImportPreflightTask))
            else None
        ),
        worker_id=task.worker_id,
        claimed_at=task.claimed_at,
        heartbeat_at=task.heartbeat_at,
        cancel_requested_at=task.cancel_requested_at,
        started_at=task.started_at,
        ended_at=task.ended_at,
        error=task.error,
        result=task.result,
        created=task.created,
        updated=task.updated,
    )


def _plugin_spec_to_response(plugin: DomainPluginSpec) -> PluginSpec:
    """Convert a plugin spec value object to its response DTO.

    Args:
        plugin: Plugin spec the task process loads its code from.

    Returns:
        Plugin spec DTO.
    """
    if isinstance(plugin, DomainScriptPluginSpec):
        return ScriptPluginSpec(
            entrypoint=plugin.entrypoint, blob_id=plugin.blob_id, sha256=plugin.sha256
        )
    return PackagePluginSpec(
        entrypoint=plugin.entrypoint, requirement=plugin.requirement
    )


def _source_spec_to_response(
    source: DomainBlobSourceSpec | DomainApiSourceSpec,
) -> ImportSourceSpec:
    """Convert a source spec value object to its response DTO.

    Args:
        source: Where the payload comes from.

    Returns:
        Source spec DTO.
    """
    if isinstance(source, DomainBlobSourceSpec):
        return BlobImportSourceSpec(blob_id=source.blob_id, sha256=source.sha256)
    return ApiImportSourceSpec(query=source.query)


def _run_spec_to_response(run_spec: DomainTaskRunSpec) -> TaskRunSpec:
    """Convert a run spec value object to its response DTO.

    Args:
        run_spec: Command the worker runs.

    Returns:
        Run spec DTO.
    """
    return TaskRunSpec(
        command=run_spec.command, working_dir=run_spec.working_dir, env=run_spec.env
    )


def _details_to_response(spec: TaskSpec) -> TaskDetails:
    """Convert the kind-specific details of a task spec to their response DTO.

    Args:
        spec: Execution spec.

    Raises:
        ValueError: The details are not one of the known kinds.

    Returns:
        Task details DTO.
    """
    details = spec.details
    if isinstance(details, DomainAgentTaskDetails):
        return AgentTaskDetails(inputs=details.inputs, replay_id=details.replay_id)
    if isinstance(details, DomainEvaluationTaskDetails):
        return EvaluationTaskDetails(
            evaluator_name=details.evaluator_name,
            params=details.params,
            plugin=_plugin_spec_to_response(details.plugin),
            input_session_id=details.input_session_id,
            baseline=EvaluationBaselineContext(
                session_id=details.baseline.session_id,
                metadata=details.baseline.metadata,
            )
            if details.baseline is not None
            else None,
        )
    if isinstance(details, DomainImportTaskDetails):
        return ImportTaskDetails(
            plugin=_plugin_spec_to_response(details.plugin),
            source=_source_spec_to_response(details.source),
            provider=details.provider,
            agent_id=details.agent_id,
            params=details.params,
            max_sessions=details.max_sessions,
        )
    if isinstance(details, DomainAnalysisTaskDetails):
        return AnalysisTaskDetails(
            analyzer_name=details.analyzer_name,
            params=details.params,
            plugin=_plugin_spec_to_response(details.plugin),
            agent_id=details.agent_id,
            import_id=details.import_id,
            session_group_id=details.session_group_id,
        )
    if isinstance(details, DomainImportPreflightTaskDetails):
        return ImportPreflightTaskDetails(
            plugin=_plugin_spec_to_response(details.plugin),
            provider=details.provider,
            query=details.query,
            params=details.params,
            budget=details.budget,
            windows=details.windows,
            analyzer_session_cap=details.analyzer_session_cap,
        )
    raise ValueError(f"Task {spec.task_id} details have no response mapping")


def spec_to_response(spec: TaskSpec) -> TaskSpecResponse:
    """Convert a task spec value object to its response DTO.

    Args:
        spec: Execution spec.

    Returns:
        Task spec response.
    """
    return TaskSpecResponse(
        task_id=spec.task_id,
        kind=spec.kind,
        timeout_seconds=spec.timeout_seconds,
        run=(
            _run_spec_to_response(spec.run_spec) if spec.run_spec is not None else None
        ),
        env=spec.env,
        secret_env=spec.secret_env,
        unset_env=spec.unset_env,
        hooks=[hook_to_response(hook) for hook in spec.hooks],
        details=_details_to_response(spec),
    )


def claimed_tasks_to_response(
    claimed: list[ClaimedTask], tokens: dict[uuid.UUID, str]
) -> TaskClaimResponse:
    """Convert claimed tasks and their specs to the claim response DTO.

    Args:
        claimed: Claimed tasks paired with their execution specs.
        tokens: Task token by task id, one per claimed task.

    Returns:
        Task claim response.
    """
    return TaskClaimResponse(
        tasks=[
            TaskWithSpec(
                task=task_to_response(item.task),
                spec=spec_to_response(item.spec),
                token=tokens[item.task.id],
            )
            for item in claimed
        ]
    )


def task_list_params_to_filter(params: TaskListParams) -> TaskFilter:
    """Convert task list params to the application filter.

    Args:
        params: Task list params.

    Returns:
        Task filter.
    """
    return TaskFilter(
        expression=filter_to_expression(params.filter)
        if params.filter is not None
        else None,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def task_update_to_command(body: TaskUpdateRequest) -> TaskUpdate:
    """Convert a task update request to its command.

    Args:
        body: Task update request.

    Returns:
        Task update command carrying only the request's set fields.
    """
    return TaskUpdate(**body.model_dump(exclude_unset=True))


def diagnostics_to_response(diagnostics: TaskDiagnostics) -> TaskDiagnosticsResponse:
    """Convert pending-task coverage to its response DTO.

    Args:
        diagnostics: Current coverage snapshot.

    Returns:
        Task diagnostics response.
    """
    return TaskDiagnosticsResponse(
        live_worker_count=diagnostics.live_worker_count,
        pending_task_count=diagnostics.pending_task_count,
        truncated=diagnostics.truncated,
        groups=[
            TaskDiagnosticResponse(
                kind=group.kind,
                agent_version_id=group.agent_version_id,
                labels=group.labels,
                reasons=group.reasons,
                task_count=group.task_count,
                task_ids=group.task_ids,
                job_ids=group.job_ids,
            )
            for group in diagnostics.groups
        ],
    )
