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
"""Row-scoped resource access for task principals."""

import uuid

from kitaru.api_models.v1.filter import FilterOp
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import (
    AuthContext,
    GrantKind,
    TaskPrincipal,
)
from kitaru.server.application.models.session import SessionFilter
from kitaru.server.domain.blob import BlobAccessDenied
from kitaru.server.domain.session import (
    Session,
    SessionAccessDenied,
    mastra_replay_stored_files,
)
from kitaru.server.domain.task import (
    AgentTask,
    AgentTaskDetails,
    AnalysisTaskDetails,
    BlobImportSourceSpec,
    EvaluationTaskDetails,
    ImportTask,
    ImportTaskDetails,
    ScriptPluginSpec,
    Task,
    TaskSpec,
)
from kitaru.server.filtering import (
    AndExpression,
    FilterCondition,
    FilterExpression,
    OrExpression,
)


async def check_task_attempt(actor: AuthContext, tasks: TaskRepository) -> None:
    """Require a task principal's token to name the task's current attempt.

    A requeue leaves the superseded attempt's token unexpired, and the task
    id it carries stays valid across attempts, so the attempt has to be
    checked against the stored task.

    An account principal always passes.

    Args:
        actor: Caller context.
        tasks: Task repository.

    Raises:
        TaskNotFound: The principal names a task that no longer exists.
        TaskAttemptMismatch: The token is fenced by an attempt the task has
            moved past.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return
    task = await tasks.get(actor.principal.task_id)
    task.check_attempt(actor.principal.attempt)


async def check_task_running_attempt(
    actor: AuthContext, tasks: TaskRepository
) -> Task | None:
    """Require a task principal's task to be running on its claimed attempt.

    Locks the task row so a concurrent requeue or terminal transition cannot
    race between this check and the write that follows. Call before locking
    any session row to preserve the task -> session lock order.

    An account principal always passes and returns ``None``.

    Args:
        actor: Caller context.
        tasks: Task repository.

    Raises:
        TaskNotFound: The principal names a task that no longer exists.
        TaskNotRunning: The principal's task is not running.
        TaskAttemptMismatch: The token is fenced by an attempt the task has
            moved past.

    Returns:
        Locked running task for a task principal, or ``None`` for an account.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return None
    task = await tasks.get(actor.principal.task_id, exclusive=True)
    task.check_running()
    task.check_attempt(actor.principal.attempt)
    return task


def build_task_grants(spec: TaskSpec) -> dict[GrantKind, frozenset[uuid.UUID]]:
    """Derive the resources a task may reach from the spec it runs.

    Args:
        spec: Execution spec of the claimed task.

    Returns:
        Granted resource ids by kind, kinds the spec needs nothing of omitted.
    """
    sessions: set[uuid.UUID] = set()
    blobs: set[uuid.UUID] = set()
    imports: set[uuid.UUID] = set()
    session_groups: set[uuid.UUID] = set()
    details = spec.details
    if isinstance(details, EvaluationTaskDetails):
        sessions.add(details.input_session_id)
    if isinstance(details, AnalysisTaskDetails):
        if details.session_group_id is not None:
            session_groups.add(details.session_group_id)
        elif details.import_id is not None:
            imports.add(details.import_id)
    if isinstance(
        details, (EvaluationTaskDetails, ImportTaskDetails, AnalysisTaskDetails)
    ) and isinstance(details.plugin, ScriptPluginSpec):
        blobs.add(details.plugin.blob_id)
    if isinstance(details, ImportTaskDetails) and isinstance(
        details.source, BlobImportSourceSpec
    ):
        blobs.add(details.source.blob_id)
    # Grant recorded-file blobs only to replay tasks, whose inputs the server
    # copied from a recorded baseline session. An ordinary session run takes
    # its inputs verbatim from the caller and never reads recorded files, so
    # blob ids named there must not turn into download rights for its token.
    if isinstance(details, AgentTaskDetails) and details.replay_id is not None:
        blobs.update(
            file.blob_id for file in mastra_replay_stored_files(details.inputs)
        )
    grants: dict[GrantKind, frozenset[uuid.UUID]] = {}
    if sessions:
        grants[GrantKind.SESSION] = frozenset(sessions)
    if blobs:
        grants[GrantKind.BLOB] = frozenset(blobs)
    if imports:
        grants[GrantKind.IMPORT] = frozenset(imports)
    if session_groups:
        grants[GrantKind.SESSION_GROUP] = frozenset(session_groups)
    return grants


async def check_task_session_read(
    session: Session, actor: AuthContext, sessions: SessionRepository
) -> None:
    """Require a task principal to own the session or hold a grant covering it.

    A grant covers the session directly by id, through the import that
    created it, or through a session group it belongs to. An account
    principal always passes.

    Args:
        session: Session being read.
        actor: Caller context.
        sessions: Session repository.

    Raises:
        SessionAccessDenied: A task principal neither owns the session nor
            holds a grant covering it.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return
    principal = actor.principal
    if session.task_id == principal.task_id or principal.has_grant(
        GrantKind.SESSION, session.id
    ):
        return
    if session.import_id is not None and principal.has_grant(
        GrantKind.IMPORT, session.import_id
    ):
        return
    # A session row does not name its groups, so membership takes a query.
    group_ids = principal.grants.get(GrantKind.SESSION_GROUP)
    if group_ids and await sessions.is_in_group(session.id, group_ids):
        return
    raise SessionAccessDenied(session.id)


def check_task_session_write(
    session_id: uuid.UUID,
    session_task_id: uuid.UUID | None,
    actor: AuthContext,
    task: Task | None,
) -> None:
    """Require a task principal to be an agent or import task owning the session.

    An account principal always passes.

    Args:
        session_id: Id of the session being written.
        session_task_id: Id of the task the session is linked to, if any.
        actor: Caller context.
        task: Locked task loaded for the principal, or ``None`` for an account.

    Raises:
        SessionAccessDenied: A task principal is neither an agent nor an import
            task owning the session.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return
    if not isinstance(task, (AgentTask, ImportTask)) or session_task_id != task.id:
        raise SessionAccessDenied(session_id)


def check_task_session_evaluate(
    session: Session, actor: AuthContext, task: Task | None
) -> None:
    """Require a task principal to own the session or hold a direct session grant.

    Ownership is honored only for agent and import tasks. Import and
    session-group grants are read-only scopes for analysis tasks and do not
    authorize writing manual evaluations. An account principal always passes.

    Args:
        session: Session being evaluated.
        actor: Caller context.
        task: Locked task loaded for the principal, or ``None`` for an account.

    Raises:
        SessionAccessDenied: A task principal neither owns the session nor
            holds a direct session grant for it.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return
    principal = actor.principal
    owns_session = (
        isinstance(task, (AgentTask, ImportTask)) and session.task_id == task.id
    )
    if owns_session or principal.has_grant(GrantKind.SESSION, session.id):
        return
    raise SessionAccessDenied(session.id)


def check_task_blob_read(blob_id: uuid.UUID, actor: AuthContext) -> None:
    """Require a task principal to hold a grant for the blob being read.

    An account principal always passes.

    Args:
        blob_id: Id of the blob being read.
        actor: Caller context.

    Raises:
        BlobAccessDenied: A task principal holds no grant for the blob.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return
    if not actor.principal.has_grant(GrantKind.BLOB, blob_id):
        raise BlobAccessDenied(blob_id)


def scope_task_session_filter(
    session_filter: SessionFilter, actor: AuthContext
) -> SessionFilter:
    """Restrict a session listing to the sessions a task principal may read.

    A task principal lists the sessions it produced, those created by the
    imports it is granted, and those in the session groups it is granted. An
    account principal's filter passes through unchanged.

    Args:
        session_filter: Filter the caller sent.
        actor: Caller context.

    Returns:
        Filter restricted to the task's own and granted sessions.
    """
    if not isinstance(actor.principal, TaskPrincipal):
        return session_filter
    principal = actor.principal
    scopes: list[FilterExpression] = [
        FilterCondition(field="task_id", op=FilterOp.EQ, value=principal.task_id)
    ]
    for field, kind in (
        ("import_id", GrantKind.IMPORT),
        ("session_group_id", GrantKind.SESSION_GROUP),
    ):
        granted_ids = principal.grants.get(kind)
        if granted_ids:
            scopes.append(
                FilterCondition(field=field, op=FilterOp.IN, value=sorted(granted_ids))
            )
    scope = scopes[0] if len(scopes) == 1 else OrExpression(operands=tuple(scopes))
    expression = (
        scope
        if session_filter.expression is None
        else AndExpression(operands=(scope, session_filter.expression))
    )
    return session_filter.model_copy(update={"expression": expression})
