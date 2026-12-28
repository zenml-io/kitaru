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
"""Tests for task transition analytics and settlement."""

import uuid
from datetime import UTC, datetime
from functools import partial
from typing import Any

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.imports import ImportStats
from kitaru.api_models.v1.job import JobStatus
from kitaru.api_models.v1.task import (
    TaskStatus,
)
from kitaru.server.application.events import EventDispatcher
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.account import Account
from kitaru.server.domain.imports import Import
from kitaru.server.domain.plugin import Plugin, PluginKind, ScriptPluginSource
from kitaru.server.domain.task import (
    Task,
)
from kitaru_test_support import (
    FakeImportRepository,
    FakeJobRepository,
    FakeJobSettlementQueue,
    FakePluginRepository,
    FakeTaskRepository,
    create_agent_task,
    create_analysis_task,
    create_evaluation_task,
    create_import,
    create_import_task,
    create_job,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


class _RecordingAnalytics(ServerAnalytics):
    """Analytics tracker recording track calls instead of buffering them."""

    def __init__(self) -> None:
        """Initialize the recorder."""
        self.tracked: list[tuple[uuid.UUID, str, dict[str, Any]]] = []

    def track(
        self,
        user_id: uuid.UUID,
        event: AnalyticsEvent | str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Record a track call instead of buffering it.

        Args:
            user_id: User id.
            event: Event name.
            properties: Event properties.
        """
        self.tracked.append((user_id, event, properties or {}))


def _build_transitions(
    analytics: ServerAnalytics | None,
    plugin_repository: FakePluginRepository | None = None,
) -> tuple[
    TaskTransitions, FakeTaskRepository, FakeJobRepository, FakeImportRepository
]:
    """Wire a transitions dispatch directly over fresh fake repositories."""
    tasks = FakeTaskRepository()
    jobs = FakeJobRepository(tasks=tasks)
    imports = FakeImportRepository()
    transitions = TaskTransitions(
        task_repository=tasks,
        job_repository=jobs,
        settlement_queue=FakeJobSettlementQueue(),
        dispatcher=EventDispatcher(),
        analytics=analytics,
        plugin_repository=plugin_repository,
        import_repository=imports,
    )
    return transitions, tasks, jobs, imports


async def _complete_task(transitions: TaskTransitions, task: Task, result: Any) -> Task:
    """Drive a pending task through claim, start, and complete via apply_status."""
    now = datetime.now(UTC)
    claimed = await transitions.apply_status(
        task, partial(Task.claim, worker_id=uuid.uuid4(), now=now)
    )
    started = await transitions.apply_status(claimed, partial(Task.start, now=now))
    return await transitions.apply_status(
        started, partial(Task.complete, result=result, now=now)
    )


async def test_apply_status_importer_terminal_tracks_import_completed() -> None:
    """Track an import_completed event when an importer task turns terminal."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, imports = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    import_ = await create_import(
        imports, ACTOR.account.id, uuid.uuid4(), job_id=job.id
    )
    task = await create_import_task(tasks, job.id, import_id=import_.id)
    await create_agent_task(tasks, job.id)

    completed = await _complete_task(transitions, task, result={"created": 3})

    assert completed.status is TaskStatus.COMPLETED
    assert len(analytics.tracked) == 1
    tracked_user_id, tracked_event, tracked_properties = analytics.tracked[0]
    assert tracked_user_id == ACTOR.account.id
    assert tracked_event == AnalyticsEvent.IMPORT_COMPLETED
    assert tracked_properties["status"] == "completed"
    assert "plugin_version_id" not in tracked_properties
    assert tracked_properties["import_source"] == "blob"
    assert tracked_properties["session_count"] == 3
    assert tracked_properties["duration_seconds"] >= 0.0


async def test_apply_status_importer_terminal_tracks_api_import_source() -> None:
    """Name the api import source on the import event of a fetched import."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, imports = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    import_ = await imports.create(
        Import(
            owner_id=ACTOR.account.id,
            job_id=job.id,
            agent_id=uuid.uuid4(),
            importer_version_id=uuid.uuid4(),
            fetch_query={},
        )
    )
    task = await create_import_task(tasks, job.id, import_id=import_.id)
    await create_agent_task(tasks, job.id)

    completed = await _complete_task(transitions, task, result={"created": 1})

    assert completed.status is TaskStatus.COMPLETED
    _, tracked_event, tracked_properties = analytics.tracked[0]
    assert tracked_event == AnalyticsEvent.IMPORT_COMPLETED
    assert tracked_properties["import_source"] == "api"


async def test_apply_status_evaluator_terminal_tracks_evaluation_completed() -> None:
    """Track an evaluation_completed event when an evaluator task turns terminal."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, _ = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    task = await create_evaluation_task(tasks, job.id)
    await create_agent_task(tasks, job.id)

    result = [{"name": "quality", "score": 1.0}]
    completed = await _complete_task(transitions, task, result=result)

    assert completed.status is TaskStatus.COMPLETED
    assert len(analytics.tracked) == 1
    tracked_user_id, tracked_event, tracked_properties = analytics.tracked[0]
    assert tracked_user_id == ACTOR.account.id
    assert tracked_event == AnalyticsEvent.EVALUATION_COMPLETED
    assert tracked_properties["status"] == "completed"
    assert "plugin_version_id" not in tracked_properties
    assert "session_count" not in tracked_properties


async def test_apply_status_analyzer_terminal_tracks_analysis_completed() -> None:
    """Track an analysis_completed event when an analyzer task turns terminal."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, imports = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    import_ = await create_import(imports, ACTOR.account.id, agent_id=uuid.uuid4())
    import_.record_stats(ImportStats(created=2, skipped=0, failed=0))
    await imports.update(import_)
    task = await create_analysis_task(tasks, job.id, import_id=import_.id)
    await create_agent_task(tasks, job.id)

    finding = {
        "id": "f1",
        "title": "Summary",
        "artifacts": [{"type": "text", "content": "ok"}],
    }
    result = [{"name": "summary", "title": "Summary", "findings": [finding]}]
    completed = await _complete_task(transitions, task, result=result)

    assert completed.status is TaskStatus.COMPLETED
    assert len(analytics.tracked) == 1
    tracked_user_id, tracked_event, tracked_properties = analytics.tracked[0]
    assert tracked_user_id == ACTOR.account.id
    assert tracked_event == AnalyticsEvent.ANALYSIS_COMPLETED
    assert tracked_properties["status"] == "completed"
    assert "plugin_version_id" not in tracked_properties
    assert tracked_properties["session_count"] == 2
    assert tracked_properties["insight_count"] == 1


async def test_apply_status_import_terminal_tracks_the_importer_plugin() -> None:
    """Name the builtin importer plugin and provider on the import event."""
    analytics = _RecordingAnalytics()
    plugins = FakePluginRepository()
    plugin = await plugins.create(
        Plugin(
            owner_id=None,
            kind=PluginKind.IMPORTER,
            name="kitaru/langfuse",
            provider="langfuse",
        )
    )
    version = await plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="parse"),
        display_version=None,
    )
    transitions, tasks, jobs, imports = _build_transitions(analytics, plugins)
    job = await create_job(jobs, ACTOR.account.id)
    import_ = await create_import(
        imports,
        ACTOR.account.id,
        uuid.uuid4(),
        job_id=job.id,
        importer_version_id=version.id,
    )
    task = await create_import_task(tasks, job.id, import_id=import_.id)
    await create_agent_task(tasks, job.id)

    await _complete_task(transitions, task, result={"created": 1})

    _, _, tracked_properties = analytics.tracked[0]
    assert tracked_properties["plugin"] == "kitaru/langfuse"
    assert tracked_properties["provider"] == "langfuse"


async def test_apply_status_evaluator_terminal_hides_the_custom_plugin_name() -> None:
    """Report a custom evaluator plugin as custom without its name."""
    analytics = _RecordingAnalytics()
    plugins = FakePluginRepository()
    plugin = await plugins.create(
        Plugin(
            owner_id=ACTOR.account.id,
            kind=PluginKind.EVALUATOR,
            name="refund-check",
        )
    )
    version = await plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="score"),
        display_version=None,
    )
    transitions, tasks, jobs, _ = _build_transitions(analytics, plugins)
    job = await create_job(jobs, ACTOR.account.id)
    task = await create_evaluation_task(tasks, job.id, plugin_version_id=version.id)
    await create_agent_task(tasks, job.id)

    result = [{"name": "quality", "score": 1.0}]
    await _complete_task(transitions, task, result=result)

    _, _, tracked_properties = analytics.tracked[0]
    assert tracked_properties["plugin"] == "custom"
    assert "provider" not in tracked_properties


async def test_apply_status_agent_terminal_tracks_nothing() -> None:
    """Skip tracking when an agent task turns terminal."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, _ = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    task = await create_agent_task(tasks, job.id)
    await create_agent_task(tasks, job.id)
    now = datetime.now(UTC)
    claimed = await transitions.apply_status(
        task, partial(Task.claim, worker_id=uuid.uuid4(), now=now)
    )
    started = await transitions.apply_status(claimed, partial(Task.start, now=now))

    completed = await transitions.apply_status(
        started, partial(Task.complete, result=None, now=now)
    )

    assert completed.status is TaskStatus.COMPLETED
    assert analytics.tracked == []


async def test_advance_job_settlement_tracks_job_completed() -> None:
    """Track a job_completed event carrying task_count once every task drains."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, _ = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    import_task = await create_import_task(tasks, job.id)
    evaluation_task = await create_evaluation_task(tasks, job.id)

    await _complete_task(transitions, import_task, result={"created": 1})
    await _complete_task(
        transitions, evaluation_task, result=[{"name": "quality", "score": 1.0}]
    )
    while await transitions.settle_queued_jobs(100):
        pass

    job_events = [
        entry for entry in analytics.tracked if entry[1] == AnalyticsEvent.JOB_COMPLETED
    ]
    assert len(job_events) == 1
    tracked_user_id, _, tracked_properties = job_events[0]
    assert tracked_user_id == ACTOR.account.id
    assert tracked_properties["kind"] == job.kind.value
    assert tracked_properties["status"] == "completed"
    assert tracked_properties["task_count"] == 2
    assert tracked_properties["successful_task_count"] == 2
    assert tracked_properties["task_kinds"] == ["evaluator", "importer"]


async def test_second_of_two_sibling_tasks_settles_the_job() -> None:
    """The job stays unsettled after one sibling completes and settles after the other.

    Each completion only enqueues a settlement check, draining the queue
    after both complete is what actually settles the job.
    """
    transitions, tasks, jobs, _ = _build_transitions(None)
    job = await create_job(jobs, ACTOR.account.id)
    first = await create_import_task(tasks, job.id)
    second = await create_evaluation_task(tasks, job.id)

    await _complete_task(transitions, first, result={"created": 1})
    assert not (await jobs.get(job.id)).settled

    await _complete_task(
        transitions, second, result=[{"name": "quality", "score": 1.0}]
    )
    while await transitions.settle_queued_jobs(100):
        pass
    settled = await jobs.get(job.id)
    assert settled.status is JobStatus.COMPLETED


async def test_apply_status_non_terminal_writes_track_nothing() -> None:
    """Skip tracking when a transition leaves the task non-terminal."""
    analytics = _RecordingAnalytics()
    transitions, tasks, jobs, _ = _build_transitions(analytics)
    job = await create_job(jobs, ACTOR.account.id)
    task = await create_import_task(tasks, job.id)
    now = datetime.now(UTC)

    claimed = await transitions.apply_status(
        task, partial(Task.claim, worker_id=uuid.uuid4(), now=now)
    )
    await transitions.apply_status(claimed, partial(Task.start, now=now))

    assert analytics.tracked == []


async def test_apply_status_with_analytics_none_is_safe() -> None:
    """Drive a task to terminal without an analytics tracker configured."""
    transitions, tasks, jobs, _ = _build_transitions(None)
    job = await create_job(jobs, ACTOR.account.id)
    task = await create_import_task(tasks, job.id)

    completed = await _complete_task(transitions, task, result={"created": 1})

    assert completed.status is TaskStatus.COMPLETED
