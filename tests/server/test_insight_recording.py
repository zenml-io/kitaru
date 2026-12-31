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
"""End-to-end tests for insight recording off completed analysis tasks."""

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.events import TaskTerminal
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.insight import InsightFilter
from kitaru.server.application.models.task import TaskUpdate
from kitaru.server.application.services.insight_recording import record_task_insights
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.insight import Insight
from kitaru.server.domain.plugin import PluginKind, PluginVersion, ScriptPluginSource
from kitaru.server.domain.task import AnalysisTask
from kitaru.server.filtering import FilterCondition
from kitaru.server.utils import hash_params
from kitaru_test_support import (
    ReplayServices,
    build_replay_services,
    build_task_actor,
    build_worker_actor,
    create_agent,
    create_analysis_task,
    create_blob,
    create_job,
    create_plugin,
    create_worker,
    drain_settlements,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.fixture
def services() -> ReplayServices:
    """Provide fake-backed services sharing the production subscribers."""
    return build_replay_services()


async def _analyzer_version(
    services: ReplayServices, name: str = "trends"
) -> PluginVersion:
    plugin = await create_plugin(
        services.plugins, ACTOR.account.id, kind=PluginKind.ANALYZER, name=name
    )
    blob = await create_blob(services.blobs, ACTOR.account.id, content=name.encode())
    return await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="analyze"),
        display_version=None,
    )


async def _analysis_task_with_job(
    services: ReplayServices,
    agent: Agent,
    plugin_version_id: uuid.UUID,
    params: dict[str, Any] | None = None,
) -> AnalysisTask:
    job = await create_job(services.jobs, ACTOR.account.id, kind=JobKind.SESSION_RUN)
    return await create_analysis_task(
        services.tasks,
        job.id,
        plugin_version_id=plugin_version_id,
        agent_id=agent.id,
        params=params if params is not None else {"focus": "errors"},
    )


async def _claim_and_start(
    services: ReplayServices, task: AnalysisTask
) -> AnalysisTask:
    worker = await create_worker(services.workers, ACTOR.account.id)
    (claimed,) = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    running = claimed.task
    assert isinstance(running, AnalysisTask)
    await services.task_service.update_task(
        running.id,
        TaskUpdate(status=TaskStatus.RUNNING),
        actor=build_task_actor(ACTOR.account, running.id, running.attempt, worker.id),
    )
    return running


async def _finish(
    services: ReplayServices, task: AnalysisTask, command: TaskUpdate
) -> None:
    worker_id = task.worker_id
    assert worker_id is not None
    await services.task_service.update_task(
        task.id,
        command,
        actor=build_task_actor(ACTOR.account, task.id, task.attempt, worker_id),
    )


async def _complete(
    services: ReplayServices, task: AnalysisTask, command: TaskUpdate
) -> None:
    running = await _claim_and_start(services, task)
    await _finish(services, running, command)


def _insight_result(name: str) -> dict[str, Any]:
    return {
        "name": name,
        "title": name.title(),
        "findings": [
            {
                "id": "f1",
                "title": name.title(),
                "artifacts": [{"type": "text", "content": "ok"}],
            }
        ],
    }


async def _agent_insights(
    services: ReplayServices, agent_id: uuid.UUID
) -> list[Insight]:
    insights, _ = await services.insights.query(
        InsightFilter(
            expression=FilterCondition(field="agent_id", op=FilterOp.EQ, value=agent_id)
        )
    )
    return insights


async def test_completed_task_writes_one_insight_per_result(
    services: ReplayServices,
) -> None:
    """A completed analysis task writes one insight per result under its agent."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    params = {"focus": "errors"}
    task = await _analysis_task_with_job(services, agent, version.id, params)

    await _complete(
        services,
        task,
        TaskUpdate(
            status=TaskStatus.COMPLETED,
            result=[_insight_result("summary"), _insight_result("risks")],
        ),
    )

    insights = await _agent_insights(services, agent.id)
    assert {insight.name for insight in insights} == {"summary", "risks"}
    for insight in insights:
        assert insight.agent_id == agent.id
        assert insight.analyzer_version_id == version.id
        assert insight.task_id == task.id
        assert insight.import_id == task.import_id
        assert insight.analyzer_params == params
        assert insight.params_hash == hash_params(params)
    invocation_ids = {insight.invocation_id for insight in insights}
    assert len(invocation_ids) == 1
    assert None not in invocation_ids


async def test_empty_analysis_completes_job_without_insights(
    services: ReplayServices,
) -> None:
    """An empty analysis completes its task and job without creating cards."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    task = await _analysis_task_with_job(services, agent, version.id)

    await _complete(services, task, TaskUpdate(status=TaskStatus.COMPLETED, result=[]))

    completed = await services.tasks.get(task.id)
    assert completed.status is TaskStatus.COMPLETED
    assert completed.result == []
    await drain_settlements(services.task_service)
    assert (await services.jobs.get(task.job_id)).status is JobStatus.COMPLETED
    assert await _agent_insights(services, agent.id) == []


async def test_failed_task_writes_nothing(services: ReplayServices) -> None:
    """A failed analysis task writes no insight."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    task = await _analysis_task_with_job(services, agent, version.id)

    await _complete(
        services, task, TaskUpdate(status=TaskStatus.FAILED, error="analysis failed")
    )

    assert await _agent_insights(services, agent.id) == []


async def test_skipped_task_writes_nothing(services: ReplayServices) -> None:
    """A skipped analysis task writes no insight."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    task = await _analysis_task_with_job(services, agent, version.id)
    task.skip_if_insufficient_sessions(0, 1, datetime.now(UTC))

    await record_task_insights(
        TaskTerminal(task=task, previous_status=TaskStatus.PENDING),
        services.insights,
        services.jobs,
    )

    assert await _agent_insights(services, agent.id) == []


async def test_vanished_plugin_version_writes_nothing(
    services: ReplayServices,
) -> None:
    """An analysis task whose analyzer version was deleted writes no insight."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    task = await _analysis_task_with_job(services, agent, version.id)
    running = await _claim_and_start(services, task)
    # Delete the analyzer while its task is mid-flight.
    await services.plugins.delete(version.plugin_id)

    await _finish(
        services,
        running,
        TaskUpdate(status=TaskStatus.COMPLETED, result=[_insight_result("summary")]),
    )

    assert await _agent_insights(services, agent.id) == []


@pytest.mark.parametrize("different_analyzers", [False, True])
async def test_insight_names_repeat_across_tasks_without_conflict(
    services: ReplayServices,
    different_analyzers: bool,
) -> None:
    """Two analysis tasks can each produce an insight with the same name."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    version = await _analyzer_version(services)
    first = await _analysis_task_with_job(services, agent, version.id)

    await _complete(
        services,
        first,
        TaskUpdate(status=TaskStatus.COMPLETED, result=[_insight_result("summary")]),
    )

    second_version = (
        await _analyzer_version(services, name="other-trends")
        if different_analyzers
        else version
    )
    second = await _analysis_task_with_job(services, agent, second_version.id)
    await _complete(
        services,
        second,
        TaskUpdate(status=TaskStatus.COMPLETED, result=[_insight_result("summary")]),
    )

    insights = await _agent_insights(services, agent.id)
    assert len(insights) == 2
    assert {insight.task_id for insight in insights} == {first.id, second.id}
    assert len({insight.invocation_id for insight in insights}) == 2
    assert {insight.analyzer_version_id for insight in insights} == {
        version.id,
        second_version.id,
    }
