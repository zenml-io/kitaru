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
"""Evaluator task completions held to their version's spec."""

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.evaluator_spec import (
    EvaluatorResultSpec,
    EvaluatorSpec,
    EvaluatorSpecOrigin,
    ResultMethod,
    ResultVerdict,
)
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.task import TaskUpdate
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PluginKind, ScriptPluginSource
from kitaru.server.domain.task import EvaluationResultsBreakSpec, Task
from kitaru_test_support import (
    JobAndTaskServices,
    build_job_and_task_services,
    build_task_actor,
    create_evaluation_task,
    create_job,
    create_plugin,
    create_worker,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job and task services."""
    return build_job_and_task_services()


async def _running_evaluation_task(
    services: JobAndTaskServices, spec: EvaluatorSpec, origin: EvaluatorSpecOrigin
) -> tuple[Task, Any]:
    """Store a running evaluator task whose version carries the given spec."""
    plugin = await create_plugin(
        services.plugins,
        ACTOR.account.id,
        PluginKind.EVALUATOR,
        name=f"ev{uuid.uuid4().hex[:8]}",
    )
    version = await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="evaluate"),
        display_version=None,
        spec=spec,
    )
    if origin is EvaluatorSpecOrigin.INFERRED:
        await services.plugins.update_version(
            version.model_copy(update={"spec_origin": origin})
        )
    worker = await create_worker(services.workers, ACTOR.account.id)
    task = await create_evaluation_task(
        services.tasks,
        (await create_job(services.jobs, ACTOR.account.id)).id,
        plugin_version_id=version.id,
    )
    task = await services.tasks.update(
        task.model_copy(
            update={
                "status": TaskStatus.RUNNING,
                "attempt": 1,
                "worker_id": worker.id,
                "claimed_at": datetime.now(UTC),
                "heartbeat_at": datetime.now(UTC),
                "started_at": datetime.now(UTC),
            }
        )
    )
    return task, build_task_actor(ACTOR.account, task.id, 1, worker.id)


_QUALITY_SPEC = EvaluatorSpec(
    results=[
        EvaluatorResultSpec(
            name="quality",
            types=[EvaluationDataType.FLOAT],
            max_score=1.0,
            verdict=ResultVerdict.NEVER,
            method=ResultMethod.CODE,
            required=True,
            description="Quality score.",
        )
    ]
)


async def test_evaluator_completion_is_held_to_a_declared_spec(
    services: JobAndTaskServices,
) -> None:
    """Results outside a declared spec are rejected; fitting results complete."""
    task, actor = await _running_evaluation_task(
        services, _QUALITY_SPEC, EvaluatorSpecOrigin.DECLARED
    )

    with pytest.raises(EvaluationResultsBreakSpec, match=r"'quality' scores 2\.0"):
        await services.task_service.update_task(
            task.id,
            TaskUpdate(
                status=TaskStatus.COMPLETED, result=[{"name": "quality", "score": 2.0}]
            ),
            actor=actor,
        )
    assert (await services.tasks.get(task.id)).status is TaskStatus.RUNNING

    completed = await services.task_service.update_task(
        task.id,
        TaskUpdate(
            status=TaskStatus.COMPLETED, result=[{"name": "quality", "score": 0.5}]
        ),
        actor=actor,
    )
    assert completed.status is TaskStatus.COMPLETED


async def test_evaluator_completion_only_warns_outside_an_inferred_spec(
    services: JobAndTaskServices, caplog: pytest.LogCaptureFixture
) -> None:
    """An inferred spec logs the violations and lets the results through."""
    task, actor = await _running_evaluation_task(
        services, _QUALITY_SPEC, EvaluatorSpecOrigin.INFERRED
    )

    with caplog.at_level(logging.WARNING):
        completed = await services.task_service.update_task(
            task.id,
            TaskUpdate(
                status=TaskStatus.COMPLETED, result=[{"name": "novel", "score": 1.0}]
            ),
            actor=actor,
        )

    assert completed.status is TaskStatus.COMPLETED
    assert "outside the inferred spec" in caplog.text
    assert "'novel' is not declared" in caplog.text
