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
"""Tests for experiment run settlement after replay tasks finish."""

from test_replay_pipeline import (
    ACTOR,
    _agent_version_with_run_spec,
    _baseline_session,
    _cancel_run,
    _cohort_version,
    _create_experiment_with_evaluator,
)
from test_replay_pipeline import (
    services as services,
)

from kitaru.api_models.v1.experiment_run import ExperimentRunStatus
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.replay import BaselineEvaluationMode
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.experiment_run import ExperimentRunCreate
from kitaru.server.application.models.replay import ReplayFilter
from kitaru.server.application.models.task import TaskFilter, TaskUpdate
from kitaru.server.filtering import FilterCondition
from kitaru_test_support import (
    ReplayServices,
    build_task_actor,
    build_worker_actor,
    create_worker,
    drain_settlements,
)


async def test_finalize_precedence_canceling_beats_failure(
    services: ReplayServices,
) -> None:
    """Cancellation wins over a failed replay when the run was canceling."""
    agent_version = await _agent_version_with_run_spec(services)
    experiment_id, _ = await _create_experiment_with_evaluator(
        services, agent_version.agent_id
    )
    sessions = [await _baseline_session(services, agent_version) for _ in range(2)]
    cohort_version = await _cohort_version(
        services, agent_version.agent_id, [session.id for session in sessions]
    )
    run, _ = await services.experiment_service.start_run(
        experiment_id,
        ExperimentRunCreate(
            cohort_version_id=cohort_version.id,
            agent_version_id=agent_version.id,
            baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        ),
        actor=ACTOR,
    )
    bundles, _ = await services.replay_service.list_replays(
        ReplayFilter(
            expression=FilterCondition(
                field="experiment_run_id", op=FilterOp.EQ, value=run.id
            )
        ),
        actor=ACTOR,
    )
    replay_a, replay_b = bundles[0].replay, bundles[1].replay

    worker = await create_worker(services.workers, ACTOR.account.id)
    # Claim both agent tasks so cancel_run only stamps cancel_requested_at,
    # leaving their terminal status to this test's simulated transitions.
    await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    await _cancel_run(services, run.id)

    tasks_a, _ = await services.task_service.list_tasks(
        TaskFilter(job_id=replay_a.job_id), actor=ACTOR
    )
    task_a = tasks_a[0]
    tasks_b, _ = await services.task_service.list_tasks(
        TaskFilter(job_id=replay_b.job_id), actor=ACTOR
    )
    task_b = tasks_b[0]

    await services.task_service.update_task(
        task_a.id,
        TaskUpdate(status=TaskStatus.RUNNING),
        actor=build_task_actor(ACTOR.account, task_a.id, 1, worker.id),
    )
    await services.task_service.update_task(
        task_a.id,
        TaskUpdate(status=TaskStatus.FAILED, error="crashed"),
        actor=build_task_actor(ACTOR.account, task_a.id, 1, worker.id),
    )
    await services.task_service.update_task(
        task_b.id,
        TaskUpdate(status=TaskStatus.RUNNING),
        actor=build_task_actor(ACTOR.account, task_b.id, 1, worker.id),
    )
    await services.task_service.update_task(
        task_b.id,
        TaskUpdate(status=TaskStatus.CANCELED),
        actor=build_task_actor(ACTOR.account, task_b.id, 1, worker.id),
    )

    await drain_settlements(services.task_service)

    final_run, counts = await services.experiment_run_service.get_run(
        run.id, actor=ACTOR
    )
    assert final_run.status is ExperimentRunStatus.CANCELED
    assert counts.failed == 1
    assert counts.canceled == 1
