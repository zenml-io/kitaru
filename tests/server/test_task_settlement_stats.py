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
"""Task settlement aggregate contract for fake and PostgreSQL repositories."""

from datetime import UTC, datetime

from test_task_repository import Setup, _agent_task
from test_task_repository import setup as setup

from kitaru.api_models.v1.task import TaskKind, TaskOnFailure
from kitaru.server.application.models.task import TaskSettlementStats
from kitaru.server.domain.task import EvaluationTask


async def test_count_settlement_stats_empty_job(setup: Setup) -> None:
    """Omit an empty job from the bulk lookup and return zero stats for it alone."""
    assert await setup.tasks.count_settlement_stats_many([setup.job_id]) == {}
    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats == TaskSettlementStats()
    assert stats.drained is False


async def test_count_settlement_stats_mixed_job_not_drained(setup: Setup) -> None:
    """Leave a mixed job of running and completed tasks undrained."""
    running = _agent_task(setup)
    running.claim(setup.worker_id, datetime.now(UTC))
    running.start(datetime.now(UTC))
    await setup.tasks.create(running)

    completed = _agent_task(setup)
    completed.claim(setup.worker_id, datetime.now(UTC))
    completed.start(datetime.now(UTC))
    completed.complete(None, datetime.now(UTC))
    await setup.tasks.create(completed)

    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats.total == 2
    assert stats.non_terminal == 1
    assert stats.successful == 1
    assert stats.drained is False


async def test_count_settlement_stats_ignored_failure_not_counted(
    setup: Setup,
) -> None:
    """Exclude an ignored hard failure from counted_failures on a drained job."""
    ignored = _agent_task(setup, on_failure=TaskOnFailure.IGNORE)
    ignored.claim(setup.worker_id, datetime.now(UTC))
    ignored.start(datetime.now(UTC))
    ignored.fail("boom", None, datetime.now(UTC))
    await setup.tasks.create(ignored)

    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats.drained is True
    assert stats.counted_failures == 0
    assert stats.first_failure_error is None


async def test_count_settlement_stats_first_failure_error_by_id_order(
    setup: Setup,
) -> None:
    """Report the earliest counted failure's error in task id order."""
    first = _agent_task(setup)
    first.claim(setup.worker_id, datetime.now(UTC))
    first.start(datetime.now(UTC))
    first.fail("first error", None, datetime.now(UTC))
    await setup.tasks.create(first)

    second = _agent_task(setup)
    second.claim(setup.worker_id, datetime.now(UTC))
    second.start(datetime.now(UTC))
    second.fail("second error", None, datetime.now(UTC))
    await setup.tasks.create(second)

    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats.counted_failures == 2
    assert stats.first_failure_error == "first error"


async def test_count_settlement_stats_abort_failures_only_abort(setup: Setup) -> None:
    """Count only abort hard failures toward abort_failures."""
    aborting = _agent_task(setup, on_failure=TaskOnFailure.ABORT)
    aborting.claim(setup.worker_id, datetime.now(UTC))
    aborting.start(datetime.now(UTC))
    aborting.fail("abort error", None, datetime.now(UTC))
    await setup.tasks.create(aborting)

    continuing = _agent_task(setup, on_failure=TaskOnFailure.CONTINUE)
    continuing.claim(setup.worker_id, datetime.now(UTC))
    continuing.start(datetime.now(UTC))
    continuing.fail("continue error", None, datetime.now(UTC))
    await setup.tasks.create(continuing)

    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats.counted_failures == 2
    assert stats.abort_failures == 1


async def test_count_settlement_stats_canceled_and_kinds(setup: Setup) -> None:
    """Count canceled tasks and collect every distinct kind seen."""
    await setup.tasks.create(_agent_task(setup))

    canceled_evaluation = EvaluationTask(
        job_id=setup.job_id,
        plugin_version_id=setup.plugin_version_id,
        input_session_id=setup.session_id,
    )
    canceled_evaluation.request_cancel(datetime.now(UTC))
    await setup.tasks.create(canceled_evaluation)

    stats = await setup.tasks.count_settlement_stats(setup.job_id)
    assert stats.canceled == 1
    assert set(stats.kinds) == {TaskKind.AGENT, TaskKind.EVALUATOR}
