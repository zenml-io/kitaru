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
"""Tests for diagnostic errors in the import pipeline."""

from test_import_pipeline import (
    ACTOR,
    _claim_and_start,
    _finish,
    _import_with_task,
)

from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.task import TaskUpdate
from kitaru_test_support import build_replay_services, create_worker


async def test_failed_import_prefers_diagnostic_failure_text() -> None:
    """A failed import stores the diagnostic failure over the process-exit tail."""
    services = build_replay_services()
    import_, _import_task = await _import_with_task(services, [])
    worker = await create_worker(services.workers, ACTOR.account.id)
    clear_message = (
        "Langfuse rejected the API keys for https://cloud.langfuse.com. "
        "Check that the public and secret key come from the same project."
    )
    process_tail = (
        "Importer process exited with code 1.\n\n"
        "stderr tail:\nDownloading kitaru…\n"
        "Fetcher raised an error: UnauthorizedError: …"
    )

    (running,) = await _claim_and_start(services, worker, 1)
    await _finish(
        services,
        worker,
        running,
        TaskUpdate(
            status=TaskStatus.FAILED,
            error=process_tail,
            result={
                "created": 0,
                "skipped": 0,
                "failed": 1,
                "failures": [
                    {"line": 1, "external_id": None, "error": clear_message},
                ],
                "limit_reached": False,
            },
        ),
    )

    stored = await services.imports.get(import_.id)
    assert stored.stats is None
    assert stored.error == clear_message
    task = await services.tasks.get(running.id)
    assert task.error == process_tail
