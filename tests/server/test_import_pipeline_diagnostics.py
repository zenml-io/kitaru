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

from kitaru.api_models.v1.imports import MAX_IMPORT_FAILURES
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.task import TaskUpdate
from kitaru_test_support import build_replay_services, create_worker

_PROCESS_TAIL = (
    "Importer process exited with code 1.\n\n"
    "stderr tail:\nDownloading kitaru…\n"
    "Fetcher raised an error: UnauthorizedError: …"
)
_FATAL_ERROR = (
    "Langfuse rejected the API keys for https://cloud.langfuse.com. "
    "Check that the public and secret key come from the same project."
)
_ITEM_ERROR = "line 1 failed to parse"


async def _fail_import(
    result: dict[str, object] | None,
) -> tuple[str | None, str | None]:
    """Fail one import task and return the stored import and task errors."""
    services = build_replay_services()
    import_, _import_task = await _import_with_task(services, [])
    worker = await create_worker(services.workers, ACTOR.account.id)
    (running,) = await _claim_and_start(services, worker, 1)
    await _finish(
        services,
        worker,
        running,
        TaskUpdate(
            status=TaskStatus.FAILED,
            error=_PROCESS_TAIL,
            result=result,
        ),
    )
    stored = await services.imports.get(import_.id)
    task = await services.tasks.get(running.id)
    return stored.error, task.error


async def test_failed_import_prefers_fatal_error_over_item_failures() -> None:
    """A failed import stores the fatal abort error, not an earlier item failure."""
    stored_error, task_error = await _fail_import(
        {
            "created": 0,
            "skipped": 0,
            "failed": 2,
            "failures": [
                {"line": 1, "external_id": "bad-1", "error": _ITEM_ERROR},
                {"line": 2, "external_id": None, "error": _FATAL_ERROR},
            ],
            "limit_reached": False,
            "fatal_error": _FATAL_ERROR,
        }
    )
    assert stored_error == _FATAL_ERROR
    assert task_error == _PROCESS_TAIL


async def test_failed_import_keeps_fatal_error_when_failure_sample_is_full() -> None:
    """A full failure sample still stores the fatal abort error on the import."""
    stored_error, task_error = await _fail_import(
        {
            "created": 0,
            "skipped": 0,
            "failed": MAX_IMPORT_FAILURES + 1,
            "failures": [
                {"line": index + 1, "external_id": None, "error": f"item {index}"}
                for index in range(MAX_IMPORT_FAILURES)
            ],
            "limit_reached": False,
            "fatal_error": _FATAL_ERROR,
        }
    )
    assert stored_error == _FATAL_ERROR
    assert task_error == _PROCESS_TAIL


async def test_failed_import_without_fatal_error_uses_task_error() -> None:
    """A failed import with item failures but no fatal_error uses the task error."""
    stored_error, task_error = await _fail_import(
        {
            "created": 0,
            "skipped": 0,
            "failed": 1,
            "failures": [
                {"line": 1, "external_id": None, "error": _ITEM_ERROR},
            ],
            "limit_reached": False,
        }
    )
    assert stored_error == _PROCESS_TAIL
    assert task_error == _PROCESS_TAIL
