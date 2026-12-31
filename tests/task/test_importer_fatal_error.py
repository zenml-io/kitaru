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
"""Tests that importer.run records the fatal abort error in written stats."""

import json
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from task_fixtures import TaskAppFixture, build_task_app
from test_importer import _PARSER_SCRIPT, _create_importer_task

from kitaru.api_models.v1.imports import MAX_IMPORT_FAILURES, ImportStats
from kitaru.task.importer import SessionImportError, run

_FAILURES_THEN_CRASH_SCRIPT = """
from kitaru.api_models.v1.imports import ImportFailure


def parse(payload: bytes, params: dict):
    for line in range(params["failure_count"]):
        yield ImportFailure(line=line + 1, external_id=None, error=f"item {line}")
    raise RuntimeError("parser exploded")
"""


@pytest.fixture
async def task_app() -> AsyncGenerator[TaskAppFixture, None]:
    """Provide an API client routed to the app with fake-backed services."""
    async for value in build_task_app():
        yield value


async def _run_failing_import(
    task_app: TaskAppFixture,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_count: int,
) -> ImportStats:
    """Run an import that records item failures, then a fatal parser error."""
    task_id, plugin_path = await _create_importer_task(
        task_app,
        _FAILURES_THEN_CRASH_SCRIPT,
        tmp_path,
        params={"failure_count": failure_count},
    )
    payload_path = tmp_path / "payload.json"
    payload_path.write_text("{}")
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_PLUGIN_PATH", str(plugin_path))
    monkeypatch.setenv("KITARU_TASK_PAYLOAD_PATH", str(payload_path))
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    with pytest.raises(SessionImportError, match="parser exploded"):
        await run(task_app.client, str(task_id))
    return ImportStats.model_validate(json.loads(result_path.read_text()))


async def test_run_continues_after_an_oversized_session(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later valid item can still use the rejected session's identity."""
    task_id, plugin_path = await _create_importer_task(
        task_app, _PARSER_SCRIPT, tmp_path
    )
    payload_path = tmp_path / "payload.json"
    payload_path.write_text(json.dumps({"node_count": 2}))
    result_path = tmp_path / "result.json"
    monkeypatch.setattr("kitaru.task.importer.MAX_INITIAL_NODES", 1)
    monkeypatch.setenv("KITARU_TASK_PLUGIN_PATH", str(plugin_path))
    monkeypatch.setenv("KITARU_TASK_PAYLOAD_PATH", str(payload_path))
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))

    await run(task_app.client, str(task_id))

    stats = ImportStats.model_validate_json(result_path.read_text())
    assert stats.fatal_error is None
    assert (stats.failed, stats.created, stats.skipped) == (2, 1, 0)
    assert stats.failures[1].line == 2
    assert stats.failures[1].external_id == "session-1"
    assert "initial nodes" in stats.failures[1].error


async def test_run_records_fatal_error_after_item_failures(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Write the fatal abort error separately from earlier item failures."""
    written = await _run_failing_import(task_app, tmp_path, monkeypatch, 2)
    assert written.failed == 3
    assert [failure.error for failure in written.failures] == [
        "item 0",
        "item 1",
        written.failures[2].error,
    ]
    assert "parser exploded" in written.failures[2].error
    assert written.fatal_error == written.failures[2].error


async def test_run_records_fatal_error_when_failure_sample_is_full(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the fatal abort error even when the failure sample is already full."""
    written = await _run_failing_import(
        task_app, tmp_path, monkeypatch, MAX_IMPORT_FAILURES
    )
    assert written.failed == MAX_IMPORT_FAILURES + 1
    assert len(written.failures) == MAX_IMPORT_FAILURES
    assert written.failures[0].error == "item 0"
    assert written.fatal_error is not None
    assert "parser exploded" in written.fatal_error
    assert all("parser exploded" not in failure.error for failure in written.failures)
