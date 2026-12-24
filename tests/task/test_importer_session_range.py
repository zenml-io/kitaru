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
"""Start times of the sessions an import creates."""

import json
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from task_fixtures import TaskAppFixture, build_task_app
from tests.task.test_importer import _create_importer_task

from kitaru.api_models.v1.imports import ImportStats
from kitaru.task.importer import run


@pytest.fixture
async def task_app() -> AsyncGenerator[TaskAppFixture, None]:
    """Yield a task app with a stored agent."""
    async for value in build_task_app():
        yield value


# Yields sessions newest first, as API fetchers list them, one without a
# start time, so the range covers only the sessions that carry one.
_DATED_SESSIONS_PARSER_SCRIPT = """
from datetime import UTC, datetime

from kitaru.api_models.v1.session import SessionStatus
from kitaru.task.importer import ImportedSession


def parse(payload: bytes, params: dict):
    for day in (20, 18, None, 14, 12):
        yield ImportedSession(
            status=SessionStatus.COMPLETED,
            inputs=None,
            outputs=None,
            started_at=None if day is None else datetime(2026, 12, day, tzinfo=UTC),
            external_id=f"session-{day}",
            nodes=[],
        )
"""


async def test_stats_record_the_start_range_of_the_created_sessions(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The newest sessions up to the limit set the range, not those it stopped at."""
    task_id, plugin_path = await _create_importer_task(
        task_app, _DATED_SESSIONS_PARSER_SCRIPT, tmp_path, max_sessions=4
    )
    payload_path = tmp_path / "payload.json"
    payload_path.write_text("{}")
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_PLUGIN_PATH", str(plugin_path))
    monkeypatch.setenv("KITARU_TASK_PAYLOAD_PATH", str(payload_path))
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))

    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert (written.created, written.limit_reached) == (4, True)
    assert written.oldest_session_at is not None
    assert written.newest_session_at is not None
    assert (written.oldest_session_at.day, written.newest_session_at.day) == (14, 20)
