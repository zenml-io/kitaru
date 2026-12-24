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
"""Import flow runs that read their sessions from a provider API fetcher."""

import json
from collections.abc import AsyncGenerator, AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from task_fixtures import TaskAppFixture, build_task_app
from tests.task.test_importer import _create_api_source_task

from kitaru.api_models.v1.imports import ImportFailure, ImportStats
from kitaru.task import importer
from kitaru.task.importer import FetchError, run


@pytest.fixture
async def task_app() -> AsyncGenerator[TaskAppFixture, None]:
    """Provide an API client routed to the app with fake-backed services."""
    async for value in build_task_app():
        yield value


_API_FETCH_PARSER_SCRIPT = """
from kitaru.api_models.v1.session import SessionStatus
from kitaru.task.importer import ImportedSession


def parse(payload: bytes, params: dict):
    external_id = payload.decode()
    yield ImportedSession(
        status=SessionStatus.COMPLETED,
        name=external_id,
        inputs=None,
        outputs=None,
        error=None,
        started_at=None,
        ended_at=None,
        external_id=external_id,
        metadata={},
        nodes=[],
    )


async def fetch(query: dict):
    for trace_id in query["trace_ids"]:
        yield trace_id.encode()


class _Importer:
    def parse(self, payload, params):
        return parse(payload, params)

    async def fetch(self, query):
        async for payload in fetch(query):
            yield payload


importer = _Importer()
"""

_ASYNC_PARSER_SCRIPT = """
from kitaru.api_models.v1.session import SessionStatus
from kitaru.task.importer import ImportedSession


async def parse(payload: bytes, params: dict):
    external_id = payload.decode()
    yield ImportedSession(
        status=SessionStatus.COMPLETED,
        name=external_id,
        inputs=None,
        outputs=None,
        error=None,
        started_at=None,
        ended_at=None,
        external_id=external_id,
        metadata={},
        nodes=[],
    )


async def fetch(query: dict):
    for trace_id in query["trace_ids"]:
        yield trace_id.encode()


class _Importer:
    def parse(self, payload, params):
        return parse(payload, params)

    async def fetch(self, query):
        async for payload in fetch(query):
            yield payload


importer = _Importer()
"""

_API_FETCH_CLOSING_SCRIPT = """
import os
from contextlib import aclosing
from pathlib import Path

from kitaru.api_models.v1.session import SessionStatus
from kitaru.task.importer import ImportedSession


def parse(payload: bytes, params: dict):
    external_id = payload.decode()
    yield ImportedSession(
        status=SessionStatus.COMPLETED,
        name=external_id,
        inputs=None,
        outputs=None,
        error=None,
        started_at=None,
        ended_at=None,
        external_id=external_id,
        metadata={},
        nodes=[],
    )


async def fetch(query: dict):
    try:
        for trace_id in query["trace_ids"]:
            yield trace_id.encode()
    finally:
        Path(os.environ["KITARU_TEST_CLOSE_MARKER"]).write_text("closed")


class _Importer:
    def parse(self, payload, params):
        return parse(payload, params)

    async def fetch(self, query):
        async with aclosing(fetch(query)) as payloads:
            async for payload in payloads:
                yield payload


importer = _Importer()
"""

_API_FETCH_CRASHING_SCRIPT = """
from kitaru.api_models.v1.session import SessionStatus
from kitaru.task.importer import ImportedSession


def parse(payload: bytes, params: dict):
    yield ImportedSession(
        status=SessionStatus.COMPLETED,
        name="session-1",
        inputs=None,
        outputs=None,
        error=None,
        started_at=None,
        ended_at=None,
        external_id="session-1",
        metadata={},
        nodes=[],
    )


async def fetch(query: dict):
    yield b"first"
    raise RuntimeError("fetcher exploded")


class _Importer:
    def parse(self, payload, params):
        return parse(payload, params)

    async def fetch(self, query):
        async for payload in fetch(query):
            yield payload


importer = _Importer()
"""


async def test_run_with_api_source_parses_every_fetched_payload(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fetch payloads from an API source with the query and parse every one."""
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app,
        _API_FETCH_PARSER_SCRIPT,
        tmp_path,
        monkeypatch,
        query={"trace_ids": ["a", "b", "c"]},
    )

    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 3
    assert written.failed == 0


async def test_run_with_api_source_and_an_async_parser(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run the import flow to completion with an async parser."""
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app,
        _ASYNC_PARSER_SCRIPT,
        tmp_path,
        monkeypatch,
        query={"trace_ids": ["a", "b", "c"]},
    )

    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 3
    assert written.failed == 0


async def test_run_with_api_source_mid_stream_fetch_crash_writes_partial_stats(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep imported sessions and explain where the fetcher stopped."""
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app, _API_FETCH_CRASHING_SCRIPT, tmp_path, monkeypatch
    )

    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 1
    assert written.failed == 1
    assert written.incomplete_reason == written.failures[0].error
    assert "fetcher exploded" in written.failures[0].error


async def test_run_with_api_source_rerun_keeps_stored_sessions_on_fetch_crash(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Complete a rerun that found its sessions stored before the fetcher stopped."""
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app, _API_FETCH_CRASHING_SCRIPT, tmp_path, monkeypatch
    )

    async def find_stored(*_args: Any) -> None:
        """Report the session as stored by an earlier import."""

    monkeypatch.setattr(importer, "ingest_session", find_stored)
    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 0
    assert written.skipped == 1
    assert written.incomplete_reason is not None
    assert "fetcher exploded" in written.incomplete_reason


_API_FETCH_FAILING_BEFORE_SESSIONS_SCRIPT = _API_FETCH_CRASHING_SCRIPT.replace(
    "    yield ImportedSession(", "    return\n    yield ImportedSession(", 1
)


async def test_run_with_api_source_fails_when_fetch_stops_before_any_session(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail an import whose fetcher stops before a session is stored."""
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app, _API_FETCH_FAILING_BEFORE_SESSIONS_SCRIPT, tmp_path, monkeypatch
    )

    with pytest.raises(FetchError, match="fetcher exploded"):
        await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 0
    assert written.incomplete_reason is None


async def test_run_with_api_source_stops_fetching_at_max_sessions(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stop pulling further payloads once the import reaches its session limit."""
    from kitaru.task import importer as importer_module

    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = await _create_api_source_task(
        task_app,
        _API_FETCH_PARSER_SCRIPT,
        tmp_path,
        monkeypatch,
        query={"trace_ids": ["a", "b", "c", "d", "e"]},
        max_sessions=2,
    )

    fetched = 0
    original_call_fetcher = importer_module.call_fetcher

    async def counting_call_fetcher(
        fetcher: Any, query: dict[str, Any]
    ) -> AsyncIterator[bytes | ImportFailure]:
        nonlocal fetched
        async for payload in original_call_fetcher(fetcher, query):
            fetched += 1
            yield payload

    monkeypatch.setattr(importer_module, "call_fetcher", counting_call_fetcher)

    await run(task_app.client, str(task_id))

    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 2
    assert written.limit_reached is True
    assert fetched == 3


async def test_run_with_api_source_closes_the_fetcher_at_max_sessions(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close the fetcher before returning when the session limit stops the import."""
    result_path = tmp_path / "result.json"
    close_marker = tmp_path / "closed"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    monkeypatch.setenv("KITARU_TEST_CLOSE_MARKER", str(close_marker))
    task_id = await _create_api_source_task(
        task_app,
        _API_FETCH_CLOSING_SCRIPT,
        tmp_path,
        monkeypatch,
        query={"trace_ids": ["a", "b", "c", "d", "e"]},
        max_sessions=2,
    )

    await run(task_app.client, str(task_id))

    # Checked without yielding to the loop, so a close left to garbage
    # collection would not have run yet.
    assert close_marker.read_text() == "closed"
    written = ImportStats.model_validate(json.loads(result_path.read_text()))
    assert written.created == 2
    assert written.limit_reached is True
