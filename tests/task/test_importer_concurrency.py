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
"""Bounded session uploads in the importer runtime."""

import asyncio
import uuid
from collections.abc import AsyncGenerator, Iterator
from pathlib import Path
from typing import Any

import pytest
from task_fixtures import TaskAppFixture, build_task_app
from test_importer import _create_api_source_task

from conftest import imported_node, imported_session
from kitaru.api_models.v1.imports import ImportFailure, ImportStats
from kitaru.api_models.v1.session import SessionResponse
from kitaru.api_models.v1.session_node import (
    SessionIngestRequest,
    SessionNodeBatchRequest,
)
from kitaru.client.exceptions import APIError
from kitaru.task import importer


@pytest.fixture
async def task_app() -> AsyncGenerator[TaskAppFixture, None]:
    """Route task requests to fake-backed services."""
    async for app in build_task_app():
        yield app


async def _run_import(
    app: TaskAppFixture,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    items: list[importer.ImportedItem],
    *,
    max_sessions: int | None = None,
    fetch: importer.Fetcher | None = None,
) -> ImportStats:
    """Parse one item per payload so uploads must overlap across fetches."""
    task_id = await _create_api_source_task(
        app, "", tmp_path, monkeypatch, max_sessions=max_sessions
    )
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))

    def payloads(_query: dict[str, Any]) -> Iterator[bytes]:
        for index in range(len(items)):
            yield str(index).encode()

    def parse(
        payload: bytes, _params: dict[str, Any]
    ) -> Iterator[importer.ImportedItem]:
        yield items[int(payload)]

    monkeypatch.setattr(
        importer, "_resolve_importer", lambda _: (parse, fetch or payloads)
    )
    await importer.run(app.client, str(task_id))
    return ImportStats.model_validate_json(result_path.read_bytes())


async def test_repeated_items_wait_for_their_own_session_only(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep repeated writes in order while an unrelated session can start."""
    other_started = asyncio.Event()
    calls: list[str] = []
    sessions = task_app.client.sessions
    create = sessions.ingest
    update = sessions.ingest_nodes

    async def ingest(request: SessionIngestRequest) -> SessionResponse:
        external_id = request.session.external_id
        assert external_id is not None
        calls.append(external_id)
        if external_id == "shared":
            await asyncio.wait_for(other_started.wait(), timeout=3)
        else:
            other_started.set()
        return await create(request)

    async def ingest_nodes(
        session_id: uuid.UUID, batch: SessionNodeBatchRequest
    ) -> None:
        name = batch.nodes[0].name
        calls.append(f"start {name}")
        await asyncio.sleep(0)
        await update(session_id, batch)
        calls.append(f"end {name}")

    monkeypatch.setattr(sessions, "ingest", ingest)
    monkeypatch.setattr(sessions, "ingest_nodes", ingest_nodes)
    stats = await _run_import(
        task_app,
        tmp_path,
        monkeypatch,
        [
            imported_session("shared"),
            imported_session("shared", [imported_node("one")]),
            imported_session("shared", [imported_node("two")]),
            imported_session("other"),
        ],
        max_sessions=2,
    )
    assert calls == ["shared", "other", "start one", "end one", "start two", "end two"]
    assert (stats.created, stats.skipped, stats.failed) == (2, 2, 0)
    assert not stats.limit_reached


async def test_failed_or_duplicate_uploads_release_capacity_in_source_order(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A slow failure cannot block unrelated work or reorder the failure sample."""
    later_failed = asyncio.Event()
    calls: list[str] = []
    create = task_app.client.sessions.ingest

    async def ingest(request: SessionIngestRequest) -> SessionResponse:
        external_id = request.session.external_id
        assert external_id is not None
        calls.append(external_id)
        if external_id == "retry" and calls.count("retry") == 1:
            await asyncio.wait_for(later_failed.wait(), timeout=3)
            raise APIError(503, "first")
        if external_id == "duplicate":
            raise APIError(409, "duplicate", code="duplicate_session_external_id")
        if external_id == "failed":
            later_failed.set()
            raise APIError(409, "other conflict")
        return await create(request)

    monkeypatch.setattr(task_app.client.sessions, "ingest", ingest)
    stats = await _run_import(
        task_app,
        tmp_path,
        monkeypatch,
        [
            imported_session("retry"),
            imported_session("duplicate"),
            ImportFailure(line=19, error="parse"),
            imported_session("failed"),
            imported_session("retry"),
            imported_session("fresh"),
            imported_session("extra"),
        ],
        max_sessions=2,
    )
    assert calls == ["retry", "duplicate", "failed", "retry", "fresh"]
    assert (stats.created, stats.skipped, stats.failed) == (2, 1, 3)
    assert stats.limit_reached
    assert [(failure.line, failure.error) for failure in stats.failures] == [
        (1, "503: first"),
        (19, "parse"),
        (4, "409: other conflict"),
    ]


@pytest.mark.parametrize(
    "failure, error",
    [
        ("fetch", "fetch failed"),
        ("duplicate", "not unique"),
        ("self-parent", "reference itself"),
        ("empty-id", "Invalid imported"),
        ("metadata", "Invalid imported"),
    ],
)
async def test_fatal_import_error_drains_earlier_uploads(
    task_app: TaskAppFixture,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    error: str,
) -> None:
    """Keep earlier uploads when the source or a later node tree is invalid."""
    started = asyncio.Event()
    closed = asyncio.Event()
    create = task_app.client.sessions.ingest

    async def fetch(_query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
        try:
            yield b"0"
            await started.wait()
            if failure == "fetch":
                raise importer.SessionImportError("fetch failed")
            yield b"1"
            yield b"2"
        finally:
            closed.set()

    async def ingest(request: SessionIngestRequest) -> SessionResponse:
        assert request.session.external_id == "first"
        started.set()
        await closed.wait()
        await asyncio.sleep(0)
        return await create(request)

    monkeypatch.setattr(task_app.client.sessions, "ingest", ingest)
    bad = imported_session("bad", [imported_node("same")])
    if failure == "duplicate":
        bad.nodes.append(imported_node("same"))
    elif failure == "self-parent":
        bad.nodes[0].parent_external_id = "same"
    elif failure == "empty-id":
        bad.nodes[0].external_id = ""
    elif failure == "metadata":
        bad.metadata["extra"] = float("inf")
    items: list[importer.ImportedItem] = [
        imported_session("first"),
        bad,
        imported_session("never"),
    ]
    async with asyncio.timeout(3):
        with pytest.raises(importer.SessionImportError, match=error):
            await _run_import(task_app, tmp_path, monkeypatch, items, fetch=fetch)
    stats = ImportStats.model_validate_json((tmp_path / "result.json").read_bytes())
    assert (stats.created, stats.failed, stats.skipped) == (1, 1, 0)
    assert stats.fatal_error and error in stats.fatal_error


async def test_cancel_stops_pulling_items_and_joins_every_upload(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Backpressure reaches the fetcher and cancellation leaves no active work."""
    started = asyncio.Event()
    fetched = active = 0
    closed = False

    async def fetch(_query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
        nonlocal fetched, closed
        try:
            for index in range(100):
                fetched += 1
                yield str(index).encode()
        finally:
            closed = True

    async def ingest(_request: SessionIngestRequest) -> SessionResponse:
        nonlocal active
        active += 1
        if active == 4:
            started.set()
        try:
            await asyncio.Future[None]()
            raise AssertionError("upload was not cancelled")
        finally:
            await asyncio.sleep(0)
            active -= 1

    monkeypatch.setattr(task_app.client.sessions, "ingest", ingest)
    task = asyncio.create_task(
        _run_import(
            task_app,
            tmp_path,
            monkeypatch,
            [imported_session(str(i)) for i in range(100)],
            fetch=fetch,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        assert active == 4
        assert fetched <= 5
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert closed
    assert active == 0


async def test_cancelled_upload_does_not_report_success(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation of the last upload also cancels the import."""

    async def ingest(_request: SessionIngestRequest) -> SessionResponse:
        raise asyncio.CancelledError

    monkeypatch.setattr(task_app.client.sessions, "ingest", ingest)
    with pytest.raises(asyncio.CancelledError):
        await _run_import(task_app, tmp_path, monkeypatch, [imported_session("last")])
    assert not (tmp_path / "result.json").exists()


async def test_failed_upload_stops_a_blocked_fetch_and_cancels_siblings(
    task_app: TaskAppFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A non-API exception aborts the import and preserves the original error."""
    fetching = asyncio.Event()
    closed = cancelled = False

    async def fetch(_query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
        nonlocal closed
        try:
            yield b"0"
            yield b"1"
            fetching.set()
            await asyncio.Future[None]()
        finally:
            closed = True

    async def ingest(request: SessionIngestRequest) -> SessionResponse:
        nonlocal cancelled
        if request.session.external_id == "slow":
            try:
                await asyncio.Future[None]()
            finally:
                cancelled = True
        await fetching.wait()
        raise RuntimeError("upload failed")

    monkeypatch.setattr(task_app.client.sessions, "ingest", ingest)
    with pytest.raises(RuntimeError, match="upload failed"):
        async with asyncio.timeout(3):
            await _run_import(
                task_app,
                tmp_path,
                monkeypatch,
                [imported_session("slow"), imported_session("bad")],
                fetch=fetch,
            )
    assert closed and cancelled
