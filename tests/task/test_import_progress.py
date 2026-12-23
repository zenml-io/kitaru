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
"""Progress, partial fetches, and recovery through the import runtime."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from conftest import imported_session
from kitaru.api_models.v1.imports import (
    ImportFailure,
    ImportPhase,
    ImportQuery,
    ImportStats,
)
from kitaru.api_models.v1.task import (
    ApiImportSourceSpec,
    ImportTaskDetails,
    ScriptPluginSpec,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.task import importer
from kitaru.task.import_context import get_import_context
from kitaru.task.import_progress import ImportProgress, listen_for_rate_limits


def _make_client() -> MagicMock:
    client = MagicMock(spec=KitaruAPIClient, tasks=MagicMock(), sessions=MagicMock())
    client.tasks.update = AsyncMock()
    client.tasks.get_spec = AsyncMock()
    client.tasks.get_spec.return_value.details = ImportTaskDetails(
        plugin=ScriptPluginSpec(
            entrypoint="importer", blob_id=uuid.uuid4(), sha256="x"
        ),
        source=ApiImportSourceSpec(query=ImportQuery(trace_ids=["a", "b", "c"])),
        agent_id=uuid.uuid4(),
        provider="langfuse",
        params={},
    )
    return client


async def test_throttle_progress_but_report_first_rate_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _make_client()
    stats = ImportStats(created=0, skipped=0, failed=0)
    now = 0.0
    reporter = ImportProgress(client, uuid.uuid4(), lambda: stats, clock=lambda: now)
    await reporter.tick()
    await reporter.set_phase(ImportPhase.INGESTING)
    stats.created = 3
    await reporter.tick()
    assert client.tasks.update.await_count == 1
    request = AsyncMock(side_effect=[RuntimeError("limited"), "ok"])
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    with listen_for_rate_limits(reporter.note_rate_limited):
        assert await importer.retry_rate_limited(request, lambda exc: 60) == "ok"
    sleep.assert_awaited_once_with(60)
    report = ImportStats.model_validate(client.tasks.update.await_args.args[1].result)
    assert report.created == 3 and report.phase == ImportPhase.RATE_LIMITED
    assert report.rate_limited_until and report.rate_limited_until > datetime.now(UTC)
    now += 5
    await reporter.tick()
    assert client.tasks.update.await_count == 3


async def test_rate_limit_waits_are_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    request = AsyncMock(side_effect=[RuntimeError("limited"), "ok"])
    sleep = AsyncMock()
    listener = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    with listen_for_rate_limits(listener):
        assert await importer.retry_rate_limited(request, lambda exc: 1e9) == "ok"
    sleep.assert_awaited_once_with(importer.MAX_RATE_LIMIT_WAIT_SECONDS)
    listener.assert_awaited_once_with(importer.MAX_RATE_LIMIT_WAIT_SECONDS)


@pytest.mark.parametrize("code,requests", [(422, 1), (429, 2), (503, 2)])
async def test_progress_errors_never_abort_import(code: int, requests: int) -> None:
    client = _make_client()
    client.tasks.update.side_effect = APIError(code, "unavailable")
    reporter = ImportProgress(
        client,
        uuid.uuid4(),
        lambda: ImportStats(created=0, skipped=0, failed=0),
        interval=0,
    )
    await reporter.tick()
    await reporter.tick()
    assert client.tasks.update.await_count == requests


async def test_replay_partial_import_after_worker_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _make_client()
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    task_id = str(uuid.uuid4())
    stored: set[str] = set()
    interrupted = True

    async def ingest(request: Any) -> Any:
        key = request.session.external_id
        if key in stored:
            raise APIError(409, "duplicate", code="duplicate_session_external_id")
        stored.add(key)
        return MagicMock(id=uuid.uuid4())

    def fetch(query: dict[str, Any]) -> Iterator[importer.FetchedItem]:
        yield b"a"
        if interrupted:
            raise asyncio.CancelledError
        yield ImportFailure(line=0, external_id="b", error="timeout")
        yield b"c"

    def parse(
        payload: bytes, params: dict[str, Any]
    ) -> Iterator[importer.ImportedSession]:
        yield imported_session(payload.decode())

    monkeypatch.setattr(importer, "_resolve_importer", lambda details: (parse, fetch))
    client.sessions.ingest = ingest
    with pytest.raises(asyncio.CancelledError):
        await importer.run(client, task_id)
    assert stored == {"a"}
    assert not result_path.exists()
    interrupted = False
    await importer.run(client, task_id)
    stats = ImportStats.model_validate_json(result_path.read_text())
    assert stored == {"a", "c"}
    assert stats.phase == ImportPhase.COMPLETED
    assert (stats.created, stats.skipped, stats.failed) == (1, 1, 1)
    assert stats.failures == [ImportFailure(line=2, external_id="b", error="timeout")]


@pytest.mark.parametrize("lookup_fails", [False, True])
async def test_stored_sessions_are_skipped_once_without_reading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lookup_fails: bool
) -> None:
    client = _make_client()
    result_path = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(result_path))
    lookups: list[list[str]] = []

    async def lookup(request: Any) -> list[str]:
        lookups.append(request.external_ids)
        if lookup_fails:
            raise APIError(404, "Not Found")
        return ["a", "b"]

    async def fetch(query: dict[str, Any]) -> AsyncIterator[importer.FetchedItem]:
        context = get_import_context()
        assert context is not None and context.params == {}
        existing = await context.find_existing(["a", "b", "c"])
        for key in ("a", "b", "c"):
            # A fetcher that cannot skip a stored session must not double count.
            if key not in existing or key == "a":
                yield key.encode()

    def parse(
        payload: bytes, params: dict[str, Any]
    ) -> Iterator[importer.ImportedSession]:
        yield imported_session(payload.decode())

    async def ingest(request: Any) -> Any:
        return MagicMock(id=uuid.uuid4())

    monkeypatch.setattr(importer, "_resolve_importer", lambda details: (parse, fetch))
    client.sessions.lookup_external_ids = lookup
    client.sessions.ingest = AsyncMock(side_effect=ingest)
    await importer.run(client, str(uuid.uuid4()))
    stats = ImportStats.model_validate_json(result_path.read_text())
    assert lookups == [["a", "b", "c"]]
    ingested = [
        call.args[0].session.external_id
        for call in client.sessions.ingest.await_args_list
    ]
    if lookup_fails:
        assert ingested == ["a", "b", "c"]
        assert (stats.created, stats.skipped) == (3, 0)
    else:
        assert ingested == ["c"]
        assert (stats.created, stats.skipped) == (1, 2)


async def test_repeated_phase_changes_wait_for_the_interval() -> None:
    client = _make_client()
    now = 0.0
    reporter = ImportProgress(
        client,
        uuid.uuid4(),
        lambda: ImportStats(created=0, skipped=0, failed=0),
        clock=lambda: now,
    )
    await reporter.set_phase(ImportPhase.FETCHING)
    assert client.tasks.update.await_count == 1
    for _ in range(4):
        now += 1.5
        await reporter.set_phase(ImportPhase.INGESTING)
        await reporter.set_phase(ImportPhase.FETCHING)
    # Only the first entry into a phase skips the regular interval.
    assert client.tasks.update.await_count == 2
