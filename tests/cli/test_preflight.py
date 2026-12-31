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
"""Preflight CLI selection and mutation boundaries."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from tests.cli.test_sessions import StubImportClient

from kitaru.cli.sessions import import_sessions


async def test_preflight_queues_only_a_check() -> None:
    class Client(StubImportClient):
        import_preflights = SimpleNamespace(create=AsyncMock(return_value=MagicMock()))

    client = Client()
    result = await import_sessions(
        client,
        None,
        importer="jsonl@2",
        agent="assistant@3",
        params=None,
        media_type=None,
        wait=False,
        interval=None,
        timeout=None,
        preflight=True,
        since="7d",
        max_sessions=50,
    )
    assert result.event == "created"
    assert not client.requests and not client.uploads
    request = client.import_preflights.create.await_args.args[0]
    assert request.source.query.since is not None
    assert request.budget.session_cap == 50
    assert request.version == 2


async def test_preflight_without_max_sessions_sends_a_null_cap() -> None:
    class Client(StubImportClient):
        import_preflights = SimpleNamespace(create=AsyncMock(return_value=MagicMock()))

    client = Client()
    await import_sessions(
        client,
        None,
        importer="jsonl@2",
        agent="assistant@3",
        params=None,
        media_type=None,
        wait=False,
        interval=None,
        timeout=None,
        preflight=True,
        since="7d",
    )
    request = client.import_preflights.create.await_args.args[0]
    body = request.model_dump(mode="json", exclude_unset=True)
    assert body["budget"] == {"session_cap": None}


async def _import(
    client: StubImportClient,
    *,
    since: str | None = None,
    trace_ids: list[str] | None = None,
    max_sessions: int | None = None,
) -> None:
    await import_sessions(
        client,
        None,
        importer="jsonl@2",
        agent="assistant@3",
        params=None,
        media_type=None,
        wait=False,
        interval=None,
        timeout=None,
        since=since,
        trace_ids=trace_ids,
        max_sessions=max_sessions,
    )


async def test_window_import_reads_every_session_by_default() -> None:
    client = StubImportClient()
    await _import(client, since="30d")
    await _import(client, since="30d", max_sessions=1000)
    assert [request.max_sessions for request in client.requests] == [None, 1000]
