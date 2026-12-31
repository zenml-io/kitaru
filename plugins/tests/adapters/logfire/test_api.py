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
"""Focused contract tests for the Logfire fetch entrypoint."""

import asyncio
import json
from datetime import UTC, datetime
from functools import partial
from typing import Any

import httpx
import pytest
from httpx import AsyncClient
from logfire.query_client import AsyncLogfireQueryClient

import kitaru_logfire_importer.api as api_module
from kitaru.task import importer as importer_module
from kitaru.task.importer import ImportedSession
from kitaru_logfire_importer.api import fetch
from kitaru_logfire_importer.importer import importer, parse

from ..fetch_helpers import collect_payloads
from .fixtures import (
    FakeLogfire,
    FakeRecordsTable,
    build_complete_rows,
    build_conversation_rows,
    build_list_row,
    build_row,
    ndjson,
    rows_for_ids,
)

TRACE_ID_1 = "a" * 32
TRACE_ID_2 = "b" * 32
TRACE_ID_3 = "c" * 32
TRACE_ID_4 = "d" * 32
TRACE_ID_5 = "e" * 32


def _standalone_rows(trace_id: str) -> list[dict[str, Any]]:
    """Build a single root row that resolves to no session join value."""
    return [
        build_row(
            "root",
            trace_id,
            span_name="kitaru-run",
            attributes={"gen_ai.conversation.id": ""},
        )
    ]


async def test_fetch_by_trace_ids_fetches_exactly_those_traces_into_one_payload(
    fake_logfire: FakeLogfire,
) -> None:
    """Fetch exactly the requested trace ids in one batch query, one payload."""
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]

    payloads = await collect_payloads(
        fetch({"trace_ids": [TRACE_ID_1, TRACE_ID_2], "since": "2026-07-24T09:00:00Z"})
    )

    assert fake_logfire.events == ["batch"]
    assert fake_logfire.requested == [TRACE_ID_1, TRACE_ID_2]
    assert fake_logfire.requested_batches == [[TRACE_ID_1, TRACE_ID_2]]
    assert fake_logfire.batch_min_timestamps == ["2026-07-24T09:00:00+00:00"]
    assert len(payloads) == 1
    # Both traces share the default conversation id, so the parser groups
    # them into one session instead of dropping the second as a duplicate.
    sessions = list(parse(payloads[0], {}))
    assert len(sessions) == 1
    assert isinstance(sessions[0], ImportedSession)
    assert sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_1, TRACE_ID_2]


async def test_importer_fetch_matches_api_fetch(fake_logfire: FakeLogfire) -> None:
    """Yield the same payload from the importer instance as from the API fetch."""
    query = {"trace_ids": [TRACE_ID_1], "since": "2026-07-24T09:00:00Z"}
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]
    expected = await collect_payloads(fetch(query))

    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]
    actual = await collect_payloads(importer.fetch(query))

    assert actual == expected


async def test_fetch_by_trace_ids_without_since_uses_the_earliest_bound(
    fake_logfire: FakeLogfire,
) -> None:
    """Fall back to the earliest possible timestamp without a since bound."""
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]

    await collect_payloads(fetch({"trace_ids": [TRACE_ID_1]}))

    assert fake_logfire.batch_min_timestamps == [
        datetime.min.replace(tzinfo=UTC).isoformat()
    ]


async def test_fetch_by_trace_ids_batches_chunks_and_holds_shared_sessions(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Chunk trace ids, yield standalone traces per chunk, hold shared sessions.

    TRACE_ID_1 and TRACE_ID_3 share a session but land in different chunks,
    so they are only yielded together once every chunk has been fetched.
    TRACE_ID_2 and TRACE_ID_4 carry no session attribute and are yielded
    as soon as their own chunk completes.
    """
    monkeypatch.setattr(api_module, "TRACES_PER_BATCH", 2)

    def _build(trace_ids: list[str]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for trace_id in trace_ids:
            if trace_id in (TRACE_ID_1, TRACE_ID_3):
                rows.extend(build_conversation_rows(trace_id, "shared"))
            else:
                rows.extend(_standalone_rows(trace_id))
        return rows

    fake_logfire.batch_builders = [_build, _build]

    payloads = await collect_payloads(
        fetch(
            {
                "trace_ids": [TRACE_ID_1, TRACE_ID_2, TRACE_ID_3, TRACE_ID_4],
                "since": "2026-07-24T09:00:00Z",
            }
        )
    )

    assert fake_logfire.events == ["batch", "batch"]
    assert fake_logfire.requested_batches == [
        [TRACE_ID_1, TRACE_ID_2],
        [TRACE_ID_3, TRACE_ID_4],
    ]
    assert len(payloads) == 3

    standalone_ids = []
    for payload in payloads[:2]:
        sessions = [
            session
            for session in parse(payload, {})
            if isinstance(session, ImportedSession)
        ]
        assert len(sessions) == 1
        standalone_ids.append(sessions[0].metadata["logfire.trace_ids"][0])
    assert standalone_ids == [TRACE_ID_2, TRACE_ID_4]

    shared_sessions = [
        session
        for session in parse(payloads[2], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(shared_sessions) == 1
    assert shared_sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_1, TRACE_ID_3]


async def test_fetch_bounds_concurrency_and_preserves_order(
    fake_logfire: FakeLogfire,
) -> None:
    """Fetch at most the configured concurrency of batches at once, in request order."""
    trace_ids = [str(digit) * 32 for digit in range(1, 5)]
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)] * len(trace_ids)
    # Delays scramble completion order relative to submission order, so the
    # merged result proves stream_bounded restores it rather than happening
    # to already match it.
    fake_logfire.fetch_delays = [0.03, 0.01, 0.02, 0.0]

    with pytest.MonkeyPatch.context() as scoped:
        # A one-id batch size puts each trace in its own chunk, so the
        # concurrency bound applies across chunks the same way it would
        # across many more trace ids at the default batch size.
        scoped.setattr(api_module, "TRACES_PER_BATCH", 1)
        payloads = await collect_payloads(
            fetch(
                {
                    "trace_ids": trace_ids,
                    "since": "2026-07-24T09:00:00Z",
                    "concurrency": 2,
                }
            )
        )

    assert fake_logfire.peak_in_flight == 2
    assert len(payloads) == 1
    sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    # All four traces share the default conversation id, so the parser
    # groups them into one session, merged in chunk submission order.
    assert len(sessions) == 1
    assert sessions[0].metadata["logfire.trace_ids"] == trace_ids

    # The default query still works at the default concurrency.
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]
    payloads = await collect_payloads(
        fetch({"trace_ids": [TRACE_ID_1, TRACE_ID_2], "since": "2026-07-24T09:00:00Z"})
    )
    assert len(payloads) == 1


async def test_fetch_by_time_window_lists_root_rows_and_fetches_each_group(
    fake_logfire: FakeLogfire,
) -> None:
    """List root rows in the window, then fetch the whole batch in one query.

    Neither listed row nor fetched row carries a session attribute, so each
    trace becomes its own group, but both groups still fit in one batch and
    one payload.
    """
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(TRACE_ID_1, "2026-07-24T09:00:00Z"),
            build_list_row(TRACE_ID_2, "2026-07-24T09:05:00Z"),
        ]
    ]
    fake_logfire.batch_builders = [rows_for_ids(_standalone_rows)]

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert fake_logfire.events == ["list", "batch"]
    assert fake_logfire.list_min_timestamps == ["2026-07-24T09:00:00+00:00"]
    assert fake_logfire.list_max_timestamps == ["2026-07-24T10:00:00+00:00"]
    assert fake_logfire.requested == [TRACE_ID_2, TRACE_ID_1]
    assert fake_logfire.requested_batches == [[TRACE_ID_2, TRACE_ID_1]]
    assert fake_logfire.batch_min_timestamps == ["2026-07-24T09:00:00+00:00"]
    assert len(payloads) == 1
    sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    assert [session.metadata["logfire.trace_ids"][0] for session in sessions] == [
        TRACE_ID_2,
        TRACE_ID_1,
    ]


async def test_fetch_by_time_window_yields_one_payload_per_distinct_session(
    fake_logfire: FakeLogfire,
) -> None:
    """Parse one session per distinct session id out of the batch payload."""
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(
                TRACE_ID_1,
                "2026-07-24T09:00:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(
                TRACE_ID_2,
                "2026-07-24T09:05:00Z",
                attributes={"session": {"id": "session-b"}},
            ),
        ]
    ]

    def _fetch(trace_ids: list[str]) -> list[dict[str, Any]]:
        sessions = {TRACE_ID_1: "session-a", TRACE_ID_2: "session-b"}
        return [
            row
            for trace_id in trace_ids
            for row in build_conversation_rows(trace_id, sessions[trace_id])
        ]

    fake_logfire.batch_builders = [_fetch]

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert len(payloads) == 1
    sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(sessions) == 2
    assert sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_2]
    assert sessions[1].metadata["logfire.trace_ids"] == [TRACE_ID_1]


async def test_fetch_by_time_window_groups_a_shared_session_into_one_payload(
    fake_logfire: FakeLogfire,
) -> None:
    """Group traces sharing a session id even when listed apart in the window.

    TRACE_ID_3 carries no session attribute, so it falls back to its own
    trace id and forms a separate session, keyed by that trace id.
    """
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(
                TRACE_ID_1,
                "2026-07-24T09:00:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(
                TRACE_ID_2,
                "2026-07-24T09:05:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(TRACE_ID_3, "2026-07-24T09:10:00Z"),
        ]
    ]

    def _fetch(trace_ids: list[str]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for trace_id in trace_ids:
            conversation = "session-a" if trace_id != TRACE_ID_3 else "solo"
            rows.extend(build_conversation_rows(trace_id, conversation))
        return rows

    fake_logfire.batch_builders = [_fetch]

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert len(payloads) == 1
    sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(sessions) == 2
    # TRACE_ID_3 starts after session-a's first trace, so it comes first.
    shared = sessions[1]
    assert shared.metadata["logfire.trace_ids"] == [TRACE_ID_1, TRACE_ID_2]
    assert {node.trace_id for node in shared.nodes} == {TRACE_ID_1, TRACE_ID_2}
    assert len(shared.nodes) == 2

    solo = sessions[0]
    assert solo.metadata["logfire.trace_ids"] == [TRACE_ID_3]


async def test_window_fetch_yields_newest_session_first(
    fake_logfire: FakeLogfire,
) -> None:
    """Yield the newest session first so a capped import keeps the newest.

    A session is ordered by its earliest trace, and its traces stay together
    in listing order.
    """
    session_ids = {TRACE_ID_1: "session-a", TRACE_ID_3: "session-a"}
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(
                TRACE_ID_1,
                "2026-07-24T09:00:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(TRACE_ID_2, "2026-07-24T09:05:00Z"),
            build_list_row(
                TRACE_ID_3,
                "2026-07-24T09:10:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(TRACE_ID_4, "2026-07-24T09:15:00Z"),
        ]
    ]

    def _fetch(trace_ids: list[str]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for trace_id in trace_ids:
            if trace_id in session_ids:
                rows.extend(build_conversation_rows(trace_id, session_ids[trace_id]))
            else:
                rows.extend(_standalone_rows(trace_id))
        return rows

    fake_logfire.batch_builders = [_fetch]

    [payload] = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert fake_logfire.requested_batches == [
        [TRACE_ID_4, TRACE_ID_2, TRACE_ID_1, TRACE_ID_3]
    ]
    assert [
        session.metadata["logfire.trace_ids"]
        for session in parse(payload, {})
        if isinstance(session, ImportedSession)
    ] == [[TRACE_ID_4], [TRACE_ID_2], [TRACE_ID_1, TRACE_ID_3]]


async def test_fetch_by_time_window_never_splits_a_session_across_batches(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a session's traces in one batch even when the cutoff falls mid-group."""
    monkeypatch.setattr(api_module, "TRACES_PER_BATCH", 1)
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(
                TRACE_ID_1,
                "2026-07-24T09:00:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(
                TRACE_ID_2,
                "2026-07-24T09:05:00Z",
                attributes={"session": {"id": "session-a"}},
            ),
            build_list_row(TRACE_ID_3, "2026-07-24T09:10:00Z"),
        ]
    ]

    def _fetch(trace_ids: list[str]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for trace_id in trace_ids:
            conversation = "session-a" if trace_id != TRACE_ID_3 else "solo"
            rows.extend(build_conversation_rows(trace_id, conversation))
        return rows

    fake_logfire.batch_builders = [_fetch, _fetch]

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    # A cutoff of one trace id would split session-a's two traces, but a
    # batch never closes mid-group, so it holds both instead. The newer
    # TRACE_ID_3 comes first.
    assert fake_logfire.requested_batches == [
        [TRACE_ID_3],
        [TRACE_ID_1, TRACE_ID_2],
    ]
    assert len(payloads) == 2
    shared_sessions = [
        session
        for session in parse(payloads[1], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(shared_sessions) == 1
    assert shared_sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_1, TRACE_ID_2]

    solo_sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(solo_sessions) == 1
    assert solo_sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_3]


async def test_fetch_by_time_window_batches_many_single_trace_sessions(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Issue one query per batch of trace ids and parse each batch's sessions."""
    monkeypatch.setattr(api_module, "TRACES_PER_BATCH", 2)
    trace_ids = [TRACE_ID_1, TRACE_ID_2, TRACE_ID_3, TRACE_ID_4, TRACE_ID_5]
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(trace_id, f"2026-07-24T09:0{index}:00Z")
            for index, trace_id in enumerate(trace_ids)
        ]
    ]
    fake_logfire.batch_builders = [rows_for_ids(_standalone_rows)] * 3

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert fake_logfire.requested_batches == [
        [TRACE_ID_5, TRACE_ID_4],
        [TRACE_ID_3, TRACE_ID_2],
        [TRACE_ID_1],
    ]
    assert len(payloads) == 3
    sessions = [
        session
        for payload in payloads
        for session in parse(payload, {})
        if isinstance(session, ImportedSession)
    ]
    assert [session.metadata["logfire.trace_ids"][0] for session in sessions] == [
        *reversed(trace_ids)
    ]


async def test_fetch_by_time_window_bounds_concurrency_across_groups(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound total in-flight batch fetches across groups by concurrency."""
    monkeypatch.setattr(api_module, "TRACES_PER_BATCH", 1)
    trace_ids = [TRACE_ID_1, TRACE_ID_2, TRACE_ID_3, TRACE_ID_4]
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(trace_id, f"2026-07-24T09:0{index}:00Z")
            for index, trace_id in enumerate(trace_ids)
        ]
    ]
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)] * len(trace_ids)
    # None of the traces share a session, so each is its own batch. Delays
    # scramble completion order relative to listing order, so the yielded
    # order proves stream_bounded restores it rather than happening to
    # already match it.
    fake_logfire.fetch_delays = [0.03, 0.01, 0.02, 0.0]

    payloads = await collect_payloads(
        fetch(
            {
                "since": "2026-07-24T09:00:00Z",
                "until": "2026-07-24T10:00:00Z",
                "concurrency": 2,
            }
        )
    )

    assert fake_logfire.peak_in_flight == 2
    assert len(payloads) == 4
    sessions = [
        session
        for payload in payloads
        for session in parse(payload, {})
        if isinstance(session, ImportedSession)
    ]
    assert [session.metadata["logfire.trace_ids"][0] for session in sessions] == [
        *reversed(trace_ids)
    ]


async def test_fetch_by_time_window_yields_newer_groups_before_an_older_fetch_fails(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Yield an already-completed batch's payload before a later batch's fetch fails."""
    monkeypatch.setattr(api_module, "TRACES_PER_BATCH", 1)
    fake_logfire.list_builders = [
        lambda: [
            build_list_row(TRACE_ID_1, "2026-07-24T09:00:00Z"),
            build_list_row(TRACE_ID_2, "2026-07-24T09:05:00Z"),
        ]
    ]

    def _fail(_: list[str]) -> list[dict[str, Any]]:
        raise RuntimeError("boom")

    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows), _fail]

    payloads = fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    first_payload = await anext(payloads)
    first_sessions = [
        item for item in parse(first_payload, {}) if isinstance(item, ImportedSession)
    ]
    assert first_sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_2]

    with pytest.raises(RuntimeError, match="boom"):
        await anext(payloads)


async def test_fetch_by_time_window_defaults_until_to_now(
    fake_logfire: FakeLogfire,
) -> None:
    """Default until to the current time when it is not given."""
    fake_logfire.list_builders = [list]
    before = datetime.now(UTC)

    await collect_payloads(fetch({"since": "2026-07-24T09:00:00Z"}))

    after = datetime.now(UTC)
    until = datetime.fromisoformat(fake_logfire.list_max_timestamps[0])
    assert until.tzinfo is not None
    assert before <= until <= after


async def test_fetch_by_time_window_yields_nothing_for_an_empty_listing(
    fake_logfire: FakeLogfire,
) -> None:
    """Yield nothing when the time window has no root traces."""
    fake_logfire.list_builders = [list]

    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
    )

    assert payloads == []
    assert fake_logfire.requested == []


async def test_fetch_waits_out_a_rate_limit_and_succeeds(
    fake_logfire: FakeLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sleep for the reported delay once, then fetch the unthrottled payload."""
    sleeps: list[float] = []

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(importer_module.asyncio, "sleep", _sleep)
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]
    fake_logfire.raise_once = httpx.HTTPStatusError(
        "rate limited",
        request=httpx.Request("POST", "https://logfire-api.test/v2/query"),
        response=httpx.Response(
            429,
            headers={"Retry-After": "5"},
            request=httpx.Request("POST", "https://logfire-api.test/v2/query"),
        ),
    )

    payloads = await collect_payloads(
        fetch({"trace_ids": [TRACE_ID_1], "since": "2026-07-24T09:00:00Z"})
    )

    assert sleeps == [5.0]
    assert len(payloads) == 1
    sessions = [
        session
        for session in parse(payloads[0], {})
        if isinstance(session, ImportedSession)
    ]
    assert len(sessions) == 1
    assert sessions[0].metadata["logfire.trace_ids"] == [TRACE_ID_1]


async def test_fetch_propagates_a_non_rate_limit_error(
    fake_logfire: FakeLogfire,
) -> None:
    """Propagate a request error unchanged, without retrying."""
    fake_logfire.raise_once = httpx.HTTPStatusError(
        "bad request",
        request=httpx.Request("POST", "https://logfire-api.test/v2/query"),
        response=httpx.Response(
            400, request=httpx.Request("POST", "https://logfire-api.test/v2/query")
        ),
    )

    with pytest.raises(httpx.HTTPStatusError):
        await collect_payloads(
            fetch({"trace_ids": [TRACE_ID_1], "since": "2026-07-24T09:00:00Z"})
        )


async def test_fetch_rejects_invalid_queries() -> None:
    """Reject a query that fails a fetch contract rule before the first yield."""
    with pytest.raises(ValueError, match="Extra inputs are not permitted"):
        async for _ in fetch({"trace_ids": [TRACE_ID_1], "extra": 1}):
            pass


@pytest.mark.parametrize("partial_rows", [[], [{"trace_id": TRACE_ID_1}]])
async def test_listing_stream_error_fails_instead_of_importing_partial_results(
    partial_rows: list[dict[str, str]],
    monkeypatch: pytest.MonkeyPatch,
    fake_logfire: FakeLogfire,
) -> None:
    """Expose query errors even when HTTP succeeded and data preceded the error."""

    async def post_query(*args: object) -> bytes:
        return (
            ndjson(partial_rows).rsplit(b"\n", 1)[0]
            + b'\n{"type":"error","message":"Query execution timed out"}'
        )

    monkeypatch.setattr(api_module, "_post_query", post_query)
    with pytest.raises(RuntimeError, match="Query execution timed out"):
        await collect_payloads(
            fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T10:00:00Z"})
        )
    assert fake_logfire.requested == []


@pytest.mark.parametrize("partial_data", [False, True])
async def test_trace_stream_error_fails_before_returning_payload(
    partial_data: bool, fake_logfire: FakeLogfire
) -> None:
    """Reject an HTTP-successful failed trace query before parsing partial data."""
    content = b'{"type":"error","message":"Query execution timed out"}'
    if partial_data:
        content = (
            ndjson(build_complete_rows(TRACE_ID_1)).rsplit(b"\n", 1)[0]
            + b"\n"
            + content
        )

    async with AsyncClient(
        base_url="https://logfire-api.test",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=content)
        ),
    ) as client:
        with pytest.raises(RuntimeError, match="Query execution timed out"):
            await api_module.fetch_trace(
                TRACE_ID_1, datetime(2026, 7, 24, tzinfo=UTC), client
            )


@pytest.mark.parametrize("params", [{}, {"source_instance": " explicit-project "}])
async def test_api_and_file_imports_share_project_identity(
    fake_logfire: FakeLogfire, params: dict[str, str]
) -> None:
    """Fetching records preserves the identity of an equivalent file export."""
    fake_logfire.batch_builders = [rows_for_ids(build_complete_rows)]
    [payload] = await collect_payloads(fetch({"trace_ids": [TRACE_ID_1]}))
    file_payload = json.dumps(build_complete_rows(TRACE_ID_1)).encode()

    [api_session] = list(parse(payload, params))
    [file_session] = list(parse(file_payload, params))

    assert fake_logfire.requested == [TRACE_ID_1]
    assert isinstance(api_session, ImportedSession)
    assert isinstance(file_session, ImportedSession)
    assert api_session.external_id == file_session.external_id
    expected_project = params.get("source_instance", "project-1").strip()
    assert api_session.external_id.startswith(f"{expected_project}:")
    assert api_session.metadata["logfire.project_id"] == "project-1"


async def test_fetch_trace_queries_the_token_region_with_the_logfire_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Query the read token's region with the Logfire SDK query timeout."""
    requests: list[httpx.Request] = []

    def _respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=ndjson(build_complete_rows(TRACE_ID_1)))

    monkeypatch.setenv("LOGFIRE_READ_TOKEN", "pylf_v1_eu_test")
    monkeypatch.setattr(
        api_module,
        "AsyncLogfireQueryClient",
        partial(AsyncLogfireQueryClient, transport=httpx.MockTransport(_respond)),
    )

    await api_module.fetch_trace(TRACE_ID_1, datetime(2026, 7, 24, tzinfo=UTC))

    [request] = requests
    assert request.url == "https://logfire-eu.pydantic.dev/v2/query"
    assert request.headers["authorization"] == "Bearer pylf_v1_eu_test"
    # A bare httpx client times out after 5 seconds, which large records
    # queries can exceed.
    assert request.extensions["timeout"]["read"] >= 30.0


def _serve_records(
    monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]], maximum: int = 10_000
) -> FakeRecordsTable:
    """Route Query API requests to a table that caps rows like the real API."""
    table = FakeRecordsTable(rows, maximum)
    monkeypatch.setenv("LOGFIRE_READ_TOKEN", "pylf_v1_eu_test")
    monkeypatch.setattr(
        api_module,
        "AsyncLogfireQueryClient",
        partial(AsyncLogfireQueryClient, transport=httpx.MockTransport(table.respond)),
    )
    return table


def _build_session_rows(traces: int, per_session: int) -> list[dict[str, Any]]:
    """Build traces of two spans, several of them starting at the same second."""
    return [
        row
        for index in range(traces)
        for row in build_conversation_rows(
            f"{index:032x}",
            f"conversation-{index // per_session:04d}",
            start_timestamp=f"2026-07-24T10:{index // 180:02}:{index // 3 % 60:02}Z",
        )
    ]


async def _fetch_window_sessions() -> list[ImportedSession]:
    """Fetch and parse the window the built session rows start in."""
    payloads = await collect_payloads(
        fetch({"since": "2026-07-24T09:00:00Z", "until": "2026-07-24T12:00:00Z"})
    )
    sessions = [session for payload in payloads for session in parse(payload, {})]
    return [session for session in sessions if isinstance(session, ImportedSession)]


async def test_window_fetch_lists_more_roots_than_the_default_row_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Import every session when the window holds over 100 traces."""
    _serve_records(monkeypatch, _build_session_rows(traces=250, per_session=5))

    sessions = await _fetch_window_sessions()

    assert [session.external_id for session in sessions] == [
        f"project-1:conversation-{index:04d}" for index in reversed(range(50))
    ]
    assert {len(session.metadata["logfire.trace_ids"]) for session in sessions} == {5}


@pytest.mark.parametrize("limit", [1, 2, 4, 7])
async def test_window_fetch_pages_past_the_maximum_row_limit(
    monkeypatch: pytest.MonkeyPatch, limit: int
) -> None:
    """Page through roots and spans, ties across page boundaries included."""
    monkeypatch.setattr(api_module, "ROOT_ROWS_PER_PAGE", limit)
    monkeypatch.setattr(api_module, "_ROW_LIMIT", limit)
    table = _serve_records(
        monkeypatch, _build_session_rows(traces=40, per_session=4), maximum=limit
    )

    sessions = await _fetch_window_sessions()

    assert max(table.row_counts) == limit
    assert [session.external_id for session in sessions] == [
        f"project-1:conversation-{index:04d}" for index in reversed(range(10))
    ]
    for session in sessions:
        assert len(session.metadata["logfire.trace_ids"]) == 4
        # Each trace holds its root span and one model call below it.
        assert [len(node.children) for node in session.nodes] == [1] * 4


async def test_fetch_trace_reads_every_page(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read a trace holding more spans than one query may return."""
    monkeypatch.setattr(api_module, "_ROW_LIMIT", 3)
    rows = [build_row(f"span-{index}", TRACE_ID_1) for index in range(10)]
    _serve_records(monkeypatch, rows, maximum=3)

    content = await api_module.fetch_trace(
        TRACE_ID_1, datetime(2026, 7, 24, tzinfo=UTC)
    )

    assert [row["span_id"] for row in json.loads(content)["rows"]] == [
        row["span_id"] for row in rows
    ]


async def test_wait_for_trace_sees_open_roots_past_the_default_row_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep polling while a root beyond the first 100 rows has not ended."""
    rows = [build_row(f"span-{index:03d}", TRACE_ID_1) for index in range(150)]
    rows[-1]["end_timestamp"] = None
    _serve_records(monkeypatch, rows)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            api_module.wait_for_trace(TRACE_ID_1, datetime(2026, 7, 24, tzinfo=UTC)),
            timeout=0.2,
        )
