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
"""Window imports read traces in batches of exact trace ids."""

from collections.abc import Sequence
from contextlib import aclosing
from typing import Any

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession
from kitaru_langfuse_importer import api as api_module
from kitaru_langfuse_importer.api import fetch
from kitaru_langfuse_importer.importer import parse

from ..fetch_helpers import collect_payloads
from .fixtures import FakeLangfuseClient, build_observation_v2

_WINDOW = {"since": "2026-07-24T10:00:00Z", "until": "2026-07-24T11:00:00Z"}


def _seed_sessions(
    fake: FakeLangfuseClient, sessions: int, traces: int, children: int = 2
) -> None:
    """Seed sessions whose traces each hold a root and some children."""
    for session in range(sessions):
        for turn in range(traces):
            trace_id = f"s{session}-t{turn}"
            start = f"2026-07-24T10:{session:02d}:{turn:02d}Z"
            fake.observations.append(
                build_observation_v2(
                    f"{trace_id}-root",
                    trace_id,
                    session_id=f"session-{session}",
                    start_time=start,
                    end_time=start,
                )
            )
            fake.observations.extend(
                build_observation_v2(
                    f"{trace_id}-child-{child}",
                    trace_id,
                    parent_id=f"{trace_id}-root",
                    start_time=start,
                    end_time=start,
                )
                for child in range(children)
            )


def _full_reads(fake: FakeLangfuseClient) -> list[dict[str, Any]]:
    return [
        call
        for call in fake.observation_calls
        if "filter" in call and call["fields"] != "core,basic"
    ]


def _sessions(
    payload: bytes | ImportFailure, params: dict[str, Any] | None = None
) -> list[ImportedSession]:
    assert isinstance(payload, bytes), payload
    sessions = list(parse(payload, params or {}))
    assert all(isinstance(item, ImportedSession) for item in sessions)
    return [item for item in sessions if isinstance(item, ImportedSession)]


def _trace_ids(payloads: Sequence[bytes | ImportFailure]) -> list[list[str]]:
    return [
        item.metadata["langfuse.trace_ids"]
        for payload in payloads
        for item in _sessions(payload)
    ]


async def test_window_reads_scale_with_observations_not_traces(fake_langfuse):
    _seed_sessions(fake_langfuse, sessions=30, traces=10)
    payloads = await collect_payloads(fetch(_WINDOW))
    assert len(payloads) == 30
    # Newest session first, each session's traces in chronological order.
    assert _trace_ids(payloads)[0] == [f"s29-t{turn}" for turn in range(10)]
    assert [len(batch) for batch in fake_langfuse.batches] == [50] * 6
    # 900 observations: 2 scan pages and 6 batched reads, against one read
    # per trace (300) before.
    assert len(fake_langfuse.observation_calls) == 8


async def test_identical_sessions_to_per_trace_reads(fake_langfuse):
    _seed_sessions(fake_langfuse, sessions=4, traces=3)
    window = await collect_payloads(fetch(_WINDOW))
    trace_ids = [trace_id for ids in _trace_ids(window) for trace_id in ids]
    by_id = await collect_payloads(fetch({"trace_ids": trace_ids, "concurrency": 1}))
    assert sorted(window) == sorted(by_id)


async def test_capped_window_stops_reading_after_the_newest_sessions(fake_langfuse):
    _seed_sessions(fake_langfuse, sessions=30, traces=10)
    async with aclosing(fetch({**_WINDOW, "concurrency": 1})) as payloads:
        first = await anext(payloads)
    assert _trace_ids([first]) == [[f"s29-t{turn}" for turn in range(10)]]
    # Only the first batch, five sessions, was read in full.
    assert fake_langfuse.batches == [
        [f"s{session}-t{turn}" for session in range(29, 24, -1) for turn in range(10)]
    ]


async def test_children_after_until_and_after_their_root_ended_are_kept(
    fake_langfuse,
):
    fake_langfuse.observations = [
        build_observation_v2(
            "root",
            "trace",
            start_time="2026-07-24T10:30:00Z",
            end_time="2026-07-24T10:30:01Z",
        ),
        # Nothing in the window hints at this child: it starts after the
        # root ended and after until.
        build_observation_v2(
            "late",
            "trace",
            parent_id="root",
            session_id="conversation",
            start_time="2026-07-24T12:00:00Z",
            end_time="2026-07-24T12:00:01Z",
        ),
        build_observation_v2("older-root", "older", start_time="2026-07-24T09:59:00Z"),
        build_observation_v2(
            "older-child",
            "older",
            parent_id="older-root",
            start_time="2026-07-24T10:10:00Z",
        ),
    ]
    [payload] = await collect_payloads(fetch(_WINDOW))
    [session] = _sessions(payload)
    assert session.external_id == "project-1:conversation"
    assert session.metadata["langfuse.trace_ids"] == ["trace"]
    assert len(session.nodes[0].children) == 1


async def test_listed_metadata_keys_are_expanded_in_the_first_read(fake_langfuse):
    fake_langfuse.observations = [
        build_observation_v2("root", "trace", metadata={"thread": "x" * 300})
    ]
    await collect_payloads(fetch(_WINDOW))
    [read] = _full_reads(fake_langfuse)
    assert read["expand_metadata"] == "attributes,resourceAttributes,thread"


async def test_metadata_keys_outside_the_window_are_read_again_expanded(
    fake_langfuse, monkeypatch
):
    fake_langfuse.observations = [
        build_observation_v2("root", "trace", start_time="2026-07-24T10:30:00Z"),
        build_observation_v2(
            "late",
            "trace",
            parent_id="root",
            metadata={"thread": "truncated"},
            start_time="2026-07-24T12:00:00Z",
        ),
    ]
    original = fake_langfuse.async_api.observations.get_many

    async def get_many(**kwargs):
        response = await original(**kwargs)
        if "thread" in kwargs["expand_metadata"].split(","):
            return response.model_copy(
                update={
                    "data": [
                        row.model_copy(update={"metadata": {"thread": "x" * 300}})
                        if row.metadata
                        else row
                        for row in response.data
                    ]
                }
            )
        return response

    monkeypatch.setattr(fake_langfuse.async_api.observations, "get_many", get_many)
    [payload] = await collect_payloads(fetch(_WINDOW))
    [session] = _sessions(payload, {"join_on": "metadata.thread"})
    assert session.metadata["langfuse.session_id"] == "x" * 300
    assert [call["expand_metadata"] for call in _full_reads(fake_langfuse)] == [
        "attributes,resourceAttributes",
        "attributes,resourceAttributes,thread",
    ]


async def test_missing_session_context_is_resolved_in_one_identity_read(
    fake_langfuse,
):
    for index in range(3):
        fake_langfuse.observations += [
            build_observation_v2(f"root-{index}", f"trace-{index}"),
            build_observation_v2(
                f"late-{index}",
                f"trace-{index}",
                parent_id=f"root-{index}",
                session_id="conversation",
                start_time="2026-07-24T12:00:00Z",
            ),
        ]
    [payload] = await collect_payloads(fetch(_WINDOW))
    assert _trace_ids([payload]) == [["trace-0", "trace-1", "trace-2"]]
    identities = [
        call
        for call in fake_langfuse.observation_calls
        if call["fields"] == "core,basic"
    ]
    assert len(identities) == 1


def test_reads_keep_sessions_together_within_the_limits(monkeypatch):
    monkeypatch.setattr(api_module, "TRACES_PER_READ", 4)
    assert api_module._split_reads([["a", "b"], ["c", "d", "e"], ["f"]], {}) == [
        ["a", "b"],
        ["c", "d", "e", "f"],
    ]
    # A session larger than a read spans several reads.
    assert api_module._split_reads([["a", "b", "c", "d", "e"]], {}) == [
        ["a", "b", "c", "d"],
        ["e"],
    ]
    monkeypatch.setattr(api_module, "_MAX_READ_QUERY_LENGTH", 30)
    assert api_module._split_reads(
        [["a"], ["b"], ["c"]], {"b": {"k" * 20}, "c": {"k" * 20}}
    ) == [["a", "b", "c"]]
    assert api_module._split_reads([["a"], ["b"]], {"b": {"k" * 30}}) == [
        ["a"],
        ["b"],
    ]
