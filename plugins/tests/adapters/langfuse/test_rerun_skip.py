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
"""Skipping sessions an earlier import stored before reading their traces."""

from collections.abc import Sequence
from typing import Any

import pytest

from kitaru.task.import_context import ImportContext, provide_import_context
from kitaru_langfuse_importer.api import fetch

from .fixtures import FakeLangfuseClient, build_observation_v2
from .test_api import collect_payloads

_WINDOW = {"since": "2026-07-24T10:00:00Z", "until": "2026-07-24T11:00:00Z"}


def _seed(
    fake: FakeLangfuseClient, sessions: list[str | None], project_id: str = "project-1"
) -> list[str]:
    trace_ids = [f"trace-{index}" for index in range(len(sessions))]
    for index, (trace_id, session_id) in enumerate(
        zip(trace_ids, sessions, strict=True)
    ):
        fake.observations.append(
            build_observation_v2(
                f"root-{index}",
                trace_id,
                session_id=session_id,
                project_id=project_id if index == 0 else "project-1",
                start_time=f"2026-07-24T10:{index:02d}:00Z",
                end_time=f"2026-07-24T10:{index:02d}:01Z",
            )
        )
    return trace_ids


def _context(
    existing: set[str], lookups: list[list[str]], params: dict[str, Any] | None = None
) -> ImportContext:
    async def find_existing(external_ids: Sequence[str]) -> set[str]:
        lookups.append(list(external_ids))
        return existing & set(external_ids)

    return ImportContext(params=params or {}, find_existing=find_existing)


async def test_stored_sessions_are_not_read_again(fake_langfuse):
    trace_ids = _seed(fake_langfuse, ["conv-a", "conv-a", "conv-b", None])
    lookups: list[list[str]] = []
    context = _context({"project-1:conv-a", f"project-1:{trace_ids[3]}"}, lookups)
    with provide_import_context(context):
        payloads = await collect_payloads(fetch(_WINDOW))
    assert lookups == [
        ["project-1:conv-a", "project-1:conv-b", f"project-1:{trace_ids[3]}"]
    ]
    assert fake_langfuse.requested == [trace_ids[2]]
    assert len(payloads) == 1


async def test_explicit_source_instance_names_the_lookup(fake_langfuse):
    trace_ids = _seed(fake_langfuse, ["conv-a"])
    lookups: list[list[str]] = []
    context = _context({"mine:conv-a"}, lookups, {"source_instance": "mine"})
    with provide_import_context(context):
        assert await collect_payloads(fetch(_WINDOW)) == []
    assert lookups == [["mine:conv-a"]]
    assert trace_ids[0] not in fake_langfuse.requested


@pytest.mark.parametrize(
    "params", [{"join_on": "metadata.thread"}, {"join_key": "k", "join_path": "m"}]
)
async def test_custom_join_reads_everything(fake_langfuse, params):
    trace_ids = _seed(fake_langfuse, ["conv-a"])
    lookups: list[list[str]] = []
    with provide_import_context(_context({"project-1:conv-a"}, lookups, params)):
        await collect_payloads(fetch(_WINDOW))
    assert lookups == []
    assert fake_langfuse.requested == trace_ids


async def test_ambiguous_project_reads_everything(fake_langfuse):
    trace_ids = _seed(fake_langfuse, ["conv-a", "conv-b"], project_id="project-2")
    lookups: list[list[str]] = []
    with provide_import_context(_context({"project-1:conv-b"}, lookups)):
        await collect_payloads(fetch(_WINDOW))
    assert lookups == []
    assert fake_langfuse.requested == trace_ids[::-1]


async def test_exact_ids_are_read_without_lookup(fake_langfuse):
    trace_ids = _seed(fake_langfuse, ["conv-a"])
    lookups: list[list[str]] = []
    with provide_import_context(_context({"project-1:conv-a"}, lookups)):
        await collect_payloads(fetch({"trace_ids": trace_ids}))
    assert lookups == []
    assert fake_langfuse.requested == trace_ids
