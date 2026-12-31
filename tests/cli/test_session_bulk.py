#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Bounded session mutations with ordered results and safe early exits."""

import asyncio
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from kitaru.api_models.v1.session import SessionListParams
from kitaru.api_models.v1.tag import TagLinkCreateRequest, TagResourceType
from kitaru.cli.output import CLIError
from kitaru.cli.session_delete import delete_sessions
from kitaru.cli.sessions import _tag_imported_sessions
from kitaru.client.exceptions import APIError


async def test_tagging_overlaps_writes_and_requests_full_pages() -> None:
    task_id = uuid.uuid4()
    ids = [uuid.uuid4() for _ in range(500)]
    tags = {name: uuid.uuid4() for name in ("red", "blue")}
    links: list[tuple[uuid.UUID, uuid.UUID]] = []
    sizes: list[int] = []
    active = peak = 0

    async def sessions(params: SessionListParams):
        sizes.append(params.size)
        for session_id in ids:
            yield SimpleNamespace(id=session_id)

    async def find_tag(params: Any):
        yield SimpleNamespace(id=tags[params.filter.value])

    async def link(tag_id: uuid.UUID, request: TagLinkCreateRequest) -> None:
        nonlocal active, peak
        active += 1
        peak = max(active, peak)
        await asyncio.sleep(0)
        assert request.resource_type is TagResourceType.SESSION
        links.append((tag_id, request.resource_id))
        active -= 1

    client = SimpleNamespace(
        sessions=SimpleNamespace(iter=sessions),
        tags=SimpleNamespace(iter=find_tag, create_link=link),
    )
    assert await _tag_imported_sessions(client, task_id, list(tags)) == len(ids)
    assert len(links) == len(ids) * len(tags)
    assert set(links) == {(tag, session) for tag in tags.values() for session in ids}
    assert sizes == [1000]
    assert 1 < peak <= 8


async def test_tagging_failure_finishes_only_the_current_writes() -> None:
    ids = [uuid.uuid4() for _ in range(20)]
    tags = {name: uuid.uuid4() for name in ("red", "blue")}
    attempted: list[tuple[uuid.UUID, uuid.UUID]] = []
    failure = APIError(403, "denied")

    async def sessions(params: SessionListParams):
        for session_id in ids:
            yield SimpleNamespace(id=session_id)

    async def find_tag(params: Any):
        yield SimpleNamespace(id=tags[params.filter.value])

    async def link(tag_id: uuid.UUID, request: TagLinkCreateRequest) -> None:
        attempted.append((tag_id, request.resource_id))
        await asyncio.sleep(0)
        if request.resource_id == ids[0]:
            raise failure

    client = SimpleNamespace(
        sessions=SimpleNamespace(iter=sessions),
        tags=SimpleNamespace(iter=find_tag, create_link=link),
    )
    with pytest.raises(APIError) as raised:
        await _tag_imported_sessions(client, uuid.uuid4(), list(tags))
    assert raised.value is failure
    assert 1 < len(attempted) <= 8
    assert {tag_id for tag_id, _ in attempted} == {tags["red"]}


async def test_filtered_delete_collects_selection_then_overlaps_in_order() -> None:
    ids = [uuid.uuid4() for _ in range(25)]
    active = peak = 0
    selected = False
    completed: list[uuid.UUID] = []

    async def sessions(params: SessionListParams):
        nonlocal selected
        assert params.size == 1000
        for session_id in ids:
            yield SimpleNamespace(id=session_id)
        selected = True

    async def delete(session_id: uuid.UUID) -> None:
        nonlocal active, peak
        assert selected
        active += 1
        peak = max(active, peak)
        await asyncio.sleep(0)
        if session_id == ids[1]:
            await asyncio.sleep(0)
        completed.append(session_id)
        active -= 1

    result = await delete_sessions(
        SimpleNamespace(sessions=SimpleNamespace(iter=sessions, delete=delete)),
        None,
        sessions_file=None,
        filter='{"field":"status","op":"eq","value":"failed"}',
        force=True,
    )
    assert 1 < peak <= 8
    assert set(completed) == set(ids)
    assert result.item == {
        "deleted_ids": list(map(str, ids)),
        "deleted_count": len(ids),
    }


@pytest.mark.parametrize(
    "error",
    [
        APIError(401, "unauthorized"),
        APIError(403, "denied"),
        APIError(503, "busy"),
        OSError("offline"),
    ],
)
async def test_fatal_first_delete_stops_before_other_writes(error: Exception) -> None:
    ids = [uuid.uuid4() for _ in range(12)]
    attempted: list[uuid.UUID] = []

    async def delete(session_id: uuid.UUID) -> None:
        attempted.append(session_id)
        await asyncio.sleep(0)
        raise error

    with pytest.raises(type(error)) as raised:
        await delete_sessions(
            SimpleNamespace(sessions=SimpleNamespace(delete=delete)),
            list(map(str, ids)),
            sessions_file=None,
            filter=None,
            force=True,
        )
    assert raised.value is error
    assert attempted == ids[:1]


async def test_fatal_delete_accounts_for_in_flight_writes_and_stops() -> None:
    ids = [uuid.uuid4() for _ in range(30)]
    attempted: list[uuid.UUID] = []
    completed: set[uuid.UUID] = set()

    async def delete(session_id: uuid.UUID) -> None:
        attempted.append(session_id)
        await asyncio.sleep(0)
        if session_id == ids[1]:
            raise APIError(503, "busy")
        await asyncio.sleep(0)
        completed.add(session_id)

    with pytest.raises(CLIError) as raised:
        await delete_sessions(
            SimpleNamespace(sessions=SimpleNamespace(delete=delete)),
            list(map(str, ids)),
            sessions_file=None,
            filter=None,
            force=True,
        )
    assert 2 < len(attempted) <= 9
    assert completed == set(attempted) - {ids[1]}
    assert raised.value.kind == "partial_failure"
    assert raised.value.details == {
        "deleted_ids": [str(item) for item in ids if item in completed],
        "deleted_count": len(completed),
        "failed_count": 1,
        "failures": [{"id": str(ids[1]), "status_code": 503, "detail": "busy"}],
    }


async def test_cancelling_delete_drains_the_current_batch() -> None:
    ids = [uuid.uuid4() for _ in range(12)]
    started = asyncio.Event()
    active: set[uuid.UUID] = set()

    async def delete(session_id: uuid.UUID) -> None:
        if session_id == ids[0]:
            return
        active.add(session_id)
        if len(active) > 1:
            started.set()
        try:
            await asyncio.Event().wait()
        finally:
            if session_id == ids[2]:
                for _ in range(4):
                    await asyncio.sleep(0)
            active.remove(session_id)

    async with asyncio.timeout(2):
        task = asyncio.create_task(
            delete_sessions(
                SimpleNamespace(sessions=SimpleNamespace(delete=delete)),
                list(map(str, ids)),
                sessions_file=None,
                filter=None,
                force=True,
            )
        )
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not active


async def test_truncated_failures_still_classify_mixed_delete_errors() -> None:
    ids = [uuid.uuid4() for _ in range(51)]

    async def delete(session_id: uuid.UUID) -> None:
        if session_id == ids[-1]:
            raise APIError(503, "busy")
        raise APIError(409, "referenced")

    with pytest.raises(CLIError) as raised:
        await delete_sessions(
            SimpleNamespace(sessions=SimpleNamespace(delete=delete)),
            list(map(str, ids)),
            sessions_file=None,
            filter=None,
            force=True,
        )
    assert raised.value.kind == "partial_failure"
    assert raised.value.details["failed_count"] == 51
    assert len(raised.value.details["failures"]) == 50
    assert raised.value.details["failures_truncated"] is True
