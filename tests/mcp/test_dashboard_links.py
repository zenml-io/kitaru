#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Dashboard metadata is shared only within one MCP server state."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.client.exceptions import APIError
from kitaru.mcp import cache
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.links import get_dashboard_info
from kitaru.mcp.settings import MCPSettings


def _state(get: Any, *, stateless: bool = False) -> MCPServerState:
    client = SimpleNamespace(
        base_url="https://api.example.com", info=SimpleNamespace(get=get)
    )
    return MCPServerState(MCPSettings(stateless=stateless), cast(Any, client))


@pytest.mark.parametrize("base", [None, "https://dashboard.example.com"])
async def test_concurrent_and_later_lookups_share_successful_info(
    base: str | None,
) -> None:
    info = ServerInfoResponse(
        version="1", auth_scheme=AuthScheme.NONE, dashboard_url=base
    )
    calls = 0

    async def get() -> ServerInfoResponse:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return info

    state = _state(get)
    expected = (info if base else None, base, [])
    assert (
        await asyncio.gather(
            *(get_dashboard_info(state, warning="failed") for _ in range(3))
        )
        == [expected] * 3
    )
    assert await get_dashboard_info(state, warning="failed") == expected
    assert calls == 1
    assert await get_dashboard_info(_state(get), warning="failed") == expected
    assert calls == 2


async def test_dashboard_lookup_retries_after_error_and_rejects_unsafe_urls() -> None:
    info = ServerInfoResponse(version="1", auth_scheme=AuthScheme.NONE, ui_version="1")
    unsafe = info.model_copy(
        update={"dashboard_url": "https://user:secret@example.com"}
    )
    get = AsyncMock(side_effect=[APIError(503, "busy"), unsafe, info])
    state = _state(get)
    for warning in ("unavailable", "unsafe"):
        assert await get_dashboard_info(state, warning=warning) == (
            None,
            None,
            [warning],
        )
    for _ in range(2):
        assert await get_dashboard_info(state, warning="failed") == (
            info,
            "https://api.example.com",
            [],
        )
    assert get.await_count == 3


@pytest.mark.parametrize("stateless", [False, True])
async def test_dashboard_info_refreshes_after_expiry_or_when_stateless(
    monkeypatch: pytest.MonkeyPatch, stateless: bool
) -> None:
    now = 0.0
    monkeypatch.setattr(cache, "time", SimpleNamespace(monotonic=lambda: now))
    info = ServerInfoResponse(version="1", auth_scheme=AuthScheme.NONE)
    updated = info.model_copy(update={"dashboard_url": "https://new.example.com"})
    state = _state(AsyncMock(side_effect=[info, updated]), stateless=stateless)
    assert await get_dashboard_info(state, warning="failed") == (None, None, [])
    if not stateless:
        now += 301
    assert await get_dashboard_info(state, warning="failed") == (
        updated,
        "https://new.example.com",
        [],
    )


async def test_dashboard_info_never_crosses_server_origins() -> None:
    info = ServerInfoResponse(version="1", auth_scheme=AuthScheme.NONE, ui_version="1")
    state = _state(AsyncMock(return_value=info))
    assert (await get_dashboard_info(state, warning="failed"))[
        1
    ] == "https://api.example.com"
    cast(Any, state.client).base_url = "https://second.example.com"
    assert (await get_dashboard_info(state, warning="failed"))[
        1
    ] == "https://second.example.com"
