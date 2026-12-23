"""Tests for the shared MCP App `context` envelope and hosted read-only copy."""

from typing import Any, cast

from mcp.types import CallToolResult, TextContent
from tests.mcp.experiment_view_fakes import World
from tests.mcp.mcp_fakes import build_server_context
from tests.mcp.test_failure_matrix import _failing_group, _FakeClient
from tests.mcp.test_session_viewer import _call, _Client

from kitaru.api_models.v1.info import ServerInfoResponse
from kitaru.mcp.context import _get_validated_url, build_context
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.settings import CapabilityMode, MCPSettings


class _HostRateLimitedError(Exception):
    """Non-API exception raised by a host wrapper around `KitaruAPIClient`."""


async def test_hosted_read_only_mode_uses_reconnect_copy_and_hosted_context() -> None:
    client = _Client()
    settings = MCPSettings(mode=CapabilityMode.READ_ONLY, hosted=True)
    server, context = build_server_context(client, settings=settings)

    result = await server.call_tool(
        "kitaru_session_view",
        {"request": {"session_id": str(client.session_id)}},
        context=context,
    )
    assert isinstance(result, CallToolResult)
    envelope = cast(dict[str, Any], result.structured_content)
    text = cast(TextContent, result.content[0]).text

    assert "--mode standard" not in text
    assert "Reconnect with Write access" in text
    assert envelope["context"] == {
        "is_pro": None,
        "server_version": None,
        "features": None,
        "access_level": "read",
        "can_write": False,
        "hosted": True,
        "multi_workspace": False,
        "dashboard_url": None,
        "brand_url": None,
    }

    view_env = await _call(
        server,
        context,
        "kitaru_viewer_read",
        {
            "operation": "view",
            "session_id": str(client.session_id),
            "viewer": "default",
        },
    )
    assert view_env["data"]["capabilities"] == {
        "mode": "read-only",
        "can_write": False,
    }
    assert view_env["context"] == {
        "is_pro": True,
        "server_version": "0.29.0",
        "features": None,
        "access_level": "read",
        "can_write": False,
        "hosted": True,
        "multi_workspace": False,
        "dashboard_url": "https://pro.internal.example/kitaru-workspaces/ws-1",
        "brand_url": "https://pro.internal.example",
    }


async def test_hosted_read_only_server_uses_deployment_copy() -> None:
    client = _Client()
    settings = MCPSettings(
        mode=CapabilityMode.READ_ONLY,
        hosted=True,
        read_only_server=True,
    )
    server, context = build_server_context(client, settings=settings)

    result = await server.call_tool(
        "kitaru_session_view",
        {"request": {"session_id": str(client.session_id)}},
        context=context,
    )
    assert isinstance(result, CallToolResult)
    envelope = cast(dict[str, Any], result.structured_content)
    text = cast(TextContent, result.content[0]).text

    assert "--mode standard" not in text
    assert "Reconnect with Write access" not in text
    assert "read-only" in text
    assert envelope["context"]["server_read_only"] is True


async def test_session_view_does_not_call_server_info() -> None:
    calls = 0

    class _ExplodingInfo:
        async def get(self) -> ServerInfoResponse:
            nonlocal calls
            calls += 1
            raise _HostRateLimitedError("rate limited")

    client = _Client()
    client.info = cast(Any, _ExplodingInfo())
    server, context = build_server_context(
        client, settings=MCPSettings(mode=CapabilityMode.READ_ONLY)
    )

    result = await server.call_tool(
        "kitaru_session_view",
        {"request": {"session_id": str(client.session_id)}},
        context=context,
    )
    assert isinstance(result, CallToolResult)
    assert not result.is_error
    assert calls == 0
    envelope = cast(dict[str, Any], result.structured_content)
    assert envelope["context"]["is_pro"] is None
    assert envelope["context"]["features"] is None


async def test_experiment_view_resolves_info_and_survives_host_errors() -> None:
    world = World()
    server, context = build_server_context(
        world, settings=MCPSettings(mode=CapabilityMode.READ_ONLY)
    )

    result = await server.call_tool(
        "kitaru_experiment_view", {"request": {}}, context=context
    )
    assert isinstance(result, CallToolResult)
    assert not result.is_error
    envelope = cast(dict[str, Any], result.structured_content)
    assert envelope["context"] == {
        "is_pro": True,
        "server_version": "0.29.0",
        "features": None,
        "access_level": "read",
        "can_write": False,
        "hosted": False,
        "multi_workspace": False,
        "dashboard_url": "https://pro.internal.example/kitaru-workspaces/ws-1",
        "brand_url": "https://pro.internal.example",
    }

    class _RateLimitedInfo:
        async def get(self) -> ServerInfoResponse:
            raise _HostRateLimitedError("rate limited")

    world.info = cast(Any, _RateLimitedInfo())
    fallback = await server.call_tool(
        "kitaru_experiment_view", {"request": {}}, context=context
    )
    assert isinstance(fallback, CallToolResult)
    assert not fallback.is_error
    fallback_env = cast(dict[str, Any], fallback.structured_content)
    assert fallback_env["context"] == {
        "is_pro": None,
        "server_version": None,
        "features": None,
        "access_level": "read",
        "can_write": False,
        "hosted": False,
        "multi_workspace": False,
        "dashboard_url": None,
        "brand_url": None,
    }


async def test_failure_matrix_leaves_unknown_pro_and_features_null() -> None:
    server, context = build_server_context(
        _FakeClient(_failing_group()),
        settings=MCPSettings(mode=CapabilityMode.READ_ONLY),
    )

    result = await server.call_tool(
        "kitaru_failure_matrix", {"request": {}}, context=context
    )
    assert isinstance(result, CallToolResult)
    assert not result.is_error
    envelope = cast(dict[str, Any], result.structured_content)
    assert envelope["context"]["is_pro"] is None
    assert envelope["context"]["features"] is None
    assert envelope["context"]["server_version"] is None
    assert envelope["context"]["brand_url"] is None


async def test_viewer_read_preserves_info_and_prefers_dashboard_origin() -> None:
    pro_no_dashboard = ServerInfoResponse(
        version="0.29.0",
        auth_scheme="control_plane",
        control_plane_api_url="https://pro.internal.example/api",
        dashboard_url=None,
    )
    client = _Client(info=pro_no_dashboard)
    server, context = build_server_context(
        client, settings=MCPSettings(mode=CapabilityMode.READ_ONLY)
    )
    view_env = await _call(
        server,
        context,
        "kitaru_viewer_read",
        {
            "operation": "view",
            "session_id": str(client.session_id),
            "viewer": "default",
        },
    )
    assert view_env["context"]["is_pro"] is True
    assert view_env["context"]["server_version"] == "0.29.0"
    assert view_env["context"]["brand_url"] == "https://cloud.zenml.io"
    assert view_env["context"]["features"] is None

    # OSS server reports `is_pro: False` and no `brand_url`.
    oss_info = ServerInfoResponse(
        version="0.29.0",
        auth_scheme="none",
        control_plane_api_url=None,
        dashboard_url="http://localhost:8237",
    )
    state = MCPServerState(MCPSettings(), cast(Any, client))
    oss_built = build_context(
        state, info=oss_info, dashboard_url=oss_info.dashboard_url
    )
    assert oss_built["is_pro"] is False
    assert oss_built["brand_url"] is None
    assert oss_built["features"] is None

    # Self-hosted Pro prefers dashboard origin over cloud.zenml.io.
    pro_built = build_context(
        state,
        info=pro_no_dashboard,
        dashboard_url="https://pro.internal.example/kitaru-workspaces/ws-1",
    )
    assert pro_built["brand_url"] == "https://pro.internal.example"

    # Malformed and credentialed URLs return None safely.
    for bad in (
        "https://[bad",
        "https://user:pass@cloud.zenml.io",
        "https://cloud.zenml.io?token=abc",
        "javascript:alert(1)",
    ):
        assert _get_validated_url(bad) is None, bad
