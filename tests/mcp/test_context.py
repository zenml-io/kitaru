"""Tests for the shared MCP App `context` envelope and hosted read-only copy."""

from typing import Any, cast

from mcp.types import CallToolResult, TextContent
from tests.mcp.mcp_fakes import build_server_context
from tests.mcp.test_session_viewer import _call, _Client

from kitaru.api_models.v1.info import ServerInfoResponse
from kitaru.mcp.context import _safe_http_url, build_context
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.settings import CapabilityMode, MCPSettings


async def test_hosted_read_only_mode_uses_reconnect_copy_and_hosted_context() -> None:
    client = _Client()
    settings = MCPSettings(
        mode=CapabilityMode.READ_ONLY,
        hosted=True,
        multi_workspace=True,
        access_level="read",
        brand_url="https://cloud.zenml.io",
        is_pro=True,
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
    assert "Reconnect with Write access" in text
    assert envelope["context"] == {
        "is_pro": True,
        "server_version": None,
        "features": [],
        "access_level": "read",
        "can_write": False,
        "hosted": True,
        "multi_workspace": True,
        "dashboard_url": None,
        "brand_url": "https://cloud.zenml.io",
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
        "hosted": True,
    }
    assert view_env["context"]["hosted"] is True
    assert view_env["context"]["multi_workspace"] is True


async def test_hosted_read_only_server_uses_deployment_copy() -> None:
    client = _Client()
    settings = MCPSettings(
        mode=CapabilityMode.READ_ONLY,
        hosted=True,
        multi_workspace=False,
        access_level="read",
        brand_url="https://cloud.zenml.io",
        is_pro=True,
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


async def test_viewer_read_preserves_info_and_prefers_dashboard_origin() -> None:
    class _ProClientNoDashboard(_Client):
        base_url = "https://ws-1.internal.example"

        class _Info:
            async def get(self) -> ServerInfoResponse:
                return ServerInfoResponse(
                    version="0.29.0",
                    auth_scheme="control_plane",
                    control_plane_api_url="https://pro.internal.example/api",
                    dashboard_url=None,
                )

        def __init__(self) -> None:
            super().__init__()
            self.info = self._Info()

    client = _ProClientNoDashboard()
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

    # Self-hosted Pro prefers dashboard origin over cloud.zenml.io.
    state = MCPServerState(MCPSettings(is_pro=True), cast(Any, client))
    built = build_context(
        state,
        dashboard_url="https://pro.internal.example/kitaru-workspaces/ws-1",
    )
    assert built["brand_url"] == "https://pro.internal.example"

    # Malformed and credentialed URLs return None safely.
    for bad in (
        "https://[bad",
        "https://:443",
        "https://example.test:bad",
        "https://user:pass@cloud.zenml.io",
        "https://cloud.zenml.io?token=abc",
        "javascript:alert(1)",
    ):
        assert _safe_http_url(bad) is None, bad
