#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shared MCP capability context and server semver gating."""

import asyncio
from typing import Literal

import httpx
from packaging.version import InvalidVersion, Version
from pydantic import Field

from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.client.dashboard_urls import (
    get_dashboard_base_url,
    validate_dashboard_base_url,
)
from kitaru.client.exceptions import APIError, InvalidServerResponseError
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import MCPModel
from kitaru.mcp.settings import CapabilityMode

MIN_INSIGHT_REPORTS_VERSION = Version("0.28.0")
OSS_BRAND_URL = "https://kitaru.ai"
PRO_BRAND_URL = "https://cloud.zenml.io"

_INFO_LOOKUP_MAX_SECONDS = 5.0
_INFO_LOOKUP_HANDLER_FRACTION = 0.25
_INFO_LOOKUP_DEADLINE_MARGIN_SECONDS = 0.02

AccessLevel = Literal["read-only", "standard", "destructive"]


class MCPContext(MCPModel):
    """Runtime capabilities and dynamic navigation URLs for MCP App views."""

    is_pro: bool = Field(
        description="Whether the connected server runs with control-plane Pro auth."
    )
    server_version: str | None = Field(
        default=None,
        description="Version reported by the connected Kitaru server.",
    )
    features: dict[str, bool] = Field(
        default_factory=dict,
        description="Feature flags gated by connected server capabilities.",
    )
    access_level: AccessLevel = Field(
        description="Active MCP capability mode (read-only, standard, destructive)."
    )
    can_write: bool = Field(
        description="Whether the MCP server permits write operations."
    )
    hosted: bool = Field(
        description="Whether the server runs in a hosted or Pro deployment."
    )
    multi_workspace: bool = Field(
        description="Whether the host routes calls across multiple workspaces."
    )
    dashboard_url: str | None = Field(
        default=None,
        description="Validated dashboard base URL when the deployment exposes a UI.",
    )
    brand_url: str = Field(description="Target URL for the Kitaru lockup link.")


def supports_server_version(
    server_version: str | None, minimum: Version
) -> bool | None:
    """Return whether `server_version` meets `minimum`, or None if unknown."""
    if not server_version:
        return None
    try:
        parsed = Version(server_version)
    except InvalidVersion:
        return None
    return parsed >= minimum


async def _fetch_server_info(
    state: MCPServerState, *, warning: str
) -> tuple[ServerInfoResponse | None, list[str]]:
    """Fetch `/api/v1/info` with a bounded timeout, keeping info on headless hosts."""
    try:
        timeout = min(
            _INFO_LOOKUP_MAX_SECONDS,
            state.settings.handler_timeout * _INFO_LOOKUP_HANDLER_FRACTION,
        )
        remaining = state.get_remaining_handler_time()
        if remaining is not None:
            timeout = min(timeout, remaining - _INFO_LOOKUP_DEADLINE_MARGIN_SECONDS)
        if timeout <= 0:
            return None, [warning]
        async with asyncio.timeout(timeout):
            info = await state.client.info.get()
        return info, []
    except (
        APIError,
        InvalidServerResponseError,
        httpx.HTTPError,
        TimeoutError,
    ):
        return None, [warning]


def _resolve_safe_dashboard_url(
    info: ServerInfoResponse | None, api_url: str
) -> str | None:
    if info is None:
        return None
    base = get_dashboard_base_url(info, api_url)
    if base is None:
        return None
    try:
        return validate_dashboard_base_url(base)
    except ValueError:
        return None


async def resolve_mcp_context(
    state: MCPServerState,
    *,
    warning: str = "Could not resolve server capabilities from /api/v1/info.",
) -> tuple[MCPContext, list[str]]:
    """Build the shared capability context from server info and MCP settings.

    Server info (version and Pro auth scheme) is preserved even when the server
    is headless (no `dashboard_url` or `ui_version`) or reports an invalid
    dashboard URL, so semver gating and Pro detection never silently bypass.
    """
    info, warnings = await _fetch_server_info(state, warning=warning)
    dashboard_url = _resolve_safe_dashboard_url(info, state.client.base_url)
    is_pro = bool(
        info is not None
        and (
            info.auth_scheme is AuthScheme.CONTROL_PLANE
            or info.control_plane_api_url is not None
        )
    )
    server_version = info.version if info is not None else None
    insight_support = supports_server_version(
        server_version, MIN_INSIGHT_REPORTS_VERSION
    )
    features = {
        "insight_reports": insight_support is not False,
        "dashboard": dashboard_url is not None,
    }
    hosted = bool(state.settings.stateless or is_pro)
    multi_workspace = bool(state.settings.stateless)
    brand_url = dashboard_url or (PRO_BRAND_URL if is_pro else OSS_BRAND_URL)
    context = MCPContext(
        is_pro=is_pro,
        server_version=server_version,
        features=features,
        access_level=state.settings.mode.value,
        can_write=state.settings.mode.rank >= CapabilityMode.STANDARD.rank,
        hosted=hosted,
        multi_workspace=multi_workspace,
        dashboard_url=dashboard_url,
        brand_url=brand_url,
    )
    return context, warnings


def require_insight_reports_support(context: MCPContext) -> None:
    """Raise when the connected server is older than structured Insight Reports."""
    if context.features.get("insight_reports", True):
        return
    version_text = context.server_version or "unknown"
    raise MCPToolError(
        "unsupported_server",
        f"Structured Insight Reports require Kitaru server >= "
        f"{MIN_INSIGHT_REPORTS_VERSION} (connected server is {version_text}).",
        recovery=(
            f"Upgrade the Kitaru server to {MIN_INSIGHT_REPORTS_VERSION} or newer "
            "to open Insight Reports."
        ),
    )
