#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shared MCP App capability `context` envelope for Kitaru views."""

from urllib.parse import urlsplit

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.info import ServerInfoResponse
from kitaru.client.dashboard_urls import validate_dashboard_base_url
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.links import get_dashboard_info
from kitaru.mcp.settings import CapabilityMode

_PRO_CLOUD_URL = "https://cloud.zenml.io"
_ACCESS_LEVELS = {
    CapabilityMode.READ_ONLY: "read",
    CapabilityMode.STANDARD: "write",
    CapabilityMode.DESTRUCTIVE: "full",
}


def _get_validated_url(url: str | None) -> str | None:
    if not url:
        return None
    cleaned = url.strip().rstrip("/")
    if not cleaned:
        return None
    try:
        return validate_dashboard_base_url(cleaned)
    except ValueError:
        return None


def _get_origin(url: str | None) -> str | None:
    if url is None:
        return None
    parsed = urlsplit(url)
    return f"{parsed.scheme}://{parsed.netloc}"


def build_context(
    state: MCPServerState,
    *,
    info: ServerInfoResponse | None = None,
    dashboard_url: str | None = None,
) -> dict[str, JsonValue]:
    """Build the standardized `context` envelope for Kitaru MCP App views."""
    settings = state.settings
    access_level = _ACCESS_LEVELS[settings.mode]
    can_write = settings.mode.rank >= CapabilityMode.STANDARD.rank
    is_pro = bool(info.control_plane_api_url) if info is not None else None

    safe_dashboard = _get_validated_url(dashboard_url)
    brand_url = (_get_origin(safe_dashboard) or _PRO_CLOUD_URL) if is_pro else None

    envelope: dict[str, JsonValue] = {
        "is_pro": is_pro,
        "server_version": info.version if info is not None else None,
        "features": None,
        "access_level": access_level,
        "can_write": can_write,
        "hosted": settings.hosted,
        "multi_workspace": False,
        "dashboard_url": safe_dashboard,
        "brand_url": brand_url,
    }
    if settings.read_only_server:
        envelope["server_read_only"] = True
    return envelope


async def resolve_context(state: MCPServerState) -> dict[str, JsonValue]:
    """Best-effort server info lookup to build the shared `context` envelope."""
    try:
        info, dashboard, _warnings = await get_dashboard_info(state, warning="")
    except Exception:
        return build_context(state)
    return build_context(state, info=info, dashboard_url=dashboard)
