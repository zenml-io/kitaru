#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shared MCP App capability `context` envelope for Kitaru views."""

from urllib.parse import urlsplit

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.info import ServerInfoResponse
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.links import get_dashboard_info
from kitaru.mcp.settings import CapabilityMode

_PRO_CLOUD_URL = "https://cloud.zenml.io"
_ACCESS_LEVELS = {
    CapabilityMode.READ_ONLY: "read",
    CapabilityMode.STANDARD: "write",
    CapabilityMode.DESTRUCTIVE: "full",
}


def _safe_http_url(url: str | None) -> str | None:
    if not url:
        return None
    cleaned = url.strip().rstrip("/")
    if not cleaned:
        return None
    try:
        parsed = urlsplit(cleaned)
        _ = parsed.port
    except ValueError:
        return None
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        return None
    return cleaned


def _origin(url: str | None) -> str | None:
    safe = _safe_http_url(url)
    if safe is None:
        return None
    parsed = urlsplit(safe)
    return f"{parsed.scheme}://{parsed.netloc}"


def build_context(
    state: MCPServerState,
    *,
    info: ServerInfoResponse | None = None,
    dashboard_url: str | None = None,
) -> dict[str, JsonValue]:
    """Build the standardized `context` envelope for Kitaru MCP App views."""
    settings = state.settings
    access_level = settings.access_level or _ACCESS_LEVELS[settings.mode]
    can_write = (
        settings.mode.rank >= CapabilityMode.STANDARD.rank and access_level != "read"
    )
    if settings.is_pro is not None:
        is_pro = settings.is_pro
    elif info is not None:
        is_pro = bool(info.control_plane_api_url) or settings.hosted
    else:
        is_pro = settings.hosted

    safe_dashboard = _safe_http_url(dashboard_url)
    brand_url = _safe_http_url(settings.brand_url)
    if brand_url is None and is_pro:
        brand_url = _origin(safe_dashboard) or _PRO_CLOUD_URL

    envelope: dict[str, JsonValue] = {
        "is_pro": is_pro,
        "server_version": info.version if info is not None else None,
        "features": [],
        "access_level": access_level,
        "can_write": can_write,
        "hosted": settings.hosted,
        "multi_workspace": settings.multi_workspace,
        "dashboard_url": safe_dashboard,
        "brand_url": brand_url,
    }
    if settings.read_only_server:
        envelope["server_read_only"] = True
    return envelope


async def resolve_context(state: MCPServerState) -> dict[str, JsonValue]:
    """Best-effort server info lookup to build the shared `context` envelope."""
    try:
        client = state.client
    except RuntimeError:
        client = None
    if getattr(client, "info", None) is None:
        return build_context(state)
    info, dashboard, _warnings = await get_dashboard_info(state, warning="")
    return build_context(state, info=info, dashboard_url=dashboard)
