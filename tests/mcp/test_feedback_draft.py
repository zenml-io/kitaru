#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Prefilled GitHub issue drafts through the public MCP protocol."""

import json
from urllib.parse import parse_qs, urlsplit

import pytest
from mcp.types import CallToolResult, TextContent
from mcp_fakes import NullClient, build_server_context

from kitaru.feedback import MAX_URL_LENGTH, SKILLS_ISSUE_URL
from kitaru.mcp.settings import CapabilityMode


@pytest.mark.parametrize(
    ("mode", "expected_mode"),
    [
        (CapabilityMode.READ_ONLY, "read-only"),
        (CapabilityMode.STANDARD, "standard"),
    ],
)
async def test_draft_returns_a_prefilled_issue_link(
    mode: CapabilityMode, expected_mode: str
) -> None:
    server, context = build_server_context(NullClient(), mode=mode)
    result = await server.call_tool(
        "kitaru_feedback_draft",
        {
            "request": {
                "title": "session_read drops tool errors",
                "problem": "kitaru_session_read hid a tool error for KITKEY_abc123.",
                "proposed_fix": "x" * 6000,
            }
        },
        context,
    )

    assert isinstance(result, CallToolResult)
    assert result.is_error is False
    assert result.structured_content is not None
    assert isinstance(result.content[0], TextContent)
    assert json.loads(result.content[0].text) == result.structured_content
    data = result.structured_content["data"]
    assert data["truncated"] is False
    assert len(data["issue_url"]) <= MAX_URL_LENGTH
    query = parse_qs(urlsplit(data["issue_url"]).query)
    assert query["title"] == ["MCP feedback: session_read drops tool errors"]
    assert query["body"] == [data["body"]]
    assert data["body"].endswith(f", mode `{expected_mode}`")


async def test_draft_routes_skills_target_to_kitaru_skills() -> None:
    server, context = build_server_context(NullClient(), mode=CapabilityMode.READ_ONLY)
    result = await server.call_tool(
        "kitaru_feedback_draft",
        {
            "request": {
                "target": "skills",
                "title": "kitaru-investigation lists an outdated flag",
                "problem": (
                    "The reference lists a flag that kitaru schema does not expose."
                ),
            }
        },
        context,
    )

    assert isinstance(result, CallToolResult)
    assert result.is_error is False
    assert result.structured_content is not None
    data = result.structured_content["data"]
    parts = urlsplit(data["issue_url"])
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == SKILLS_ISSUE_URL
    query = parse_qs(parts.query)
    assert query["title"] == [
        "MCP feedback: kitaru-investigation lists an outdated flag"
    ]
    assert query["body"] == [data["body"]]
