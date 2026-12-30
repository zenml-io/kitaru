#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Insight report viewer handlers, capability gating, text summary, and MCP Apps."""

import re
import shutil
import subprocess
from pathlib import Path
from typing import Any, cast

import pytest
from insight_view_fakes import (
    AGENT_ID,
    EMPTY_AGENT_ID,
    NODE_A_BAD,
    NODE_A_SPAN,
    SESSION_A,
    UNCITED_SESSION,
    InsightWorld,
)
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.types import CallToolResult, TextContent
from mcp_fakes import build_server_context

from kitaru.mcp.apps import (
    INSIGHT_VIEW_URI,
    list_views,
    load_insight_view_html,
)
from kitaru.mcp.models.insight_view import (
    InsightListData,
    InsightSessionDetailData,
    InsightViewData,
)
from kitaru.mcp.registry import get_tool_specs
from kitaru.mcp.server import create_server
from kitaru.mcp.settings import CapabilityMode, MCPSettings


async def _call(
    world: object, tool: str, request: dict[str, Any], **settings: Any
) -> CallToolResult:
    server, context = build_server_context(
        world, settings=MCPSettings(**settings) if settings else None
    )
    result = await server.call_tool(tool, {"request": request}, context)
    assert isinstance(result, CallToolResult)
    return result


def _data(result: CallToolResult) -> dict[str, Any]:
    structured = cast(dict[str, Any], result.structured_content)
    assert structured["ok"] is True, structured["error"]
    return structured["data"]


def _error(result: CallToolResult) -> dict[str, Any]:
    assert result.is_error
    return cast(dict[str, Any], result.structured_content)["error"]


def _text(result: CallToolResult) -> str:
    assert isinstance(result.content[0], TextContent)
    return result.content[0].text


async def test_view_opens_newest_report_with_oss_capability_context() -> None:
    world = InsightWorld()

    result = await _call(world, "kitaru_insight_view", {})

    data = _data(result)
    view = InsightViewData.model_validate(data)
    assert view.insight is not None
    assert view.insight.id == world.newest.id
    assert view.insight.agent_name == "refund-support-agent"
    assert view.insight.analyzer_label == "kitaru-failure-analyzer v2"
    assert view.context.is_pro is False
    assert view.context.server_version == "0.31.0+dev"
    assert view.context.features == {"insight_reports": True, "dashboard": True}
    assert view.context.access_level == "read-only"
    assert view.context.can_write is False
    assert view.context.hosted is False
    assert view.context.multi_workspace is False
    assert view.context.dashboard_url == "http://127.0.0.1:8080"
    assert view.context.brand_url == "http://127.0.0.1:8080"
    assert (
        view.insight.dashboard_url
        == f"http://127.0.0.1:8080/agents/{AGENT_ID}/insights/{world.newest.id}"
    )


async def test_hosted_pro_context_sets_pro_flags_and_dynamic_urls() -> None:
    world = InsightWorld(
        server_version="0.31.0",
        is_pro=True,
        dashboard_url="https://cloud.example.com/kitaru-workspaces/ws-ops/",
    )

    result = await _call(
        world,
        "kitaru_insight_view",
        {},
        stateless=True,
        mode=CapabilityMode.STANDARD,
    )

    ctx = _data(result)["context"]
    assert ctx == {
        "is_pro": True,
        "server_version": "0.31.0",
        "features": {"insight_reports": True, "dashboard": True},
        "access_level": "standard",
        "can_write": True,
        "hosted": True,
        "multi_workspace": True,
        "dashboard_url": "https://cloud.example.com/kitaru-workspaces/ws-ops",
        "brand_url": "https://cloud.example.com/kitaru-workspaces/ws-ops",
    }


@pytest.mark.parametrize("old_version", ["0.27.9", "0.27.0", "0.28.0rc1"])
async def test_semver_gate_rejects_servers_below_0_28_0(old_version: str) -> None:
    world = InsightWorld(server_version=old_version)

    view_error = _error(await _call(world, "kitaru_insight_view", {}))
    data_error = _error(
        await _call(world, "kitaru_insight_data", {"operation": "list_insights"})
    )

    for err in (view_error, data_error):
        assert err["code"] == "unsupported_server"
        assert "0.28.0" in err["message"]
        assert old_version in err["message"]
        assert "Upgrade" in err["recovery"]


@pytest.mark.parametrize("ok_version", ["0.28.0", "0.28.0+dev", "0.31.0"])
async def test_semver_gate_allows_servers_at_or_above_0_28_0(ok_version: str) -> None:
    world = InsightWorld(server_version=ok_version)

    data = _data(await _call(world, "kitaru_insight_view", {}))

    assert data["context"]["features"]["insight_reports"] is True
    assert data["insight"]["id"] == str(world.newest.id)


async def test_info_failure_falls_back_cleanly_with_oss_brand_url() -> None:
    world = InsightWorld(info_fails=True)

    result = await _call(world, "kitaru_insight_view", {})

    data = _data(result)
    assert data["context"]["is_pro"] is False
    assert data["context"]["brand_url"] == "https://kitaru.ai"
    assert "dashboard_url" not in data["context"]
    assert data["insight"]["id"] == str(world.newest.id)


async def test_untrusted_prompts_and_opaque_metadata_are_stripped() -> None:
    world = InsightWorld()

    result = await _call(world, "kitaru_insight_view", {})
    raw = str(result.structured_content) + _text(result)

    for forbidden in (
        "UNTRUSTED-NEXT-STEP-PROMPT-INJECTION",
        "UNTRUSTED-ACTION-PROMPT-INJECTION",
        "UNTRUSTED-QUESTION-PROMPT-INJECTION",
        "UNTRUSTED-STAT-PROMPT",
        "UNTRUSTED-RATE-PROMPT",
        "UNTRUSTED-REPORT-QUESTION-PROMPT",
        "INTERNAL-ONLY",
    ):
        assert forbidden not in raw


async def test_text_summary_covers_report_findings_and_other_reports() -> None:
    world = InsightWorld()

    text = _text(await _call(world, "kitaru_insight_view", {}))

    assert "Policy check skipped on 34% of damaged refunds" in text
    assert "Agent: refund-support-agent" in text
    assert "Coverage: 120 of 150 sessions analyzed · 28 skipped · 2 failed" in text
    assert "1. Agent skips check_return_policy on damaged items" in text
    assert "Policy skipped: 41/120" in text
    assert "Additional findings:" in text
    assert "Other insight reports:" in text
    assert "Dashboard: http://127.0.0.1:8080/agents/" in text


async def test_opens_by_agent_name_status_and_handles_empty_agent() -> None:
    world = InsightWorld()

    reviewed = _data(
        await _call(
            world,
            "kitaru_insight_view",
            {"agent_id": "refund-support-agent", "status": "reviewed"},
        )
    )
    assert reviewed["insight"]["id"] == str(world.older.id)

    empty = await _call(world, "kitaru_insight_view", {"agent_id": str(EMPTY_AGENT_ID)})
    assert "insight" not in _data(empty)
    assert "No insight reports found for agent new-agent" in _text(empty)


async def test_mismatched_insight_and_agent_is_refused() -> None:
    world = InsightWorld()

    err = _error(
        await _call(
            world,
            "kitaru_insight_view",
            {
                "insight_id": str(world.other_report.id),
                "agent_id": "refund-support-agent",
            },
        )
    )

    assert err["code"] == "invalid_arguments"
    assert "another agent" in err["message"]


async def test_no_reports_anywhere_returns_not_found_with_recovery() -> None:
    world = InsightWorld()
    world.insights.items = []

    err = _error(await _call(world, "kitaru_insight_view", {}))

    assert err["code"] == "not_found"
    assert "kitaru_workflow_start" in err["recovery"]


async def test_data_tool_lists_switches_and_drills_into_cited_session() -> None:
    world = InsightWorld()

    listed = InsightListData.model_validate(
        _data(
            await _call(
                world,
                "kitaru_insight_data",
                {"operation": "list_insights", "status": "new"},
            )
        )
    )
    assert len(listed.reports) == 2

    switched = InsightViewData.model_validate(
        _data(
            await _call(
                world,
                "kitaru_insight_data",
                {"operation": "insight_detail", "insight_id": str(world.older.id)},
            )
        )
    )
    assert switched.insight is not None and switched.insight.id == world.older.id

    session = InsightSessionDetailData.model_validate(
        _data(
            await _call(
                world,
                "kitaru_insight_data",
                {
                    "operation": "session_detail",
                    "insight_id": str(world.newest.id),
                    "session_id": str(SESSION_A),
                    "node_id": str(NODE_A_BAD),
                },
            )
        )
    )
    assert session.number == 1042
    assert session.steps_truncated is True
    highlighted = [step for step in session.steps if step.highlighted]
    assert len(highlighted) == 1 and highlighted[0].node_id == NODE_A_BAD
    assert session.evaluations[0].name == "policy_accuracy"
    assert session.dashboard_url == f"http://127.0.0.1:8080/sessions/{SESSION_A}"


async def test_headless_and_invalid_dashboard_servers_still_gate_semver_and_pro() -> (
    None
):
    old_headless = InsightWorld(
        server_version="0.27.9", dashboard_url=None, ui_version=None
    )
    err = _error(await _call(old_headless, "kitaru_insight_view", {}))
    assert err["code"] == "unsupported_server"
    assert "0.27.9" in err["message"]

    pro_headless = InsightWorld(
        server_version="0.31.0",
        is_pro=True,
        dashboard_url="javascript:alert(1)",
        ui_version=None,
    )
    ctx = _data(await _call(pro_headless, "kitaru_insight_view", {}))["context"]
    assert ctx["is_pro"] is True
    assert ctx["server_version"] == "0.31.0"
    assert ctx["features"] == {"insight_reports": True, "dashboard": False}
    assert "dashboard_url" not in ctx
    assert ctx["brand_url"] == "https://cloud.zenml.io"


async def test_insight_detail_preserves_scope_status_and_strips_prompts() -> None:
    world = InsightWorld()

    switched = await _call(
        world,
        "kitaru_insight_data",
        {
            "operation": "insight_detail",
            "insight_id": str(world.older.id),
            "status": "reviewed",
        },
    )
    data = _data(switched)
    view = InsightViewData.model_validate(data)
    assert view.scope_agent_id is None
    assert view.status_filter == "reviewed"
    assert [r.id for r in view.reports] == [world.older.id]
    assert "UNTRUSTED-NEXT-STEP-PROMPT-INJECTION" not in str(
        switched.structured_content
    )


async def test_session_detail_refuses_uncited_session_uuid() -> None:
    world = InsightWorld()

    err = _error(
        await _call(
            world,
            "kitaru_insight_data",
            {
                "operation": "session_detail",
                "insight_id": str(world.newest.id),
                "session_id": str(UNCITED_SESSION),
            },
        )
    )
    assert err["code"] == "permission_denied"
    assert "not cited" in err["message"]


async def test_session_detail_flags_missing_cited_node_and_unavailable_subcalls() -> (
    None
):
    world = InsightWorld()
    missing_node = InsightSessionDetailData.model_validate(
        _data(
            await _call(
                world,
                "kitaru_insight_data",
                {
                    "operation": "session_detail",
                    "insight_id": str(world.newest.id),
                    "session_id": str(SESSION_A),
                    "node_id": str(NODE_A_SPAN),
                },
            )
        )
    )
    assert missing_node.cited_node_missing is True

    broken = InsightWorld(transcript_fails=True, evals_fail=True)
    degraded = InsightSessionDetailData.model_validate(
        _data(
            await _call(
                broken,
                "kitaru_insight_data",
                {
                    "operation": "session_detail",
                    "insight_id": str(broken.newest.id),
                    "session_id": str(SESSION_A),
                },
            )
        )
    )
    assert degraded.transcript_unavailable is True
    assert degraded.evaluations_unavailable is True


async def test_lenient_fallback_handles_unknown_future_artifact_and_long_markdown() -> (
    None
):
    world = InsightWorld()
    future_id = world.newest.id
    raw_payload = world.newest.model_dump(mode="json")
    raw_payload["findings"][0]["body"] = "x" * 20000
    raw_payload["findings"][0]["artifacts"].append(
        {"type": "future_visual_v99", "title": "Next-gen visual", "score": 99}
    )
    world.insights.raw_overrides[future_id] = raw_payload

    data = _data(
        await _call(
            world,
            "kitaru_insight_view",
            {"insight_id": str(future_id)},
        )
    )
    finding = data["insight"]["findings"][0]
    assert finding["body"].endswith("… [truncated]")
    assert len(finding["body"]) < 16100
    assert any(art["type"] == "future_visual_v99" for art in finding["artifacts"])


async def test_mcp_apps_registration_csp_and_visibility() -> None:
    server = create_server(MCPSettings())

    tools = {tool.name: tool for tool in await server.list_tools()}
    resources = {str(r.uri): r for r in await server.list_resources()}
    [content] = list(await server.read_resource(INSIGHT_VIEW_URI))
    assert isinstance(content, ReadResourceContents)

    assert tools["kitaru_insight_view"].meta == {
        "ui": {"resourceUri": INSIGHT_VIEW_URI}
    }
    assert tools["kitaru_insight_data"].meta == {
        "ui": {"resourceUri": INSIGHT_VIEW_URI, "visibility": ["app"]}
    }
    font_csp = {"ui": {"csp": {"resourceDomains": ["https://fonts.gstatic.com"]}}}
    assert resources[INSIGHT_VIEW_URI].meta == font_csp
    assert content.meta == font_csp
    assert content.mime_type == "text/html;profile=mcp-app"
    assert content.content == load_insight_view_html()

    views = {view.uri: view for view in list_views()}
    assert INSIGHT_VIEW_URI in views

    specs = {spec.name: spec for spec in get_tool_specs(CapabilityMode.READ_ONLY)}
    for name in ("kitaru_insight_view", "kitaru_insight_data"):
        assert specs[name].minimum_mode is CapabilityMode.READ_ONLY
        assert specs[name].annotations.read_only_hint is True
        assert specs[name].annotations.destructive_hint is False


def test_the_view_page_is_self_contained_and_never_hardcodes_cloud_zenml() -> None:
    html = load_insight_view_html()

    assert "cloud.zenml.io" not in html
    assert not re.search(r"\{\{[A-Z_]+\}\}", html)
    origins = {m.group(1) for m in re.finditer(r"(https?://[^/\"'\s)]+)", html)}
    assert origins == {
        "http://www.w3.org",
        "https://fonts.gstatic.com",
        "https://kitaru.ai",
    }
    assert not re.search(r"<(script|link|img|iframe)[^>]+(src|href)=\"(?!data:)", html)
    assert "@import" not in html
    expected_guard = (
        "window.parent === window && "
        'new URLSearchParams(window.location.search).get("demo") === "1"'
    )
    assert expected_guard in html


def test_the_view_page_inlines_the_current_app_kit() -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    ui = Path(__file__).parents[2] / "src" / "kitaru" / "mcp" / "ui"
    synced = subprocess.run(
        [
            node,
            str(ui / "mcp-kit" / "sync-kit.mjs"),
            "--check",
            str(ui / "insight_view.html"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert synced.returncode == 0, synced.stdout + synced.stderr
