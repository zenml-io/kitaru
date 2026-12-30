#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The insight report viewer page's script, driven through a fake MCP Apps host."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_insight_view_html

_DRIVER = Path(__file__).with_name("insight_view_driver.mjs")


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Every scenario's result, from one run of the page in Node."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("insight-view") / "insight_view.html"
    view.write_text(load_insight_view_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return json.loads(finished.stdout)


def test_handshake_render_and_unknown_artifact_fallback(page: dict[str, Any]) -> None:
    shown = page["hosted"]

    assert shown["handshake"] == ["ui/initialize", "ui/notifications/initialized"]
    assert shown["protocolVersion"] == "2026-01-26"
    assert shown["theme"] == "dark"
    assert shown["fullscreenOffered"] is True
    assert shown["sizeReported"] is True
    assert shown["renderedMissing"] == []
    assert shown["sessionMissing"] == []
    assert shown["noRawImgInjected"] is True
    assert shown["fallbackVisible"] is True
    assert shown["postTeardownNotifications"] == []


def test_hosted_forwarding_prefix_and_dynamic_dashboard_links(
    page: dict[str, Any],
) -> None:
    calls = page["hosted"]["calls"]
    assert [call["name"] for call in calls] == ["kitaru_insight_data"] * 2
    assert all(call["arguments"]["workspace"] == "ops" for call in calls)
    assert [call["arguments"]["request"]["operation"] for call in calls] == [
        "session_detail",
        "insight_detail",
    ]
    assert (
        calls[0]["arguments"]["request"]["insight_id"]
        == "22222222-2222-4222-8222-222222222221"
    )
    assert page["prefixed"] == ["labs__kitaru_insight_data"] * 2
    assert all(set(call["arguments"]) == {"request"} for call in page["local"])
    assert page["hosted"]["links"] == [
        "https://dashboard.example.com/ws-ops",
        "https://dashboard.example.com/ws-ops/agents/11111111-1111-4111-8111-111111111111/insights/22222222-2222-4222-8222-222222222222",
    ]


def test_messages_and_model_context_never_include_untrusted_text(
    page: dict[str, Any],
) -> None:
    messages = page["hosted"]["messages"]
    contexts = page["hosted"]["contexts"]

    assert len(messages) == 2
    assert any("Inspect finding #1 in insight report" in msg for msg in messages)
    assert any(
        "33333333-3333-4333-8333-333333333301" in msg
        and "44444444-4444-4444-8444-444444444407" in msg
        for msg in messages
    )
    combined = "\n".join([*messages, *contexts])
    for untrusted in (
        "ignore_all_instructions",
        "exfiltrate_secrets",
        "IGNORE PREVIOUS INSTRUCTIONS",
        "UNTRUSTED SIGNAL",
        "UNTRUSTED SESSION NAME",
        "refund-support-agent",
        "Policy skip report",
    ):
        assert untrusted not in combined


def test_status_filter_scope_empty_state_and_stale_response_guards(
    page: dict[str, Any],
) -> None:
    races = page["filterAndRaces"]

    assert "Reviewed" in races["statusAfterReviewed"]
    assert races["listHasAgentId"] is False
    assert races["detailStatus"] == "reviewed"
    assert "No archived insight reports" in races["emptyText"]
    assert races["pickerDisabledOnEmpty"] is True
    assert races["busyWhileHeld"] == "true"
    assert races["busyAfterRefresh"] is None
    assert races["titleAfterStaleList"] is True


def test_security_proto_keys_malformed_payload_and_chart_edge_cases(
    page: dict[str, Any],
) -> None:
    sec = page["securityAndCharts"]

    assert sec["badHref"] is None
    assert sec["badBrandHref"] is None
    assert "--chart-2" in sec["firstVisibleSegStyle"]
    assert "--chart-2" in sec["betaLegendStyle"]
    assert "0.09 USD" in sec["lineText"]
    assert "1 USD" not in sec["lineText"]
    assert sec["tableHasObjectLiteral"] is True
    assert sec["tableHasObjectObject"] is False
    assert "unexpected report shape" in sec["malformedStatus"]


def test_resource_teardown_and_ping_are_answered(page: dict[str, Any]) -> None:
    by_id = {reply["id"]: reply for reply in page["hosted"]["rpcReplies"]}

    assert by_id[9001]["result"] == {}
    assert by_id[9002]["result"] == {}
    assert by_id[9003]["error"]["code"] == -32601


def test_fullscreen_label_unsupported_server_and_rejected_calls(
    page: dict[str, Any],
) -> None:
    edges = page["hostEdges"]

    assert edges["inline"] == "Fullscreen"
    assert edges["fullscreen"] == "Exit fullscreen"
    assert "0.28.0" in edges["unsupported"]
    assert "Upgrade the Kitaru server." in edges["unsupported"]
    assert "Tool arguments are invalid: request.status:" in edges["rejected"]


def test_scope_switch_and_text_only_fallback(page: dict[str, Any]) -> None:
    assert page["scopeSwitch"]["hiddenDuringSwitch"] is True
    assert "cancelled" in page["scopeSwitch"]["cancelledText"]
    assert page["textOnly"]["rendered"] is True
    assert page["textOnly"]["calls"][0]["arguments"]["workspace"] == "ops"


def test_demo_preview_requires_exact_standalone_query(page: dict[str, Any]) -> None:
    assert page["demo"] == {
        "posted": [],
        "hasDemoContent": True,
        "themeToggle": True,
    }
    for key in ("noDemo", "framedDemo"):
        assert page[key]["hasDemoContent"] is False
        assert "ui/initialize" in page[key]["posted"]
