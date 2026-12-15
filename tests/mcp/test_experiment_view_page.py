#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The experiment view page's script, driven through a fake MCP Apps host."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_experiment_view_html

_DRIVER = Path(__file__).with_name("experiment_view_driver.mjs")


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Every scenario's result, from one run of the page in Node."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("experiment-view") / "experiment_view.html"
    view.write_text(load_experiment_view_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return json.loads(finished.stdout)


def _requests(calls: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [call["arguments"]["request"] for call in calls]


def test_the_page_shakes_hands_then_renders_the_tool_result(
    page: dict[str, Any],
) -> None:
    shown = page["hosted"]

    assert shown["handshake"] == ["ui/initialize", "ui/notifications/initialized"]
    assert shown["protocolVersion"] == "2026-01-26"
    assert shown["theme"] == "dark"
    assert shown["fullscreenOffered"] is True
    assert shown["sizeReported"] is True
    # Each list names what the page failed to show.
    assert shown["rendered"] == []


def test_every_drill_down_carries_the_hosts_arguments(page: dict[str, Any]) -> None:
    calls = page["hosted"]["calls"]

    assert [call["name"] for call in calls] == ["kitaru_experiment_data"] * 3
    assert all(call["arguments"]["workspace"] == "ops" for call in calls)
    assert _requests(calls) == [
        {"operation": "replay_detail", "replay_id": "replay-14-a"},
        {"operation": "run_detail", "experiment_run_id": "run-13"},
        {
            "operation": "run_detail",
            "experiment_run_id": "run-13",
            "compare_run_id": "run-12",
        },
    ]
    assert page["hosted"]["drawer"] == []
    assert page["hosted"]["comparing"] == []


def test_a_local_server_gets_only_the_request(page: dict[str, Any]) -> None:
    assert all(set(call["arguments"]) == {"request"} for call in page["local"])
    assert len(page["local"]) == 3


def test_the_drill_down_tool_keeps_the_hosts_tool_name_prefix(
    page: dict[str, Any],
) -> None:
    assert page["prefixed"] == ["labs__kitaru_experiment_data"] * 3


def test_discussing_a_replay_sends_its_ids_to_the_chat(page: dict[str, Any]) -> None:
    [message] = page["hosted"]["messages"]

    assert "replay replay-14-a of Run #14 (run-14) in experiment exp-1" in message
    assert "baseline session recording-a" in message
    assert "result session result-14-a" in message
    # Untrusted names and evaluation values must never enter the user message.
    assert "policy_accuracy" not in message
    assert "refund-policy" not in message


def test_a_text_only_result_is_read_again_in_the_same_workspace(
    page: dict[str, Any],
) -> None:
    shown = page["textOnly"]

    assert shown["calls"] == [
        {
            "name": "kitaru_experiment_view",
            "arguments": {
                "workspace": "ops",
                "request": {"experiment_id": "refund-policy"},
            },
        }
    ]
    assert shown["rendered"] is True


def test_the_preview_renders_without_a_host(page: dict[str, Any]) -> None:
    shown = page["demo"]

    assert shown["posted"] == []
    assert shown["shown"] == [
        "refund-policy-v3-model-swap",
        "Run #14",
        "Run #12",
        "+11.4%",
        "\u22124.2%",
        "91.7%",
        "79.2%",
        "20 shared",
        "resolution_tone",
        "changed",
    ]
    assert shown["themeToggle"] is True
    assert shown["drawer"] is True


def test_the_preview_stays_off_for_framed_or_non_exact_demo_queries(
    page: dict[str, Any],
) -> None:
    for key in ("noDemo", "prefixDemo", "framedDemo"):
        assert page[key]["shown"] == []
        assert "ui/initialize" in page[key]["posted"]


def test_the_preview_needs_the_exact_demo_address(page: dict[str, Any]) -> None:
    shown = page["noDemo"]

    assert shown["posted"][0] == "ui/initialize"
    assert shown["shown"] == []
    assert shown["themeToggle"] is False
