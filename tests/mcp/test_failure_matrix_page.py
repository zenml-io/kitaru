#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The failure matrix view page's HTML contract and script behavior."""

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import (
    FAILURE_MATRIX_URI,
    list_views,
    load_failure_matrix_html,
)

_DRIVER = Path(__file__).with_name("failure_matrix_driver.mjs")


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Every scenario's result, from one run of the page in Node."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("failure-matrix") / "failure_matrix.html"
    view.write_text(load_failure_matrix_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return json.loads(finished.stdout)


def test_the_view_page_is_self_contained_with_only_brand_origins() -> None:
    html = load_failure_matrix_html()

    assert not re.search(r"\{\{[A-Z_]+\}\}", html)
    origins = {m.group(1) for m in re.finditer(r"(https?://[^/\"'\s)]+)", html)}
    assert origins == {"https://cloud.zenml.io", "https://fonts.gstatic.com"}
    assert not re.search(r"<(script|link|img|iframe)[^>]+(src|href)=\"(?!data:)", html)
    assert "@import" not in html
    css_urls = re.findall(r"url\(([^)]*)\)", html)
    assert css_urls and all(
        u.startswith("https://fonts.gstatic.com/s/") and u.endswith(".woff2")
        for u in css_urls
    )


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
            str(ui / "failure_matrix.html"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert synced.returncode == 0, synced.stdout + synced.stderr


def test_the_view_page_declares_font_csp_and_has_no_demo_data() -> None:
    html = load_failure_matrix_html()
    view_script = html.rsplit("/* mcp-kit:end */", 1)[1]
    [spec] = [v for v in list_views() if v.uri == FAILURE_MATRIX_URI]

    assert spec.csp is not None
    assert spec.csp.resource_domains == ["https://fonts.gstatic.com"]
    assert "buildDemo" not in html
    assert "startDemo" not in html
    assert "demo=1" not in view_script


def test_the_page_shakes_hands_toggles_fullscreen_and_drills_down(
    page: dict[str, Any],
) -> None:
    shown = page["hosted"]

    assert shown["handshake"] == ["ui/initialize", "ui/notifications/initialized"]
    assert shown["protocolVersion"] == "2026-01-26"
    assert shown["theme"] == "dark"
    assert shown["sizeReported"] is True
    assert shown["initialLabel"] == "Fullscreen"
    assert shown["fullscreenLabel"] == "Exit fullscreen"
    assert "17%" in shown["rateText"]
    assert shown["smallN"] == "true"
    assert shown["drawerOpen"] is True
    assert "Missed 30-day return window" in shown["drawerText"]
    assert shown["closedByEsc"] is True
    assert [link.rstrip("/") for link in shown["links"]] == ["https://cloud.zenml.io"]
    assert shown["calls"] == [
        {
            "name": "kitaru_failure_matrix_cell",
            "arguments": {
                "workspace": "ops",
                "request": {
                    "label": "returns-agent",
                    "snapshot_id": "snap-1",
                    "from_state": "check_policy",
                    "to_state": "verify_return",
                    "side": "base",
                    "limit": 50,
                },
            },
        }
    ]
    assert len(shown["messages"]) == 3
    assert "sess-base-1" in shown["messages"][0]
    assert "replay experiment" in shown["messages"][1]
    assert "first_failure" in shown["messages"][2]
    assert any("sess-base-1" in ctx for ctx in shown["contexts"])


def test_compare_mode_preserves_prefix_and_reads_both_sides(
    page: dict[str, Any],
) -> None:
    shown = page["comparePrefixed"]

    assert shown["measureHidden"] is True
    assert "11→2" in shown["cellText"]
    assert "\u22129" in shown["cellText"]
    assert [call["name"] for call in shown["calls"]] == [
        "labs__kitaru_failure_matrix_cell",
        "labs__kitaru_failure_matrix_cell",
    ]
    assert [call["arguments"]["request"]["side"] for call in shown["calls"]] == [
        "compare",
        "base",
    ]
    assert all(call["arguments"]["workspace"] == "ops" for call in shown["calls"])
    assert "EU policy mismatch" in shown["drawerText"]


def test_stale_cell_responses_are_dropped_and_refresh_preserves_host_args(
    page: dict[str, Any],
) -> None:
    shown = page["staleAndRefresh"]

    assert shown["titleAfterStale"] == "(start)→lookup_order"
    assert shown["refreshCalls"] == [
        {
            "name": "kitaru_failure_matrix",
            "arguments": {
                "workspace": "ops",
                "request": {"label": "returns-agent"},
            },
        }
    ]


def test_text_only_empty_and_validation_error_edges(page: dict[str, Any]) -> None:
    edges = page["edges"]

    assert edges["textOnlyCalls"] == [
        {
            "name": "kitaru_failure_matrix",
            "arguments": {
                "workspace": "ops",
                "request": {"label": "returns-agent"},
            },
        }
    ]
    assert "No located failures" in edges["emptyTitle"]
    assert edges["emptyTrayHidden"] is False
    assert (
        edges["rejectedStatus"]
        == "Couldn't load this matrix.Tool arguments are invalid: "
        "request.max_sessions: Input should be less than or equal to 500."
    )
