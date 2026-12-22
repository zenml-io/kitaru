#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The insight report viewer in a real browser, inside a host page speaking MCP Apps."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_insight_view_html

_DRIVER = Path(__file__).with_name("insight_view_browser.mjs")


def _get_node_path() -> str:
    paths = [p for p in os.environ.get("NODE_PATH", "").split(os.pathsep) if p]
    npm = shutil.which("npm")
    if npm is not None:
        found = subprocess.run(
            [npm, "root", "-g"], capture_output=True, text=True, check=False, timeout=30
        )
        if found.returncode == 0 and found.stdout.strip():
            paths.append(found.stdout.strip())
    return os.pathsep.join(paths)


@pytest.fixture(scope="module")
def browser(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run the insight report viewer browser suite and return its observations."""
    required = bool(os.environ.get("KITARU_TEST_REQUIRE_BROWSER"))
    node = shutil.which("node")
    if node is None:
        if required:
            pytest.fail("KITARU_TEST_REQUIRE_BROWSER is set but Node.js is missing")
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("insight-view-browser") / "insight_view.html"
    view.write_text(load_insight_view_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view)],
        capture_output=True,
        text=True,
        check=True,
        timeout=180,
        env={**os.environ, "NODE_PATH": _get_node_path()},
    )
    observed = json.loads(finished.stdout)
    if "skip" in observed:
        if required:
            pytest.fail(f"KITARU_TEST_REQUIRE_BROWSER is set: {observed['skip']}")
        pytest.skip(observed["skip"])
    return observed


def test_the_page_raises_no_errors(browser: dict[str, Any]) -> None:
    assert browser["errors"] == []


def test_size_reports_start_after_handshake(browser: dict[str, Any]) -> None:
    size = browser["size"]

    assert size["reports"] >= 1
    assert size["firstSize"] > size["initialized"] >= 0


def test_all_primary_artifact_types_render(browser: dict[str, Any]) -> None:
    expected = {
        "binned",
        "categorical",
        "comparison",
        "evidence",
        "failure_matrix",
        "flow_sankey",
        "rate",
        "session_comparison",
        "session_dots",
        "stat_grid",
        "step_story",
        "step_strip",
        "table",
        "text",
        "time_series",
        "tool_cycle",
    }
    assert expected.issubset(set(browser["artifactTypes"]))


def test_inline_drill_down_opens_and_preserves_focus_below_1120px(
    browser: dict[str, Any],
) -> None:
    inline = browser["inlineSession"]

    assert inline["inlineOpen"] is True
    assert inline["drawerHidden"] is True
    assert inline["title"] == "Session #1042"
    assert inline["focusInPanel"] is True
    assert inline["closedOnEscape"] is True
    assert inline["focusReturnedToOpener"] is True


def test_status_filter_and_unknown_fallback_work_in_browser(
    browser: dict[str, Any],
) -> None:
    status_filter = browser["statusFilter"]
    switched = browser["switched"]

    assert status_filter["emptyShown"] is True
    assert status_filter["reviewedKept"] is True
    assert "Post-fix replay" in switched["title"]
    assert switched["hasUnknownCard"] is True


def test_wide_dark_drawer_opens_keeps_focus_and_closes_on_escape(
    browser: dict[str, Any],
) -> None:
    drawer = browser["wideDrawer"]

    assert drawer["theme"] == "dark"
    assert drawer["panelLayout"] == "side"
    assert drawer["drawerVisible"] is True
    assert drawer["drawerWidth"] >= 400
    assert drawer["inlineCount"] == 0
    assert drawer["title"] == "Session #1042"
    assert drawer["focusInDrawer"] is True
    assert drawer["closedOnEscape"] is True
    assert drawer["focusReturnedToOpener"] is True
