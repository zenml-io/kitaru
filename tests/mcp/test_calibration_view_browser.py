#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Real-browser Playwright tests for the Kitaru Evaluator Calibration Workbench."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_calibration_view_html

_DRIVER = Path(__file__).with_name("calibration_view_browser.mjs")


def _get_node_path() -> str:
    paths = [p for p in os.environ.get("NODE_PATH", "").split(os.pathsep) if p]
    npm = shutil.which("npm")
    if npm is not None:
        found = subprocess.run(
            [npm, "root", "-g"],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        if found.returncode == 0 and found.stdout.strip():
            paths.append(found.stdout.strip())
    return os.pathsep.join(paths)


@pytest.fixture(scope="module")
def browser(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run every real-browser calibration scenario once and return observations."""
    required = bool(os.environ.get("KITARU_TEST_REQUIRE_BROWSER"))
    node = shutil.which("node")
    if node is None:
        if required:
            pytest.fail("KITARU_TEST_REQUIRE_BROWSER is set but Node.js is missing")
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("calibration-view-browser") / "calibration_view.html"
    view.write_text(load_calibration_view_html(), encoding="utf-8")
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


def test_calibration_page_raises_no_browser_errors(browser: dict[str, Any]) -> None:
    assert browser["errors"] == []


def test_wide_light_shows_version_rail_wilson_ci_and_needs(
    browser: dict[str, Any],
) -> None:
    wide = browser["wideLight"]

    assert wide["railVisible"] is True
    assert wide["pickerHidden"] is True
    assert "v3 agrees with 18 of 20 Test labels" in wide["headline"]
    assert wide["wilsonShown"] is True
    assert "policy_accuracy:" in wide["needsText"]
    assert all("null" not in label for label in wide["tabLabels"])
    assert wide["noHardcodedCloud"] is True


def test_wide_dark_opens_disagreement_drawer_with_non_text_outputs(
    browser: dict[str, Any],
) -> None:
    dark = browser["wideDarkDisagreements"]

    assert dark["theme"] == "dark"
    assert dark["drawerOpen"] is True
    assert dark["groupsCount"] >= 2
    assert "restocking_fee_waived" in dark["drawerText"]
    assert "lookup_order" in dark["drawerText"]


def test_inline_review_shows_compact_picker_failure_and_unsaved_pick(
    browser: dict[str, Any],
) -> None:
    inline = browser["inlineReview"]

    assert inline["railHidden"] is True
    assert inline["pickerVisible"] is True
    assert inline["inlinePaneVisible"] is True
    assert "outside_return_window" in inline["inlineText"]
    assert "Unsaved" in inline["inlineText"]
    assert "Save label" in inline["inlineText"]


def test_changes_tab_renders_real_unified_code_diff(browser: dict[str, Any]) -> None:
    diff = browser["changesDiff"]

    assert "refund_policy_judge.py" in diff["diffText"]
    assert diff["addedLines"] >= 4
    assert diff["removedLines"] >= 2


def test_readonly_hosted_and_auto_calibrate_render_cleanly(
    browser: dict[str, Any],
) -> None:
    ro = browser["readonlyHosted"]
    auto = browser["autoCalibrate"]

    assert "hosted workspace connection is read-only" in ro["noticeText"]
    assert "Read-only" in ro["badgeText"]
    assert ro["brandHref"] == "https://kitaru.example.com/workspaces/prod"
    assert "Auto-calibrate is testing v4" in auto["autoTitle"]
    assert auto["activeOrb"] is True


def test_review_panel_stays_visible_on_click_and_keyboard(
    browser: dict[str, Any],
) -> None:
    review = browser["reviewTab"]

    assert review["afterClick"] is True
    assert review["labeledBy"] == "tab-review"
    assert review["resultsAfterKeyboard"] is True
    assert review["afterKeyboard"] is True
    assert review["afterClickingSelected"] is True


def test_rejecting_demo_proposal_clears_the_drawer_and_row(
    browser: dict[str, Any],
) -> None:
    rejected = browser["rejectProposal"]

    assert rejected["stillProposed"] is False
    assert rejected["rowUnlabeled"] is True
    assert rejected["otherProposalPreserved"].split() == ["Review", "1"]
