#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The experiment view in a real browser, inside a host page that speaks MCP Apps.

Playwright and its Chromium are found through PLAYWRIGHT_PATH or NODE_PATH (the
global npm modules are added); without them these tests are skipped, unless
KITARU_TEST_REQUIRE_BROWSER is set, as in CI, where they fail instead.
"""

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_experiment_view_html

_DRIVER = Path(__file__).with_name("experiment_view_browser.mjs")


def _get_node_path() -> str:
    """Return NODE_PATH with the global npm modules appended.

    Returns:
        The search path for Node's `require`.
    """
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
    """Everything the browser run observed.

    Args:
        tmp_path_factory: Source of the folder the page is written to.

    Returns:
        The driver's observations.
    """
    required = bool(os.environ.get("KITARU_TEST_REQUIRE_BROWSER"))
    node = shutil.which("node")
    if node is None:
        if required:
            pytest.fail("KITARU_TEST_REQUIRE_BROWSER is set but Node.js is missing")
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("experiment-view-browser") / "experiment_view.html"
    view.write_text(load_experiment_view_html(), encoding="utf-8")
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


def test_size_reports_start_after_the_handshake(browser: dict[str, Any]) -> None:
    size = browser["size"]

    assert size["reports"] >= 1
    assert size["firstSize"] > size["initialized"] >= 0


def test_a_comparison_shows_the_candidates_own_evaluations(
    browser: dict[str, Any],
) -> None:
    assert browser["sections"] == [
        "Cohort overlap",
        "Run comparison",
        "Run #14 evaluations",
        "Paired replays",
    ]


def test_the_shared_chart_counts_the_same_sessions_as_its_figure(
    browser: dict[str, Any],
) -> None:
    groundedness = browser["groundedness"]

    assert groundedness["candidate"].startswith("88.9%")
    assert groundedness["chart"] == "16 of 18 passed"


def test_the_run_picker_works_from_the_keyboard(browser: dict[str, Any]) -> None:
    picker = browser["picker"]

    assert picker["role"] == "combobox"
    assert picker["expanded"] == "true"
    assert picker["focused"] is True
    assert picker["activeIsSelected"] is True
    assert picker["name"] == "Run Run #14 · completed"
    assert picker["loaded"] == ["run_detail"]


def test_a_narrow_frame_scrolls_to_every_evaluator(browser: dict[str, Any]) -> None:
    narrow = browser["narrow"]

    assert narrow["columns"] == [
        "Replay",
        "policy_accuracy",
        "groundedness",
        "latency_score",
        "resolution_tone",
    ]
    assert narrow["reachable"] is True
    assert narrow["identity"] >= 140


def test_the_side_panel_keeps_focus_while_the_replay_loads(
    browser: dict[str, Any],
) -> None:
    drawer = browser["drawer"]

    assert drawer["before"]["busy"] == "true"
    assert drawer["before"]["id"] == drawer["after"]
    assert drawer["after"].startswith("ev-replay-title-")
    assert drawer["connected"] is True
    assert drawer["controls"] == "drawer"
    # The id's tail, as in the table, shown whole.
    assert drawer["title"].startswith("Replay ") and len(drawer["title"]) == 15
    assert drawer["titleWhole"] is True


def test_another_workspace_leaves_nothing_of_the_first_to_open(
    browser: dict[str, Any],
) -> None:
    switch = browser["scopeSwitch"]

    assert switch["viewHidden"] is True
    assert switch["pickersHidden"] is True
    assert switch["drawerHidden"] is True
    assert switch["menuExpanded"] == "false"
    assert switch["replayCalls"] == 0
    assert switch["refetch"] == ["b"]


@pytest.mark.parametrize("evaluators", ["1", "4"])
def test_replay_tables_keep_values_inside_their_cells(
    browser: dict[str, Any], evaluators: str
) -> None:
    sessions, evaluations = browser["nested"][evaluators]

    for table in (sessions, evaluations):
        assert table["overflow"] == []
        assert table["clipped"] is False
        assert table["scrolls"] is True
    assert evaluations["delta"] >= 80


def test_a_menu_fits_a_short_frame_and_scrolls_inside(
    browser: dict[str, Any],
) -> None:
    menu = browser["shortMenu"]

    assert menu["top"] >= 0
    assert menu["bottom"] <= menu["height"]
    assert menu["frameScrolled"] == 0


def test_the_side_panel_fits_a_short_fullscreen_frame(
    browser: dict[str, Any],
) -> None:
    drawer = browser["shortDrawer"]

    assert drawer["bottom"] <= drawer["height"]


def test_missing_values_read_in_the_faint_foreground(
    browser: dict[str, Any],
) -> None:
    missing = browser["missing"]

    assert missing["count"] > 0
    assert missing["other"] == []


def test_every_cell_lines_up_with_its_column_header(browser: dict[str, Any]) -> None:
    tables = browser["columns"]

    assert len(tables) == 3
    for table in tables:
        assert table["lane"] == "Details"
        assert table["aligned"] is True
        assert table["detailLast"] is True


def test_a_long_label_stays_inside_its_cell(browser: dict[str, Any]) -> None:
    labels = browser["longLabels"]

    assert labels["spilled"] == []
    assert labels["cutInRows"] is True
    assert labels["wholeInDetails"] is True


def test_a_per_replay_table_shows_five_rows_whole(browser: dict[str, Any]) -> None:
    per_replay = browser["perReplay"]

    assert per_replay["5"] == {"rows": 5, "scrolls": False}
    assert per_replay["6"] == {"rows": 6, "scrolls": True}
