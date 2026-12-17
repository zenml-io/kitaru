#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The experiment view page's script, driven through a fake MCP Apps host."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_experiment_view_html
from kitaru.mcp.tools.experiment_view import compare_metric

_DRIVER = Path(__file__).with_name("experiment_view_driver.mjs")
# Score before and after, then pass rate before and after.
_METRICS: list[tuple[float | None, float | None, float | None, float | None]] = [
    (0.4, 0.2, None, None),
    (0.94, 0.05, 0.0, 1.0),
    (0.5, 0.75, 1.0, 0.5),
    (0.5, 0.75, 0.5, 0.5),
    (0.5, 0.5, 0.0, 1.0),
    (0.15, (0.1 + 0.2) / 2, None, None),
    (3000.0, 3000.0000001, None, None),
    (0.0, 0.5, None, None),
    (None, 0.5, None, None),
    (None, None, None, None),
]


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Every scenario's result, from one run of the page in Node."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("experiment-view") / "experiment_view.html"
    view.write_text(load_experiment_view_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view), json.dumps(_METRICS)],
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


def test_the_page_judges_a_move_as_the_server_does(page: dict[str, Any]) -> None:
    server = [
        compare_metric(*case).model_dump(mode="json", exclude_none=True)
        for case in _METRICS
    ]

    assert page["metrics"] == server


def test_a_comparison_picked_while_a_run_loads_uses_that_run(
    page: dict[str, Any],
) -> None:
    shown = page["rapidPicks"]

    assert shown["offered"] == ["", "run-14", "run-12"]
    assert _requests(shown["calls"])[-1] == {
        "operation": "run_detail",
        "experiment_run_id": "run-13",
        "compare_run_id": "run-12",
    }
    assert shown["missing"] == []
    assert shown["busy"] == ""


def test_an_empty_experiment_replaces_a_run_still_loading(
    page: dict[str, Any],
) -> None:
    shown = page["emptyWhileBusy"]

    assert shown["busyBefore"] == "Loading run…"
    assert (shown["busyAfter"], shown["className"]) == ("", "")
    assert shown["empty"] is True
    assert shown["contexts"] == [
        "The user is looking at experiment exp-empty, which has no runs yet, "
        "in the experiment view."
    ]
    assert "the 2 newest experiments" in shown["listNote"]
    # Refresh drops the list, so the next look at the menu reads it again.
    assert shown["listedAfterRefresh"] == ["exp-empty"]


def test_a_newer_tool_result_outranks_a_run_still_loading(
    page: dict[str, Any],
) -> None:
    assert page["resultWhileBusy"] == {"shown": "run-12", "busy": ""}


def test_the_replay_drawer_shows_the_replay_as_just_read(
    page: dict[str, Any],
) -> None:
    shown = page["replayFinishedSince"]

    assert "evaluating" in shown["listed"]
    # Replays made together share the start of their ids, so the end is shown.
    assert "…bbbbcccc" in shown["listed"] and "019b2c3d" not in shown["listed"]
    # A baseline score still waiting for its result has not changed.
    assert "◆" not in shown["listed"]
    assert "…bbbbcccc" in shown["drawer"] and "completed" in shown["drawer"]
    assert "produced result session result-14-a" in shown["message"]


def test_a_compared_run_older_than_the_list_stays_selected(
    page: dict[str, Any],
) -> None:
    shown = page["olderCompareRun"]

    assert shown["options"] == ["", "run-13", "run-12"]
    assert shown["value"] == "run-12"
    assert "the 2 newest runs" in shown["note"]


def test_two_evaluator_versions_open_their_own_details(page: dict[str, Any]) -> None:
    shown = page["twoVersions"]

    assert shown["open"] == 1
    assert "0.11" in shown["detail"] and "0.85" not in shown["detail"]


def test_the_model_is_told_ids_not_names(page: dict[str, Any]) -> None:
    contexts = page["hosted"]["contexts"]

    assert "Run #13 (run-13) of experiment exp-1" in contexts[-1]
    assert not any("refund-policy" in context for context in contexts)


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
        "66.7% passed",
        "100% passed",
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
