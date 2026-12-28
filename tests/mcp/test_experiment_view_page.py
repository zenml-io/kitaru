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


def test_the_lockup_opens_zenml_cloud_through_the_host(page: dict[str, Any]) -> None:
    assert [link.rstrip("/") for link in page["hosted"]["links"]] == [
        "https://cloud.zenml.io"
    ]
    assert page["localBrand"] == {"href": None, "role": "img", "links": []}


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
    assert (shown["busyAfter"], shown["dimmed"]) == ("", "false")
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


def test_the_replay_detail_shows_the_replay_as_just_read(
    page: dict[str, Any],
) -> None:
    shown = page["replayFinishedSince"]

    # The row's status mark names the replay's own status.
    assert shown["mark"] == ["running", "evaluating"]
    # Replays made together share the start of their ids, so the end is shown.
    assert "bbbbcccc" in shown["listed"] and "019b2c3d" not in shown["listed"]
    # A baseline score still waiting for its result has not moved in the table row,
    # while the drawer header reflects the freshly fetched replay evaluations.
    assert shown["moves"] == 0
    assert shown["drawerMoves"] == ["1 improved", "1 changed"]
    # The title ends with the id's tail, as the table does; the full id is its title.
    assert "Replay bbbbcccc" in shown["drawer"]
    assert shown["drawerTitle"] == "019b2c3d-1111-7222-8333-aaaabbbbcccc"
    assert "completed" in shown["drawer"]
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


def test_deferred_replays_hydrate_through_the_data_tool(page: dict[str, Any]) -> None:
    shown = page["deferredHydration"]

    assert shown["during"]["hasSummary"] is True
    assert "Loading replays…" in shown["during"]["replaysPlaceholder"]
    assert shown["during"]["calls"] == [
        {
            "name": "kitaru_experiment_data",
            "arguments": {
                "workspace": "ops",
                "request": {
                    "operation": "run_detail",
                    "experiment_run_id": "run-14",
                },
            },
        }
    ]
    assert shown["after"]["replayRows"] == 2


def test_empty_shared_comparison_opens_on_all_replays(page: dict[str, Any]) -> None:
    shown = page["emptySharedFallsBackToAll"]

    assert shown["initialReading"] == "all"
    assert "50 most recent replays" in shown["sharedNote"]
    assert shown["sharedVerdictTitle"] == "not compared"


def test_run_cards_show_timestamps_and_read_time_for_active_runs(
    page: dict[str, Any],
) -> None:
    shown = page["runCardTimestamps"]

    assert shown["completedLabels"] == ["Agent", "Cohort", "Started", "Ended"]
    assert shown["runningLabels"] == ["Agent", "Cohort", "Started", "Read"]


def test_a_new_workspace_drops_what_the_old_one_read(page: dict[str, Any]) -> None:
    shown = page["scopeChange"]

    assert shown["options"] == ["exp-1"]
    assert shown["heading"] == "refund-policy-renamed"
    assert shown["refreshedAfterFailure"] == 0
    assert "Workspace c is gone." in shown["status"]


def test_a_cancelled_request_drops_the_replay_on_its_way(
    page: dict[str, Any],
) -> None:
    shown = page["cancelledWhileReading"]

    assert shown["contexts"] == []
    assert shown["status"] == "The experiment request was cancelled."
    assert shown["view"] is True


def test_an_evaluation_keeps_its_server_figures_without_replays(
    page: dict[str, Any],
) -> None:
    shown = page["evaluationFacts"]

    assert shown["chips"] == "modelgpt-4o → claudeevaluatorpolicy_judge v3"
    for part in (
        "Scored2 → 2",
        "Mean0.700 → 0.900",
        "Min / max0.600 / 0.800 → 0.850 / 0.950",
        "Passed50% → 100%",
        "No replay of this run has a value yet.",
    ):
        assert part in shown["detail"]
    assert shown["comparing"] == [
        "Cohort overlap",
        "Run comparison",
        "Run #14 evaluations",
        "Paired replays",
    ]


def test_the_replay_detail_keeps_every_session_and_score_fact(
    page: dict[str, Any],
) -> None:
    shown = page["replayDetail"]

    for part in (
        "1 improved",
        "Refund for order 48102",
        "statuscompletedfailed",
        "Replayed sessionToolError: lookup_order timed out",
        "float · policy_judge v3",
        "0.90warm",
        # One evaluation's scores and move share their decimals.
        "0.600failed0.850passed+0.250",
    ):
        assert part in shown["detail"]
    assert shown["evaluationsHead"] == ["Evaluations (2)", 2]
    assert shown["inert"] is True
    assert shown["cleared"] == 0
    assert shown["titles"] == 1
    assert shown["messages"] == 0


def test_shared_charts_read_the_population_the_server_read(
    page: dict[str, Any],
) -> None:
    charts = page["comparisonCharts"]

    # One of two sessions was judged, and it passed.
    assert charts["grounded"] == "1 of 1 passed"
    # Only the candidate scored tone: its results on the recordings both runs replayed.
    assert charts["toneLabels"] == "constructor 1, warm 1"
    # The server counted no labels for prose, so there is no chart to draw.
    assert charts["notes"] == "—"


def test_shared_charts_give_way_when_the_server_read_more_than_the_page_lists(
    page: dict[str, Any],
) -> None:
    charts = page["partialCharts"]

    # The figure counts three sessions and the page lists two: the share alone.
    assert charts["grounded"] == "100% passed"
    assert charts["tone"] == "—"
    assert charts["toneLabels"] is None
    # Only the baseline counted labels; the candidate's prose still has none.
    assert charts["notes"] == "—"


def test_tied_labels_follow_the_servers_order(page: dict[str, Any]) -> None:
    assert page["labelTies"] == ["être", "Warm", "constructor", "warm"]


def test_the_fullscreen_control_names_what_a_click_does(page: dict[str, Any]) -> None:
    edges = page["hostEdges"]

    assert edges["inline"] == "Fullscreen"
    assert edges["fullscreen"] == "Exit fullscreen"


def test_a_rejected_call_reads_as_one_line(page: dict[str, Any]) -> None:
    edges = page["hostEdges"]

    assert edges["raw"] is False
    assert edges["status"] == (
        "Couldn't load this experiment."
        "Tool arguments are invalid: request.experiment_id: Input should be a valid"
        " string; request.bogus: Extra inputs are not permitted."
    )
