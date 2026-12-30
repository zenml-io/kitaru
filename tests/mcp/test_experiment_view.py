#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Experiment view handlers, their text summary, and MCP Apps wiring."""

import re
import shutil
import subprocess
import uuid
from collections import Counter
from pathlib import Path
from typing import Any, cast

import pytest
from experiment_view_fakes import (
    AGENT_VERSION,
    COHORT_VERSION,
    POLICY_JUDGE,
    World,
    build_aggregates,
)
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.types import CallToolResult, TextContent
from mcp_fakes import build_server_context

from kitaru.api_models.v1.evaluation import EvaluationDataType, EvaluationResponse
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateResponse,
)
from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.mcp.apps import (
    EXPERIMENT_VIEW_URI,
    FAILURE_MATRIX_URI,
    INSIGHT_VIEW_URI,
    SESSION_VIEWER_URI,
    list_views,
    load_experiment_view_html,
)
from kitaru.mcp.models.experiment_view import (
    ExperimentListData,
    ExperimentViewData,
    ReplayDetailData,
)
from kitaru.mcp.registry import get_tool_specs
from kitaru.mcp.server import create_server
from kitaru.mcp.settings import CapabilityMode, MCPSettings
from kitaru.mcp.tools.experiment_view import compare_metric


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


def _rows(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {row["name"]: row for row in data["run"]["evaluations"]}


async def test_view_opens_the_newest_run_with_its_pinned_aggregates() -> None:
    world = World()

    result = await _call(world, "kitaru_experiment_view", {})

    data = _data(result)
    view = ExperimentViewData.model_validate(data)
    assert view.run is not None and view.compare_run is None
    assert data["experiment"]["name"] == "refund-policy-v3-model-swap"
    assert [run["number"] for run in data["runs"]] == [14, 12]
    run = data["run"]["run"]
    assert (run["number"], run["status"]) == (14, "completed")
    assert run["agent_version_label"] == "v7"
    assert run["cohort_version_label"] == "refund-disputes v3"
    assert run["cohort_session_count"] == 4
    assert run["progress"]["total"] == 3
    rows = _rows(data)
    policy = rows["policy_accuracy"]
    assert policy["baseline"]["mean"] == pytest.approx(0.7)
    assert policy["result"]["mean"] == pytest.approx(0.9)
    assert policy["delta"]["verdict"] == "improved"
    assert policy["delta"]["delta"] == pytest.approx(0.2)
    assert policy["delta"]["ratio"] == pytest.approx(0.2 / 0.7)
    assert policy["evaluator_name"] == "policy_judge"
    # Its evaluator never said whether true passes, so this is only a change.
    assert rows["groundedness"]["delta"]["verdict"] == "changed"
    assert rows["groundedness"]["delta"]["delta"] == pytest.approx(1 / 3)
    tone = rows["resolution_tone"]
    assert tone["delta"] == {"verdict": "changed"}
    assert tone["result"]["value_counts"] == {"empathetic": 2, "neutral": 1}
    # Initial view omits per-replay arrays to keep structuredContent compact;
    # the view hydrates them through kitaru_experiment_data.
    assert data["replays_deferred"] is True
    assert data["run"]["replays"] == []
    assert policy["replays"] == []
    assert data["run"]["replays_truncated"] is False
    detail = _data(
        await _call(
            world,
            "kitaru_experiment_data",
            {"operation": "run_detail", "experiment_run_id": run["id"]},
        )
    )
    replay_ids = [str(replay.id) for replay in world.candidate_replays]
    assert detail["replays_deferred"] is False
    assert [replay["id"] for replay in detail["run"]["replays"]] == replay_ids
    detail_policy = _rows(detail)["policy_accuracy"]
    assert [values["replay_id"] for values in detail_policy["replays"]] == replay_ids
    assert detail_policy["replays"][0]["result"] == {"score": 0.8, "passed": True}


async def test_text_summary_tables_the_aggregates_for_hosts_without_the_view() -> None:
    text = _text(await _call(World(), "kitaru_experiment_view", {}))

    assert "Experiment refund-policy-v3-model-swap" in text
    assert "Run #14" in text and "3 replays (3 completed)" in text
    assert "| Evaluation | Type | Baseline | Result | Δ |" in text
    assert (
        "| policy_accuracy | float | mean 0.700 · 33.3% passed · n=3 "
        "| mean 0.900 · 100.0% passed · n=3 | +0.200 (+28.6%), improved |"
    ) in text
    assert (
        "| groundedness | bool | 66.7% true · n=3 | 100.0% true · n=3 "
        "| +33.3 pp, changed |"
    ) in text
    assert (
        "| resolution_tone | categorical | neutral x2, curt x1 · n=3 "
        "| empathetic x2, neutral x1 · n=3 | changed |"
    ) in text
    assert "Other runs of this experiment: #12 completed" in text


async def test_overrides_are_named_without_their_prompt_text() -> None:
    result = await _call(World(), "kitaru_experiment_view", {})

    chips = {
        chip["label"]: chip["value"]
        for chip in _data(result)["experiment"]["overrides"]
    }
    assert chips == {
        "model": "gpt-4o → claude-sonnet-4-5",
        "system prompt": "replaced",
        "tools": "history (baseline, on miss fail)",
    }
    assert "SECRET-PROMPT-TEXT" not in str(result.structured_content)
    assert "SECRET-PROMPT-TEXT" not in _text(result)


async def test_experiment_is_found_by_name_and_opens_its_newest_run() -> None:
    world = World()

    by_name = _data(
        await _call(
            world,
            "kitaru_experiment_view",
            {"experiment_id": "refund-policy-v3-model-swap"},
        )
    )
    by_id = _data(
        await _call(
            world, "kitaru_experiment_view", {"experiment_id": str(world.experiment.id)}
        )
    )

    assert by_name["run"]["run"]["id"] == str(world.candidate_run.id)
    assert by_id["run"]["run"]["id"] == str(world.candidate_run.id)


async def test_experiment_without_runs_opens_with_no_run() -> None:
    world = World()

    result = await _call(
        world, "kitaru_experiment_view", {"experiment_id": "escalation-routing"}
    )

    data = _data(result)
    assert "run" not in data and data["runs"] == []
    assert "It has no runs yet." in _text(result)


async def test_no_runs_anywhere_says_how_to_start_one() -> None:
    world = World()
    world.experiment_runs.runs = []

    error = _error(await _call(world, "kitaru_experiment_view", {}))

    assert error["code"] == "not_found"
    assert "kitaru_workflow_start" in error["recovery"]


async def test_two_runs_are_compared_over_the_recordings_both_replayed() -> None:
    world = World()

    result = await _call(
        world,
        "kitaru_experiment_view",
        {
            "experiment_run_id": str(world.candidate_run.id),
            "compare_run_id": str(world.baseline_run.id),
        },
    )

    data = _data(result)
    assert data["compare_run"]["run"]["number"] == 12
    comparison = data["comparison"]
    assert comparison["overlap"] == {
        "shared": 2,
        "only_candidate": 1,
        "only_baseline": 1,
        "partial": False,
    }
    shared = {row["name"]: row for row in comparison["shared"]}
    everything = {row["name"]: row for row in comparison["all"]}
    # Over the two shared recordings: 0.7, 0.7 in the baseline run against
    # 0.8, 0.9 in the candidate. Over everything, each run's own three.
    policy = shared["policy_accuracy"]
    assert policy["baseline"] == {
        "scored": 2,
        "mean": pytest.approx(0.7),
        "pass_rate": 0.0,
    }
    assert policy["candidate"]["mean"] == pytest.approx(0.85)
    assert policy["candidate"]["pass_rate"] == 1.0
    assert policy["delta"]["verdict"] == "improved"
    assert policy["delta"]["delta"] == pytest.approx(0.15)
    assert everything["policy_accuracy"]["baseline"]["mean"] == pytest.approx(2.3 / 3)
    assert everything["policy_accuracy"]["candidate"]["scored"] == 3
    # Both runs gave the shared recordings the same labels.
    assert shared["resolution_tone"]["delta"] == {"verdict": "unchanged"}
    assert shared["resolution_tone"]["candidate"]["label"] == "empathetic"
    assert comparison["shared_partial"] is False
    text = _text(result)
    assert "Compared with Run #12" in text
    assert "The runs share 2 recordings; 1 only in Run #14, 1 only in Run #12." in text
    assert (
        "| Evaluation | Type | Run #12 (baseline) | Run #14 (candidate) | Δ |" in text
    )


async def test_an_evaluation_only_one_run_reports_keeps_its_row() -> None:
    world = World()
    world.experiment_runs.aggregates[world.baseline_run.id] = build_aggregates(
        world.baseline_replays, [0.7, 0.7, 0.9], float_name="policy_accuracy_v1"
    )

    data = _data(
        await _call(
            world,
            "kitaru_experiment_view",
            {
                "experiment_run_id": str(world.candidate_run.id),
                "compare_run_id": str(world.baseline_run.id),
            },
        )
    )

    rows = {row["name"]: row for row in data["comparison"]["all"]}
    assert "baseline" not in rows["policy_accuracy"]
    assert rows["policy_accuracy"]["delta"] == {"verdict": "changed"}
    assert "candidate" not in rows["policy_accuracy_v1"]


@pytest.mark.parametrize(
    ("run", "compare", "experiment", "message"),
    [
        (
            "candidate_run",
            "candidate_run",
            None,
            "compare_run_id is the run being opened.",
        ),
        (
            "candidate_run",
            "foreign_run",
            None,
            "compare_run_id is a run of another experiment.",
        ),
        (
            "foreign_run",
            None,
            "experiment",
            "experiment_run_id is a run of another experiment.",
        ),
    ],
)
async def test_mismatched_runs_are_refused(
    run: str, compare: str | None, experiment: str | None, message: str
) -> None:
    world = World()
    request = {"experiment_run_id": str(getattr(world, run).id)}
    if compare:
        request["compare_run_id"] = str(getattr(world, compare).id)
    if experiment:
        request["experiment_id"] = str(getattr(world, experiment).id)

    error = _error(await _call(world, "kitaru_experiment_view", request))

    assert (error["code"], error["message"]) == ("invalid_arguments", message)


async def test_a_run_opens_when_its_versions_cannot_be_read() -> None:
    world = World(readable_versions=False)

    run = _data(await _call(world, "kitaru_experiment_view", {}))["run"]["run"]

    assert run["agent_version_label"] == f"agent version {str(AGENT_VERSION)[:8]}"
    assert run["cohort_version_label"] == f"cohort version {str(COHORT_VERSION)[:8]}"
    assert "cohort_session_count" not in run


async def test_sensitive_looking_evaluation_names_survive_redaction() -> None:
    world = World()
    world.experiment_runs.aggregates[world.candidate_run.id] = build_aggregates(
        world.candidate_replays, [0.8, 0.9, 1.0], float_name="api_key"
    )

    result = await _call(world, "kitaru_experiment_view", {})

    assert _rows(_data(result))["api_key"]["result"]["mean"] == pytest.approx(0.9)
    assert "| api_key | float |" in _text(result)


async def test_data_tool_lists_experiments_with_their_newest_runs() -> None:
    world = World()

    data = _data(
        await _call(world, "kitaru_experiment_data", {"operation": "list_experiments"})
    )

    listed = ExperimentListData.model_validate(data)
    assert [item.name for item in listed.experiments] == [
        "escalation-routing",
        "refund-policy-v3-model-swap",
        "tone-rewrite",
    ]
    assert listed.experiments[0].latest_run is None
    assert listed.experiments[1].latest_run is not None
    assert listed.experiments[1].latest_run.id == world.candidate_run.id
    assert listed.truncated is False


async def test_data_tool_reads_a_run_with_per_replay_details_omitted_from_view() -> (
    None
):
    world = World()
    request = {
        "experiment_run_id": str(world.candidate_run.id),
        "compare_run_id": str(world.baseline_run.id),
    }

    opened = _data(await _call(world, "kitaru_experiment_view", request))
    switched = _data(
        await _call(
            world, "kitaru_experiment_data", {"operation": "run_detail", **request}
        )
    )

    assert opened["replays_deferred"] is True
    assert switched["replays_deferred"] is False
    assert opened["run"]["replays"] == []
    assert opened["compare_run"]["replays"] == []
    assert len(switched["run"]["replays"]) == 3
    assert len(switched["compare_run"]["replays"]) == 3
    assert switched["experiment"] == opened["experiment"]
    assert switched["comparison"] == opened["comparison"]


def _evaluation(
    session_id: uuid.UUID, score: float, explanation: str
) -> EvaluationResponse:
    return EvaluationResponse.model_construct(
        id=uuid.uuid4(),
        session_id=session_id,
        evaluator_version_id=POLICY_JUDGE,
        evaluator_name="policy_judge",
        evaluator_version=3,
        name="policy_accuracy",
        data_type=EvaluationDataType.FLOAT,
        score=score,
        value=None,
        explanation=explanation,
        passed=score >= 0.75,
        min_score=0.0,
        max_score=1.0,
        target_score=0.75,
    )


async def test_data_tool_reads_a_replays_sessions_and_pinned_evaluations() -> None:
    world = World()
    replay = world.candidate_replays[0]
    assert replay.result_session_id is not None
    world.evaluations.by_replay[replay.id] = [
        _evaluation(replay.baseline_session_id, 0.6, "Skipped the restocking fee."),
        _evaluation(replay.result_session_id, 0.85, "Applied the fee exception."),
    ]

    data = _data(
        await _call(
            world,
            "kitaru_experiment_data",
            {"operation": "replay_detail", "replay_id": str(replay.id)},
        )
    )

    detail = ReplayDetailData.model_validate(data)
    assert detail.experiment_run_id == world.candidate_run.id
    assert detail.baseline_session is not None and detail.result_session is not None
    assert detail.baseline_session.id == replay.baseline_session_id
    assert detail.result_session.id == replay.result_session_id
    assert data["baseline_session"]["llm_call_count"] == 4
    [evaluation] = data["evaluations"]
    assert evaluation["baseline"]["explanation"] == "Skipped the restocking fee."
    assert evaluation["result"]["score"] == 0.85
    assert evaluation["delta"]["verdict"] == "improved"
    assert evaluation["delta"]["delta"] == pytest.approx(0.25)


async def test_a_replay_opens_when_a_session_is_gone() -> None:
    world = World()
    replay = world.candidate_replays[0]
    world.sessions.missing = {replay.baseline_session_id}

    data = _data(
        await _call(
            world,
            "kitaru_experiment_data",
            {"operation": "replay_detail", "replay_id": str(replay.id)},
        )
    )

    assert "baseline_session" not in data
    assert data["result_session"]["id"] == str(replay.result_session_id)
    assert data["evaluations"] == []


async def test_stateless_server_copies_answer_each_others_drill_downs() -> None:
    world = World()
    request = {"experiment_run_id": str(world.candidate_run.id)}

    # Each call builds its own server state, as a call that reaches another
    # copy of a stateless server would.
    opened = _data(
        await _call(world, "kitaru_experiment_view", request, stateless=True)
    )
    switched = _data(
        await _call(
            world,
            "kitaru_experiment_data",
            {"operation": "run_detail", **request},
            stateless=True,
        )
    )
    replay = _data(
        await _call(
            world,
            "kitaru_experiment_data",
            {
                "operation": "replay_detail",
                "replay_id": switched["run"]["replays"][0]["id"],
            },
            stateless=True,
        )
    )

    assert opened["replays_deferred"] is True
    assert switched["replays_deferred"] is False
    assert replay["replay"]["id"] == switched["run"]["replays"][0]["id"]


@pytest.mark.parametrize(
    ("left", "right", "pass_rates", "verdict", "delta"),
    [
        # Nothing says whether higher is better: a cost, a latency, a bare score.
        (0.5, 0.75, (None, None), "changed", 0.25),
        (0.75, 0.5, (None, None), "changed", -0.25),
        (0.5, 0.75, (None, 1.0), "changed", 0.25),
        # The pass rate decides, whichever way the score went.
        (0.5, 0.75, (0.0, 1.0), "improved", 0.25),
        (0.94, 0.05, (0.0, 1.0), "improved", -0.89),
        (0.05, 0.94, (1.0, 0.0), "regressed", 0.89),
        (0.5, 0.75, (0.5, 0.5), "changed", 0.25),
        (0.5, 0.5, (0.0, 1.0), "improved", None),
        (None, None, (0.0, 1.0), "improved", None),
        # Averages of the same scores differ in the last digits.
        (0.15, (0.1 + 0.2) / 2, (None, None), "unchanged", None),
        (0.5, 0.75, (0.1 + 0.2, 0.3), "changed", 0.25),
        (0.5, 0.5, (None, None), "unchanged", None),
        (None, None, (None, None), "unchanged", None),
        # A score that appears or disappears has nothing to be measured against.
        (None, 0.5, (None, None), "changed", None),
        (0.5, None, (None, None), "changed", None),
    ],
)
def test_only_the_pass_rate_makes_a_move_better_or_worse(
    left: float | None,
    right: float | None,
    pass_rates: tuple[float | None, float | None],
    verdict: str,
    delta: float | None,
) -> None:
    result = compare_metric(left, right, *pass_rates)

    assert result.verdict == verdict
    assert result.delta == (None if delta is None else pytest.approx(delta))


def test_a_move_from_zero_has_no_ratio() -> None:
    assert compare_metric(0.0, 0.5).ratio is None


async def test_tools_link_the_view_and_hide_the_data_tool_from_the_model() -> None:
    server = create_server(MCPSettings())

    tools = {tool.name: tool for tool in await server.list_tools()}
    [content] = list(await server.read_resource(EXPERIMENT_VIEW_URI))
    assert isinstance(content, ReadResourceContents)

    assert tools["kitaru_experiment_view"].meta == {
        "ui": {"resourceUri": EXPERIMENT_VIEW_URI}
    }
    assert tools["kitaru_experiment_data"].meta == {
        "ui": {"resourceUri": EXPERIMENT_VIEW_URI, "visibility": ["app"]}
    }
    assert content.mime_type == "text/html;profile=mcp-app"
    assert content.content == load_experiment_view_html()


async def test_the_view_declares_the_font_origin_for_hosts() -> None:
    server = create_server(MCPSettings())

    resources = {str(r.uri): r for r in await server.list_resources()}
    [content] = list(await server.read_resource(EXPERIMENT_VIEW_URI))
    assert isinstance(content, ReadResourceContents)

    font_csp = {"ui": {"csp": {"resourceDomains": ["https://fonts.gstatic.com"]}}}
    assert resources[EXPERIMENT_VIEW_URI].meta == font_csp
    assert content.meta == font_csp
    assert resources[FAILURE_MATRIX_URI].meta is None


def test_both_tools_are_read_only() -> None:
    specs = {spec.name: spec for spec in get_tool_specs(CapabilityMode.READ_ONLY)}

    for name in ("kitaru_experiment_view", "kitaru_experiment_data"):
        assert specs[name].minimum_mode is CapabilityMode.READ_ONLY
        assert specs[name].annotations.read_only_hint is True
        assert specs[name].annotations.destructive_hint is False
    meta = specs["kitaru_experiment_data"].meta
    assert meta is not None and meta["ui"]["visibility"] == ["app"]


def test_the_view_page_is_self_contained() -> None:
    html = load_experiment_view_html()

    assert not re.search(r"\{\{[A-Z_]+\}\}", html)
    # Beyond inline code the page names two origins: the lockup's link, which
    # the host opens, and the font origin the resource declares in its CSP.
    origins = {m.group(1) for m in re.finditer(r"(https?://[^/\"'\s)]+)", html)}
    assert origins == {"https://cloud.zenml.io", "https://fonts.gstatic.com"}
    assert not re.search(r"<(script|link|img|iframe)[^>]+(src|href)=\"(?!data:)", html)
    assert "@import" not in html
    # CSS loads only the kit's fonts.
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
            str(ui / "experiment_view.html"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert synced.returncode == 0, synced.stdout + synced.stderr


def test_the_view_page_contains_no_inline_demo_data() -> None:
    html = load_experiment_view_html()
    view_script = html.rsplit("/* mcp-kit:end */", 1)[1]

    assert "buildDemo" not in html
    assert "startDemo" not in html
    assert "demo=1" not in view_script


def _aggregate(
    replays: list[ReplayResponse],
    values: list[tuple[Any, Any]],
    *,
    name: str = "judge",
    data_type: str = "float",
    version: tuple[uuid.UUID, int] = (POLICY_JUDGE, 3),
    count_labels: bool = True,
) -> EvaluationAggregateResponse:
    """One evaluation, built as the server does from (baseline, result) pairs.

    A value is a score, a (score, passed) pair, a label, or None when unscored.
    """

    def read(value: Any) -> dict[str, Any] | None:
        if value is None:
            return None
        if isinstance(value, str):
            return {"value": value}
        score, passed = value if isinstance(value, tuple) else (value, None)
        return {"score": score, "passed": passed}

    def count(side: list[dict[str, Any] | None]) -> dict[str, Any]:
        present = [value for value in side if value is not None]
        scores = [v["score"] for v in present if v.get("score") is not None]
        passed = [v["passed"] for v in present if v.get("passed") is not None]
        labels = [v["value"] for v in present if "value" in v]
        is_label = data_type in ("str", "categorical")
        return {
            "count": len(present),
            "mean": sum(scores) / len(scores) if scores else None,
            "pass_rate": sum(passed) / len(passed) if passed else None,
            "value_counts": dict(Counter(labels))
            if is_label and count_labels
            else None,
        }

    baseline = [read(before) for before, _ in values]
    result = [read(after) for _, after in values]
    return EvaluationAggregateResponse.model_validate(
        {
            "name": name,
            "evaluator_version_id": version[0],
            "evaluator_name": "policy_judge",
            "evaluator_version": version[1],
            "data_type": data_type,
            "baseline": count(baseline),
            "result": count(result),
            "replays": [
                {"replay_id": replay.id, "baseline": before, "result": after}
                for replay, before, after in zip(replays, baseline, result, strict=True)
            ],
        }
    )


async def _open(
    world: World,
    candidate: list[EvaluationAggregateResponse],
    baseline: list[EvaluationAggregateResponse] | None = None,
) -> tuple[dict[str, Any], str]:
    """Open the candidate run, compared when the baseline run has aggregates."""
    aggregates = world.experiment_runs.aggregates
    aggregates[world.candidate_run.id] = candidate
    request = {"experiment_run_id": str(world.candidate_run.id)}
    if baseline is not None:
        aggregates[world.baseline_run.id] = baseline
        request["compare_run_id"] = str(world.baseline_run.id)
    result = await _call(world, "kitaru_experiment_view", request)
    return _data(result), _text(result)


async def test_a_lower_cost_is_a_change_not_a_verdict() -> None:
    world = World()
    replays = world.candidate_replays

    data, text = await _open(
        world,
        [
            _aggregate(replays, [(0.4, 0.2)] * 3, name="cost"),
            _aggregate(replays, [(3.0, 9.0)] * 3, name="latency_seconds"),
        ],
    )

    rows = _rows(data)
    assert rows["cost"]["delta"]["verdict"] == "changed"
    assert rows["cost"]["delta"]["delta"] == pytest.approx(-0.2)
    assert rows["latency_seconds"]["delta"]["verdict"] == "changed"
    assert "-0.200 (-50.0%), changed" in text


async def test_a_judge_that_passes_on_no_improves_as_its_score_falls() -> None:
    world = World()
    replays = world.candidate_replays

    data, text = await _open(
        world,
        [
            _aggregate(replays, [((0.94, False), (0.05, True))] * 3, name="leak_risk"),
            _aggregate(
                replays,
                [((True, False), (False, True))] * 3,
                name="leaked",
                data_type="bool",
            ),
        ],
    )

    rows = _rows(data)
    assert rows["leak_risk"]["delta"]["verdict"] == "improved"
    assert rows["leak_risk"]["delta"]["delta"] == pytest.approx(-0.89)
    assert rows["leaked"]["delta"]["verdict"] == "improved"
    # The share of true results and the pass rate disagree, so both are shown.
    assert (
        "| leaked | bool | 100.0% true · 0.0% passed · n=3 "
        "| 0.0% true · 100.0% passed · n=3 | -100.0 pp, improved |"
    ) in text


async def test_scores_that_average_the_same_are_unchanged() -> None:
    world = World()

    data, _ = await _open(
        world,
        [_aggregate(world.candidate_replays, [(0.15, 0.1), (0.15, 0.2), (0.15, 0.15)])],
    )

    assert _rows(data)["judge"]["delta"] == {"verdict": "unchanged"}


async def test_two_versions_of_an_evaluator_are_never_compared() -> None:
    world = World()
    v3, v4 = (POLICY_JUDGE, 3), (uuid.uuid4(), 4)
    ours, theirs = world.candidate_replays, world.baseline_replays

    data, text = await _open(
        world,
        [
            _aggregate(ours, [(0.5, 0.9)] * 3, version=v4),
            _aggregate(ours, [(0.5, 0.6)] * 3, version=v3),
        ],
        [_aggregate(theirs, [(0.5, 0.2)] * 3, version=v4)],
    )

    assert len({row["key"] for row in data["run"]["evaluations"]}) == 2
    for reading in ("shared", "all"):
        only_ours, both = data["comparison"][reading]
        assert (only_ours["evaluator_version"], both["evaluator_version"]) == (3, 4)
        assert "baseline" not in only_ours
        assert both["baseline"]["mean"] == pytest.approx(0.2)
        assert both["candidate"]["mean"] == pytest.approx(0.9)
        assert both["key"] == data["compare_run"]["evaluations"][0]["key"]
    assert "| judge (policy_judge v3) | float | — | mean 0.600" in text
    assert "| judge (policy_judge v4) | float | mean 0.200" in text


async def test_strings_the_server_did_not_count_are_not_labels() -> None:
    world = World()
    prose = '{"reason": "' + "The refund window had closed. " * 20 + '"}'

    data, text = await _open(
        world,
        [
            _aggregate(
                world.candidate_replays,
                [(prose, prose)] * 3,
                data_type="str",
                count_labels=False,
            )
        ],
        [
            _aggregate(
                world.baseline_replays,
                [(prose, prose)] * 3,
                data_type="str",
                count_labels=False,
            )
        ],
    )

    [shared] = data["comparison"]["shared"]
    assert shared["baseline"] == shared["candidate"] == {"scored": 2}
    assert "refund window" not in text


async def test_a_run_in_progress_is_judged_over_its_finished_replays() -> None:
    world = World()

    # One replay is done. Against all three recordings it would read as a fall
    # from 0.7 to 0.3; against its own recording nothing moved but 0.1.
    data, text = await _open(
        world,
        [
            _aggregate(
                world.candidate_replays,
                [
                    ((0.2, False), (0.3, False)),
                    ((0.9, True), None),
                    ((1.0, True), None),
                ],
            ),
            _aggregate(
                world.candidate_replays,
                [(0.5, None), (0.5, None), (0.5, None)],
                name="not_scored_yet",
            ),
        ],
    )

    rows = _rows(data)
    row = rows["judge"]
    assert (row["baseline"]["count"], row["result"]["count"]) == (3, 1)
    assert row["delta"] == {
        "verdict": "changed",
        "delta": pytest.approx(0.1),
        "ratio": pytest.approx(0.5),
        "paired": 1,
    }
    assert "+0.100 (+50.0%), changed over the 1 replay scored on both sides" in text
    assert rows["not_scored_yet"]["delta"] == {"verdict": "not_compared"}
    assert "| not_scored_yet | float | mean 0.500 · n=3 | — | not compared |" in text


async def test_paired_server_stats_keep_delta_accurate_past_fifty_replays() -> None:
    """Use server-side paired stats when a >50-replay run has unequal counts."""
    world = World()
    replays = world.candidate_replays
    # Whole run has 200 baseline and 199 result scores improving 0.5 -> 0.774,
    # while the 50 newest replays regressed 0.8 -> 0.4.
    aggregate = EvaluationAggregateResponse.model_validate(
        {
            "name": "accuracy",
            "evaluator_version_id": POLICY_JUDGE,
            "evaluator_name": "policy_judge",
            "evaluator_version": 3,
            "data_type": "float",
            "baseline": {"count": 200, "mean": 0.5, "pass_rate": 0.25},
            "result": {"count": 199, "mean": 0.774, "pass_rate": 0.75},
            "paired": {
                "baseline": {"count": 199, "mean": 0.5, "pass_rate": 0.25},
                "result": {"count": 199, "mean": 0.774, "pass_rate": 0.75},
            },
            "replays": [
                {
                    "replay_id": replay.id,
                    "baseline": {"score": 0.8, "passed": True},
                    "result": {"score": 0.4, "passed": False},
                }
                for replay in replays
            ],
        }
    )

    data, text = await _open(world, [aggregate])

    delta = _rows(data)["accuracy"]["delta"]
    assert delta["verdict"] == "improved"
    assert delta["delta"] == pytest.approx(0.274)
    assert delta["paired"] == 199
    assert "over the 199 replays scored on both sides" in text


async def test_equal_counts_on_different_replays_compare_only_paired_subset() -> None:
    """Compare only the paired subset when equal totals cover different replays."""
    world = World()
    data, _ = await _open(
        world,
        [
            _aggregate(
                world.candidate_replays,
                [
                    ((0.1, False), None),
                    ((0.5, True), (0.5, True)),
                    (None, (0.9, True)),
                ],
            )
        ],
    )

    delta = _rows(data)["judge"]["delta"]
    assert delta == {"verdict": "unchanged", "paired": 1}


async def test_shared_comparison_intersects_scored_recordings_per_evaluation() -> None:
    """Intersect scored recordings per evaluation in Shared comparison."""
    world = World()

    # The baseline run scored only RECORDINGS[0]; the candidate only
    # RECORDINGS[1].
    data, text = await _open(
        world,
        [
            _aggregate(
                world.candidate_replays[:2],
                [(None, None), ((0.5, False), (0.9, True))],
            )
        ],
        [
            _aggregate(
                world.baseline_replays[:2],
                [((0.5, False), (0.4, False)), (None, None)],
            )
        ],
    )

    comparison = data["comparison"]
    assert comparison["overlap"]["shared"] == 2
    [shared_row] = comparison["shared"]
    assert shared_row.get("baseline") is None
    assert shared_row.get("candidate") is None
    assert shared_row["delta"]["verdict"] == "not_compared"
    # All still reflects each run's full scored set, and text falls back to it.
    [all_row] = comparison["all"]
    assert all_row["baseline"]["mean"] == pytest.approx(0.4)
    assert all_row["candidate"]["mean"] == pytest.approx(0.9)
    assert "everything each run replayed" in text


@pytest.mark.parametrize("candidate_listed", [True, False])
async def test_a_score_only_one_run_has_stays_readable_in_shared(
    candidate_listed: bool,
) -> None:
    world = World()
    unscored = _aggregate(world.candidate_replays, [(0.5, None)] * 3)

    data, _ = await _open(
        world,
        [unscored] if candidate_listed else [],
        [_aggregate(world.baseline_replays, [(0.5, 0.4), (0.5, 0.6), (0.5, 1.0)])],
    )

    [row] = data["comparison"]["shared"]
    # Over the two shared recordings only, so not the third score.
    assert row["baseline"] == {"scored": 2, "mean": pytest.approx(0.5)}
    assert "candidate" not in row
    assert row["delta"] == {"verdict": "not_compared"}


def test_every_view_is_listed_for_hosts_to_register() -> None:
    views = {view.uri: view for view in list_views()}

    assert set(views) == {
        FAILURE_MATRIX_URI,
        SESSION_VIEWER_URI,
        EXPERIMENT_VIEW_URI,
        INSIGHT_VIEW_URI,
    }
    assert [uri.rsplit("/", 1)[1] for uri in views] == [
        "failure-matrix.html",
        "session-viewer.html",
        "experiment-view.html",
        "insight-view.html",
    ]
    view = views[EXPERIMENT_VIEW_URI]
    assert (view.name, view.title) == ("experiment_view", "Experiment view")
    assert view.load() == load_experiment_view_html()
