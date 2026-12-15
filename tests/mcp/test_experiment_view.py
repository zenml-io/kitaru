#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Experiment view handlers, their text summary, and MCP Apps wiring."""

import re
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.types import CallToolResult, TextContent
from mcp_fakes import build_server_context

from kitaru.api_models.v1.agent_version import AgentVersionResponse
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.cohort import CohortResponse
from kitaru.api_models.v1.cohort_version import CohortVersionResponse
from kitaru.api_models.v1.evaluation import EvaluationDataType, EvaluationResponse
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateResponse,
    ExperimentRunResponse,
)
from kitaru.api_models.v1.filter import FilterCondition
from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.api_models.v1.session import SessionResponse, SessionStatus
from kitaru.client.exceptions import APIError
from kitaru.mcp.apps import (
    EXPERIMENT_VIEW_URI,
    FAILURE_MATRIX_URI,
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

T0 = datetime(2026, 12, 1, 9, tzinfo=UTC)
OWNER = uuid.uuid4()
AGENT = uuid.uuid4()
AGENT_VERSION = uuid.uuid4()
COHORT = uuid.uuid4()
COHORT_VERSION = uuid.uuid4()
POLICY_JUDGE = uuid.uuid4()
RECORDINGS = [uuid.uuid4() for _ in range(4)]


def _stamps(minute: int) -> dict[str, Any]:
    at = T0 + timedelta(minutes=minute)
    return {"created": at, "updated": at, "owner_id": OWNER}


def _experiment(name: str, minute: int = 0) -> ExperimentResponse:
    return ExperimentResponse.model_validate(
        {
            "id": uuid.uuid4(),
            "name": name,
            "description": "Does the v3 prompt hold up on the new model?",
            "agent_id": AGENT,
            "override": {
                "model": {"gpt-4o": "claude-sonnet-4-5"},
                "system_prompt": "You are a refunds agent. SECRET-PROMPT-TEXT",
            },
            "tool_policy": {
                "default": {"type": "history", "scope": "baseline", "on_miss": "fail"}
            },
            "evaluators": [{"evaluator": "policy_judge", "version": 3}],
            **_stamps(minute),
        }
    )


def _run(
    experiment: ExperimentResponse, number: int, *, total: int = 3
) -> ExperimentRunResponse:
    return ExperimentRunResponse.model_validate(
        {
            "id": uuid.uuid4(),
            "experiment_id": experiment.id,
            "number": number,
            "status": "completed",
            "cohort_version_id": COHORT_VERSION,
            "agent_version_id": AGENT_VERSION,
            "evaluate_baselines": True,
            "baseline_evaluation_mode": "if_missing",
            "started_at": T0 + timedelta(minutes=number),
            "ended_at": T0 + timedelta(minutes=number + 5),
            "progress": {
                "pending": 0,
                "evaluating": 0,
                "completed": total,
                "failed": 0,
                "canceled": 0,
                "total": total,
            },
            **_stamps(number),
        }
    )


def _replay(
    run: ExperimentRunResponse, recording: uuid.UUID, at: int
) -> ReplayResponse:
    return ReplayResponse.model_validate(
        {
            "id": uuid.uuid4(),
            "experiment_run_id": run.id,
            "baseline_session_id": recording,
            "result_session_id": uuid.uuid4(),
            "override": None,
            "tool_policy": {"default": {"type": "passthrough"}},
            "evaluators": [{"evaluator": "policy_judge", "version": 3}],
            "evaluate_baselines": True,
            "baseline_evaluation_mode": "if_missing",
            "status": "completed",
            "created": T0 + timedelta(seconds=at),
            "updated": T0 + timedelta(seconds=at),
        }
    )


def _float_stats(scores: list[float], target: float = 0.75) -> dict[str, Any]:
    return {
        "count": len(scores),
        "mean": sum(scores) / len(scores),
        "min": min(scores),
        "max": max(scores),
        "pass_rate": sum(score >= target for score in scores) / len(scores),
        "min_score": 0.0,
        "max_score": 1.0,
        "target_score": target,
    }


def _bool_stats(verdicts: list[bool]) -> dict[str, Any]:
    share = sum(verdicts) / len(verdicts)
    return {"count": len(verdicts), "mean": share, "min": 0.0, "max": 1.0}


def _label_stats(labels: list[str]) -> dict[str, Any]:
    return {
        "count": len(labels),
        "value_counts": {label: labels.count(label) for label in dict.fromkeys(labels)},
    }


def _aggregates(
    replays: list[ReplayResponse],
    results: list[float],
    *,
    float_name: str = "policy_accuracy",
) -> list[EvaluationAggregateResponse]:
    recorded = [0.6, 0.7, 0.8]
    grounded_before, grounded_after = [True, False, True], [True, True, True]
    tone_before = ["neutral", "curt", "neutral"]
    tone_after = ["empathetic", "empathetic", "neutral"]
    ids = [replay.id for replay in replays]
    groups = [
        {
            "name": float_name,
            "evaluator_version_id": POLICY_JUDGE,
            "evaluator_name": "policy_judge",
            "evaluator_version": 3,
            "data_type": "float",
            "baseline": _float_stats(recorded),
            "result": _float_stats(results),
            "replays": [
                {
                    "replay_id": replay_id,
                    "baseline": {"score": before, "passed": before >= 0.75},
                    "result": {"score": after, "passed": after >= 0.75},
                }
                for replay_id, before, after in zip(ids, recorded, results, strict=True)
            ],
        },
        {
            "name": "groundedness",
            "data_type": "bool",
            "baseline": _bool_stats(grounded_before),
            "result": _bool_stats(grounded_after),
            "replays": [
                {
                    "replay_id": replay_id,
                    "baseline": {"score": before},
                    "result": {"score": after},
                }
                for replay_id, before, after in zip(
                    ids, grounded_before, grounded_after, strict=True
                )
            ],
        },
        {
            "name": "resolution_tone",
            "data_type": "categorical",
            "baseline": _label_stats(tone_before),
            "result": _label_stats(tone_after),
            "replays": [
                {
                    "replay_id": replay_id,
                    "baseline": {"value": before},
                    "result": {"value": after},
                }
                for replay_id, before, after in zip(
                    ids, tone_before, tone_after, strict=True
                )
            ],
        },
    ]
    return [EvaluationAggregateResponse.model_validate(group) for group in groups]


def _field_value(params: Any, field: str) -> Any:
    condition = getattr(params, "filter", None)
    if isinstance(condition, FilterCondition) and condition.field == field:
        return condition.value
    return None


class _Experiments:
    def __init__(self, items: list[ExperimentResponse]) -> None:
        self.items = items

    async def get(self, experiment_id: uuid.UUID) -> ExperimentResponse:
        for item in self.items:
            if item.id == experiment_id:
                return item
        raise APIError(404, "Experiment not found")

    async def list(self, params: Any = None) -> Page[ExperimentResponse]:
        name = _field_value(params, "name")
        items = [item for item in self.items if name is None or item.name == name]
        return Page(
            items=sorted(items, key=lambda item: item.created, reverse=True),
            next_cursor=None,
        )


class _Runs:
    def __init__(
        self,
        runs: list[ExperimentRunResponse],
        aggregates: dict[uuid.UUID, list[EvaluationAggregateResponse]],
    ) -> None:
        self.runs, self.aggregates = runs, aggregates

    async def get(self, run_id: uuid.UUID) -> ExperimentRunResponse:
        for run in self.runs:
            if run.id == run_id:
                return run
        raise APIError(404, "Experiment run not found")

    async def get_evaluation_aggregates(
        self, run_id: uuid.UUID
    ) -> list[EvaluationAggregateResponse]:
        return self.aggregates.get(run_id, [])

    async def list(self, params: Any = None) -> Page[ExperimentRunResponse]:
        experiment_id = _field_value(params, "experiment_id")
        runs = sorted(
            (
                run
                for run in self.runs
                if experiment_id is None or str(run.experiment_id) == experiment_id
            ),
            key=lambda run: run.created,
            reverse=True,
        )
        return Page(items=runs[: params.size], next_cursor=None)


class _Replays:
    def __init__(self, replays: list[ReplayResponse]) -> None:
        self.replays = replays

    async def get(self, replay_id: uuid.UUID) -> ReplayResponse:
        for replay in self.replays:
            if replay.id == replay_id:
                return replay
        raise APIError(404, "Replay not found")

    async def list(self, params: Any) -> Page[ReplayResponse]:
        run_id = _field_value(params, "experiment_run_id")
        replays = sorted(
            (r for r in self.replays if str(r.experiment_run_id) == run_id),
            key=lambda replay: replay.created,
            reverse=True,
        )
        return Page(items=replays[: params.size], next_cursor=None)


class _Versions:
    """Agent versions, cohort versions, and cohorts, optionally unreadable."""

    def __init__(self, *, readable: bool = True) -> None:
        self.readable = readable

    async def get(self, item_id: uuid.UUID) -> Any:
        if not self.readable:
            raise APIError(403, "Forbidden")
        if item_id == AGENT_VERSION:
            return AgentVersionResponse.model_construct(
                id=item_id, version=7, display_version=None
            )
        if item_id == COHORT_VERSION:
            return CohortVersionResponse.model_construct(
                id=item_id,
                cohort_id=COHORT,
                version=3,
                display_version=None,
                session_count=4,
            )
        return CohortResponse.model_construct(id=item_id, name="refund-disputes")


class _Sessions:
    def __init__(self) -> None:
        self.missing: set[uuid.UUID] = set()

    async def list(self, params: Any) -> Page[SessionResponse]:
        ids = [uuid.UUID(value) for value in _field_value(params, "id")]
        return Page(
            items=[
                SessionResponse.model_construct(
                    id=session_id,
                    number=1000 + index,
                    name=f"dispute {index}",
                    status=SessionStatus.COMPLETED,
                    error=None,
                    cost=None,
                    tokens=None,
                    llm_call_count=4,
                    tool_call_count=3,
                    started_at=T0,
                    ended_at=T0 + timedelta(seconds=30),
                )
                for index, session_id in enumerate(ids)
                if session_id not in self.missing
            ],
            next_cursor=None,
        )


class _Evaluations:
    def __init__(self) -> None:
        self.by_replay: dict[uuid.UUID, list[EvaluationResponse]] = {}

    async def iter(self, params: Any) -> AsyncIterator[EvaluationResponse]:
        for evaluation in self.by_replay.get(
            uuid.UUID(_field_value(params, "replay_id")), []
        ):
            yield evaluation


class _World:
    """One experiment with two comparable runs, plus an experiment with none."""

    def __init__(self, *, readable_versions: bool = True) -> None:
        self.experiment = _experiment("refund-policy-v3-model-swap", minute=1)
        self.empty = _experiment("escalation-routing", minute=2)
        self.other = _experiment("tone-rewrite", minute=0)
        self.baseline_run = _run(self.experiment, 12)
        self.candidate_run = _run(self.experiment, 14)
        self.foreign_run = _run(self.other, 1)
        # Both runs replayed the first two recordings; each replayed one more.
        self.baseline_replays = [
            _replay(self.baseline_run, RECORDINGS[i], at)
            for at, i in enumerate((0, 1, 3))
        ]
        self.candidate_replays = [
            _replay(self.candidate_run, RECORDINGS[i], 100 + at)
            for at, i in enumerate((0, 1, 2))
        ]
        versions = _Versions(readable=readable_versions)
        self.experiments = _Experiments([self.experiment, self.empty, self.other])
        self.experiment_runs = _Runs(
            [self.baseline_run, self.candidate_run, self.foreign_run],
            {
                self.baseline_run.id: _aggregates(
                    self.baseline_replays, [0.7, 0.7, 0.9]
                ),
                self.candidate_run.id: _aggregates(
                    self.candidate_replays, [0.8, 0.9, 1.0]
                ),
            },
        )
        self.replays = _Replays([*self.baseline_replays, *self.candidate_replays])
        self.agent_versions = self.cohort_versions = self.cohorts = versions
        self.sessions = _Sessions()
        self.evaluations = _Evaluations()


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
    world = _World()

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
    assert rows["groundedness"]["delta"]["verdict"] == "improved"
    assert rows["groundedness"]["delta"]["delta"] == pytest.approx(1 / 3)
    tone = rows["resolution_tone"]
    assert tone["delta"] == {"verdict": "changed"}
    assert tone["result"]["value_counts"] == {"empathetic": 2, "neutral": 1}
    # The view lists the replays the aggregates carry values for, oldest first.
    replay_ids = [str(replay.id) for replay in world.candidate_replays]
    assert [replay["id"] for replay in data["run"]["replays"]] == replay_ids
    assert [values["replay_id"] for values in policy["replays"]] == replay_ids
    assert policy["replays"][0]["result"] == {"score": 0.8, "passed": True}
    assert data["run"]["replays_truncated"] is False


async def test_text_summary_tables_the_aggregates_for_hosts_without_the_view() -> None:
    text = _text(await _call(_World(), "kitaru_experiment_view", {}))

    assert "Experiment refund-policy-v3-model-swap" in text
    assert "Run #14" in text and "3 replays (3 completed)" in text
    assert "| Evaluation | Type | Baseline | Result | Δ |" in text
    assert (
        "| policy_accuracy | float | mean 0.700 · 33.3% passed · n=3 "
        "| mean 0.900 · 100.0% passed · n=3 | +0.200 (+28.6%), improved |"
    ) in text
    assert (
        "| groundedness | bool | 66.7% true · n=3 | 100.0% true · n=3 "
        "| +33.3 pp, improved |"
    ) in text
    assert (
        "| resolution_tone | categorical | neutral x2, curt x1 · n=3 "
        "| empathetic x2, neutral x1 · n=3 | changed |"
    ) in text
    assert "Other runs of this experiment: #12 completed" in text


async def test_overrides_are_named_without_their_prompt_text() -> None:
    result = await _call(_World(), "kitaru_experiment_view", {})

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
    world = _World()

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
    world = _World()

    result = await _call(
        world, "kitaru_experiment_view", {"experiment_id": "escalation-routing"}
    )

    data = _data(result)
    assert "run" not in data and data["runs"] == []
    assert "It has no runs yet." in _text(result)


async def test_no_runs_anywhere_says_how_to_start_one() -> None:
    world = _World()
    world.experiment_runs.runs = []

    error = _error(await _call(world, "kitaru_experiment_view", {}))

    assert error["code"] == "not_found"
    assert "kitaru_workflow_start" in error["recovery"]


async def test_two_runs_are_compared_over_the_recordings_both_replayed() -> None:
    world = _World()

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
    world = _World()
    world.experiment_runs.aggregates[world.baseline_run.id] = _aggregates(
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
    world = _World()
    request = {"experiment_run_id": str(getattr(world, run).id)}
    if compare:
        request["compare_run_id"] = str(getattr(world, compare).id)
    if experiment:
        request["experiment_id"] = str(getattr(world, experiment).id)

    error = _error(await _call(world, "kitaru_experiment_view", request))

    assert (error["code"], error["message"]) == ("invalid_arguments", message)


async def test_a_run_opens_when_its_versions_cannot_be_read() -> None:
    world = _World(readable_versions=False)

    run = _data(await _call(world, "kitaru_experiment_view", {}))["run"]["run"]

    assert run["agent_version_label"] == f"agent version {str(AGENT_VERSION)[:8]}"
    assert run["cohort_version_label"] == f"cohort version {str(COHORT_VERSION)[:8]}"
    assert "cohort_session_count" not in run


async def test_sensitive_looking_evaluation_names_survive_redaction() -> None:
    world = _World()
    world.experiment_runs.aggregates[world.candidate_run.id] = _aggregates(
        world.candidate_replays, [0.8, 0.9, 1.0], float_name="api_key"
    )

    result = await _call(world, "kitaru_experiment_view", {})

    assert _rows(_data(result))["api_key"]["result"]["mean"] == pytest.approx(0.9)
    assert "| api_key | float |" in _text(result)


async def test_data_tool_lists_experiments_with_their_newest_runs() -> None:
    world = _World()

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


async def test_data_tool_reads_a_run_as_the_view_tool_does() -> None:
    world = _World()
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

    assert switched == opened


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
    world = _World()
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
    world = _World()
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
    world = _World()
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
                "replay_id": opened["run"]["replays"][0]["id"],
            },
            stateless=True,
        )
    )

    assert switched == opened
    assert replay["replay"]["id"] == opened["run"]["replays"][0]["id"]


@pytest.mark.parametrize(
    ("left", "right", "verdict", "delta"),
    [
        (0.5, 0.75, "improved", 0.25),
        (0.75, 0.5, "regressed", -0.25),
        (0.5, 0.5, "unchanged", None),
        (None, None, "unchanged", None),
        # A score that appears or disappears has nothing to be measured against.
        (None, 0.5, "changed", None),
        (0.5, None, "changed", None),
    ],
)
def test_scores_read_higher_better(
    left: float | None, right: float | None, verdict: str, delta: float | None
) -> None:
    result = compare_metric(left, right)

    assert (result.verdict, result.delta) == (verdict, delta)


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
    assert 'src="data:image/svg+xml;base64,' in html
    # The default MCP Apps content security policy allows inline code only.
    assert not re.search(r"https?://", html)
    assert not re.search(r"<(script|link|img|iframe)[^>]+(src|href)=\"(?!data:)", html)
    assert "@import" not in html and "url(" not in html


def test_the_preview_is_only_reachable_with_the_demo_address() -> None:
    html = load_experiment_view_html()

    assert html.count("startDemo()") == 2
    expected_guard = (
        "window.parent === window && "
        'new URLSearchParams(window.location.search).get("demo") === "1"'
    )
    assert expected_guard in html


async def test_shared_comparison_intersects_scored_recordings_per_evaluation() -> None:
    """Intersect scored recordings per evaluation in Shared comparison."""
    world = _World()
    # Baseline scored only RECORDINGS[0]; candidate scored only RECORDINGS[1].
    world.experiment_runs.aggregates[world.baseline_run.id] = [
        EvaluationAggregateResponse.model_validate(
            {
                "name": "partial_metric",
                "evaluator_version_id": uuid.uuid4(),
                "evaluator_name": "policy_judge",
                "evaluator_version": 3,
                "data_type": "float",
                "baseline": _float_stats([0.5]),
                "result": _float_stats([0.4]),
                "replays": [
                    {
                        "replay_id": world.baseline_replays[0].id,
                        "baseline": {
                            "score": 0.5,
                            "passed": False,
                            "target_score": 0.75,
                        },
                        "result": {"score": 0.4, "passed": False, "target_score": 0.75},
                    },
                    {
                        "replay_id": world.baseline_replays[1].id,
                        "baseline": None,
                        "result": None,
                    },
                ],
            }
        )
    ]
    world.experiment_runs.aggregates[world.candidate_run.id] = [
        EvaluationAggregateResponse.model_validate(
            {
                "name": "partial_metric",
                "evaluator_version_id": uuid.uuid4(),
                "evaluator_name": "policy_judge",
                "evaluator_version": 3,
                "data_type": "float",
                "baseline": _float_stats([0.5]),
                "result": _float_stats([0.9]),
                "replays": [
                    {
                        "replay_id": world.candidate_replays[0].id,
                        "baseline": None,
                        "result": None,
                    },
                    {
                        "replay_id": world.candidate_replays[1].id,
                        "baseline": {
                            "score": 0.5,
                            "passed": False,
                            "target_score": 0.75,
                        },
                        "result": {"score": 0.9, "passed": True, "target_score": 0.75},
                    },
                ],
            }
        )
    ]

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
    comparison = data["comparison"]
    assert comparison["overlap"]["shared"] == 2
    [shared_row] = comparison["shared"]
    assert shared_row.get("baseline") is None
    assert shared_row.get("candidate") is None
    assert shared_row["delta"]["verdict"] == "unchanged"
    # All still reflects each run's full scored set.
    [all_row] = comparison["all"]
    assert all_row["baseline"]["mean"] == pytest.approx(0.4)
    assert all_row["candidate"]["mean"] == pytest.approx(0.9)


def test_every_view_is_listed_for_hosts_to_register() -> None:
    views = {view.uri: view for view in list_views()}

    assert set(views) == {FAILURE_MATRIX_URI, SESSION_VIEWER_URI, EXPERIMENT_VIEW_URI}
    assert [uri.rsplit("/", 1)[1] for uri in views] == [
        "failure-matrix.html",
        "session-viewer.html",
        "experiment-view.html",
    ]
    view = views[EXPERIMENT_VIEW_URI]
    assert (view.name, view.title) == ("experiment_view", "Experiment view")
    assert view.load() == load_experiment_view_html()
