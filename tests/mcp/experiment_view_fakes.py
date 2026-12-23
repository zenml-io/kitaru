#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Fake Kitaru client holding the experiment the experiment view tests read."""

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

from kitaru.api_models.v1.agent_version import AgentVersionResponse
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.cohort import CohortResponse
from kitaru.api_models.v1.cohort_version import CohortVersionResponse
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateResponse,
    ExperimentRunResponse,
)
from kitaru.api_models.v1.filter import FilterCondition
from kitaru.api_models.v1.info import ServerInfoResponse
from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.api_models.v1.session import SessionResponse, SessionStatus
from kitaru.client.exceptions import APIError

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


def float_stats(scores: list[float], target: float = 0.75) -> dict[str, Any]:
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


def build_aggregates(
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
            "baseline": float_stats(recorded),
            "result": float_stats(results),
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


class _Info:
    def __init__(self, info: ServerInfoResponse | None = None) -> None:
        self._info = info or ServerInfoResponse(
            version="0.29.0",
            auth_scheme="control_plane",
            control_plane_api_url="https://pro.internal.example/api",
            dashboard_url="https://pro.internal.example/kitaru-workspaces/ws-1",
        )

    async def get(self) -> ServerInfoResponse:
        return self._info


class World:
    """One experiment with two comparable runs, plus an experiment with none."""

    base_url = "https://kitaru.internal.example"

    def __init__(
        self,
        *,
        readable_versions: bool = True,
        info: ServerInfoResponse | None = None,
    ) -> None:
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
                self.baseline_run.id: build_aggregates(
                    self.baseline_replays, [0.7, 0.7, 0.9]
                ),
                self.candidate_run.id: build_aggregates(
                    self.candidate_replays, [0.8, 0.9, 1.0]
                ),
            },
        )
        self.replays = _Replays([*self.baseline_replays, *self.candidate_replays])
        self.agent_versions = self.cohort_versions = self.cohorts = versions
        self.sessions = _Sessions()
        self.evaluations = _Evaluations()
        self.info = _Info(info)
