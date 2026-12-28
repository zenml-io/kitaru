#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Experiment view tool inputs and the payloads the view page renders."""

import uuid
from datetime import datetime
from typing import Annotated, Literal

from pydantic import Field

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.experiment_run import ExperimentRunStatus
from kitaru.api_models.v1.replay import ReplayStatus
from kitaru.mcp.models.common import MCPModel, ToolResult

DeltaVerdict = Literal["improved", "regressed", "changed", "unchanged", "not_compared"]


class ExperimentViewRequest(MCPModel):
    """Open an experiment run with its pinned evaluation aggregates.

    With no arguments the newest run of any experiment opens. The run in
    `experiment_run_id` is the candidate; `compare_run_id` names the run it is
    measured against.
    """

    experiment_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=255,
        description="Experiment id or exact name. Its newest run opens unless "
        "experiment_run_id names one.",
    )
    experiment_run_id: uuid.UUID | None = Field(
        default=None, description="Run to open, the candidate when comparing."
    )
    compare_run_id: uuid.UUID | None = Field(
        default=None,
        description="Second run of the same experiment, used as the baseline "
        "the opened run is compared against.",
    )


class ExperimentListRead(MCPModel):
    """List recent experiments, each with its newest run."""

    operation: Literal["list_experiments"]
    size: int = Field(default=20, ge=1, le=50)


class ExperimentRunDetailRead(MCPModel):
    """Read one run, optionally compared against a second run."""

    operation: Literal["run_detail"]
    experiment_run_id: uuid.UUID
    compare_run_id: uuid.UUID | None = None


class ExperimentReplayDetailRead(MCPModel):
    """Read one replay's two sessions and the evaluations pinned to it."""

    operation: Literal["replay_detail"]
    replay_id: uuid.UUID


ExperimentDataRequest = Annotated[
    ExperimentListRead | ExperimentRunDetailRead | ExperimentReplayDetailRead,
    Field(discriminator="operation"),
]


class MetricDelta(MCPModel):
    """A move from one reading to another.

    Only a moved pass rate is an improvement or a regression: a score does not
    say whether higher is better, so a score that moved alone is a change.
    """

    verdict: DeltaVerdict
    delta: float | None = Field(
        default=None, description="Right minus left, when both are numbers."
    )
    ratio: float | None = Field(
        default=None, description="Delta as a fraction of the left value."
    )
    paired: int | None = Field(
        default=None,
        description="Replays the move covers, when the two sides cover "
        "different ones and only those scored on both are compared.",
    )


class ConfigChip(MCPModel):
    """One setting the experiment applies to every replay, as a short label."""

    label: str
    value: str


class ExperimentInfo(MCPModel):
    """The experiment a run belongs to."""

    id: uuid.UUID
    name: str
    description: str | None = None
    agent_id: uuid.UUID
    overrides: list[ConfigChip]
    evaluators: list[str]


class RunProgress(MCPModel):
    """Replay counts by status."""

    pending: int
    evaluating: int
    completed: int
    failed: int
    canceled: int
    total: int


class RunSummary(MCPModel):
    """One run, as the run switcher lists it."""

    id: uuid.UUID
    experiment_id: uuid.UUID
    number: int
    status: ExperimentRunStatus
    started_at: datetime | None = None
    ended_at: datetime | None = None
    progress: RunProgress


class RunView(RunSummary):
    """One opened run with the names of what it replayed and with what."""

    error: str | None = None
    agent_version_id: uuid.UUID
    agent_version_label: str
    cohort_version_id: uuid.UUID
    cohort_version_label: str
    cohort_session_count: int | None = None
    baseline_evaluation_mode: str


class StatsView(MCPModel):
    """What one evaluation did over one set of sessions, as the server counted."""

    count: int
    mean: float | None = None
    min: float | None = None
    max: float | None = None
    pass_rate: float | None = None
    value_counts: dict[str, int] | None = None
    min_score: float | None = None
    max_score: float | None = None
    target_score: float | None = None


class ScoreValue(MCPModel):
    """One session's evaluation result."""

    score: float | bool | None = None
    value: str | None = None
    passed: bool | None = None


class ReplayValues(MCPModel):
    """One replay's recorded and replayed result for one evaluation."""

    replay_id: uuid.UUID
    baseline: ScoreValue | None = None
    result: ScoreValue | None = None


class EvaluationRow(MCPModel):
    """One evaluation of a run: recorded sessions against their replays."""

    key: str = Field(description="Identifies the row within its run.")
    name: str
    data_type: EvaluationDataType
    evaluator_name: str | None = None
    evaluator_version: int | None = None
    baseline: StatsView = Field(description="Over the recorded sessions.")
    result: StatsView = Field(description="Over the sessions the replays made.")
    delta: MetricDelta = Field(description="Result measured against baseline.")
    replays: list[ReplayValues] = Field(
        description="Values of the 50 most recent replays, oldest first."
    )


class ReplayRow(MCPModel):
    """One replay of a run."""

    id: uuid.UUID
    status: ReplayStatus
    baseline_session_id: uuid.UUID
    result_session_id: uuid.UUID | None = None
    error: str | None = None


class RunDetail(MCPModel):
    """One run with its evaluation aggregates and newest replays."""

    run: RunView
    evaluations: list[EvaluationRow]
    replays: list[ReplayRow] = Field(description="Newest replays, oldest first.")
    replays_truncated: bool = Field(
        description="The run has more replays than are listed."
    )


class SideValue(MCPModel):
    """One run's figure for one evaluation in a two-run comparison."""

    scored: int = Field(description="Sessions the figure covers.")
    mean: float | None = None
    pass_rate: float | None = None
    label: str | None = Field(default=None, description="Most common label.")
    label_count: int | None = None


class ComparisonRow(MCPModel):
    """One evaluation read across two runs' replayed sessions."""

    key: str = Field(description="The key of the evaluation's row in either run.")
    name: str
    data_type: EvaluationDataType
    evaluator_name: str | None = None
    evaluator_version: int | None = None
    baseline: SideValue | None = Field(
        default=None, description="The compare run; null when it never scored this."
    )
    candidate: SideValue | None = Field(
        default=None, description="The opened run; null when it never scored this."
    )
    delta: MetricDelta = Field(description="Candidate measured against baseline.")


class CohortOverlap(MCPModel):
    """How many recorded sessions two runs both replayed."""

    shared: int
    only_candidate: int
    only_baseline: int
    partial: bool = Field(
        description="A run has more replays than were read, so the counts cover "
        "only its newest."
    )


class RunComparison(MCPModel):
    """Two runs of one experiment, lined up on the recordings they replayed."""

    overlap: CohortOverlap
    shared: list[ComparisonRow] = Field(
        description="Each run over the recordings both replayed."
    )
    all: list[ComparisonRow] = Field(
        description="Each run over everything it replayed."
    )
    shared_partial: bool = Field(
        description="The shared figures cover only each run's 50 most recent replays."
    )


class ExperimentViewData(MCPModel):
    """An experiment with one opened run and, optionally, a run to compare."""

    experiment: ExperimentInfo
    runs: list[RunSummary] = Field(description="The experiment's runs, newest first.")
    runs_truncated: bool
    run: RunDetail | None = Field(
        default=None, description="The opened run; null when there are no runs."
    )
    compare_run: RunDetail | None = None
    comparison: RunComparison | None = None
    replays_deferred: bool = Field(
        default=False,
        description="Per-replay rows and values were omitted from the initial "
        "tool result and should be loaded through kitaru_experiment_data.",
    )


class ExperimentListItem(MCPModel):
    """One experiment and its newest run."""

    id: uuid.UUID
    name: str
    description: str | None = None
    latest_run: RunSummary | None = None


class ExperimentListData(MCPModel):
    """Recent experiments, newest first."""

    experiments: list[ExperimentListItem]
    truncated: bool


class SessionSummary(MCPModel):
    """One side of a replay: the recorded session or the one the replay made."""

    id: uuid.UUID
    number: int
    name: str | None = None
    status: str
    error: str | None = None
    cost: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    llm_call_count: int
    tool_call_count: int
    started_at: datetime | None = None
    ended_at: datetime | None = None


class EvaluationDetail(ScoreValue):
    """One session's evaluation result with the evaluator's explanation."""

    explanation: str | None = None
    min_score: float | None = None
    max_score: float | None = None
    target_score: float | None = None


class ReplayEvaluation(MCPModel):
    """One evaluation pinned to a replay, recorded session against replayed."""

    name: str
    data_type: EvaluationDataType
    evaluator_name: str | None = None
    evaluator_version: int | None = None
    baseline: EvaluationDetail | None = None
    result: EvaluationDetail | None = None
    delta: MetricDelta


class ReplayDetailData(MCPModel):
    """One replay with both of its sessions and its pinned evaluations."""

    replay: ReplayRow
    experiment_run_id: uuid.UUID | None = None
    baseline_session: SessionSummary | None = None
    result_session: SessionSummary | None = None
    evaluations: list[ReplayEvaluation]
    evaluations_truncated: bool


# The view page reads these payloads, and their full schemas would add several
# kilobytes to every tool listing, so the envelopes declare a JSON object. The
# handlers build that object from the models above.
class ExperimentViewResult(ToolResult):
    """Experiment view envelope."""

    data: dict[str, JsonValue] | None = Field(
        default=None,
        description="experiment, runs, run (the opened run with evaluations and "
        "replays), compare_run, and comparison (overlap, shared, all).",
    )
    context: dict[str, JsonValue] | None = None


class ExperimentDataResult(ToolResult):
    """Experiment view drill-down envelope."""

    data: dict[str, JsonValue] | None = None
