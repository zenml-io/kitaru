#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Experiment view handlers: a run's pinned evaluation aggregates and replays."""

import asyncio
import uuid
from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from fractions import Fraction
from itertools import zip_longest
from statistics import fmean
from typing import cast

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluation import (
    EvaluationDataType,
    EvaluationListParams,
    EvaluationResponse,
)
from kitaru.api_models.v1.experiment import ExperimentListParams, ExperimentResponse
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateResponse,
    EvaluationStats,
    EvaluationValue,
    ExperimentRunListParams,
    ExperimentRunResponse,
)
from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.replay import ReplayListParams, ReplayResponse
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    LLMConfig,
    StaticConfig,
    ToolConfig,
)
from kitaru.api_models.v1.session import SessionListParams, SessionResponse
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import MCPModel, ToolSuccessPayload
from kitaru.mcp.models.experiment_view import (
    CohortOverlap,
    ComparisonRow,
    ConfigChip,
    EvaluationDetail,
    EvaluationRow,
    ExperimentDataRequest,
    ExperimentInfo,
    ExperimentListData,
    ExperimentListItem,
    ExperimentListRead,
    ExperimentRunDetailRead,
    ExperimentViewData,
    ExperimentViewRequest,
    MetricDelta,
    ReplayDetailData,
    ReplayEvaluation,
    ReplayRow,
    ReplayValues,
    RunComparison,
    RunDetail,
    RunProgress,
    RunSummary,
    RunView,
    ScoreValue,
    SessionSummary,
    SideValue,
    StatsView,
)
from kitaru.mcp.references import ParentKind, resolve_parent
from kitaru.mcp.tools.paging import read_up_to

RUNS_LISTED = 50
# The aggregates endpoint returns per-replay values for a run's 50 most recent
# replays, so the view lists the same ones.
REPLAYS_SHOWN = 50
# One page of replays per run decides which recordings two runs share.
REPLAYS_READ = 500
EVALUATIONS_PER_REPLAY = 200
MODEL_SWAPS_SHOWN = 3
LABELS_IN_TEXT = 3
OTHER_RUNS_IN_TEXT = 8

_LABEL_TYPES = frozenset({EvaluationDataType.STR, EvaluationDataType.CATEGORICAL})


async def handle_experiment_view(
    state: MCPServerState, request: ExperimentViewRequest
) -> ToolSuccessPayload:
    """Open one run of an experiment, optionally compared against a second run."""
    data = await _build_view(state.client, request)
    return ToolSuccessPayload(data=_dump(data), text=describe_experiment_view(data))


async def handle_experiment_data(
    state: MCPServerState, request: ExperimentDataRequest
) -> dict[str, JsonValue]:
    """Read what the experiment view asks for after its first render.

    Every call reads Kitaru again, so any copy of the server can answer it.
    """
    client = state.client
    if isinstance(request, ExperimentListRead):
        return _dump(
            await _list_experiments(client, request.size, state.settings.pool_size)
        )
    if isinstance(request, ExperimentRunDetailRead):
        view = ExperimentViewRequest(
            experiment_run_id=request.experiment_run_id,
            compare_run_id=request.compare_run_id,
        )
        return _dump(await _build_view(client, view))
    return _dump(await _read_replay(client, request.replay_id))


def _dump(model: MCPModel) -> dict[str, JsonValue]:
    # Unset fields are left out: a run's per-replay values are mostly nulls.
    return model.model_dump(mode="json", exclude_none=True)


@dataclass(frozen=True, slots=True)
class _LoadedRun:
    detail: RunDetail
    # Recording behind each replay that was read, by replay id.
    recordings: dict[uuid.UUID, uuid.UUID]
    replays_capped: bool


async def _build_view(
    client: KitaruAPIClient, request: ExperimentViewRequest
) -> ExperimentViewData:
    experiment, run = await _resolve_target(client, request)
    page = await client.experiment_runs.list(
        ExperimentRunListParams(
            filter=_equals("experiment_id", experiment.id),
            size=RUNS_LISTED + 1,
            sort="created:desc",
        )
    )
    runs = page.items[:RUNS_LISTED]
    run = run or (runs[0] if runs else None)
    compare = await _resolve_compare(client, request.compare_run_id, run)
    loaded = await asyncio.gather(
        *(_load_run(client, item) for item in (run, compare) if item is not None)
    )
    candidate = loaded[0] if loaded else None
    baseline = loaded[1] if len(loaded) > 1 else None
    return ExperimentViewData(
        experiment=_experiment_info(experiment),
        runs=[_run_summary(item) for item in runs],
        runs_truncated=len(page.items) > RUNS_LISTED or page.next_cursor is not None,
        run=candidate.detail if candidate else None,
        compare_run=baseline.detail if baseline else None,
        comparison=build_comparison(candidate, baseline)
        if candidate and baseline
        else None,
    )


async def _resolve_target(
    client: KitaruAPIClient, request: ExperimentViewRequest
) -> tuple[ExperimentResponse, ExperimentRunResponse | None]:
    if request.experiment_run_id is not None:
        run = await client.experiment_runs.get(request.experiment_run_id)
        if request.experiment_id is None:
            return await client.experiments.get(run.experiment_id), run
        experiment = await _resolve_experiment(client, request.experiment_id)
        if experiment.id != run.experiment_id:
            raise MCPToolError(
                "invalid_arguments",
                "experiment_run_id is a run of another experiment.",
                recovery="Pass experiment_run_id alone, or experiment_id alone "
                "to open its newest run.",
            )
        return experiment, run
    if request.experiment_id is not None:
        return await _resolve_experiment(client, request.experiment_id), None
    newest = await client.experiment_runs.list(
        ExperimentRunListParams(size=1, sort="created:desc")
    )
    if not newest.items:
        raise MCPToolError(
            "not_found",
            "No experiment has a run yet.",
            recovery="Start a run with kitaru_workflow_start, or pass "
            "experiment_id to open an experiment that has no runs.",
        )
    run = newest.items[0]
    return await client.experiments.get(run.experiment_id), run


async def _resolve_experiment(
    client: KitaruAPIClient, reference: str
) -> ExperimentResponse:
    return cast(
        ExperimentResponse,
        await resolve_parent(client, ParentKind.EXPERIMENT, reference),
    )


async def _resolve_compare(
    client: KitaruAPIClient,
    compare_run_id: uuid.UUID | None,
    run: ExperimentRunResponse | None,
) -> ExperimentRunResponse | None:
    if compare_run_id is None:
        return None
    if run is None:
        raise MCPToolError(
            "invalid_arguments",
            "compare_run_id needs a run to compare, and this experiment has none.",
        )
    if compare_run_id == run.id:
        raise MCPToolError(
            "invalid_arguments",
            "compare_run_id is the run being opened.",
            recovery="Pass another run of the same experiment as compare_run_id.",
        )
    compare = await client.experiment_runs.get(compare_run_id)
    # Two runs line up on the recordings they replayed, which only runs of one
    # experiment share by design.
    if compare.experiment_id != run.experiment_id:
        raise MCPToolError(
            "invalid_arguments",
            "compare_run_id is a run of another experiment.",
            recovery="Compare two runs of the same experiment.",
        )
    return compare


def _equals(field: str, value: uuid.UUID) -> FilterCondition:
    return FilterCondition(field=field, op=FilterOp.EQ, value=str(value))


async def _load_run(client: KitaruAPIClient, run: ExperimentRunResponse) -> _LoadedRun:
    aggregates, page, agent_label, (cohort_label, session_count) = await asyncio.gather(
        client.experiment_runs.get_evaluation_aggregates(run.id),
        client.replays.list(
            ReplayListParams(
                filter=_equals("experiment_run_id", run.id),
                size=REPLAYS_READ,
                sort="created:desc",
            )
        ),
        _get_agent_version_label(client, run.agent_version_id),
        _get_cohort_version_label(client, run.cohort_version_id),
    )
    shown = _pick_shown_replays(aggregates, page.items)
    detail = RunDetail(
        run=RunView(
            **_run_summary(run).model_dump(),
            error=run.error,
            agent_version_id=run.agent_version_id,
            agent_version_label=agent_label,
            cohort_version_id=run.cohort_version_id,
            cohort_version_label=cohort_label,
            cohort_session_count=session_count,
            baseline_evaluation_mode=run.baseline_evaluation_mode.value,
        ),
        evaluations=[_evaluation_row(aggregate) for aggregate in aggregates],
        replays=[_replay_row(replay) for replay in shown],
        replays_truncated=run.progress.total > len(shown),
    )
    return _LoadedRun(
        detail=detail,
        recordings={replay.id: replay.baseline_session_id for replay in page.items},
        replays_capped=page.next_cursor is not None,
    )


def _pick_shown_replays(
    aggregates: Sequence[EvaluationAggregateResponse],
    newest_first: Sequence[ReplayResponse],
) -> list[ReplayResponse]:
    """Return the replays the view lists, oldest first.

    Every aggregate carries values for the same replays, so those are the ones
    listed. A run nothing has scored yet lists its newest replays.
    """
    by_id = {replay.id: replay for replay in newest_first}
    scored = (
        [values.replay_id for values in aggregates[0].replays] if aggregates else []
    )
    if scored:
        return [by_id[replay_id] for replay_id in scored if replay_id in by_id]
    return list(reversed(newest_first[:REPLAYS_SHOWN]))


# A caller who can read a run cannot always read the agent version or cohort
# it names, and either may be deleted; the run still opens, naming them by id.
async def _get_agent_version_label(
    client: KitaruAPIClient, agent_version_id: uuid.UUID
) -> str:
    try:
        version = await client.agent_versions.get(agent_version_id)
    except APIError:
        return f"agent version {_shorten(agent_version_id)}"
    return version.display_version or f"v{version.version}"


async def _get_cohort_version_label(
    client: KitaruAPIClient, cohort_version_id: uuid.UUID
) -> tuple[str, int | None]:
    try:
        version = await client.cohort_versions.get(cohort_version_id)
    except APIError:
        return f"cohort version {_shorten(cohort_version_id)}", None
    number = version.display_version or f"v{version.version}"
    try:
        cohort = await client.cohorts.get(version.cohort_id)
    except APIError:
        return f"cohort {number}", version.session_count
    return f"{cohort.name} {number}", version.session_count


def _shorten(value: uuid.UUID) -> str:
    return str(value)[:8]


def _run_summary(run: ExperimentRunResponse) -> RunSummary:
    return RunSummary(
        id=run.id,
        experiment_id=run.experiment_id,
        number=run.number,
        status=run.status,
        started_at=run.started_at,
        ended_at=run.ended_at,
        progress=RunProgress(**run.progress.model_dump()),
    )


def _replay_row(replay: ReplayResponse) -> ReplayRow:
    return ReplayRow(
        id=replay.id,
        status=replay.status,
        baseline_session_id=replay.baseline_session_id,
        result_session_id=replay.result_session_id,
        error=replay.error,
    )


def _experiment_info(experiment: ExperimentResponse) -> ExperimentInfo:
    return ExperimentInfo(
        id=experiment.id,
        name=experiment.name,
        description=experiment.description,
        agent_id=experiment.agent_id,
        overrides=_describe_overrides(experiment),
        evaluators=[
            config.evaluator
            if config.version is None
            else f"{config.evaluator} v{config.version}"
            for config in experiment.evaluators
        ],
    )


def _describe_overrides(experiment: ExperimentResponse) -> list[ConfigChip]:
    """Name what the experiment changes in every replay, without prompt text."""
    chips: list[ConfigChip] = []
    override = experiment.override
    if override is not None:
        if isinstance(override.model, str):
            chips.append(ConfigChip(label="model", value=override.model))
        elif override.model:
            swaps = [f"{old} → {new}" for old, new in override.model.items()]
            more = len(swaps) - MODEL_SWAPS_SHOWN
            shown = ", ".join(swaps[:MODEL_SWAPS_SHOWN])
            chips.append(
                ConfigChip(
                    label="model", value=f"{shown} +{more} more" if more > 0 else shown
                )
            )
        if override.system_prompt is not None:
            chips.append(ConfigChip(label="system prompt", value="replaced"))
        if override.prompt is not None:
            chips.append(ConfigChip(label="prompt", value="replaced"))
        if override.model_params:
            chips.append(
                ConfigChip(
                    label="model params", value=", ".join(sorted(override.model_params))
                )
            )
    policy = experiment.tool_policy
    value = _describe_tool_config(policy.default)
    if policy.tools:
        value += f", {len(policy.tools)} per-tool"
    chips.append(ConfigChip(label="tools", value=value))
    return chips


def _describe_tool_config(config: ToolConfig) -> str:
    if isinstance(config, HistoryConfig):
        return f"history ({config.scope.value}, on miss {config.on_miss.value})"
    if isinstance(config, StaticConfig):
        return f"static ({len(config.cases)} cases, on miss {config.on_miss.value})"
    if isinstance(config, LLMConfig):
        return f"simulated by {config.model}"
    return "passthrough"


def _evaluation_row(aggregate: EvaluationAggregateResponse) -> EvaluationRow:
    baseline, result = _stats(aggregate.baseline), _stats(aggregate.result)
    return EvaluationRow(
        key=f"{aggregate.name}|{aggregate.data_type.value}|"
        f"{aggregate.evaluator_version_id or ''}",
        name=aggregate.name,
        data_type=aggregate.data_type,
        evaluator_name=aggregate.evaluator_name,
        evaluator_version=aggregate.evaluator_version,
        baseline=baseline,
        result=result,
        delta=_compare_readings(
            aggregate.data_type,
            _Reading(_figure(baseline), baseline.value_counts),
            _Reading(_figure(result), result.value_counts),
        ),
        replays=[
            ReplayValues(
                replay_id=values.replay_id,
                baseline=_score_value(values.baseline),
                result=_score_value(values.result),
            )
            for values in aggregate.replays
        ],
    )


def _stats(stats: EvaluationStats) -> StatsView:
    return StatsView(**stats.model_dump())


def _score_value(value: EvaluationValue | None) -> ScoreValue | None:
    if value is None:
        return None
    return ScoreValue(score=value.score, value=value.value, passed=value.passed)


def _figure(stats: StatsView) -> float | None:
    """The one number a side is judged by: its mean, else its pass rate."""
    if stats.count == 0:
        return None
    return stats.mean if stats.mean is not None else stats.pass_rate


@dataclass(frozen=True, slots=True)
class _Reading:
    figure: float | None
    labels: dict[str, int] | None


def compare_metric(left: float | None, right: float | None) -> MetricDelta:
    """Judge a move from `left` to `right`, where a higher score is better.

    A value that appears or disappears is a change, not an improvement: there
    is nothing to measure it against.
    """
    if left is None and right is None:
        return MetricDelta(verdict="unchanged")
    if left is None or right is None:
        return MetricDelta(verdict="changed")
    if left == right:
        return MetricDelta(verdict="unchanged")
    delta = right - left
    return MetricDelta(
        verdict="improved" if delta > 0 else "regressed",
        delta=delta,
        ratio=None if left == 0 else delta / abs(left),
    )


def _compare_readings(
    data_type: EvaluationDataType, left: _Reading, right: _Reading
) -> MetricDelta:
    # Labels have no better or worse, so a different split is only a change.
    if data_type in _LABEL_TYPES and (left.labels or right.labels):
        same = _get_shares(left.labels) == _get_shares(right.labels)
        return MetricDelta(verdict="unchanged" if same else "changed")
    return compare_metric(left.figure, right.figure)


def _get_shares(labels: dict[str, int] | None) -> dict[str, Fraction]:
    total = sum((labels or {}).values())
    if not labels or total == 0:
        return {}
    return {label: Fraction(count, total) for label, count in labels.items() if count}


def build_comparison(candidate: _LoadedRun, baseline: _LoadedRun) -> RunComparison:
    """Line two runs up on the recordings both replayed.

    A run's result sessions are new every time, so the recording a replay was
    made from is the only identity two runs share.
    """
    candidate_recordings = set(candidate.recordings.values())
    baseline_recordings = set(baseline.recordings.values())
    shared = candidate_recordings & baseline_recordings
    pairs = list(_pair_rows(baseline.detail.evaluations, candidate.detail.evaluations))
    shared_rows: list[ComparisonRow] = []
    for named, baseline_row, candidate_row in pairs:
        paired = _scored_recordings(
            baseline_row, baseline.recordings, shared
        ) & _scored_recordings(candidate_row, candidate.recordings, shared)
        shared_rows.append(
            _comparison_row(
                named,
                _read_shared(baseline_row, baseline.recordings, paired),
                _read_shared(candidate_row, candidate.recordings, paired),
            )
        )
    return RunComparison(
        overlap=CohortOverlap(
            shared=len(shared),
            only_candidate=len(candidate_recordings - shared),
            only_baseline=len(baseline_recordings - shared),
            partial=candidate.replays_capped or baseline.replays_capped,
        ),
        shared=shared_rows,
        all=[
            _comparison_row(named, _read_all(baseline_row), _read_all(candidate_row))
            for named, baseline_row, candidate_row in pairs
        ],
        shared_partial=candidate.detail.replays_truncated
        or baseline.detail.replays_truncated,
    )


_RowPair = tuple[EvaluationRow, EvaluationRow | None, EvaluationRow | None]


def _pair_rows(
    baseline: Sequence[EvaluationRow], candidate: Sequence[EvaluationRow]
) -> Iterator[_RowPair]:
    """Pair the two runs' evaluations by name, type, and evaluator.

    Yields the row that names the pair, then the baseline run's row and the
    candidate's. An evaluation only one run reports keeps its row: a score
    that appeared or vanished between two runs is a change worth seeing.
    """
    sides: dict[tuple[str, str, str], tuple[list[EvaluationRow], ...]] = {}
    for index, rows in enumerate((baseline, candidate)):
        for row in rows:
            key = (row.name, row.data_type.value, row.evaluator_name or "")
            sides.setdefault(key, ([], []))[index].append(row)
    for key in sorted(sides):
        for baseline_row, candidate_row in zip_longest(*sides[key]):
            # The candidate is the run being read, so it names the row where
            # both runs report it.
            named = candidate_row or baseline_row
            if named is not None:
                yield named, baseline_row, candidate_row


@dataclass(frozen=True, slots=True)
class _SideReading:
    side: SideValue | None
    labels: dict[str, int] | None


def _read_all(row: EvaluationRow | None) -> _SideReading:
    """One run over every session its replays produced, as the server counted."""
    if row is None or row.result.count == 0:
        return _SideReading(None, None)
    stats = row.result
    label, label_count = _get_top_label(stats.value_counts)
    return _SideReading(
        SideValue(
            scored=stats.count,
            mean=stats.mean,
            pass_rate=stats.pass_rate,
            label=label,
            label_count=label_count,
        ),
        stats.value_counts,
    )


def _scored_recordings(
    row: EvaluationRow | None,
    recordings: dict[uuid.UUID, uuid.UUID],
    shared: set[uuid.UUID],
) -> set[uuid.UUID]:
    """Recordings in `shared` that actually hold a result score on this row."""
    if row is None:
        return set()
    return {
        recording_id
        for replay in row.replays
        if replay.result is not None
        and (recording_id := recordings.get(replay.replay_id)) is not None
        and recording_id in shared
    }


def _read_shared(
    row: EvaluationRow | None,
    recordings: dict[uuid.UUID, uuid.UUID],
    shared: set[uuid.UUID],
) -> _SideReading:
    """One run over only the recordings both runs replayed."""
    if row is None:
        return _SideReading(None, None)
    values = [
        replay.result
        for replay in row.replays
        if replay.result is not None and recordings.get(replay.replay_id) in shared
    ]
    if not values:
        return _SideReading(None, None)
    numeric = row.data_type not in _LABEL_TYPES
    scores = [float(v.score) for v in values if numeric and v.score is not None]
    verdicts = [v.passed for v in values if v.passed is not None]
    labels = dict(Counter(v.value for v in values if v.value is not None))
    label, label_count = _get_top_label(labels)
    return _SideReading(
        SideValue(
            scored=len(values),
            mean=fmean(scores) if scores else None,
            pass_rate=sum(verdicts) / len(verdicts) if verdicts else None,
            label=label,
            label_count=label_count,
        ),
        labels or None,
    )


def _get_top_label(labels: dict[str, int] | None) -> tuple[str | None, int | None]:
    if not labels:
        return None, None
    # Ties go to the alphabetically first label, so the answer never depends
    # on the order the server counted in.
    label, count = min(labels.items(), key=lambda item: (-item[1], item[0]))
    return label, count


def _comparison_row(
    named: EvaluationRow, baseline: _SideReading, candidate: _SideReading
) -> ComparisonRow:
    return ComparisonRow(
        name=named.name,
        data_type=named.data_type,
        evaluator_name=named.evaluator_name,
        evaluator_version=named.evaluator_version,
        baseline=baseline.side,
        candidate=candidate.side,
        delta=_compare_readings(
            named.data_type,
            _Reading(_get_side_figure(baseline.side), baseline.labels),
            _Reading(_get_side_figure(candidate.side), candidate.labels),
        ),
    )


def _get_side_figure(side: SideValue | None) -> float | None:
    if side is None:
        return None
    return side.mean if side.mean is not None else side.pass_rate


async def _list_experiments(
    client: KitaruAPIClient, size: int, concurrency: int
) -> ExperimentListData:
    page = await client.experiments.list(
        ExperimentListParams(size=size, sort="created:desc")
    )
    limiter = asyncio.Semaphore(concurrency)

    async def get_latest_run(experiment: ExperimentResponse) -> RunSummary | None:
        async with limiter:
            runs = await client.experiment_runs.list(
                ExperimentRunListParams(
                    filter=_equals("experiment_id", experiment.id),
                    size=1,
                    sort="created:desc",
                )
            )
        return _run_summary(runs.items[0]) if runs.items else None

    latest = await asyncio.gather(*(get_latest_run(item) for item in page.items))
    return ExperimentListData(
        experiments=[
            ExperimentListItem(
                id=experiment.id,
                name=experiment.name,
                description=experiment.description,
                latest_run=run,
            )
            for experiment, run in zip(page.items, latest, strict=True)
        ],
        truncated=page.next_cursor is not None,
    )


async def _read_replay(
    client: KitaruAPIClient, replay_id: uuid.UUID
) -> ReplayDetailData:
    replay = await client.replays.get(replay_id)
    session_ids = [
        str(session_id)
        for session_id in (replay.baseline_session_id, replay.result_session_id)
        if session_id is not None
    ]
    # The `replay_id` filter returns the evaluations pinned to this replay: the
    # same ones the run's aggregates count, not every score a session ever got.
    sessions, (evaluations, capped) = await asyncio.gather(
        client.sessions.list(
            SessionListParams(
                filter=FilterCondition(field="id", op=FilterOp.IN, value=session_ids),
                size=len(session_ids),
            )
        ),
        read_up_to(
            client.evaluations.iter(
                EvaluationListParams(
                    filter=_equals("replay_id", replay.id), size=EVALUATIONS_PER_REPLAY
                )
            ),
            EVALUATIONS_PER_REPLAY,
        ),
    )
    by_id = {session.id: session for session in sessions.items}
    baseline = by_id.get(replay.baseline_session_id)
    result = by_id.get(replay.result_session_id) if replay.result_session_id else None
    return ReplayDetailData(
        replay=_replay_row(replay),
        experiment_run_id=replay.experiment_run_id,
        baseline_session=_session_summary(baseline),
        result_session=_session_summary(result),
        evaluations=_pair_replay_evaluations(replay, evaluations),
        evaluations_truncated=capped,
    )


def _session_summary(session: SessionResponse | None) -> SessionSummary | None:
    if session is None:
        return None
    tokens = session.tokens
    return SessionSummary(
        id=session.id,
        number=session.number,
        name=session.name,
        status=session.status.value,
        error=session.error,
        cost=None if session.cost is None else str(session.cost),
        input_tokens=tokens.input_tokens if tokens else None,
        output_tokens=tokens.output_tokens if tokens else None,
        llm_call_count=session.llm_call_count,
        tool_call_count=session.tool_call_count,
        started_at=session.started_at,
        ended_at=session.ended_at,
    )


def _pair_replay_evaluations(
    replay: ReplayResponse, evaluations: Sequence[EvaluationResponse]
) -> list[ReplayEvaluation]:
    groups: dict[tuple[str, str, str], dict[uuid.UUID, EvaluationResponse]] = {}
    for evaluation in evaluations:
        key = (
            evaluation.name,
            evaluation.data_type.value,
            str(evaluation.evaluator_version_id or ""),
        )
        groups.setdefault(key, {})[evaluation.session_id] = evaluation
    rows = []
    for key in sorted(groups):
        by_session = groups[key]
        baseline = by_session.get(replay.baseline_session_id)
        result = (
            by_session.get(replay.result_session_id)
            if replay.result_session_id
            else None
        )
        named = result or baseline
        if named is None:
            continue
        rows.append(
            ReplayEvaluation(
                name=named.name,
                data_type=named.data_type,
                evaluator_name=named.evaluator_name,
                evaluator_version=named.evaluator_version,
                baseline=_evaluation_detail(baseline),
                result=_evaluation_detail(result),
                delta=_compare_scores(named.data_type, baseline, result),
            )
        )
    return rows


def _evaluation_detail(
    evaluation: EvaluationResponse | None,
) -> EvaluationDetail | None:
    if evaluation is None:
        return None
    return EvaluationDetail(
        score=evaluation.score,
        value=evaluation.value,
        passed=evaluation.passed,
        explanation=evaluation.explanation,
        min_score=evaluation.min_score,
        max_score=evaluation.max_score,
        target_score=evaluation.target_score,
    )


def _compare_scores(
    data_type: EvaluationDataType,
    left: EvaluationResponse | None,
    right: EvaluationResponse | None,
) -> MetricDelta:
    if data_type in _LABEL_TYPES:
        same = (left.value if left else None) == (right.value if right else None)
        return MetricDelta(verdict="unchanged" if same else "changed")
    return compare_metric(_get_score_number(left), _get_score_number(right))


def _get_score_number(evaluation: EvaluationResponse | None) -> float | None:
    if evaluation is None:
        return None
    if evaluation.score is not None:
        return float(evaluation.score)
    return None if evaluation.passed is None else float(evaluation.passed)


def describe_experiment_view(data: ExperimentViewData) -> str:
    """Summarize the view in plain language for the model and hosts without UI."""
    experiment = data.experiment
    lines = [f"Experiment {experiment.name} ({experiment.id})."]
    if experiment.overrides:
        lines.append(
            "Applies to every replay: "
            + "; ".join(f"{chip.label}: {chip.value}" for chip in experiment.overrides)
            + "."
        )
    if data.run is None:
        lines.append(
            "It has no runs yet. Start one with kitaru_workflow_start "
            "(operation experiment_run)."
        )
        return "\n".join(lines)
    detail = data.run
    lines.append(_describe_run(detail))
    if detail.evaluations:
        lines += [
            "",
            f"Run #{detail.run.number} pinned evaluation aggregates: recorded "
            "baseline sessions against the result sessions their replays produced.",
            "| Evaluation | Type | Baseline | Result | Δ |",
            "| --- | --- | --- | --- | --- |",
            *(
                f"| {_cell(row.name)} | {row.data_type.value} "
                f"| {_describe_stats(row.data_type, row.baseline)} "
                f"| {_describe_stats(row.data_type, row.result)} "
                f"| {_describe_delta(row.data_type, row.delta)} |"
                for row in detail.evaluations
            ),
        ]
    else:
        lines.append("No evaluation has scored this run's sessions yet.")
    if data.compare_run is not None and data.comparison is not None:
        lines += _describe_comparison(detail, data.compare_run, data.comparison)
    others = [
        f"#{run.number} {run.status.value} ({run.id})"
        for run in data.runs
        if run.id != detail.run.id
        and (data.compare_run is None or run.id != data.compare_run.run.id)
    ]
    if others:
        more = len(others) - OTHER_RUNS_IN_TEXT
        lines += [
            "",
            "Other runs of this experiment: "
            + ", ".join(others[:OTHER_RUNS_IN_TEXT])
            + (f", and {more} more" if more > 0 else "")
            + ". Pass one as compare_run_id to compare it with this run.",
        ]
    return "\n".join(lines)


def _describe_run(detail: RunDetail) -> str:
    run, progress = detail.run, detail.run.progress
    counts = ", ".join(
        f"{count} {label}"
        for label, count in (
            ("completed", progress.completed),
            ("failed", progress.failed),
            ("canceled", progress.canceled),
            ("evaluating", progress.evaluating),
            ("pending", progress.pending),
        )
        if count
    )
    breakdown = f" ({counts})" if counts else ""
    text = (
        f"Run #{run.number} ({run.id}) is {run.status.value}: {progress.total} "
        f"replays{breakdown}. Agent version {run.agent_version_label}, cohort "
        f"{run.cohort_version_label}."
    )
    return f"{text} Error: {run.error}" if run.error else text


def _describe_comparison(
    candidate: RunDetail, baseline: RunDetail, comparison: RunComparison
) -> list[str]:
    overlap = comparison.overlap
    candidate_name = f"Run #{candidate.run.number}"
    baseline_name = f"Run #{baseline.run.number}"
    lines = [
        "",
        f"Compared with {baseline_name} ({baseline.run.id}, "
        f"{baseline.run.status.value}) as the baseline run. The runs share "
        f"{overlap.shared} recordings; {overlap.only_candidate} only in "
        f"{candidate_name}, {overlap.only_baseline} only in {baseline_name}"
        + (" (counted over each run's newest replays only)" if overlap.partial else "")
        + ".",
    ]
    # Only shared recordings answer the same question in both runs; without
    # any, each run over everything it replayed is all there is to read.
    reading, rows = (
        ("the recordings both runs replayed", comparison.shared)
        if overlap.shared
        else ("everything each run replayed", comparison.all)
    )
    if not rows:
        return [*lines, "Neither run has an evaluation to compare."]
    partial = (
        " (each run's 50 most recent replays only)"
        if overlap.shared and comparison.shared_partial
        else ""
    )
    return [
        *lines,
        f"Result sessions of each run over {reading}{partial}:",
        f"| Evaluation | Type | {baseline_name} (baseline) "
        f"| {candidate_name} (candidate) | Δ |",
        "| --- | --- | --- | --- | --- |",
        *(
            f"| {_cell(row.name)} | {row.data_type.value} "
            f"| {_describe_side(row.data_type, row.baseline)} "
            f"| {_describe_side(row.data_type, row.candidate)} "
            f"| {_describe_delta(row.data_type, row.delta)} |"
            for row in rows
        ),
    ]


def _cell(text: str) -> str:
    return text.replace("|", "/").replace("\n", " ")


def _describe_stats(data_type: EvaluationDataType, stats: StatsView) -> str:
    if stats.count == 0:
        return "—"
    parts = []
    if stats.mean is not None:
        parts.append(_describe_mean(data_type, stats.mean))
    if stats.pass_rate is not None and data_type is not EvaluationDataType.BOOL:
        parts.append(f"{stats.pass_rate:.1%} passed")
    if stats.value_counts:
        top = sorted(stats.value_counts.items(), key=lambda item: (-item[1], item[0]))
        parts.append(
            ", ".join(f"{label} x{count}" for label, count in top[:LABELS_IN_TEXT])
        )
    parts.append(f"n={stats.count}")
    return _cell(" · ".join(parts))


def _describe_side(data_type: EvaluationDataType, side: SideValue | None) -> str:
    if side is None:
        return "—"
    parts = []
    if side.mean is not None:
        parts.append(_describe_mean(data_type, side.mean))
    if side.pass_rate is not None and data_type is not EvaluationDataType.BOOL:
        parts.append(f"{side.pass_rate:.1%} passed")
    if side.label is not None:
        parts.append(f"mostly {side.label} x{side.label_count}")
    parts.append(f"n={side.scored}")
    return _cell(" · ".join(parts))


def _describe_mean(data_type: EvaluationDataType, mean: float) -> str:
    # A bool evaluation's mean is its share of true results.
    if data_type is EvaluationDataType.BOOL:
        return f"{mean:.1%} true"
    return f"mean {mean:.3f}"


def _describe_delta(data_type: EvaluationDataType, delta: MetricDelta) -> str:
    if delta.verdict == "unchanged":
        return "—"
    if delta.delta is None:
        return delta.verdict
    if data_type is EvaluationDataType.BOOL:
        return f"{delta.delta * 100:+.1f} pp, {delta.verdict}"
    ratio = "" if delta.ratio is None else f" ({delta.ratio:+.1%})"
    return f"{delta.delta:+.3f}{ratio}, {delta.verdict}"
