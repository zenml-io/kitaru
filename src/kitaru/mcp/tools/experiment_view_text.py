#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""The experiment view in plain text, for the model and hosts without UI."""

import math
from collections import Counter
from collections.abc import Iterator, Sequence

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.mcp.models.experiment_view import (
    ComparisonRow,
    EvaluationRow,
    ExperimentViewData,
    MetricDelta,
    RunComparison,
    RunDetail,
    SideValue,
    StatsView,
)

LABELS_IN_TEXT = 3
OTHER_RUNS_IN_TEXT = 8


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
                f"| {name} | {row.data_type.value} "
                f"| {_describe_stats(row.data_type, row.baseline)} "
                f"| {_describe_stats(row.data_type, row.result)} "
                f"| {_describe_delta(row.data_type, row.delta)} |"
                for name, row in zip(
                    _name_rows(detail.evaluations), detail.evaluations, strict=True
                )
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
    has_shared_scores = any(
        row.baseline is not None or row.candidate is not None
        for row in comparison.shared
    )
    # Only shared recordings answer the same question in both runs; without
    # any scored in both runs' newest replays, each run over everything it
    # replayed is all there is to read.
    use_shared = bool(overlap.shared) and has_shared_scores
    reading, rows = (
        ("the recordings both runs replayed", comparison.shared)
        if use_shared
        else ("everything each run replayed", comparison.all)
    )
    if not rows:
        return [*lines, "Neither run has an evaluation to compare."]
    partial = (
        " (each run's 50 most recent replays only)"
        if use_shared and comparison.shared_partial
        else (
            " (none of the shared recordings fell inside both runs' 50 most "
            "recent replays)"
        )
        if overlap.shared and not has_shared_scores and comparison.shared_partial
        else ""
    )
    return [
        *lines,
        f"Result sessions of each run over {reading}{partial}:",
        f"| Evaluation | Type | {baseline_name} (baseline) "
        f"| {candidate_name} (candidate) | Δ |",
        "| --- | --- | --- | --- | --- |",
        *(
            f"| {name} | {row.data_type.value} "
            f"| {_describe_side(row.data_type, row.baseline)} "
            f"| {_describe_side(row.data_type, row.candidate)} "
            f"| {_describe_delta(row.data_type, row.delta)} |"
            for name, row in zip(_name_rows(rows), rows, strict=True)
        ),
    ]


def _name_rows(rows: Sequence[EvaluationRow | ComparisonRow]) -> Iterator[str]:
    """Name each row, telling two versions of one evaluator apart."""
    uses = Counter((row.name, row.data_type) for row in rows)
    for row in rows:
        name = row.name
        if uses[row.name, row.data_type] > 1 and row.evaluator_name:
            version = row.evaluator_version
            number = "" if version is None else f" v{version}"
            name = f"{name} ({row.evaluator_name}{number})"
        yield _cell(name)


def _cell(text: str) -> str:
    return text.replace("|", "/").replace("\n", " ")


def _describe_stats(data_type: EvaluationDataType, stats: StatsView) -> str:
    if stats.count == 0:
        return "—"
    parts = []
    if stats.mean is not None:
        parts.append(_describe_mean(data_type, stats.mean))
    parts += _describe_pass_rate(data_type, stats)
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
    parts += _describe_pass_rate(data_type, side)
    if side.label is not None:
        parts.append(f"mostly {side.label} x{side.label_count}")
    parts.append(f"n={side.scored}")
    return _cell(" · ".join(parts))


def _describe_mean(data_type: EvaluationDataType, mean: float) -> str:
    # A bool evaluation's mean is its share of true results.
    if data_type is EvaluationDataType.BOOL:
        return f"{mean:.1%} true"
    return f"mean {mean:.3f}"


def _describe_pass_rate(
    data_type: EvaluationDataType, figures: StatsView | SideValue
) -> list[str]:
    if figures.pass_rate is None:
        return []
    # A bool evaluation usually passes when it is true, and then its mean has
    # already said so. One that passes when it is false needs both.
    if (
        data_type is EvaluationDataType.BOOL
        and figures.mean is not None
        and math.isclose(figures.mean, figures.pass_rate, abs_tol=1e-9)
    ):
        return []
    return [f"{figures.pass_rate:.1%} passed"]


def _describe_delta(data_type: EvaluationDataType, delta: MetricDelta) -> str:
    if delta.verdict == "not_compared":
        return "not compared"
    if delta.verdict == "unchanged":
        return "—"
    verdict = delta.verdict
    if delta.paired is not None:
        noun = "replay" if delta.paired == 1 else "replays"
        verdict += f" over the {delta.paired} {noun} scored on both sides"
    if delta.delta is None:
        return verdict
    # A bool evaluation moves by its share of true results, and a label has
    # only its pass rate to move by.
    if data_type is not EvaluationDataType.FLOAT:
        return f"{delta.delta * 100:+.1f} pp, {verdict}"
    ratio = "" if delta.ratio is None else f" ({delta.ratio:+.1%})"
    return f"{delta.delta:+.3f}{ratio}, {verdict}"
