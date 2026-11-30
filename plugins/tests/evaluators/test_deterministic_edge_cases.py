#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Regression coverage for deterministic evaluator edge cases."""

from datetime import timedelta

import pytest
from test_deterministic import NOW, _by_name, _node, _view

from kitaru.api_models.v1.session import SessionStatus
from kitaru_evaluator import deterministic as evaluators


def test_trajectory_signals_do_not_report_single_tool_repeats_as_cycles() -> None:
    """Keep single-tool repetition out of period 2-5 short_cycles."""
    nodes = [
        _node(index, tool_name="a", inputs={"x": 1}, outputs={}) for index in range(6)
    ]
    results = _by_name(evaluators.trajectory_signals(_view(nodes)))
    assert results["adjacent_identical_calls"].score == 5
    assert results["short_cycles"].score == 0


def test_timing_profile_overlap_is_order_independent_for_zero_length_intervals() -> (
    None
):
    """Treat zero-length intervals symmetrically regardless of node order."""
    zero = _node(0, started_at=NOW, ended_at=NOW)
    span = _node(1, started_at=NOW, ended_at=NOW + timedelta(seconds=1))
    contained_zero = _node(
        2,
        started_at=NOW + timedelta(milliseconds=500),
        ended_at=NOW + timedelta(milliseconds=500),
    )

    first = _by_name(evaluators.timing_profile(_view([zero, span])))
    swapped = _by_name(evaluators.timing_profile(_view([span, zero])))
    contained = _by_name(evaluators.timing_profile(_view([span, contained_zero])))

    assert first["overlapping_intervals"].score == 0
    assert swapped["overlapping_intervals"].score == 0
    assert contained["overlapping_intervals"].score == 0


@pytest.mark.parametrize(
    ("names", "expected", "mode", "status", "expected_passed", "expected_score"),
    [
        (
            ["search", "answer", None],
            ["search", "answer"],
            "exact_order",
            SessionStatus.IN_PROGRESS,
            False,
            0,
        ),
        (
            ["search", "search", None],
            ["search", "answer"],
            "exact_order",
            SessionStatus.IN_PROGRESS,
            False,
            0,
        ),
        (
            ["search", None, "answer"],
            ["search", "answer"],
            "exact_order",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            [None, "unexpected"],
            ["search", "answer"],
            "exact_order",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            [None],
            ["search", "answer"],
            "exact_order",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            [None, "answer"],
            ["search", "answer"],
            "exact_order",
            SessionStatus.COMPLETED,
            None,
            0,
        ),
        (
            [None],
            ["search", "answer"],
            "in_order",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            [None, "unexpected"],
            ["search", "answer"],
            "exact_set",
            SessionStatus.IN_PROGRESS,
            False,
            0,
        ),
        (
            [None, "unexpected"],
            ["search", "answer"],
            "exact_set",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            ["search", "search", None],
            ["search", "read", "answer"],
            "exact_set",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
        (
            ["search", None, "answer"],
            ["search", "answer"],
            "exact_set",
            SessionStatus.COMPLETED,
            None,
            0,
        ),
        (
            ["search", "search", None],
            ["search", "read", "answer"],
            "contains_all",
            SessionStatus.COMPLETED,
            False,
            0,
        ),
    ],
)
def test_workflow_conformance_handles_unnamed_calls_consistently(
    names: list[str | None],
    expected: list[str],
    mode: str,
    status: SessionStatus,
    expected_passed: bool | None,
    expected_score: int,
) -> None:
    """Keep decisive failures monotonic and avoid false matches with unnamed calls."""
    nodes = [
        _node(index, tool_name=name, outputs={}) for index, name in enumerate(names)
    ]
    result = _by_name(
        evaluators.workflow_conformance(
            _view(nodes, status=status),
            expected_tools=expected,
            mode=mode,
        )
    )["workflow_match"]
    assert result.passed is expected_passed
    assert result.score == expected_score
