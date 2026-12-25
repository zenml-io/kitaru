"""Tests for the proportion confidence intervals."""

import pytest

from kitaru.server.domain.statistics import (
    get_trials_to_separate,
    get_wilson_interval,
    intervals_overlap,
)


@pytest.mark.parametrize(
    ("successes", "total", "low", "high"),
    [
        (6, 9, 0.3542, 0.8794),
        (3, 9, 0.1206, 0.6458),
        (0, 9, 0.0, 0.2992),
        (9, 9, 0.7008, 1.0),
        (1, 1, 0.2065, 1.0),
        (50, 100, 0.4038, 0.5962),
    ],
)
def test_wilson_interval_matches_known_values(
    successes: int, total: int, low: float, high: float
) -> None:
    """Match published Wilson score bounds at 95% confidence."""
    interval = get_wilson_interval(successes / total, total)
    assert interval == pytest.approx((low, high), abs=1e-4)


@pytest.mark.parametrize(("rate", "total"), [(0.0, 3), (1.0, 10), (0.0, 7), (1.0, 13)])
def test_wilson_interval_is_exact_at_the_ends(rate: float, total: int) -> None:
    """Return exactly 0 or 1 for the bound an all-or-nothing rate touches."""
    interval = get_wilson_interval(rate, total)
    assert interval is not None
    if rate == 0.0:
        assert interval[0] == 0.0
    else:
        assert interval[1] == 1.0


def test_wilson_interval_needs_trials() -> None:
    """Return no interval without trials."""
    assert get_wilson_interval(0.5, 0) is None


def test_intervals_overlap_at_a_shared_bound() -> None:
    """Treat touching intervals as overlapping and apart ones as not."""
    assert intervals_overlap((0.1, 0.5), (0.5, 0.9))
    assert intervals_overlap((0.5, 0.9), (0.1, 0.5))
    assert not intervals_overlap((0.1, 0.4), (0.5, 0.9))


def _overlap_after(first_rate: float, second_rate: float, total: int) -> bool:
    """Check whether the intervals of two rates over the same total overlap."""
    first = get_wilson_interval(first_rate, total)
    second = get_wilson_interval(second_rate, total)
    assert first is not None
    assert second is not None
    return intervals_overlap(first, second)


def test_trials_to_separate_is_the_first_separating_count() -> None:
    """Return the smallest count after which the intervals no longer overlap."""
    added = get_trials_to_separate(6 / 9, 9, 3 / 9, 9, 200)
    assert added == 26
    assert _overlap_after(6 / 9, 3 / 9, 9 + added - 1)
    assert not _overlap_after(6 / 9, 3 / 9, 9 + added)
    assert get_trials_to_separate(3 / 9, 9, 6 / 9, 9, 200) == added


def test_trials_to_separate_respects_the_limit() -> None:
    """Give up beyond the limit and on equal rates."""
    assert get_trials_to_separate(0.8, 10, 0.7, 10, 200) is None
    assert get_trials_to_separate(0.5, 10, 0.5, 10, 200) is None
    assert get_trials_to_separate(1.0, 9, 0.0, 9, 200) == 0
