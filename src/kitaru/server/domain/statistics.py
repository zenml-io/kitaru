"""Confidence intervals for proportions."""

import math

# Two-sided 95% standard normal quantile.
Z_95 = 1.959963984540054


def get_wilson_interval(
    rate: float, total: int, z: float = Z_95
) -> tuple[float, float] | None:
    """Compute the Wilson score interval of a proportion.

    Args:
        rate: Observed proportion between 0 and 1.
        total: Number of trials.
        z: Standard normal quantile of the confidence level.

    Returns:
        Lower and upper bound, None without trials.
    """
    if total <= 0:
        return None
    z_squared = z * z
    # Pin the bound at 0 or 1 exactly; the general formula leaves float error there.
    if rate <= 0:
        return 0.0, z_squared / (total + z_squared)
    if rate >= 1:
        return total / (total + z_squared), 1.0
    denominator = 1 + z_squared / total
    center = (rate + z_squared / (2 * total)) / denominator
    margin = (
        z
        * math.sqrt(rate * (1 - rate) / total + z_squared / (4 * total * total))
        / denominator
    )
    return max(0.0, center - margin), min(1.0, center + margin)


def intervals_overlap(first: tuple[float, float], second: tuple[float, float]) -> bool:
    """Check whether two closed intervals share a point.

    Args:
        first: Lower and upper bound of one interval.
        second: Lower and upper bound of the other interval.

    Returns:
        Whether the intervals overlap.
    """
    return first[0] <= second[1] and second[0] <= first[1]


def get_trials_to_separate(
    first_rate: float,
    first_total: int,
    second_rate: float,
    second_total: int,
    limit: int,
) -> int | None:
    """Find how many trials to add to both proportions to separate their intervals.

    Both observed rates are held fixed while the same number of trials is
    added to each total, and the smallest number for which the Wilson
    intervals no longer overlap is returned.

    Args:
        first_rate: Observed proportion of the first sample.
        first_total: Trials of the first sample.
        second_rate: Observed proportion of the second sample.
        second_total: Trials of the second sample.
        limit: Largest number of added trials to try.

    Returns:
        Trials to add, 0 when the intervals are already apart, None when
        equal rates never separate or more than the limit is needed.
    """
    if first_rate == second_rate:
        return None
    for added in range(limit + 1):
        first = get_wilson_interval(first_rate, first_total + added)
        second = get_wilson_interval(second_rate, second_total + added)
        if (
            first is not None
            and second is not None
            and not intervals_overlap(first, second)
        ):
            return added
    return None
