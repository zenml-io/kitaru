"""Confidence intervals, correlations, and chance-corrected agreement."""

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


def get_scaled(values: list[float]) -> list[float] | None:
    """Divide values by the largest magnitude among them.

    Squaring the scaled values cannot overflow, unlike huge raw values.

    Args:
        values: Values.

    Returns:
        Values within [-1, 1], unchanged when all are zero, None when one
        is not finite.
    """
    largest = max((abs(value) for value in values), default=0.0)
    if not math.isfinite(largest):
        return None
    if largest == 0:
        return list(values)
    return [value / largest for value in values]


def get_correlation(expected: list[float], returned: list[float]) -> float | None:
    """Compute the Pearson correlation of two series.

    Args:
        expected: Expected values.
        returned: Returned values, one per expected value.

    Returns:
        Correlation, None with fewer than two points, no variance on a side,
        or a value that is not finite.
    """
    if len(expected) < 2:
        return None
    # Correlation does not change with the scale of either series.
    scaled_expected = get_scaled(expected)
    scaled_returned = get_scaled(returned)
    if scaled_expected is None or scaled_returned is None:
        return None
    expected_mean = sum(scaled_expected) / len(scaled_expected)
    returned_mean = sum(scaled_returned) / len(scaled_returned)
    covariance = sum(
        (x - expected_mean) * (y - returned_mean)
        for x, y in zip(scaled_expected, scaled_returned, strict=True)
    )
    expected_variance = sum((x - expected_mean) ** 2 for x in scaled_expected)
    returned_variance = sum((y - returned_mean) ** 2 for y in scaled_returned)
    if expected_variance == 0 or returned_variance == 0:
        return None
    correlation = covariance / (expected_variance * returned_variance) ** 0.5
    # Rounding can push a perfect correlation just past one.
    return max(-1.0, min(1.0, correlation))


def get_ranks(values: list[float]) -> list[float]:
    """Rank values from one, giving tied values their mean rank.

    Args:
        values: Values.

    Returns:
        Rank of each value.
    """
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    start = 0
    while start < len(order):
        end = start
        while end + 1 < len(order) and values[order[end + 1]] == values[order[start]]:
            end += 1
        for position in range(start, end + 1):
            ranks[order[position]] = (start + end) / 2 + 1
        start = end + 1
    return ranks


def get_kappa(counts: dict[tuple[str, str], int]) -> float | None:
    """Compute Cohen's kappa of expected and returned labels.

    Args:
        counts: Count per pair of expected and returned label.

    Returns:
        Kappa, None without counts or when chance agreement is certain.
    """
    total = sum(counts.values())
    if not total:
        return None
    expected_totals: dict[str, int] = {}
    returned_totals: dict[str, int] = {}
    observed = 0
    for (expected, returned), count in counts.items():
        expected_totals[expected] = expected_totals.get(expected, 0) + count
        returned_totals[returned] = returned_totals.get(returned, 0) + count
        if expected == returned:
            observed += count
    chance = (
        sum(
            count * returned_totals.get(label, 0)
            for label, count in expected_totals.items()
        )
        / total**2
    )
    if chance == 1:
        return None
    return (observed / total - chance) / (1 - chance)
