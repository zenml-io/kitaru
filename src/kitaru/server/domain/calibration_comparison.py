#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Comparison of evaluator versions against expected results, per set."""

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationAssignments,
    RootCauseTally,
)
from kitaru.server.domain.evaluator_expectation import (
    CalibrationChanges,
    CalibrationPair,
    CalibrationRow,
    CalibrationSplitSummary,
    CalibrationSummary,
    CalibrationVersionSplitSummary,
    CalibrationVersionSummary,
    EvaluatorCalibration,
    get_expectation_change,
    summarize_calibration,
)

CALIBRATION_SPLITS = (
    ExpectationSplit.TRAIN,
    ExpectationSplit.VALIDATION,
    ExpectationSplit.TEST,
)

SplitPairs = dict[ExpectationSplit, list[CalibrationPair]]
SplitSummaries = dict[ExpectationSplit, CalibrationSummary]


def _get_row_order(row: CalibrationRow) -> int:
    """Rank a calibration row for display, most urgent first.

    Args:
        row: Calibration row.

    Returns:
        Rank, regressions before other mismatches, then incomparable,
        unscored, and matching rows.
    """
    if row.change is ExpectationChange.REGRESSED:
        return 0
    if row.agreement is ExpectationAgreement.MISMATCH:
        return 1
    if row.agreement is ExpectationAgreement.INCOMPARABLE:
        return 2
    if row.agreement is None:
        return 3
    return 4


def group_calibration_pairs(
    pairs: list[CalibrationPair],
) -> tuple[SplitPairs, SplitSummaries]:
    """Group pairs by set and summarize each set.

    Args:
        pairs: Expectations paired with a version's evaluations.

    Returns:
        Confirmed pairs per set, and the summary of each set, which counts
        the unconfirmed expectations as proposed.
    """
    confirmed: SplitPairs = {key: [] for key in CALIBRATION_SPLITS}
    proposed = dict.fromkeys(CALIBRATION_SPLITS, 0)
    for pair in pairs:
        if pair.expectation.status is ExpectationStatus.CONFIRMED:
            confirmed[pair.expectation.split].append(pair)
        else:
            proposed[pair.expectation.split] += 1
    return confirmed, {
        key: summarize_calibration(confirmed[key], proposed[key])
        for key in CALIBRATION_SPLITS
    }


def compare_calibration(
    evaluator_name: str,
    version: int,
    split: ExpectationSplit | None,
    names: list[str],
    confirmed: SplitPairs,
    summaries: dict[int, SplitSummaries],
    compared_version: int | None,
    compared_confirmed: SplitPairs | None,
    max_rows: int,
    assignments: CalibrationAssignments,
) -> EvaluatorCalibration:
    """Compare a version's confirmed pairs with a second version's, per set.

    Args:
        evaluator_name: Name of the evaluator.
        version: Calibrated version number.
        split: Set to list rows of, None lists the rows of every set.
        names: Every evaluation name the expectations cover.
        confirmed: Confirmed pairs of the calibrated version per set.
        summaries: Summary of each set per version number, holding at
            least the calibrated and the compared version.
        compared_version: Version number compared against, None compares
            nothing.
        compared_confirmed: Confirmed pairs of the compared version per set,
            None when nothing is compared.
        max_rows: Most rows to return.
        assignments: Root causes assigned in the runs of both versions.

    Returns:
        Evaluator calibration with rows ordered regressions first, then
        other mismatches, incomparable, unscored, and matching ones, which
        keeps regressions first within each root cause too. Each set lists
        its disagreements grouped by root cause.
    """
    compared = (
        {
            pair.expectation.id: pair
            for pairs in compared_confirmed.values()
            for pair in pairs
        }
        if compared_version is not None and compared_confirmed is not None
        else {}
    )
    splits = []
    rows = []
    for key in CALIBRATION_SPLITS:
        changes = CalibrationChanges() if compared_version is not None else None
        tally = RootCauseTally(assignments, key)
        for pair in confirmed[key]:
            compared_pair = compared.get(pair.expectation.id)
            compared_agreement = (
                compared_pair.agreement if compared_pair is not None else None
            )
            change = (
                get_expectation_change(pair.agreement, compared_agreement)
                if changes is not None
                else None
            )
            if changes is not None and change is not None:
                changes.record(change)
            row = tally.record(
                CalibrationRow(
                    expectation=pair.expectation,
                    evaluation=pair.evaluation,
                    agreement=pair.agreement,
                    compared_evaluation=compared_pair.evaluation
                    if compared_pair is not None
                    else None,
                    compared_agreement=compared_agreement,
                    change=change,
                )
            )
            if split is None or split is key:
                rows.append(row)
        splits.append(
            CalibrationSplitSummary(
                split=key,
                summary=summaries[version][key],
                compared_summary=summaries[compared_version][key]
                if compared_version is not None
                else None,
                changes=changes,
                root_causes=tally.summarize(),
                unassigned_disagreements=tally.unassigned,
            )
        )
    rows.sort(key=_get_row_order)
    return EvaluatorCalibration(
        evaluator_name=evaluator_name,
        version=version,
        compared_version=compared_version,
        split=split,
        names=names,
        splits=splits,
        versions=[
            CalibrationVersionSummary(
                version=number,
                splits=[
                    CalibrationVersionSplitSummary(
                        split=key, summary=by_split_summary[key]
                    )
                    for key in CALIBRATION_SPLITS
                ],
            )
            for number, by_split_summary in sorted(summaries.items())
        ],
        rows=rows[:max_rows],
        truncated=len(rows) > max_rows,
    )
