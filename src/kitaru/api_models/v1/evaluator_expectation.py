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
"""Evaluator expectation API models."""

import math
import uuid
from datetime import datetime
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import (
    FiniteFloat,
    JsonValue,
    ListParams,
    OwnedResponseModel,
    RequestModel,
    ResponseModel,
)
from kitaru.api_models.v1.evaluation import EvaluationName, EvaluationResponse
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.job import JobResponse

# Allows for the rounding of decimal scores and tolerances in binary floats,
# where 0.8 - 0.7 lands just above 0.1.
_TOLERANCE_REL_TOL = 1e-9
_TOLERANCE_ABS_TOL = 1e-12


def is_within_tolerance(expected: float, returned: float, tolerance: float) -> bool:
    """Tell whether a returned score is within a tolerance of an expected one.

    Args:
        expected: Expected score.
        returned: Returned score.
        tolerance: Allowed distance, inclusive.

    Returns:
        Whether the distance is at most the tolerance, up to float rounding.
    """
    distance = abs(expected - returned)
    return distance <= tolerance or math.isclose(
        distance, tolerance, rel_tol=_TOLERANCE_REL_TOL, abs_tol=_TOLERANCE_ABS_TOL
    )


def normalize_label(label: str) -> str:
    """Reduce a label to the form it is compared in.

    Args:
        label: Label as a person or an evaluator wrote it.

    Returns:
        Label without case, surrounding whitespace, and repeated whitespace.
    """
    return " ".join(label.split()).casefold()


class ExpectationAgreement(StrEnum):
    """Agreement between an expectation and an evaluation."""

    MATCH = "match"
    MISMATCH = "mismatch"
    INCOMPARABLE = "incomparable"


class ExpectationStatus(StrEnum):
    """Whether a person has confirmed an expectation."""

    PROPOSED = "proposed"
    CONFIRMED = "confirmed"


class ExpectationSource(StrEnum):
    """Who wrote an expectation's stored expected result."""

    HUMAN = "human"
    AGENT = "agent"


class ExpectationSplit(StrEnum):
    """Set an expectation belongs to."""

    TRAIN = "train"
    VALIDATION = "validation"
    TEST = "test"


class CalibrationState(StrEnum):
    """How far an evaluator result's calibration has come."""

    NOT_APPLICABLE = "not_applicable"
    NOT_CALIBRATED = "not_calibrated"
    NEEDS_LABELS = "needs_labels"
    NOT_RUN = "not_run"
    OUT_OF_DATE = "out_of_date"
    CALIBRATED = "calibrated"


class CalibrationQuality(StrEnum):
    """Band of an evaluator result's agreement on held-out expectations."""

    WEAK = "weak"
    USABLE = "usable"
    GOOD = "good"


class CalibrationGap(StrEnum):
    """Reason confirmed expectations are not yet enough to calibrate on."""

    TOO_FEW = "too_few"
    NO_HELD_OUT = "no_held_out"
    ONE_OUTCOME = "one_outcome"
    INCOMPARABLE = "incomparable"


class ExpectationChange(StrEnum):
    """How an expectation's agreement changed between two evaluator versions."""

    FIXED = "fixed"
    REGRESSED = "regressed"
    STILL_WRONG = "still_wrong"
    STILL_RIGHT = "still_right"
    NEWLY_SCORED = "newly_scored"


class CalibrationDifference(StrEnum):
    """How two evaluator versions' agreement compares on the same expectations."""

    BETTER = "better"
    WORSE = "worse"
    INCONCLUSIVE = "inconclusive"
    NO_DIFFERENCE = "no_difference"
    NEEDS_TOO_MANY_LABELS = "needs_too_many_labels"


class SessionLabelStatus(StrEnum):
    """How far a session's expectations of an evaluator are labeled."""

    NONE = "none"
    PROPOSED = "proposed"
    CONFIRMED = "confirmed"


class SessionVerdict(StrEnum):
    """Pass or fail verdict of an evaluator version on a session."""

    PASS = "pass"
    FAIL = "fail"


class EvaluatorExpectationCreateRequest(RequestModel):
    """Evaluator expectation create request."""

    session_id: uuid.UUID = Field(description="Session the expectation is for.")
    name: EvaluationName = Field(description="Evaluation name.")
    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, ge=0, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus = Field(
        default=ExpectationStatus.CONFIRMED,
        description="Whether a person has confirmed the expected result.",
    )
    source: ExpectationSource = Field(
        default=ExpectationSource.HUMAN,
        description="Who wrote the expected result.",
    )
    split: ExpectationSplit | None = Field(
        default=None,
        description=(
            "Set. Every expectation of a session belongs to the same set: a "
            "session that already has one keeps its set and rejects a different "
            "one, and an omitted value for a new session is picked by the server."
        ),
    )

    @model_validator(mode="after")
    def _check_expected(self) -> Self:
        """Require an expected result, and a score alongside a tolerance.

        Raises:
            ValueError: None of score, value, and passed is set, or tolerance
                is set without a score.

        Returns:
            The validated request.
        """
        if self.score is None and self.value is None and self.passed is None:
            raise ValueError("At least one of score, value, or passed must be set")
        if self.tolerance is not None and self.score is None:
            raise ValueError("tolerance requires a score")
        return self


class EvaluatorExpectationUpdateRequest(RequestModel):
    """Evaluator expectation update request."""

    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, ge=0, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus | None = Field(
        default=None,
        description=(
            "Whether a person has confirmed the expected result, a changed "
            "expected result is confirmed unless this says otherwise."
        ),
    )


class EvaluatorExpectationConfirmRequest(RequestModel):
    """Evaluator expectation confirm request."""

    expectation_ids: list[uuid.UUID] = Field(
        min_length=1,
        description=(
            "Expectations to confirm. A hidden proposal on the test set is "
            "rejected and none is confirmed."
        ),
    )


class EvaluatorExpectationListParams(FilterableListParams):
    """Evaluator expectation list params."""


class EvaluatorExpectationResponse(OwnedResponseModel):
    """Evaluator expectation response."""

    id: uuid.UUID = Field(description="Evaluator expectation id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator the expectation is for.")
    session_id: uuid.UUID = Field(description="Session the expectation is for.")
    name: str = Field(description="Evaluation name.")
    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, description="Allowed distance from the expected score."
    )
    note: str | None = Field(default=None, description="Free-form note.")
    status: ExpectationStatus = Field(
        description="Whether a person has confirmed the expected result."
    )
    source: ExpectationSource = Field(
        description="Who wrote the expected result first."
    )
    split: ExpectationSplit = Field(description="Set.")
    proposal_hidden: bool = Field(
        default=False,
        description=(
            "Whether the expectation is a proposal on the test set, whose "
            "score, value, passed, tolerance, and note are withheld so people "
            "label the session on their own. Such a proposal cannot be "
            "confirmed as is; an update carrying an expected result replaces "
            "it."
        ),
    )


class EvaluatorCalibrationCreateRequest(RequestModel):
    """Evaluator calibration create request."""

    split: ExpectationSplit = Field(
        default=ExpectationSplit.TRAIN, description="Set to score."
    )
    params: dict[str, JsonValue] = Field(
        default_factory=dict,
        description=(
            "Parameters passed to the evaluator. Must be empty: calibration "
            "does not support evaluator parameters yet."
        ),
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Credential connection, an omitted value resolves to the provider's "
            "default."
        ),
    )

    @model_validator(mode="after")
    def _check_params(self) -> Self:
        """Reject evaluator parameters.

        Raises:
            ValueError: Params are set.

        Returns:
            The validated request.
        """
        # Calibration pairs expectations with any evaluation of the version,
        # whatever params produced it, so a run with params would be skipped
        # or compared against the results of other params.
        if self.params:
            raise ValueError(
                "Calibration does not support evaluator params yet; omit params"
            )
        return self


class CalibrationRunStatus(StrEnum):
    """Progress of a calibration run, derived from its jobs until they all end."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class CalibrationLabelChangeKind(StrEnum):
    """How an expected result differs between two calibration runs."""

    ADDED = "added"
    REMOVED = "removed"
    CHANGED = "changed"


class CalibrationRunListParams(ListParams):
    """Calibration run list params."""

    version: int | None = Field(
        default=None, ge=1, le=2**31 - 1, description="Version number."
    )
    split: ExpectationSplit | None = Field(default=None, description="Set.")


class CalibrationLabelChangeCounts(ResponseModel):
    """Calibration label change counts."""

    added: int = Field(description="Expected results only the run has.")
    removed: int = Field(description="Expected results only the previous run has.")
    changed: int = Field(description="Expected results both runs have, edited.")


class CalibrationRunResponse(OwnedResponseModel):
    """Calibration run response."""

    id: uuid.UUID = Field(description="Calibration run id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator the run calibrates.")
    version: int = Field(description="Calibrated version number.")
    compared_version: int | None = Field(
        default=None,
        description="Version number the run's results compare against.",
    )
    split: ExpectationSplit = Field(description="Set the run scored.")
    params_hash: str = Field(description="Hash of the params the run scored with.")
    status: CalibrationRunStatus = Field(description="Status.")
    started_at: datetime | None = Field(
        default=None, description="Time the first job of the run started."
    )
    finished_at: datetime | None = Field(
        default=None, description="Time the last job of the run ended."
    )
    job_ids: list[uuid.UUID] = Field(
        description="Jobs whose scores the run waits on, created or in flight."
    )
    labels: int = Field(description="Expected results in the run's snapshot.")
    previous_run_id: uuid.UUID | None = Field(
        default=None,
        description="Run of the evaluator on the same set just before this one.",
    )
    label_changes: CalibrationLabelChangeCounts | None = Field(
        default=None,
        description="Changes of the snapshot since the previous run.",
    )
    labels_current: bool | None = Field(
        default=None,
        description=(
            "Whether the snapshot matches the set's expected results now, "
            "ignoring notes and other fields that do not decide agreement. "
            "Set on listed runs."
        ),
    )


class CalibrationExpectedResult(ResponseModel):
    """Expected result as one calibration run copied it."""

    score: FiniteFloat | None = Field(default=None, description="Expected score.")
    value: str | None = Field(default=None, description="Expected label.")
    passed: bool | None = Field(default=None, description="Expected verdict.")
    tolerance: FiniteFloat | None = Field(
        default=None, description="Allowed distance from the expected score."
    )


class CalibrationLabelChangeResponse(ResponseModel):
    """Calibration label change response."""

    expectation_id: uuid.UUID = Field(description="Evaluator expectation id.")
    session_id: uuid.UUID = Field(description="Session the expectation is for.")
    name: str = Field(description="Evaluation name.")
    split: ExpectationSplit = Field(description="Set.")
    kind: CalibrationLabelChangeKind = Field(description="Kind of change.")
    before: CalibrationExpectedResult | None = Field(
        default=None, description="Expected result in the previous run."
    )
    after: CalibrationExpectedResult | None = Field(
        default=None, description="Expected result in this run."
    )


class CalibrationLabelChangesResponse(ResponseModel):
    """Calibration label changes response."""

    run_id: uuid.UUID = Field(description="Calibration run id.")
    previous_run_id: uuid.UUID | None = Field(
        default=None,
        description="Run the snapshot is compared with, None for the first run.",
    )
    changes: list[CalibrationLabelChangeResponse] = Field(
        description="Changed expected results in expectation id order."
    )


class EvaluatorCalibrationRunResponse(ResponseModel):
    """Evaluator calibration run response."""

    jobs: list[JobResponse] = Field(
        description="Jobs created to score the set's unscored expected sessions."
    )
    in_flight_jobs: list[JobResponse] = Field(
        description=(
            "Earlier jobs still scoring expected sessions of the set with the "
            "version, whose sessions this run skipped."
        )
    )
    run: CalibrationRunResponse | None = Field(
        default=None,
        description=(
            "Calibration run holding the snapshot of expected results the "
            "scores are read against, None from servers without runs."
        ),
    )


class EvaluatorCalibrationLabelCount(ResponseModel):
    """Evaluator calibration label count."""

    expected: str = Field(description="Expected label.")
    returned: str = Field(description="Label the evaluation returned.")
    count: int = Field(description="Expectations with this pair of labels.")


class EvaluatorCalibrationLabelMetric(ResponseModel):
    """Evaluator calibration label metric."""

    label: str = Field(description="Label.")
    expected: int = Field(description="Expectations expecting this label.")
    returned: int = Field(description="Evaluations returning this label.")
    matches: int = Field(description="Expectations and evaluations with this label.")
    precision: float | None = Field(
        default=None, description="Share of returned labels that were expected."
    )
    recall: float | None = Field(
        default=None, description="Share of expected labels that were returned."
    )
    f1: float | None = Field(
        default=None, description="Harmonic mean of precision and recall."
    )


class EvaluatorCalibrationSummary(ResponseModel):
    """Evaluator calibration summary."""

    labeled: int = Field(description="Confirmed expectations.")
    proposed: int = Field(description="Expectations awaiting confirmation.")
    scored: int = Field(
        description="Confirmed expectations the version has an evaluation for."
    )
    compared: int = Field(
        description="Scored expectations sharing a channel with their evaluation."
    )
    incomparable: int = Field(
        description="Scored expectations sharing no channel with their evaluation."
    )
    matches: int = Field(
        description="Compared expectations the evaluation agrees with."
    )
    agreement: float | None = Field(
        default=None, description="Share of compared expectations that match."
    )
    agreement_low: float | None = Field(
        default=None, description="Lower bound of the 95% Wilson interval of agreement."
    )
    agreement_high: float | None = Field(
        default=None, description="Upper bound of the 95% Wilson interval of agreement."
    )
    coverage: float | None = Field(
        default=None, description="Share of labeled expectations that were scored."
    )
    true_pass: int = Field(description="Expectations of a pass the evaluation passed.")
    false_pass: int = Field(description="Expectations of a fail the evaluation passed.")
    true_fail: int = Field(description="Expectations of a fail the evaluation failed.")
    false_fail: int = Field(description="Expectations of a pass the evaluation failed.")
    pass_recall: float | None = Field(
        default=None, description="Share of expected passes the evaluation passed."
    )
    failure_recall: float | None = Field(
        default=None, description="Share of expected fails the evaluation failed."
    )
    pass_precision: float | None = Field(
        default=None, description="Share of returned passes that were expected."
    )
    failure_precision: float | None = Field(
        default=None, description="Share of returned fails that were expected."
    )
    pass_f1: float | None = Field(
        default=None, description="Harmonic mean of pass precision and recall."
    )
    failure_f1: float | None = Field(
        default=None, description="Harmonic mean of failure precision and recall."
    )
    verdict_balanced_accuracy: float | None = Field(
        default=None, description="Mean of pass and failure recall."
    )
    verdict_macro_f1: float | None = Field(
        default=None, description="Mean of pass and failure F1."
    )
    verdict_kappa: float | None = Field(
        default=None, description="Cohen's kappa of expected and returned verdicts."
    )
    verdict_mcc: float | None = Field(
        default=None,
        description="Matthews correlation of expected and returned verdicts.",
    )
    score_compared: int = Field(description="Expectations compared on a score.")
    score_within_tolerance: int = Field(
        description="Score comparisons within the expected tolerance."
    )
    score_exact: int = Field(
        description="Score comparisons returning the expected score."
    )
    score_mean_absolute_difference: float | None = Field(
        default=None,
        description="Mean distance between expected and returned scores.",
    )
    score_mean_difference: float | None = Field(
        default=None,
        description="Mean of returned minus expected scores.",
    )
    score_root_mean_squared_difference: float | None = Field(
        default=None,
        description="Root of the mean squared distance between scores.",
    )
    score_median_absolute_difference: float | None = Field(
        default=None,
        description="Median distance between expected and returned scores.",
    )
    score_max_absolute_difference: float | None = Field(
        default=None,
        description="Largest distance between expected and returned scores.",
    )
    score_correlation: float | None = Field(
        default=None,
        description="Pearson correlation of expected and returned scores.",
    )
    score_rank_correlation: float | None = Field(
        default=None,
        description="Spearman correlation of expected and returned scores.",
    )
    score_r_squared: float | None = Field(
        default=None,
        description="Share of expected score variance the returned scores explain.",
    )
    label_macro_precision: float | None = Field(
        default=None, description="Mean precision over labels."
    )
    label_macro_recall: float | None = Field(
        default=None, description="Mean recall over labels."
    )
    label_macro_f1: float | None = Field(
        default=None, description="Mean F1 over labels."
    )
    label_kappa: float | None = Field(
        default=None, description="Cohen's kappa of expected and returned labels."
    )
    label_counts: list[EvaluatorCalibrationLabelCount] = Field(
        description="Expectations compared on a label, by expected and returned label."
    )
    label_metrics: list[EvaluatorCalibrationLabelMetric] = Field(
        description="Expected, returned, and matching counts per label."
    )


class EvaluatorCalibrationChanges(ResponseModel):
    """Evaluator calibration changes."""

    fixed: int = Field(description="Mismatches of the compared version that match.")
    regressed: int = Field(description="Matches of the compared version that mismatch.")
    still_wrong: int = Field(description="Mismatches of both versions.")
    still_right: int = Field(description="Matches of both versions.")
    newly_scored: int = Field(
        description="Expectations only the calibrated version has an evaluation for."
    )


class EvaluatorCalibrationRootCauseRef(ResponseModel):
    """Root cause a disagreement is assigned to."""

    id: uuid.UUID = Field(description="Root cause id.")
    title: str = Field(description="Title.")


class EvaluatorCalibrationRootCauseSummary(ResponseModel):
    """Disagreements of one set grouped under one root cause."""

    id: uuid.UUID = Field(description="Root cause id.")
    title: str = Field(description="Title.")
    disagreements: int = Field(description="Disagreements assigned to it now.")
    compared_disagreements: int | None = Field(
        default=None,
        description=(
            "Disagreements assigned to it in the compared version's newest run "
            "of the set."
        ),
    )
    fixed: int = Field(
        description="Its disagreements of the compared version that now match."
    )
    regressed: int = Field(
        description="Matches of the compared version that now disagree under it."
    )


class EvaluatorCalibrationSplitSummary(ResponseModel):
    """Evaluator calibration split summary."""

    split: ExpectationSplit = Field(description="Set.")
    summary: EvaluatorCalibrationSummary = Field(
        description="Summary over every confirmed expectation of the set."
    )
    compared_summary: EvaluatorCalibrationSummary | None = Field(
        default=None,
        description="Summary of the compared version over the same expectations.",
    )
    changes: EvaluatorCalibrationChanges | None = Field(
        default=None, description="Agreement changes since the compared version."
    )
    difference: CalibrationDifference | None = Field(
        default=None,
        description=(
            "Agreement compared with the compared version. needs_too_many_labels"
            " means separating the two would take more than 200 more labels."
        ),
    )
    labels_needed: int | None = Field(
        default=None,
        description=(
            "Expectations to add for the agreement intervals of both versions "
            "to separate, when the difference is inconclusive."
        ),
    )
    root_causes: list[EvaluatorCalibrationRootCauseSummary] = Field(
        default_factory=list,
        description="Root causes of the set's disagreements, largest group first.",
    )
    unassigned_disagreements: int = Field(
        default=0, description="Disagreements of the set without a root cause."
    )


class EvaluatorCalibrationVersionSplitSummary(ResponseModel):
    """Evaluator calibration version split summary."""

    split: ExpectationSplit = Field(description="Set.")
    summary: EvaluatorCalibrationSummary = Field(
        description="Summary over every confirmed expectation of the set."
    )


class EvaluatorCalibrationVersionSummary(ResponseModel):
    """Evaluator calibration version summary."""

    version: int = Field(description="Version number.")
    splits: list[EvaluatorCalibrationVersionSplitSummary] = Field(
        description="Summary of each set in the order train, validation, test."
    )


class EvaluatorCalibrationRow(ResponseModel):
    """Evaluator calibration row."""

    expectation: EvaluatorExpectationResponse = Field(description="Expectation.")
    evaluation: EvaluationResponse | None = Field(
        default=None,
        description="Newest evaluation of the version for the session and name.",
    )
    agreement: ExpectationAgreement | None = Field(
        default=None, description="Agreement of the evaluation with the expectation."
    )
    compared_evaluation: EvaluationResponse | None = Field(
        default=None,
        description=(
            "Newest evaluation of the compared version for the session and name."
        ),
    )
    compared_agreement: ExpectationAgreement | None = Field(
        default=None,
        description="Agreement of the compared evaluation with the expectation.",
    )
    change: ExpectationChange | None = Field(
        default=None, description="Change of the agreement since the compared version."
    )
    root_cause: EvaluatorCalibrationRootCauseRef | None = Field(
        default=None,
        description="Root cause of the disagreement in the version's run of the set.",
    )
    compared_root_cause: EvaluatorCalibrationRootCauseRef | None = Field(
        default=None,
        description=(
            "Root cause of the disagreement in the compared version's run of the set."
        ),
    )


class EvaluatorCalibrationResponse(ResponseModel):
    """Evaluator calibration response."""

    version: int = Field(description="Calibrated version number.")
    compared_version: int | None = Field(
        default=None, description="Version number compared against."
    )
    split: ExpectationSplit | None = Field(
        default=None, description="Set the rows are limited to."
    )
    names: list[str] = Field(
        description="Every evaluation name the evaluator has an expectation for."
    )
    splits: list[EvaluatorCalibrationSplitSummary] = Field(
        description="Summary of each set in the order train, validation, test."
    )
    versions: list[EvaluatorCalibrationVersionSummary] = Field(
        description="Summary of every version of the evaluator, oldest first."
    )
    rows: list[EvaluatorCalibrationRow] = Field(
        description="Confirmed expectations, regressions and mismatches first."
    )
    truncated: bool = Field(description="Whether rows were left out.")
