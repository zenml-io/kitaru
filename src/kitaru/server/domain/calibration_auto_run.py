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
"""Calibration auto run entity, stop rules, start checks, and errors.

An auto run lets an agent write and test new evaluator versions one round
at a time. The agent learns from the train set, the run judges progress
and picks the best version on the validation set, and the test set is
scored once, on the best version, after the run stopped.
"""

import uuid
from datetime import datetime

from pydantic import Field

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunAction,
    CalibrationAutoRunCheck,
    CalibrationAutoRunReason,
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
)
from kitaru.api_models.v1.evaluator_expectation import CalibrationRunStatus
from kitaru.server.domain.base import (
    ConflictError,
    DomainModel,
    NotFoundError,
    ValidationError,
)
from kitaru.server.domain.calibration_status import MIN_CALIBRATION_LABELS
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.plugin import PluginVersion
from kitaru.server.domain.statistics import get_wilson_interval, intervals_overlap

MIN_VALIDATION_LABELS = MIN_CALIBRATION_LABELS
MIN_TRAIN_DISAGREEMENTS = 3
MIN_TEST_LABELS = 1
NO_PROGRESS_ROUNDS = 2


class CalibrationAutoRunNotFound(NotFoundError):
    """Raised when a calibration auto run lookup does not resolve."""

    def __init__(self, auto_run_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            auto_run_id: Id of the missing auto run.
        """
        super().__init__(f"Calibration auto run {auto_run_id} was not found")


class ActiveCalibrationAutoRun(ConflictError):
    """Raised when an evaluator already has a running or paused auto run."""

    def __init__(self, evaluator_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            evaluator_id: Id of the evaluator.
        """
        super().__init__(
            f"Evaluator {evaluator_id} already has a running or paused auto run"
        )


class CalibrationAutoRunChecksFailed(ConflictError):
    """Raised when an auto run is started while a start check fails."""

    def __init__(self, checks: list["CalibrationAutoRunCheckResult"]) -> None:
        """Initialize the error.

        Args:
            checks: Failed start checks.
        """
        reasons = "; ".join(check.message for check in checks)
        super().__init__(f"Auto run cannot start: {reasons}")


class InvalidCalibrationAutoRunState(ConflictError):
    """Raised when an auto run's status does not allow an operation."""

    def __init__(
        self, auto_run_id: uuid.UUID, status: CalibrationAutoRunStatus, action: str
    ) -> None:
        """Initialize the error.

        Args:
            auto_run_id: Id of the auto run.
            status: Stored status of the auto run.
            action: What was attempted, as a verb phrase.
        """
        super().__init__(
            f"Calibration auto run {auto_run_id} is {status.value} and cannot {action}"
        )


class InvalidCalibrationAutoRunVersion(ValidationError):
    """Raised when a reported version is not a new draft of the auto run."""

    def __init__(self, auto_run_id: uuid.UUID, version: int, reason: str) -> None:
        """Initialize the error.

        Args:
            auto_run_id: Id of the auto run.
            version: Reported version number.
            reason: Why the version does not belong to the auto run.
        """
        super().__init__(
            f"Version {version} cannot be a round of calibration auto run "
            f"{auto_run_id}: {reason}"
        )


class CalibrationScore(DomainModel):
    """How a version's results agree with one set's labels."""

    labels: int = 0
    scored: int = 0
    compared: int = 0
    matches: int = 0

    @property
    def disagreements(self) -> int:
        """Labels the version scored differently.

        Returns:
            Compared labels that do not match.
        """
        return self.compared - self.matches

    @property
    def agreement(self) -> float | None:
        """Share of labels the version got right, unscored ones as misses.

        Returns:
            Matches over labels, None without labels.
        """
        return self.matches / self.labels if self.labels else None


class CalibrationAutoRunCheckResult(DomainModel):
    """Result of one start check."""

    check: CalibrationAutoRunCheck
    passed: bool
    required: int
    actual: int
    message: str


class CalibrationAutoRunEstimate(DomainModel):
    """Estimated session scorings of an auto run."""

    max_rounds: int
    scorings_per_round: int
    test_scorings: int

    @property
    def total_scorings(self) -> int:
        """Session scorings if every round runs, plus the final test.

        Returns:
            Total scorings.
        """
        return self.max_rounds * self.scorings_per_round + self.test_scorings


def _build_check(
    check: CalibrationAutoRunCheck, required: int, actual: int, message: str
) -> CalibrationAutoRunCheckResult:
    """Build a check result that passes when the actual count is enough.

    Args:
        check: Checked condition.
        required: Least count the condition needs.
        actual: Count found.
        message: Explanation for people.

    Returns:
        Check result.
    """
    return CalibrationAutoRunCheckResult(
        check=check,
        passed=actual >= required,
        required=required,
        actual=actual,
        message=message,
    )


def check_auto_run_start(
    version: int,
    validation_labels: int,
    test_labels: int,
    start_round: "CalibrationAutoRunRound | None",
    has_active_run: bool,
) -> list[CalibrationAutoRunCheckResult]:
    """Check whether an auto run may start from a version.

    Args:
        version: Start version number.
        validation_labels: Confirmed validation labels of the evaluator.
        test_labels: Confirmed test labels of the evaluator.
        start_round: Start version's results from its newest train and
            validation runs, None unless both completed.
        has_active_run: Whether the evaluator has a running or paused auto
            run.

    Returns:
        Every check, in a fixed order.
    """
    calibrated = 2 if start_round is not None else 0
    disagreements = start_round.train_disagreements if start_round is not None else 0
    # The baseline is judged on its own run's labels, so labels confirmed
    # after that run only count once the start version is calibrated again.
    if start_round is not None:
        validation_labels = min(validation_labels, start_round.validation_labels)
    return [
        _build_check(
            CalibrationAutoRunCheck.START_VERSION_CALIBRATED,
            2,
            calibrated,
            f"v{version} needs finished train and validation calibration runs",
        ),
        _build_check(
            CalibrationAutoRunCheck.VALIDATION_LABELS,
            MIN_VALIDATION_LABELS,
            validation_labels,
            f"needs at least {MIN_VALIDATION_LABELS} confirmed validation "
            f"labels in v{version}'s validation run, has {validation_labels}",
        ),
        _build_check(
            CalibrationAutoRunCheck.TRAIN_DISAGREEMENTS,
            MIN_TRAIN_DISAGREEMENTS,
            disagreements,
            f"needs at least {MIN_TRAIN_DISAGREEMENTS} train disagreements on "
            f"v{version} to learn from, has {disagreements}",
        ),
        _build_check(
            CalibrationAutoRunCheck.TEST_LABELS,
            MIN_TEST_LABELS,
            test_labels,
            "needs confirmed test labels for the final check",
        ),
        CalibrationAutoRunCheckResult(
            check=CalibrationAutoRunCheck.NO_ACTIVE_RUN,
            passed=not has_active_run,
            required=0,
            actual=int(has_active_run),
            message="another auto run of the evaluator is running or paused",
        ),
    ]


class CalibrationAutoRunPreflight(DomainModel):
    """Start checks and cost estimate of an auto run from a version."""

    version: int
    checks: list[CalibrationAutoRunCheckResult]
    estimate: CalibrationAutoRunEstimate

    @property
    def failed_checks(self) -> list[CalibrationAutoRunCheckResult]:
        """Checks that did not pass.

        Returns:
            Failed checks in check order.
        """
        return [check for check in self.checks if not check.passed]


class CalibrationAutoRunRound(DomainModel):
    """Version tested in one round, with its train and validation results."""

    round: int
    version: int
    evaluator_version_id: uuid.UUID
    train_run_id: uuid.UUID | None = None
    validation_run_id: uuid.UUID | None = None
    validation_matches: int
    validation_labels: int
    train_disagreements: int
    created: datetime | None = None

    @property
    def validation_agreement(self) -> float | None:
        """Share of validation labels the version got right.

        Returns:
            Matches over labels, None without labels.
        """
        if not self.validation_labels:
            return None
        return self.validation_matches / self.validation_labels

    def get_validation_agreement_floor(self) -> float:
        """Compute the lower bound of the validation agreement's 95% range.

        Returns:
            Lower Wilson bound, 0 without labels.
        """
        # Rank by the lower bound rather than the agreement, because labels
        # confirmed or removed during a run leave rounds with different
        # label counts, and 1 of 1 right must not beat 18 of 20.
        agreement = self.validation_agreement
        if agreement is None:
            return 0.0
        interval = get_wilson_interval(agreement, self.validation_labels)
        assert interval is not None
        return interval[0]


class CalibrationAutoRunDecision(DomainModel):
    """Instruction for the agent driving an auto run."""

    action: CalibrationAutoRunAction
    reason: CalibrationAutoRunReason | None = None
    round: int
    base_version: int


class CalibrationAutoRun(DomainModel):
    """Hands-free calibration of an evaluator, one new version per round.

    The stored status is running, paused, or stopped. Whether a stopped run
    completed or failed follows from its test calibration run.
    """

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    evaluator_id: uuid.UUID
    start_version: int
    status: CalibrationAutoRunStatus = CalibrationAutoRunStatus.RUNNING
    max_rounds: int
    target_agreement: float | None = None
    connection_id: uuid.UUID | None = None
    best_version: int
    stop_reason: CalibrationAutoRunStopReason | None = None
    test_run_id: uuid.UUID | None = None
    test_error: str | None = None
    rounds: list[CalibrationAutoRunRound] = Field(default_factory=list)
    created: datetime | None = None
    updated: datetime | None = None

    @property
    def rounds_done(self) -> int:
        """New versions tested so far.

        Returns:
            Recorded rounds after the start version.
        """
        return max(len(self.rounds) - 1, 0)

    def get_best_round(self) -> CalibrationAutoRunRound:
        """Pick the round whose validation agreement is surely the highest.

        Returns:
            Best round by the lower bound of its validation agreement's 95%
            range, the one with more matches and then the earliest one on a
            tie.
        """
        return max(
            self.rounds,
            key=lambda item: (
                item.get_validation_agreement_floor(),
                item.validation_matches,
                -item.round,
            ),
        )

    def get_round(self, version: int) -> CalibrationAutoRunRound | None:
        """Find the round that tested a version.

        Args:
            version: Version number.

        Returns:
            Round, None when no round tested the version.
        """
        return next((item for item in self.rounds if item.version == version), None)

    def _raise_state(self, action: str) -> None:
        """Raise the state conflict for an action the status does not allow.

        Args:
            action: What was attempted, as a verb phrase.

        Raises:
            InvalidCalibrationAutoRunState: Always.
        """
        raise InvalidCalibrationAutoRunState(self.id, self.status, action)

    def check_round_version(self, plugin_version: PluginVersion) -> None:
        """Require a version drafted from a tested version and newer than all.

        Args:
            plugin_version: Reported version.

        Raises:
            InvalidCalibrationAutoRunVersion: The version was not drafted
                from a version this run tested, or is older than one.
        """
        tested = {item.version for item in self.rounds}
        if plugin_version.calibrated_from not in tested:
            raise InvalidCalibrationAutoRunVersion(
                self.id,
                plugin_version.version,
                "it was not drafted from a version this run tested",
            )
        if plugin_version.version <= max(tested):
            raise InvalidCalibrationAutoRunVersion(
                self.id,
                plugin_version.version,
                "it is older than a version this run tested",
            )

    def record_round(self, item: CalibrationAutoRunRound) -> None:
        """Record a tested version as the next round.

        Args:
            item: Round to record; its number is assigned here.

        Raises:
            InvalidCalibrationAutoRunState: The run is not running.
        """
        if self.status is not CalibrationAutoRunStatus.RUNNING:
            self._raise_state("record a round")
        item.round = len(self.rounds)
        self.rounds.append(item)
        self.best_version = self.get_best_round().version

    def _find_stop_reason(self) -> CalibrationAutoRunStopReason | None:
        """Apply the stop rules to the recorded rounds.

        Returns:
            First stop rule that fires, None to continue.
        """
        best = self.get_best_round()
        latest = self.rounds[-1]
        agreement = best.validation_agreement
        if (
            self.target_agreement is not None
            and agreement is not None
            and agreement >= self.target_agreement
        ):
            return CalibrationAutoRunStopReason.TARGET_REACHED
        if latest.train_disagreements < MIN_TRAIN_DISAGREEMENTS:
            return CalibrationAutoRunStopReason.OUT_OF_SIGNAL
        if latest.round - best.round >= NO_PROGRESS_ROUNDS:
            return CalibrationAutoRunStopReason.NO_PROGRESS
        if latest.round >= self.max_rounds:
            return CalibrationAutoRunStopReason.BUDGET
        return None

    def decide(self) -> CalibrationAutoRunDecision:
        """Tell the agent what to do next, stopping the run when a rule fires.

        Returns:
            Stop for a paused or stopped run, or when a stop rule fires;
            otherwise continue with the next round from the best version.
        """
        latest = self.rounds[-1].round
        if self.status is CalibrationAutoRunStatus.RUNNING:
            reason = self._find_stop_reason()
            if reason is None:
                return CalibrationAutoRunDecision(
                    action=CalibrationAutoRunAction.CONTINUE,
                    round=latest + 1,
                    base_version=self.best_version,
                )
            self.status = CalibrationAutoRunStatus.STOPPED
            self.stop_reason = reason
        return CalibrationAutoRunDecision(
            action=CalibrationAutoRunAction.STOP,
            reason=CalibrationAutoRunReason.PAUSED
            if self.status is CalibrationAutoRunStatus.PAUSED
            else CalibrationAutoRunReason(self.stop_reason),
            round=latest,
            base_version=self.best_version,
        )

    def wait(self, reason: CalibrationAutoRunReason) -> CalibrationAutoRunDecision:
        """Tell the agent to finish the reported version's calibration first.

        Args:
            reason: Why the reported version cannot be judged yet.

        Returns:
            Wait instruction for the round in progress.
        """
        return CalibrationAutoRunDecision(
            action=CalibrationAutoRunAction.WAIT,
            reason=reason,
            round=self.rounds[-1].round + 1,
            base_version=self.best_version,
        )

    def pause(self) -> None:
        """Pause a running run; pausing a paused run changes nothing.

        Raises:
            InvalidCalibrationAutoRunState: The run stopped.
        """
        if self.status is CalibrationAutoRunStatus.STOPPED:
            self._raise_state("be paused")
        self.status = CalibrationAutoRunStatus.PAUSED

    def resume(self) -> None:
        """Resume a paused run; resuming a running run changes nothing.

        Raises:
            InvalidCalibrationAutoRunState: The run stopped.
        """
        if self.status is CalibrationAutoRunStatus.STOPPED:
            self._raise_state("be resumed")
        self.status = CalibrationAutoRunStatus.RUNNING

    def finish(self) -> None:
        """Stop a running or paused run on a person's request.

        The best version so far becomes the run's result, still to be
        scored on the test set and accepted by a person.

        Finishing a run a person already finished changes nothing.

        Raises:
            InvalidCalibrationAutoRunState: The run stopped on a stop rule.
        """
        if self.stop_reason is CalibrationAutoRunStopReason.FINISHED_BY_USER:
            return
        if self.status is CalibrationAutoRunStatus.STOPPED:
            self._raise_state("be finished")
        self.status = CalibrationAutoRunStatus.STOPPED
        self.stop_reason = CalibrationAutoRunStopReason.FINISHED_BY_USER

    def needs_test_run(self) -> bool:
        """Tell whether the stopped run still needs its final test scoring.

        Returns:
            Whether the run stopped, has no test run yet, and its test
            scoring did not fail to start.
        """
        return (
            self.status is CalibrationAutoRunStatus.STOPPED
            and self.test_run_id is None
            and self.test_error is None
        )

    def update_test_run_id(self, test_run_id: uuid.UUID) -> None:
        """Link the test calibration run of the best version.

        Args:
            test_run_id: Id of the test calibration run.
        """
        assert self.needs_test_run()
        self.test_run_id = test_run_id

    def record_test_error(self, error: str) -> None:
        """Record why the test scoring of the best version could not start.

        Args:
            error: Reason the test calibration failed to start.
        """
        assert self.needs_test_run()
        self.test_error = error

    def check_generalizes(self, test: CalibrationScore) -> bool | None:
        """Tell whether the best version holds up on the test set.

        A run that stopped on its target generalizes when the test agreement
        also reaches the target. Any other run generalizes unless the test
        agreement is clearly lower than the validation agreement: their
        Wilson intervals are apart and test is below.

        Args:
            test: Score of the best version on the test set.

        Returns:
            Generalization flag, None when the test or validation set of the
            best version has no labels.
        """
        test_agreement = test.agreement
        if test_agreement is None:
            return None
        if (
            self.stop_reason is CalibrationAutoRunStopReason.TARGET_REACHED
            and self.target_agreement is not None
        ):
            return test_agreement >= self.target_agreement
        best = self.get_best_round()
        validation_agreement = best.validation_agreement
        if validation_agreement is None:
            return None
        test_interval = get_wilson_interval(test_agreement, test.labels)
        validation_interval = get_wilson_interval(
            validation_agreement, best.validation_labels
        )
        assert test_interval is not None and validation_interval is not None
        clearly_lower = test_agreement < validation_agreement and not (
            intervals_overlap(test_interval, validation_interval)
        )
        return not clearly_lower


class CalibrationAutoRunProgress(DomainModel):
    """Version of the round in progress and how far its runs scored."""

    version: PluginVersion
    labels: int
    scored: int


class CalibrationAutoRunTest(DomainModel):
    """Final test scoring of the best version."""

    run_id: uuid.UUID
    version: int
    status: CalibrationRunStatus
    score: CalibrationScore | None = None


class CalibrationAutoRunReport(DomainModel):
    """Auto run with what people and agents read alongside it."""

    auto_run: CalibrationAutoRun
    versions: dict[int, PluginVersion]
    current: CalibrationAutoRunProgress | None = None
    test: CalibrationAutoRunTest | None = None

    @property
    def status(self) -> CalibrationAutoRunStatus:
        """Status, completed or failed once a stopped run's test scoring ended.

        Returns:
            Stored status, or the outcome of the finished test scoring,
            failed when the test scoring could not start.
        """
        status = self.auto_run.status
        test = self.test
        if status is not CalibrationAutoRunStatus.STOPPED:
            return status
        if test is None:
            if self.auto_run.test_error is not None:
                return CalibrationAutoRunStatus.FAILED
            return status
        if test.status is CalibrationRunStatus.COMPLETED:
            return CalibrationAutoRunStatus.COMPLETED
        if test.status in (CalibrationRunStatus.FAILED, CalibrationRunStatus.CANCELED):
            return CalibrationAutoRunStatus.FAILED
        return status

    @property
    def generalizes(self) -> bool | None:
        """Whether the best version holds up on the test set.

        Returns:
            Generalization flag, None until the test is scored.
        """
        if self.test is None or self.test.score is None:
            return None
        return self.auto_run.check_generalizes(self.test.score)
