"""Tests for the evaluator calibration response mapping."""

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.adapters.rest.mapping.evaluator_expectations import (
    evaluator_calibration_to_response,
)
from kitaru.server.domain.evaluator_expectation import (
    CalibrationSplitSummary,
    CalibrationSummary,
    EvaluatorCalibration,
)


def _summary(matches: int, compared: int) -> CalibrationSummary:
    """Build a summary with its agreement and interval set."""
    return CalibrationSummary(
        labeled=compared,
        scored=compared,
        compared=compared,
        matches=matches,
        agreement=matches / compared,
        agreement_low=0.1,
        agreement_high=0.9,
    )


def test_calibration_response_carries_intervals_and_the_comparison() -> None:
    """Serialize agreement intervals and the comparison with the compared version."""
    calibration = EvaluatorCalibration(
        evaluator_name="accuracy",
        version=2,
        compared_version=1,
        names=["accuracy"],
        splits=[
            CalibrationSplitSummary(
                split=ExpectationSplit.VALIDATION,
                summary=_summary(6, 9),
                compared_summary=_summary(3, 9),
            ),
            CalibrationSplitSummary(
                split=ExpectationSplit.TEST, summary=_summary(3, 9)
            ),
        ],
        versions=[],
        rows=[],
    )

    body = evaluator_calibration_to_response(calibration).model_dump(mode="json")

    validation, test = body["splits"]
    assert validation["summary"]["agreement_low"] == 0.1
    assert validation["summary"]["agreement_high"] == 0.9
    assert validation["compared_summary"]["agreement_low"] == 0.1
    assert validation["difference"] == "inconclusive"
    assert validation["labels_needed"] == 26
    assert test["difference"] is None
    assert test["labels_needed"] is None
