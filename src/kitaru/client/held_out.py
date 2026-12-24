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
"""Views of calibration results that leave out the held-out test set."""

from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunResponse

TEST_RESULTS_IN_UI_ONLY = (
    "Test results are only shown in the Kitaru UI, so they stay a fair final check."
)


def withhold_test_results(
    auto_run: CalibrationAutoRunResponse,
) -> CalibrationAutoRunResponse:
    """Copy an auto run without its test agreement and generalization flag.

    Args:
        auto_run: Auto run as the server returned it.

    Returns:
        Copy keeping the test run, version, and status but no matches,
        labels, agreement, or generalizes.
    """
    test = auto_run.test
    return auto_run.model_copy(
        update={
            "test": test.model_copy(
                update={"matches": None, "labels": None, "agreement": None}
            )
            if test is not None
            else None,
            "generalizes": None,
        }
    )
