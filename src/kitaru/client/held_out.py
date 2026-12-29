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
"""What calibration results leave out, so new labels stay a fair check."""

from typing import Any

TEST_RESULTS_IN_UI_ONLY = (
    "Test results are only shown in the Kitaru UI, so they stay a fair final check."
)
VALIDATION_MISTAKES_IN_UI_ONLY = (
    "Which validation labels a version got wrong is only shown in the Kitaru UI, so "
    "the validation score stays a fair check. Do not look for them another way. To "
    "improve the evaluator, learn from its train disagreements. When none are left, "
    "find kinds of sessions the train labels do not cover yet and propose labels for "
    "those."
)


def drop_compared_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep only the rows without an agreement.

    Args:
        rows: Dumped calibration rows.

    Returns:
        Rows a version has no result for, which tell no mistake.
    """
    return [row for row in rows if row.get("agreement") is None]
