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

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit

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


# Per answer or per cause, so with few labels each they name the wrong ones.
_MISTAKE_SUMMARIES = frozenset({"label_counts", "label_metrics", "root_causes"})


def withhold_validation_mistakes(
    calibration: dict[str, Any], split: ExpectationSplit
) -> dict[str, Any]:
    """Leave out which validation labels a version got wrong, keeping the counts.

    Args:
        calibration: Dumped calibration with its rows.
        split: The set the rows cover.

    Returns:
        The calibration. Validation summaries come without what they say per
        answer or root cause. Validation rows are only those without a result,
        without what the compared version returned.
    """
    held_out = split is ExpectationSplit.VALIDATION
    item = {
        key: value
        if key == "rows"
        else _drop_mistake_summaries({key: value}, held_out)[key]
        for key, value in calibration.items()
    }
    if not held_out:
        return item
    return item | {
        "rows": [
            {
                key: None if key.startswith("compared_") else value
                for key, value in row.items()
            }
            for row in calibration["rows"]
            if row.get("agreement") is None
        ],
        "validation_mistakes_withheld": VALIDATION_MISTAKES_IN_UI_ONLY,
    }


def _drop_mistake_summaries(value: Any, held_out: bool) -> Any:
    """Empty the mistake summaries of every validation entry in a dumped value."""
    if isinstance(value, list):
        return [_drop_mistake_summaries(item, held_out) for item in value]
    if not isinstance(value, dict):
        return value
    if "split" in value:
        held_out = value["split"] == ExpectationSplit.VALIDATION.value
    return {
        key: []
        if held_out and key in _MISTAKE_SUMMARIES
        else _drop_mistake_summaries(item, held_out)
        for key, item in value.items()
    }
