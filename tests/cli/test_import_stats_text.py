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
"""Human text for a finished import's session counts."""

from tests.cli.output_rendering import render_text

from kitaru.cli.output import CommandResult


def test_import_counts_render_as_lines() -> None:
    result = CommandResult(
        item={
            "operation": "session_import",
            "terminal": True,
            "job": {"id": "job-1", "status": "completed"},
            "stats": {
                "created": 1200,
                "skipped": 3,
                "failed": 0,
                "failures": [],
                "limit_reached": True,
                "incomplete_reason": None,
            },
        },
        event="terminal",
    )

    stdout, _ = render_text("session.import", result, rich=True, columns=140)

    assert "1,200 created" in stdout
    assert "3 skipped (already imported)" in stdout
    assert "Stopped at the session limit" in stdout
    assert "incomplete_reason" not in stdout
