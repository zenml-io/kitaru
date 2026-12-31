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
"""Terminal text for import preflights."""

from typing import Any

from kitaru.api_models.v1.import_preflight import ImportPreflightResponse
from kitaru.cli.preflight_text import render_preflight


def _get_check(
    result: dict[str, Any] | None,
    error: str | None = None,
    budget: dict[str, Any] | None = None,
) -> Any:
    return ImportPreflightResponse.model_validate(
        {
            "created": "2026-12-18T11:52:42Z",
            "updated": "2026-12-18T11:52:44Z",
            "id": "01a288ff-4c91-70a3-b43f-2d4a150eba08",
            "job_id": "01a288ff-4c90-732d-be8a-635b0b589053",
            "status": "completed" if error is None else "failed",
            "importer_version_id": "01a288fa-f927-7692-b090-4cd3ba9b042d",
            "source": {
                "type": "api",
                "query": {"since": "2026-12-18T11:30:19Z", "concurrency": 4},
            },
            "params": {},
            "budget": budget or {},
            "result": result,
            "error": error,
        }
    )


_ESTIMATE: dict[str, Any] = {
    "supported": True,
    "access_check": {"status": "ok"},
    "count_status": "counted",
    "windows": [
        {
            "seconds": 86400,
            "since": "2026-12-17T11:30:19Z",
            "sessions": 800,
            "imported_sessions": 800,
            "imported_since": "2026-12-17T11:30:19Z",
            "traces": 1600,
            "duration_seconds": 300.0,
            "suggested": True,
        },
        {
            "seconds": 2592000,
            "since": "2026-11-18T11:30:19Z",
            "sessions": 30000,
            "imported_sessions": 1000,
            "imported_since": "2026-12-14T08:00:00Z",
            "traces": 60000,
            "duration_seconds": 10000.0,
            "suggested": False,
        },
    ],
    "max_seconds": 1200,
    "session_cap": 1000,
    "analyzer_session_cap": 1000,
    "suggestion": {
        "since": "2026-12-15T11:40:00Z",
        "sessions": 300,
        "reason": "Fits the task time limit.",
    },
}


def test_explicit_cap_lists_kept_sessions_and_suggestion() -> None:
    text = render_preflight(_get_check(_ESTIMATE, budget={"session_cap": 1000}))

    assert "\\n" not in text
    assert "since 2026-12-17T11:30:19+00:00: ~800 sessions from 1,600 traces, " in text
    assert "about 5 minutes (suggested)" in text
    assert (
        "~30,000 sessions from 60,000 traces, importing the newest 1,000 back to "
        "2026-12-14T08:00+00:00, about 3 hours"
    ) in text
    assert ">=" not in text
    assert "1,000 newest sessions per import" in text
    assert "20 minutes per import" in text
    assert "--since 2026-12-15T11:40:00+00:00" in text
    assert "Fits the task time limit." in text
    assert "or use the suggested window" in text
    assert "Insights read" not in text


def test_uncapped_import_notes_the_insights_cap() -> None:
    text = render_preflight(_get_check({**_ESTIMATE, "session_cap": None}))

    assert "~30,000 sessions from 60,000 traces, about 3 hours" in text
    assert "importing the newest" not in text
    assert "newest sessions per import" not in text
    assert (
        "Insights read the newest 1,000 sessions. "
        "Pass --max-sessions 1000 to import only those."
    ) in text


def test_no_window_is_marked_without_a_suggestion() -> None:
    text = render_preflight(_get_check({**_ESTIMATE, "suggestion": None}))

    assert "~800 sessions from 1,600 traces" in text
    assert "suggested" not in text


def test_no_cap_note_when_every_window_fits() -> None:
    estimate = {**_ESTIMATE, "windows": _ESTIMATE["windows"][:1]}

    assert "Insights read" not in render_preflight(_get_check(estimate))


def test_uncounted_windows_say_why() -> None:
    text = render_preflight(
        _get_check(
            {
                "supported": True,
                "access_check": {"status": "ok"},
                "count_status": "rate_limited",
                "rate_limited_until": "2026-12-18T11:53:44Z",
                "windows": [
                    {
                        "seconds": 86400,
                        "since": "2026-12-17T11:30:19Z",
                        "suggested": False,
                    }
                ],
            }
        )
    )

    assert "retry after 2026-12-18T11:53:44+00:00" in text
    assert "rate-limited its counts" in text
    assert "since 2026-12-17T11:30:19+00:00: not counted" in text


def test_rejected_keys_show_only_access() -> None:
    text = render_preflight(
        _get_check(
            {
                "supported": True,
                "access_check": {"status": "invalid_credentials"},
            }
        )
    )

    assert "invalid credentials" in text
    assert "Run the same command" not in text


def test_failed_check_shows_its_error() -> None:
    text = render_preflight(_get_check(None, error="Importer crashed."))

    assert "failed" in text
    assert "Importer crashed." in text
