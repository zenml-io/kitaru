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
"""Plain-text rendering of an import preflight result."""

import math

from kitaru.api_models.v1.import_preflight import (
    CountStatus,
    CredentialStatus,
    ImportPreflightResponse,
    ImportPreflightResult,
    WindowEstimate,
)
from kitaru.task.preflight import format_duration

__all__ = ["render_preflight"]

_ACCESS = {
    CredentialStatus.OK: "ok, the connection can read traces",
    CredentialStatus.INVALID_CREDENTIALS: (
        "invalid credentials, the provider rejected the connection's keys"
    ),
    CredentialStatus.FORBIDDEN: "forbidden, the keys cannot read this project",
    CredentialStatus.UNREACHABLE: "unreachable, check the connection's host",
    CredentialStatus.RATE_LIMITED: "rate limited, try again after the wait",
    CredentialStatus.ERROR: "error, the provider failed to answer",
    CredentialStatus.UNKNOWN: "unknown",
}
_COUNTS = {
    CountStatus.RATE_LIMITED: "the provider rate-limited its counts, retry later",
    CountStatus.FAILED: "the provider could not count the range",
    CountStatus.UNSUPPORTED: "the provider offers no counts",
}


def render_preflight(check: ImportPreflightResponse) -> str:
    """Render a preflight as labeled lines for a terminal.

    Args:
        check: Preflight with its result, or its error when it failed.

    Returns:
        Text to print.
    """
    lines = [f"Preflight {check.id}: {check.status.value}"]
    if check.result is None:
        if check.error:
            lines.append(f"  Error        {check.error}")
        return "\n".join(lines)
    result = check.result
    capped = check.budget.session_cap is not None
    lines.extend(_render_result(result, capped=capped))
    note = None if capped else _get_cap_note(result)
    if note is not None:
        lines.append("")
        lines.append(note)
    if result.access_check.status == CredentialStatus.OK:
        lines.append("")
        lines.append(
            "Run the same command without --preflight to import"
            + (", or use the suggested window." if result.suggestion else ".")
        )
    return "\n".join(lines)


def _get_cap_note(result: ImportPreflightResult) -> str | None:
    """Return a hint to cap the import when a window exceeds the analyzer cap."""
    cap = result.analyzer_session_cap
    if cap is None or not any(
        window.sessions is not None and window.sessions > cap
        for window in result.windows
    ):
        return None
    return (
        f"Insights read the newest {cap:,} sessions. "
        f"Pass --max-sessions {cap} to import only those."
    )


def _render_result(result: ImportPreflightResult, *, capped: bool) -> list[str]:
    """Render the access check, window estimates, and suggestion."""
    access = result.access_check
    if not result.supported:
        return [f"  Access       {access.message or 'preflight is not supported'}"]
    lines = [f"  Access       {_ACCESS[access.status]}"]
    if access.message:
        lines.append(f"               {access.message}")
    if result.rate_limited_until is not None:
        lines.append(
            "  Rate limit   retry after "
            f"{result.rate_limited_until.isoformat(timespec='seconds')}"
        )
    if result.count_status in _COUNTS:
        lines.append(f"  Counts       {_COUNTS[result.count_status]}")
    for window in result.windows:
        text = _render_window(window, capped=capped)
        # A marked window without a suggestion only means the import fits.
        if window.suggested and result.suggestion is not None:
            text += " (suggested)"
        lines.append(f"  Window       {text}")
    if capped and result.session_cap is not None:
        lines.append(
            f"  Session cap  {result.session_cap:,} newest sessions per import"
        )
    if result.max_seconds is not None:
        lines.append(f"  Time limit   {format_duration(result.max_seconds)} per import")
    suggestion = result.suggestion
    if suggestion is not None:
        window = " ".join(
            part
            for part in (
                f"--since {suggestion.since.isoformat()}" if suggestion.since else "",
                f"--until {suggestion.until.isoformat()}" if suggestion.until else "",
            )
            if part
        )
        lines.append(f"  Suggestion   {window}")
        lines.append(f"               {suggestion.reason}")
    return lines


def _render_window(window: WindowEstimate, *, capped: bool) -> str:
    """Render one window's start, sessions, kept sessions, and import time."""
    since = window.since.isoformat(timespec="seconds")
    if window.sessions is None:
        return f"since {since}: not counted"
    text = f"since {since}: ~{window.sessions:,} sessions"
    if window.traces is not None:
        text += f" from {window.traces:,} traces"
    if (
        capped
        and window.imported_sessions is not None
        and window.imported_sessions < window.sessions
    ):
        text += f", importing the newest {window.imported_sessions:,}"
        if window.imported_since is not None:
            text += f" back to {window.imported_since.isoformat(timespec='minutes')}"
    if window.duration_seconds is not None:
        text += f", about {_format_eta(window.duration_seconds)}"
    return text


def _format_eta(seconds: float) -> str:
    """Return a rounded-up duration in seconds, minutes, or hours."""
    if seconds < 120:
        return f"{math.ceil(seconds)} s"
    if seconds < 7200:
        return f"{math.ceil(seconds / 60)} min"
    return f"{math.ceil(seconds / 3600)} h"
