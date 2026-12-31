#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""The dashboard's calibration page as a chat app shows it, and what it may request."""

import re
from functools import cache
from importlib.resources import files

_EVALUATOR = "/api/v1/evaluators/{evaluator_id}"
_VERSION = _EVALUATOR + "/versions/{version}"
_UI_EVALUATOR = "/api/v1/ui/evaluators/{evaluator_id}"

READ_PATHS = (
    "/api/v1/info",
    "/api/v1/agents",
    "/api/v1/agents/{agent_id}",
    "/api/v1/agents/{agent_id}/versions",
    "/api/v1/agent-versions/{agent_version_id}",
    "/api/v1/blobs/{blob_id}",
    "/api/v1/blobs/{blob_id}/content",
    "/api/v1/evaluations",
    "/api/v1/evaluators",
    _EVALUATOR,
    _EVALUATOR + "/calibration-auto-runs",
    _EVALUATOR + "/calibration-runs",
    _EVALUATOR + "/calibration-runs/{run_id}/calibration",
    _EVALUATOR + "/calibration-runs/{run_id}/root-causes",
    _EVALUATOR + "/expectations",
    _EVALUATOR + "/labeling-rounds",
    _EVALUATOR + "/versions",
    _VERSION,
    _VERSION + "/changes",
    "/api/v1/sessions",
    "/api/v1/sessions/{session_id}",
    "/api/v1/sessions/{session_id}/nodes",
    "/api/v1/ui/evaluators/calibration-status",
    _UI_EVALUATOR + "/calibration",
    _UI_EVALUATOR + "/calibration-sessions",
    _UI_EVALUATOR + "/versions/{version}/calibration-status",
    "/api/v1/ui/sessions",
)
"""Paths the page may read."""

WRITE_PATHS = (
    ("POST", _EVALUATOR + "/expectations"),
    ("POST", _EVALUATOR + "/expectations/confirm"),
    ("PATCH", _EVALUATOR + "/expectations/{expectation_id}"),
    ("DELETE", _EVALUATOR + "/expectations/{expectation_id}"),
    ("POST", _EVALUATOR + "/labeling-rounds/{round_id}/stop"),
    ("POST", _EVALUATOR + "/calibration-auto-runs/{auto_run_id}/finish"),
    ("POST", _EVALUATOR + "/calibration-auto-runs/{auto_run_id}/pause"),
    ("POST", _EVALUATOR + "/calibration-auto-runs/{auto_run_id}/resume"),
    ("PATCH", _VERSION),
    ("POST", _VERSION + "/accept"),
    ("POST", _VERSION + "/calibrate"),
    ("POST", _VERSION + "/discard"),
    ("POST", _VERSION + "/reject"),
    ("POST", "/api/v1/evaluations"),
)
"""Methods and paths the page may write with."""

_ALLOWED = {("GET", path) for path in READ_PATHS} | set(WRITE_PATHS)

# How the built page calls the API: `client.GET("/api/v1/...", ...)`.
_PAGE_REQUEST = re.compile(
    r"\.(GET|POST|PUT|PATCH|DELETE)\(\s*[`\"'](/api/[^`\"']+)[`\"']"
)

_MISSING_PAGE = """<!DOCTYPE html>
<html><body style="font-family: sans-serif; padding: 24px">
This Kitaru install does not include the calibration page.
</body></html>
"""


@cache
def _get_patterns() -> tuple[tuple[str, re.Pattern[str]], ...]:
    # An id has no dots or percent signs, so no request can climb to another
    # path.
    return tuple(
        (method, re.compile(re.sub(r"\{\w+\}", "[A-Za-z0-9-]+", path)))
        for method, path in sorted(_ALLOWED)
    )


def is_allowed_request(method: str, path: str) -> bool:
    """Return whether the page may send a request.

    Args:
        method: HTTP method.
        path: Request path, with or without a query string.
    """
    route = path.partition("?")[0]
    return any(
        allowed == method and pattern.fullmatch(route)
        for allowed, pattern in _get_patterns()
    )


def read_calibration_page() -> str | None:
    """Read the page from the bundled Kitaru UI.

    Returns:
        The page's HTML, or None in an install without it, such as a source
        checkout that has not downloaded the UI.
    """
    page = files("kitaru") / "_ui" / "dist" / "mcp" / "calibration.html"
    return page.read_text(encoding="utf-8") if page.is_file() else None


@cache
def load_calibration_page_html() -> str:
    """Read the page, or one that says it is missing."""
    return read_calibration_page() or _MISSING_PAGE


def find_refused_requests(html: str) -> list[str]:
    """List the API requests in a built page that this server would refuse.

    Args:
        html: The built page.

    Raises:
        ValueError: The page has no request at all, so its build no longer
            matches what this looks for.

    Returns:
        Each refused request as a method and a path.
    """
    requests = set(_PAGE_REQUEST.findall(html))
    if not requests:
        raise ValueError("The calibration page has no API request to check.")
    return [f"{method} {path}" for method, path in sorted(requests - _ALLOWED)]
