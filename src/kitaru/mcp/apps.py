#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""MCP Apps views served by the Kitaru MCP server."""

import base64
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import cache
from importlib.resources import files
from typing import Any

from mcp.server.apps import Apps, ResourceCsp, Visibility

from kitaru.mcp.calibration_page import load_calibration_page_html

FAILURE_MATRIX_URI = "ui://kitaru/failure-matrix.html"
SESSION_VIEWER_URI = "ui://kitaru/session-viewer.html"
EXPERIMENT_VIEW_URI = "ui://kitaru/experiment-view.html"
CALIBRATION_VIEW_URI = "ui://kitaru/calibration-view.html"
CALIBRATION_WINDOW_URI = "ui://kitaru/calibration-window.html"


def _get_logo_data_uri() -> str:
    logo = (files("kitaru.mcp") / "ui" / "kitaru-logo.svg").read_bytes()
    return f"data:image/svg+xml;base64,{base64.b64encode(logo).decode()}"


@cache
def load_failure_matrix_html() -> str:
    """Read the failure matrix view with the Kitaru wordmark inlined."""
    return (
        (files("kitaru.mcp") / "ui" / "failure_matrix.html")
        .read_text(encoding="utf-8")
        .replace("{{KITARU_LOGO}}", _get_logo_data_uri())
    )


@cache
def load_session_viewer_html() -> str:
    """Read the session viewer loader page with the viewer runtime inlined."""
    ui = files("kitaru.mcp") / "ui"
    runtime = (ui / "kitaru-viewer.js").read_text(encoding="utf-8")
    return (
        (ui / "session_viewer.html")
        .read_text(encoding="utf-8")
        .replace("{{KITARU_LOGO}}", _get_logo_data_uri())
        .replace("/*{{KITARU_VIEWER_RUNTIME}}*/", runtime)
    )


@cache
def load_experiment_view_html() -> str:
    """Read the experiment view page."""
    return (files("kitaru.mcp") / "ui" / "experiment_view.html").read_text(
        encoding="utf-8"
    )


@cache
def load_calibration_view_html() -> str:
    """Read the evaluator calibration workbench page."""
    return (files("kitaru.mcp") / "ui" / "calibration_view.html").read_text(
        encoding="utf-8"
    )


@dataclass(frozen=True, slots=True)
class ViewSpec:
    """One MCP Apps view this server serves.

    Attributes:
        uri: The `ui://` resource address tools link to.
        name: Resource name.
        title: Title a host shows for the view.
        description: What the view shows.
        load: Returns the view's complete HTML. Scripts, styles, and images
            are inline; the page fetches nothing beyond what `csp` allows.
        csp: Origins the view loads from, declared as the resource's
            `_meta.ui.csp`. `None` keeps the host's default policy.
    """

    uri: str
    name: str
    title: str
    description: str
    load: Callable[[], str]
    csp: ResourceCsp | None = None


# Every view inlines its scripts and styles, which the default MCP Apps content
# security policy allows. The experiment view also declares the Google Fonts
# origin for the kit's brand fonts; without it the kit's fallback faces apply.
# The session viewer mounts custom viewers it reads through a tool call, so they
# run under the same policy: inline code only, no network.
_VIEW_SPECS = (
    ViewSpec(
        FAILURE_MATRIX_URI,
        "failure_matrix_view",
        "Transition failure matrix",
        "Heatmap of where sessions first go wrong.",
        load_failure_matrix_html,
    ),
    ViewSpec(
        SESSION_VIEWER_URI,
        "session_viewer_view",
        "Session viewer",
        "Shows one session in a built-in or custom trace viewer and saves the "
        "reviewer's notes and answers to Kitaru.",
        load_session_viewer_html,
    ),
    ViewSpec(
        EXPERIMENT_VIEW_URI,
        "experiment_view",
        "Experiment view",
        "Shows an experiment run's evaluation aggregates and replays, alone or "
        "compared with another run.",
        load_experiment_view_html,
        ResourceCsp(resource_domains=["https://fonts.gstatic.com"]),
    ),
    ViewSpec(
        CALIBRATION_VIEW_URI,
        "calibration_view",
        "Evaluator calibration workbench",
        "Interactive workbench to inspect evaluator calibration, review and "
        "confirm human labels, examine disagreements, and decide on draft "
        "versions.",
        load_calibration_view_html,
        ResourceCsp(resource_domains=["https://fonts.gstatic.com"]),
    ),
    ViewSpec(
        CALIBRATION_WINDOW_URI,
        "calibration_window_view",
        "Evaluator calibration",
        "The dashboard's evaluator page and calibration steps: label sessions, read "
        "disagreements, and decide on versions.",
        load_calibration_page_html,
    ),
)
_VIEWS = {view.uri: view for view in _VIEW_SPECS}


def list_views() -> tuple[ViewSpec, ...]:
    """Return every MCP Apps view this server serves.

    A host that serves Kitaru's tools registers each of these as a resource,
    so a view added here reaches it without the host naming the view.
    """
    return _VIEW_SPECS


def ui_meta(
    resource_uri: str, visibility: Sequence[Visibility] | None = None
) -> dict[str, Any]:
    """Build the `_meta` that links a tool to a view registered on this server.

    Raises:
        ValueError: No view is registered under `resource_uri`.
    """
    if resource_uri not in _VIEWS:
        raise ValueError(f"No MCP Apps view is registered at {resource_uri!r}")
    ui: dict[str, Any] = {"resourceUri": resource_uri}
    if visibility is not None:
        ui["visibility"] = list(visibility)
    return {"ui": ui}


def is_model_visible(meta: Mapping[str, Any] | None) -> bool:
    """Return whether hosts show a tool with this `_meta` to the model.

    A tool with no `ui.visibility` is visible to both the model and views.
    """
    visibility = ((meta or {}).get("ui") or {}).get("visibility")
    return visibility is None or "model" in visibility


def build_apps_extension() -> Apps:
    """Build the MCP Apps extension carrying every Kitaru view resource."""
    apps = Apps()
    for view in list_views():
        apps.add_html_resource(
            view.uri,
            view.load(),
            name=view.name,
            title=view.title,
            description=view.description,
            csp=view.csp,
        )
    return apps
