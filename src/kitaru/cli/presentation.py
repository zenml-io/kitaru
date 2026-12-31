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
"""Human-only presentation metadata for CLI results."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from kitaru.cli.presentation_formatters import (
    format_analyzer_tasks as _format_analyzer_tasks,
)
from kitaru.cli.presentation_formatters import (
    format_count as _format_count,
)
from kitaru.cli.presentation_formatters import (
    format_evaluation_aggregates as _format_evaluation_aggregates,
)
from kitaru.cli.presentation_formatters import (
    format_evaluator_summary as _format_evaluator_summary,
)
from kitaru.cli.presentation_formatters import (
    format_evaluator_tasks as _format_evaluator_tasks,
)
from kitaru.cli.presentation_formatters import (
    format_progress as _format_progress,
)
from kitaru.cli.presentation_formatters import (
    format_runtime as _format_runtime,
)
from kitaru.cli.presentation_formatters import (
    format_scope as _format_scope,
)
from kitaru.cli.presentation_formatters import (
    format_verdict as _format_verdict,
)
from kitaru.cli.presentation_formatters import (
    format_workers as _format_workers,
)

HumanFormatter = Callable[[Any], str]


@dataclass(frozen=True, slots=True)
class HumanField:
    """One selected field in a human list or detail view."""

    key: str
    label: str
    min_console_width: int = 0
    formatter: HumanFormatter | None = None
    no_wrap: bool = False


@dataclass(frozen=True, slots=True)
class HumanSection:
    """A group of fields in a human detail view."""

    title: str
    fields: tuple[HumanField, ...]


@dataclass(frozen=True, slots=True)
class HumanView:
    """Curated human presentation for one command result."""

    title: str
    fields: tuple[HumanField, ...]
    sections: tuple[HumanSection, ...] = ()
    empty_message: str = "No results found."
    renderer: Literal["default", "doctor", "root", "setup"] = "default"


_ID = HumanField("id", "ID", no_wrap=True)
_CREATED = HumanField("created", "Created", 110)
_UPDATED = HumanField("updated", "Updated")
_NAME = HumanField("name", "Name")
_STATUS = HumanField("status", "Status")
_DESCRIPTION = HumanField("description", "Description")
_METADATA = HumanField("metadata", "Metadata")
_INVESTIGATION_SESSION_FIELDS = (
    HumanField("verdict", "Verdict"),
    HumanField("questions", "Questions", formatter=_format_count),
    HumanField("session_id", "Session"),
    _ID,
)
_ANNOTATION_FIELDS = (
    HumanField("value", "Value"),
    _ID,
)
_INSIGHT_FIELDS = (
    _NAME,
    HumanField("title", "Title"),
    HumanField("data.type", "Type"),
    _ID,
)

_CONNECTION_FIELDS = (
    _NAME,
    HumanField("provider", "Provider"),
    HumanField("default", "Default"),
    _ID,
)
_CONNECTION_SECTIONS = (
    HumanSection("Summary", (_NAME, HumanField("provider", "Provider"), _ID)),
    HumanSection(
        "Values",
        (
            HumanField("env", "Environment"),
            HumanField("secret_keys", "Secret keys"),
            HumanField("default", "Default"),
        ),
    ),
    HumanSection("Timing", (_CREATED, _UPDATED)),
)

_ASSET_FIELDS = (
    _NAME,
    HumanField("latest_version", "Latest"),
    _ID,
    _CREATED,
)
_ASSET_SECTIONS = (
    HumanSection("Summary", (_NAME, _DESCRIPTION, _ID)),
    HumanSection("Versions", (HumanField("latest_version", "Latest version"),)),
    HumanSection("Timing", (_CREATED, _UPDATED)),
    HumanSection("Metadata", (_METADATA,)),
)
_CURRENT_VERSION = HumanField("current_version", "Current")
_EVALUATOR_FIELDS = (_NAME, _CURRENT_VERSION, *_ASSET_FIELDS[1:])
_EVALUATOR_SECTIONS = (
    _ASSET_SECTIONS[0],
    HumanSection(
        "Versions",
        (
            HumanField("current_version", "Current version"),
            HumanField("latest_version", "Latest version"),
        ),
    ),
    *_ASSET_SECTIONS[2:],
)
_VERSION_FIELDS = (
    HumanField("version", "Version"),
    HumanField("display_version", "Display"),
    _ID,
    _CREATED,
)
_VERSION_SECTIONS = (
    HumanSection(
        "Summary",
        (
            HumanField("version", "Version"),
            HumanField("display_version", "Display version"),
            _DESCRIPTION,
            _ID,
        ),
    ),
    HumanSection("Timing", (_CREATED, _UPDATED)),
    HumanSection(
        "Configuration",
        (
            HumanField("run_spec", "Run spec"),
            HumanField("capabilities", "Capabilities"),
            HumanField("source", "Source"),
        ),
    ),
)
_CALIBRATED_FROM = HumanField("calibrated_from", "Calibrated from")
_VERSION_STATE = HumanField("state", "State")
_CHANGE_REQUEST = HumanField("change_request", "Change request")
_DECISION_NOTE = HumanField("decision_note", "Why not used")
_EVALUATOR_VERSION_FIELDS = (
    *_VERSION_FIELDS[:2],
    _VERSION_STATE,
    _CALIBRATED_FROM,
    *_VERSION_FIELDS[2:],
)
_EVALUATOR_VERSION_SECTIONS = (
    HumanSection(
        _VERSION_SECTIONS[0].title,
        (
            *_VERSION_SECTIONS[0].fields[:2],
            _VERSION_STATE,
            _CALIBRATED_FROM,
            _CHANGE_REQUEST,
            _DECISION_NOTE,
            *_VERSION_SECTIONS[0].fields[2:],
        ),
    ),
    *_VERSION_SECTIONS[1:],
)
_JOB_SECTIONS = (
    HumanSection(
        "Summary",
        (
            HumanField("operation", "Operation"),
            HumanField("terminal", "Terminal"),
            HumanField("job.status|run.status|status", "Status"),
            HumanField("job.id|run.id|id", "ID", no_wrap=True),
            HumanField("batch_count", "Batches"),
            HumanField("job_ids", "Job IDs"),
        ),
    ),
    HumanSection(
        "Progress",
        (
            HumanField("run.progress|summary|stats", "Progress"),
            HumanField("job.error|run.error|error", "Error"),
        ),
    ),
    HumanSection(
        "Follow-up tasks",
        (
            HumanField(
                "analyzer_tasks",
                "Analyzers",
                formatter=_format_analyzer_tasks,
            ),
            HumanField(
                "evaluator_summary",
                "Evaluators",
                formatter=_format_evaluator_summary,
            ),
            HumanField(
                "evaluator_tasks",
                "Evaluator tasks",
                formatter=_format_evaluator_tasks,
            ),
        ),
    ),
    HumanSection(
        "Request",
        (
            HumanField("experiment", "Experiment"),
            HumanField("cohort_version", "Cohort version"),
            HumanField("agent|agent_version", "Agent"),
            HumanField("importer", "Importer"),
            HumanField("session_ids", "Sessions"),
            HumanField("evaluators", "Evaluators"),
            HumanField("analyzers", "Analyzers"),
        ),
    ),
)
_REGISTRATION_SECTIONS = (
    HumanSection(
        "Registered",
        (
            HumanField("agent.name|importer.name|evaluator.name", "Name"),
            HumanField(
                "agent.id|importer.id|evaluator.id",
                "Parent ID",
                no_wrap=True,
            ),
            HumanField("version.version", "Version"),
            HumanField("version.display_version", "Display version"),
            HumanField("version.calibrated_from", "Calibrated from"),
            HumanField("version.id", "Version ID", no_wrap=True),
        ),
    ),
    HumanSection("Phases", (HumanField("phases", "Phases"),)),
)


def _build_view(
    title: str,
    fields: tuple[HumanField, ...],
    sections: tuple[HumanSection, ...] = (),
    *,
    empty: str | None = None,
) -> HumanView:
    """Create one view with a command-specific empty message."""
    return HumanView(
        title=title,
        fields=fields,
        sections=sections,
        empty_message=empty or f"No {title.lower()} found.",
    )


_VIEWS: dict[str, HumanView] = {
    "kitaru": HumanView(
        title="Kitaru",
        fields=(),
        renderer="root",
    ),
    "status": HumanView(
        title="Status",
        fields=(),
        sections=(
            HumanSection(
                "Connection",
                (
                    HumanField("server_url", "Server"),
                    HumanField("server_source", "Source"),
                ),
            ),
            HumanSection(
                "Health",
                (
                    HumanField("authentication", "Authentication"),
                    HumanField("compatibility", "Compatibility"),
                    HumanField("dashboard_url", "Dashboard"),
                ),
            ),
            HumanSection(
                "Workers (recent heartbeats)",
                (
                    HumanField("live_worker_count", "Live workers"),
                    HumanField("live_workers", "Scopes", formatter=_format_workers),
                ),
            ),
            HumanSection(
                "Server",
                (
                    HumanField("server.version", "Version"),
                    HumanField("server.auth_scheme", "Authentication scheme"),
                ),
            ),
        ),
    ),
    "info": HumanView(
        title="Runtime information",
        fields=(),
        sections=(
            HumanSection(
                "Local runtime",
                (
                    HumanField("kitaru_version", "Kitaru"),
                    HumanField("python_version", "Python"),
                    HumanField("python_implementation", "Implementation"),
                    HumanField("platform", "Platform"),
                    HumanField("executable", "Executable"),
                ),
            ),
            HumanSection(
                "Server",
                (
                    HumanField("server_url", "URL"),
                    HumanField("server_source", "Source"),
                    HumanField("server.version", "Version"),
                    HumanField("compatibility", "Compatibility"),
                ),
            ),
        ),
    ),
    "doctor": HumanView(
        title="Doctor",
        fields=(),
        renderer="doctor",
    ),
    "setup": HumanView(
        title="Setup",
        fields=(),
        renderer="setup",
    ),
    "agent.list": _build_view("Agents", _ASSET_FIELDS, _ASSET_SECTIONS),
    "agent.get": _build_view("Agent", _ASSET_FIELDS, _ASSET_SECTIONS),
    "agent.register": _build_view("Agent", (), _REGISTRATION_SECTIONS),
    "agent.delete": _build_view(
        "Deleted agent",
        (),
        (
            HumanSection(
                "Summary",
                (
                    _NAME,
                    _ID,
                    HumanField("deleted", "Deleted"),
                    HumanField("soft_deleted", "Soft deleted"),
                ),
            ),
            HumanSection(
                "Retained resources",
                (
                    HumanField("retained_sessions", "Sessions"),
                    HumanField("retained_cohorts", "Cohorts"),
                ),
            ),
        ),
    ),
    "agent.version.list": _build_view(
        "Agent versions", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "agent.version.get": _build_view(
        "Agent version", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "agent.version.register": _build_view("Agent version", (), _REGISTRATION_SECTIONS),
    "agent.version.update": _build_view(
        "Agent version",
        _VERSION_FIELDS,
        (
            HumanSection(
                "Summary",
                (
                    HumanField("version", "Version"),
                    HumanField("display_version", "Display version"),
                    _DESCRIPTION,
                    _ID,
                ),
            ),
            HumanSection("Timing", (_CREATED, _UPDATED)),
            HumanSection(
                "Run spec",
                (
                    HumanField("previous_run_spec", "Previous run spec"),
                    HumanField("run_spec", "Updated run spec"),
                ),
            ),
            HumanSection("Capabilities", (HumanField("capabilities", "Capabilities"),)),
        ),
    ),
    "importer.list": _build_view(
        "Importers",
        (
            _NAME,
            HumanField("provider", "Provider"),
            HumanField("latest_version", "Latest"),
            _ID,
            _CREATED,
        ),
        _ASSET_SECTIONS,
    ),
    "importer.get": _build_view("Importer", _ASSET_FIELDS, _ASSET_SECTIONS),
    "importer.register": _build_view("Importer", (), _REGISTRATION_SECTIONS),
    "importer.update": _build_view("Importer", _ASSET_FIELDS, _ASSET_SECTIONS),
    "importer.version.list": _build_view(
        "Importer versions", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "importer.version.get": _build_view(
        "Importer version", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "importer.version.register": _build_view(
        "Importer version", (), _REGISTRATION_SECTIONS
    ),
    "evaluator.list": _build_view(
        "Evaluators",
        (
            _NAME,
            HumanField("provider", "Provider"),
            _CURRENT_VERSION,
            HumanField("latest_version", "Latest"),
            _ID,
            _CREATED,
        ),
        _EVALUATOR_SECTIONS,
    ),
    "evaluator.get": _build_view("Evaluator", _EVALUATOR_FIELDS, _EVALUATOR_SECTIONS),
    "evaluator.register": _build_view("Evaluator", (), _REGISTRATION_SECTIONS),
    "evaluator.update": _build_view(
        "Evaluator", _EVALUATOR_FIELDS, _EVALUATOR_SECTIONS
    ),
    "evaluator.version.list": _build_view(
        "Evaluator versions", _EVALUATOR_VERSION_FIELDS, _EVALUATOR_VERSION_SECTIONS
    ),
    "evaluator.version.get": _build_view(
        "Evaluator version", _EVALUATOR_VERSION_FIELDS, _EVALUATOR_VERSION_SECTIONS
    ),
    "evaluator.version.register": _build_view(
        "Evaluator version", (), _REGISTRATION_SECTIONS
    ),
    "analyzer.update": _build_view("Analyzer", _ASSET_FIELDS, _ASSET_SECTIONS),
    "cohort.list": _build_view(
        "Cohorts",
        (
            _NAME,
            HumanField("latest_version", "Latest"),
            HumanField("agent_id", "Agent", 120),
            _ID,
            _CREATED,
        ),
        _ASSET_SECTIONS,
    ),
    "cohort.get": _build_view("Cohort", _ASSET_FIELDS, _ASSET_SECTIONS),
    "cohort.create": _build_view("Cohort", _ASSET_FIELDS, _ASSET_SECTIONS),
    "cohort.update": _build_view("Cohort", _ASSET_FIELDS, _ASSET_SECTIONS),
    "connection.list": _build_view(
        "Connections", (*_CONNECTION_FIELDS, _CREATED), _CONNECTION_SECTIONS
    ),
    "connection.get": _build_view(
        "Connection", _CONNECTION_FIELDS, _CONNECTION_SECTIONS
    ),
    "connection.create": _build_view(
        "Connection", _CONNECTION_FIELDS, _CONNECTION_SECTIONS
    ),
    "connection.update": _build_view(
        "Connection", _CONNECTION_FIELDS, _CONNECTION_SECTIONS
    ),
    "connection.set-default": _build_view(
        "Connection", _CONNECTION_FIELDS, _CONNECTION_SECTIONS
    ),
    "cohort.version.list": _build_view(
        "Cohort versions",
        (
            HumanField("version", "Version"),
            HumanField("display_version", "Display"),
            HumanField("session_count", "Sessions"),
            _ID,
            _CREATED,
        ),
        _VERSION_SECTIONS,
    ),
    "cohort.version.get": _build_view(
        "Cohort version", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "cohort.version.create": _build_view(
        "Cohort version", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "cohort.version.update": _build_view(
        "Cohort version", _VERSION_FIELDS, _VERSION_SECTIONS
    ),
    "insight.list": _build_view(
        "Insights",
        (
            _NAME,
            HumanField("title", "Title"),
            HumanField("data.type", "Type"),
            HumanField("agent_id", "Agent", 120),
            _ID,
            _CREATED,
        ),
    ),
    "insight.create": _build_view(
        "Insights",
        (
            _NAME,
            HumanField("title", "Title"),
            HumanField("data.type", "Type"),
            _ID,
        ),
    ),
    "insight.get": _build_view("Insight", _INSIGHT_FIELDS),
    "insight.update": _build_view("Insight", _INSIGHT_FIELDS),
    "investigation.list": _build_view(
        "Investigations",
        (
            _STATUS,
            _NAME,
            HumanField("completed_sessions", "Completed"),
            HumanField("total_sessions", "Total"),
            _ID,
            _CREATED,
        ),
    ),
    "investigation.get": _build_view(
        "Investigation",
        (_STATUS, _NAME, _ID),
        (
            HumanSection("Summary", (_STATUS, _NAME, _DESCRIPTION, _ID)),
            HumanSection(
                "Progress",
                (
                    HumanField("completed_sessions", "Completed sessions"),
                    HumanField("total_sessions", "Total sessions"),
                ),
            ),
            HumanSection(
                "Timing",
                (
                    HumanField("started_at", "Started"),
                    HumanField("ended_at", "Ended"),
                    _CREATED,
                    _UPDATED,
                ),
            ),
        ),
    ),
    "investigation.create": _build_view("Investigation", (_STATUS, _NAME, _ID)),
    "investigation.update": _build_view("Investigation", (_STATUS, _NAME, _ID)),
    "investigation.session.list": _build_view(
        "Investigation sessions",
        (
            HumanField("position", "Position"),
            HumanField("verdict", "Verdict"),
            HumanField("questions", "Questions", formatter=_format_count),
            HumanField("session_id", "Session", no_wrap=True),
            _ID,
        ),
    ),
    "investigation.session.verdict": _build_view(
        "Investigation session", _INVESTIGATION_SESSION_FIELDS
    ),
    "annotation.list": _build_view(
        "Annotations",
        (
            HumanField("value", "Value"),
            HumanField("session_id", "Session", 110),
            _ID,
            _CREATED,
        ),
    ),
    "annotation.get": _build_view("Annotation", _ANNOTATION_FIELDS),
    "annotation.create": _build_view("Annotation", _ANNOTATION_FIELDS),
    "annotation.update": _build_view("Annotation", _ANNOTATION_FIELDS),
    "experiment.list": _build_view(
        "Experiments",
        (
            _NAME,
            HumanField("evaluators", "Evaluators", 100, _format_count),
            HumanField("tool_policy", "Tool policy", 150),
            _ID,
            _CREATED,
        ),
        _ASSET_SECTIONS,
    ),
    "experiment.get": _build_view("Experiment", _ASSET_FIELDS, _ASSET_SECTIONS),
    "experiment.create": _build_view("Experiment", _ASSET_FIELDS, _ASSET_SECTIONS),
    "experiment.update": _build_view("Experiment", _ASSET_FIELDS, _ASSET_SECTIONS),
    "experiment.run.list": _build_view(
        "Experiment runs",
        (
            _STATUS,
            HumanField("number", "Run"),
            HumanField("progress", "Progress", 90, _format_progress),
            _ID,
            _CREATED,
        ),
    ),
    "experiment.run.get": _build_view(
        "Experiment run",
        (
            _STATUS,
            HumanField("number", "Run"),
            HumanField("progress", "Progress", 90, _format_progress),
            _ID,
        ),
        (
            HumanSection(
                "Summary",
                (
                    _STATUS,
                    HumanField("number", "Run"),
                    HumanField("progress", "Progress", formatter=_format_progress),
                    _ID,
                ),
            ),
            HumanSection(
                "Timing",
                (
                    HumanField("started_at", "Started"),
                    HumanField("ended_at", "Ended"),
                    _CREATED,
                ),
            ),
            HumanSection(
                "Configuration",
                (
                    HumanField("experiment_id", "Experiment ID"),
                    HumanField("cohort_version_id", "Cohort version ID"),
                    HumanField("agent_version_id", "Agent version ID"),
                    HumanField("baseline_evaluation_mode", "Baseline evaluation mode"),
                ),
            ),
            HumanSection(
                "Evaluation aggregates",
                (
                    HumanField(
                        "evaluation_aggregates",
                        "Summary",
                        formatter=_format_evaluation_aggregates,
                    ),
                ),
            ),
            HumanSection("Error", (HumanField("error", "Error"),)),
        ),
    ),
    "experiment.run.jobs": _build_view(
        "Run jobs",
        (
            _STATUS,
            _ID,
            HumanField("started_at", "Started", 110),
            HumanField("ended_at", "Ended", 150),
            HumanField("error", "Error", 190),
        ),
    ),
    "session.list": _build_view(
        "Sessions",
        (
            _STATUS,
            _NAME,
            _ID,
            HumanField("origin", "Origin", 105),
            HumanField("imported_from", "Imported from", 125),
            HumanField("llm_call_count", "LLM calls", 150),
            HumanField("tool_call_count", "Tool calls", 165),
            HumanField("cost", "Cost", 175),
            _CREATED,
        ),
    ),
    "session.get": _build_view(
        "Session",
        (_STATUS, _NAME, _ID),
        (
            HumanSection(
                "Summary",
                (
                    _STATUS,
                    _NAME,
                    _ID,
                    HumanField("origin", "Origin"),
                    HumanField("external_id", "External ID"),
                ),
            ),
            HumanSection(
                "Timing",
                (
                    HumanField("started_at", "Started"),
                    HumanField("ended_at", "Ended"),
                    _CREATED,
                    _UPDATED,
                ),
            ),
            HumanSection(
                "Agent and source",
                (
                    HumanField("agent_id", "Agent ID"),
                    HumanField("agent_version_id", "Agent version ID"),
                    HumanField("imported_from", "Imported from"),
                    HumanField("framework", "Framework"),
                    HumanField("adapter_version", "Adapter version"),
                ),
            ),
            HumanSection(
                "Usage",
                (
                    HumanField("llm_call_count", "LLM calls"),
                    HumanField("tool_call_count", "Tool calls"),
                    HumanField("tokens", "Tokens"),
                    HumanField("cost", "Cost"),
                ),
            ),
            HumanSection(
                "Payload",
                (
                    HumanField("inputs", "Inputs"),
                    HumanField("outputs", "Outputs"),
                ),
            ),
            HumanSection("Error", (HumanField("error", "Error"),)),
            HumanSection("Metadata", (_METADATA,)),
        ),
    ),
    "session.nodes": _build_view(
        "Session nodes",
        (
            HumanField("index", "#"),
            HumanField("node_type", "Type"),
            _NAME,
            _STATUS,
            HumanField("model|tool_name", "Model / tool", 120),
            HumanField("cost", "Cost", 155),
            _ID,
        ),
    ),
    "evaluation.list": _build_view(
        "Evaluations",
        (
            HumanField("passed", "Verdict", formatter=_format_verdict),
            _NAME,
            HumanField("score|value", "Result"),
            HumanField("evaluator_name", "Evaluator", 110),
            HumanField("session_id", "Session", 145),
            _ID,
            _CREATED,
        ),
    ),
    "evaluation.get": _build_view(
        "Evaluation",
        (
            HumanField("passed", "Verdict", formatter=_format_verdict),
            _NAME,
            HumanField("score|value", "Result"),
            _ID,
        ),
        (
            HumanSection(
                "Result",
                (
                    HumanField("passed", "Verdict", formatter=_format_verdict),
                    _NAME,
                    HumanField("data_type", "Data type"),
                    HumanField("score", "Score"),
                    HumanField("value", "Value"),
                    HumanField("explanation", "Explanation"),
                ),
            ),
            HumanSection(
                "Source",
                (
                    HumanField("session_id", "Session ID"),
                    HumanField("evaluator_name", "Evaluator"),
                    HumanField("evaluator_version", "Evaluator version"),
                    HumanField("evaluator_version_id", "Evaluator version ID"),
                ),
            ),
            HumanSection("Identity and timing", (_ID, _CREATED, _UPDATED)),
        ),
    ),
    "worker.list": _build_view(
        "Workers",
        (
            _STATUS,
            _NAME,
            _ID,
            HumanField("last_seen_at", "Last seen", 105),
            HumanField("scope", "Scope", formatter=_format_scope),
            HumanField("runtime", "Runtime", 160, _format_runtime),
        ),
    ),
    "worker.get": _build_view(
        "Worker",
        (HumanField("live", "Live"), _NAME, _ID),
        (
            HumanSection(
                "Summary",
                (
                    HumanField("live", "Live"),
                    _NAME,
                    _ID,
                    HumanField("last_seen_at", "Last seen"),
                ),
            ),
            HumanSection(
                "Scope", (HumanField("scope", "Claims", formatter=_format_scope),)
            ),
            HumanSection("Runtime", (HumanField("runtime", "Runtime"),)),
            HumanSection("Metadata", (_METADATA,)),
        ),
    ),
    "job.list": _build_view(
        "Jobs",
        (
            _STATUS,
            HumanField("kind", "Kind"),
            _ID,
            HumanField("started_at", "Started", 110),
            HumanField("ended_at", "Ended", 150),
            HumanField("error", "Error", 190),
            _CREATED,
        ),
    ),
    "job.get": _build_view(
        "Job",
        (_STATUS, _ID),
        (
            HumanSection(
                "Summary",
                (
                    _STATUS,
                    _ID,
                    HumanField("cancel_requested_at", "Cancellation requested"),
                ),
            ),
            HumanSection(
                "Timing",
                (
                    HumanField("started_at", "Started"),
                    HumanField("ended_at", "Ended"),
                    _CREATED,
                    _UPDATED,
                ),
            ),
            HumanSection("Error", (HumanField("error", "Error"),)),
            HumanSection("Tasks", (HumanField("tasks", "Tasks"),)),
        ),
    ),
    "job.watch": _build_view("Job", (_STATUS, _ID), _JOB_SECTIONS),
    "job.cancel": _build_view("Job", (_STATUS, _ID), _JOB_SECTIONS),
    "session.import": _build_view("Import", (), _JOB_SECTIONS),
    "session.delete": _build_view(
        "Deleted sessions",
        (),
        (
            HumanSection(
                "Summary",
                (
                    HumanField("deleted_count", "Deleted"),
                    HumanField("deleted_ids", "Session IDs"),
                ),
            ),
        ),
    ),
    "session.evaluate": _build_view("Evaluation job", (), _JOB_SECTIONS),
    "experiment.run.start": _build_view("Experiment run", (), _JOB_SECTIONS),
    "experiment.run.watch": _build_view("Experiment run", (), _JOB_SECTIONS),
    "config.list": _build_view(
        "Configuration",
        (
            HumanField("key", "Key"),
            HumanField("value", "Value"),
            HumanField("source", "Source"),
        ),
    ),
    "schema": _build_view(
        "Commands",
        (
            HumanField("command|name", "Command"),
            HumanField("description", "Description"),
            HumanField("read_only", "Read only", 140),
        ),
    ),
}


def get_human_view(command: str) -> HumanView | None:
    """Return a curated view for a dotted command path."""
    return _VIEWS.get(command)
