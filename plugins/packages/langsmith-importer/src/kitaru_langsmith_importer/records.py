#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Identity and parentage helpers for LangSmith run records."""

from typing import Any


class InvalidImport(ValueError):
    """Raised when a LangSmith import payload cannot be parsed."""


def get_trace_id(record: dict[str, Any]) -> str:
    """Return the stable trace identifier for one run."""
    value = record.get("trace_id") or record.get("traceId")
    if value in (None, "") and record.get("is_root") is True:
        value = record.get("id")
    if value in (None, ""):
        raise InvalidImport("A LangSmith run has no trace id")
    return str(value)


def get_run_id(record: dict[str, Any]) -> str:
    """Return the stable run identifier."""
    value = record.get("id") or record.get("run_id")
    if value in (None, ""):
        raise InvalidImport("A LangSmith run has no run id")
    return str(value)


def get_parent_run_id(record: dict[str, Any]) -> str | None:
    """Return the direct parent run identifier from v1 or v2 run payloads."""
    parent = record.get("parent_run_id")
    if parent not in (None, ""):
        return str(parent)
    parents = record.get("parent_run_ids")
    if isinstance(parents, list) and parents and parents[-1] not in (None, ""):
        return str(parents[-1])
    return None


def normalize_identity(value: Any, field: str) -> str | None:
    """Validate and trim a project identity without coercing other types."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidImport(f"{field} must be a string")
    return value.strip() or None


def get_project_identities(records: list[dict[str, Any]]) -> set[str]:
    """Prefer embedded project IDs over names, validating both kinds."""
    project_ids: set[str] = set()
    project_names: set[str] = set()
    for record in records:
        for field in ("session_id", "project_id"):
            if identity := normalize_identity(record.get(field), field):
                project_ids.add(identity)
        for field in ("session_name", "project_name"):
            if identity := normalize_identity(record.get(field), field):
                project_names.add(identity)
    return project_ids or project_names


def get_source_instance(projects: set[str], params: dict[str, Any]) -> str:
    """Resolve explicit identity, its provider alias, then embedded identity."""
    selected = normalize_identity(params.get("source_instance"), "source_instance")
    alias = normalize_identity(params.get("project_name"), "project_name")
    source = selected or alias or next(iter(projects), None)
    if source is None:
        raise InvalidImport(
            "LangSmith export has no project identity; provide source_instance "
            "or project_name in import params, for example "
            '--params \'{"source_instance":"my-project"}\'.'
        )
    return source
