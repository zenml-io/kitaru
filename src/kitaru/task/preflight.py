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
"""Read-only import preflight worker."""

import math
import uuid
from pathlib import Path
from typing import Protocol, runtime_checkable

from kitaru.api_models.v1.import_preflight import (
    CredentialCheck,
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.api_models.v1.task import ImportPreflightTaskDetails, ScriptPluginSpec
from kitaru.client.api_client import KitaruAPIClient
from kitaru.task.plugins import load_plugin_entrypoint, load_source_ref
from kitaru.task.preflight_windows import requested_windows
from kitaru.task.task_io import get_required_env, write_task_result


@runtime_checkable
class EstimatingImporter(Protocol):
    """Optional provider sampling hook."""

    async def estimate(
        self, query: ImportQuery, budget: ImportPreflightBudget
    ) -> ImportPreflightResult:
        """Check access and estimate the requested selection."""
        ...


async def run(client: KitaruAPIClient, task_id: str) -> None:
    """Run an importer estimate without writing sessions.

    Args:
        client: Task API client.
        task_id: Preflight task identifier.

    Raises:
        ValueError: Task does not describe a preflight.
    """
    details = (await client.tasks.get_spec(uuid.UUID(task_id))).details
    if not isinstance(details, ImportPreflightTaskDetails):
        raise ValueError("Expected an import preflight task")
    plugin = details.plugin
    if isinstance(plugin, ScriptPluginSpec):
        entrypoint = load_plugin_entrypoint(
            Path(get_required_env("KITARU_TASK_PLUGIN_PATH")),
            plugin.entrypoint,
            "Importer",
        )
    else:
        entrypoint = load_source_ref(plugin.entrypoint, "Importer")
    if isinstance(entrypoint, EstimatingImporter):
        token = requested_windows.set(tuple(details.windows))
        try:
            result = ImportPreflightResult.model_validate(
                await entrypoint.estimate(details.query, details.budget)
            )
        finally:
            requested_windows.reset(token)
    else:
        result = ImportPreflightResult(
            supported=False,
            access_check=CredentialCheck(
                status=CredentialStatus.UNKNOWN,
                message="This importer version does not support preflight.",
            ),
        )
    result = result.model_copy(
        update={
            "max_seconds": details.budget.max_seconds,
            "session_cap": details.budget.session_cap,
            "analyzer_session_cap": details.analyzer_session_cap,
        }
    )
    write_task_result(result)


def format_duration(seconds: float) -> str:
    """Return a rounded-up duration in seconds, minutes, or hours.

    Args:
        seconds: Duration in seconds.

    Returns:
        Text such as "45 seconds", "12 minutes" or "3 hours".
    """
    if seconds < 120:
        return f"{math.ceil(seconds)} seconds"
    if seconds < 7200:
        return f"{math.ceil(seconds / 60)} minutes"
    return f"{math.ceil(seconds / 3600)} hours"
