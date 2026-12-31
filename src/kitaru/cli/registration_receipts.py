#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Parent refresh helpers and receipts for version-creating CLI commands."""

import asyncio
from typing import Any

from kitaru.api_models.v1.evaluator_expectation import EvaluatorExpectationListParams
from kitaru.cli.output import CommandResult

_REFRESH_TIMEOUT_SECONDS = 5.0
_DEFAULT_REFRESH_WARNING = (
    "Registration succeeded, but the parent could not be refreshed. "
    "Parent fields use the earlier snapshot with latest_version advanced "
    "to at least the confirmed version. Do not retry registration; "
    "read the parent to obtain its current state."
)


async def refresh_parent_after_version(
    resource: Any,
    parent: Any,
    version: Any,
    *,
    warning: str = _DEFAULT_REFRESH_WARNING,
    timeout: float | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Refresh a parent after version creation, falling back on read failure."""
    warnings: list[str] = []
    effective_timeout = _REFRESH_TIMEOUT_SECONDS if timeout is None else timeout
    try:
        async with asyncio.timeout(max(0.0, effective_timeout)):
            parent = await resource.get(parent.id)
    except Exception:
        warnings.append(warning)
    parent_data = parent.model_dump(mode="json")
    parent_data["latest_version"] = max(parent.latest_version, version.version)
    return parent_data, warnings


async def build_registration_result(
    kind: str, resource: Any, parent: Any, version: Any, *, blob: Any | None = None
) -> CommandResult:
    """Refresh parent state and build a successful multi-phase receipt."""
    parent_data, warnings = await refresh_parent_after_version(
        resource, parent, version
    )
    phases: dict[str, Any] = {
        "parent": {"completed": True, "id": str(parent.id)},
        "version": {
            "completed": True,
            "id": str(version.id),
            "version": version.version,
        },
    }
    if blob is not None:
        phases["blob"] = {"completed": True, "id": str(blob.id)}
    return CommandResult(
        item={
            kind: parent_data,
            "version": version.model_dump(mode="json"),
            "phases": phases,
        },
        warnings=warnings,
    )


async def suggest_calibrated_from(
    client: Any, evaluator: Any, version: Any
) -> str | None:
    """Return a hint to record calibration provenance on future registrations.

    Args:
        client: Async SDK client.
        evaluator: Evaluator the version was registered under.
        version: Newly created evaluator version.

    Returns:
        The hint when the evaluator already has calibration labels and an
        earlier version exists, otherwise None.
    """
    previous = version.version - 1
    if previous < 1:
        return None
    # Registration already succeeded, so a failed or slow label lookup only
    # drops the hint.
    try:
        async with asyncio.timeout(_REFRESH_TIMEOUT_SECONDS):
            page = await client.evaluators.list_expectations(
                evaluator.id, EvaluatorExpectationListParams(size=1)
            )
    except Exception:
        return None
    if not page.items:
        return None
    return (
        f"v{version.version} does not record which version it was calibrated "
        "from, and versions are immutable. Next time a version comes from "
        "calibrating an earlier one, pass `--calibrated-from N` (for "
        f"v{version.version} that would have been `--calibrated-from "
        f"{previous}`)."
    )
