#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Parent refresh helpers and receipts for version-creating CLI commands."""

import asyncio
from typing import Any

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
