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
"""Read-only importer probes and compatibility with older plugins."""

import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.api_models.v1.task import ImportPreflightTaskDetails, PackagePluginSpec
from kitaru.task import preflight
from kitaru.task.preflight_windows import requested_windows


@pytest.mark.parametrize("supported", [True, False])
async def test_probe_never_runs_fetch_or_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, supported: bool
) -> None:
    output = tmp_path / "result.json"
    monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(output))
    details = ImportPreflightTaskDetails(
        plugin=PackagePluginSpec(
            entrypoint="provider:importer", requirement="provider==1"
        ),
        query=ImportQuery(trace_ids=["trace"]),
        budget=ImportPreflightBudget(max_seconds=1200),
        params={},
        provider="provider",
        windows=[3600],
        analyzer_session_cap=1000,
    )
    client = MagicMock()
    client.tasks.get_spec = AsyncMock(return_value=SimpleNamespace(details=details))
    plugin = SimpleNamespace(fetch=AsyncMock(), parse=MagicMock())
    seen_windows: list[tuple[int, ...]] = []

    async def estimate(*_: object) -> dict[str, object]:
        seen_windows.append(requested_windows.get())
        return {"supported": True, "access_check": {"status": "forbidden"}}

    if supported:
        plugin.estimate = AsyncMock(side_effect=estimate)
    monkeypatch.setattr(preflight, "load_source_ref", lambda *_: plugin)
    await preflight.run(client, str(uuid.uuid4()))
    result = ImportPreflightResult.model_validate_json(output.read_text())
    assert result.supported == supported
    assert result.max_seconds == 1200
    assert (result.session_cap, result.analyzer_session_cap) == (None, 1000)
    assert seen_windows == ([(3600,)] if supported else [])
    assert requested_windows.get() == ()
    assert result.access_check.status == ("forbidden" if supported else "unknown")
    if supported:
        plugin.estimate.assert_awaited_once_with(details.query, details.budget)
    plugin.fetch.assert_not_called()
    plugin.parse.assert_not_called()


@pytest.mark.parametrize(
    ("seconds", "text"),
    [
        (0.2, "1 seconds"),
        (45, "45 seconds"),
        (119.5, "120 seconds"),
        (121, "3 minutes"),
    ],
)
def test_durations_round_up(seconds: float, text: str) -> None:
    assert preflight.format_duration(seconds) == text
