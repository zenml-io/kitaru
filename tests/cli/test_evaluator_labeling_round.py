#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Tests for the evaluator labeling-round commands."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from conftest import asgi_api_client
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.client.api_client import KitaruAPIClient
from kitaru.server.adapters.rest.dependencies import get_evaluator_service
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.plugin import PluginKind
from kitaru_test_support import FakeBlobRepository, LabelingRoundHarness


@pytest.fixture
async def harness(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[LabelingRoundHarness, None]:
    """Route the CLI to fakes holding the 'accuracy' evaluator."""
    harness = LabelingRoundHarness()
    await harness.setup(train=1, validation=1, test=1)
    app = harness.build_app()
    app.dependency_overrides[get_evaluator_service] = lambda: PluginService(
        kind=PluginKind.EVALUATOR,
        repository=harness.plugins,
        blob_repository=FakeBlobRepository(),
    )

    @asynccontextmanager
    async def open_client() -> AsyncGenerator[KitaruAPIClient, None]:
        async with asgi_api_client(app) as cli_client:
            yield cli_client

    monkeypatch.setattr(invocation_context, "open_asset_client", open_client)
    yield harness


async def _run(args: list[str], capsys: pytest.CaptureFixture[str]) -> Any:
    """Run one command in a worker thread and parse its JSON output."""
    code = await asyncio.to_thread(app_module.main, [*args, "--output", "json"])
    captured = capsys.readouterr()
    output = json.loads(captured.out or captured.err)
    assert code == 0, output
    return output


async def test_labeling_round_commands(
    harness: LabelingRoundHarness, capsys: pytest.CaptureFixture[str]
) -> None:
    """Start, read, stop, list, and mark labeling rounds done."""
    command = ["evaluator", "labeling-round"]
    started = await _run([*command, "start", "accuracy", "--target", "2"], capsys)
    round_id = started["item"]["id"]
    assert started["item"]["target"] == 2

    await harness.propose(1)
    read = await _run([*command, "get", "accuracy", round_id], capsys)
    assert (read["item"]["proposed"], read["item"]["should_stop"]) == (1, False)

    stopped = await _run([*command, "stop", "accuracy", round_id], capsys)
    assert stopped["item"]["stop_reason"] == "stopped_by_user"
    assert stopped["item"]["should_stop"] is True

    second = await _run([*command, "start", "accuracy", "--target", "1"], capsys)
    done = await _run([*command, "done", "accuracy", second["item"]["id"]], capsys)
    assert done["item"]["status"] == "done"

    listed = await _run([*command, "list", "accuracy"], capsys)
    assert [item["id"] for item in listed["items"]] == [
        second["item"]["id"],
        round_id,
    ]
