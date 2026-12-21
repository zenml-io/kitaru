#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""CLI auto-calibrate commands over a fake-backed server."""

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
from kitaru_test_support import CalibrationAutoRunHarness, FakeBlobRepository


@pytest.fixture
async def harness(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[CalibrationAutoRunHarness, None]:
    """Route the CLI to fakes holding a calibrated version 1 of 'accuracy'."""
    harness = CalibrationAutoRunHarness()
    await harness.setup()
    await harness.tested_version(None, train_wrong=4, validation_right=10)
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


async def test_auto_calibrate_commands(
    harness: CalibrationAutoRunHarness, capsys: pytest.CaptureFixture[str]
) -> None:
    """Preflight, start, step, pause, resume, read, list, and finish an auto run."""
    command = ["evaluator", "auto-calibrate"]
    preflight = await _run([*command, "preflight", "accuracy"], capsys)
    assert preflight["item"]["ok"] is True
    started = await _run(
        [*command, "start", "accuracy", "--max-rounds", "2", "--target", "0.9"],
        capsys,
    )
    auto_run_id = started["item"]["id"]
    assert started["item"]["target_agreement"] == 0.9

    await harness.tested_version(1, train_wrong=3, validation_right=12)
    step = await _run(
        [*command, "next", "accuracy", auto_run_id, "--version", "2"], capsys
    )
    assert (step["item"]["action"], step["item"]["base_version"]) == ("continue", 2)
    paused = await _run([*command, "pause", "accuracy", auto_run_id], capsys)
    assert paused["item"]["status"] == "paused"
    resumed = await _run([*command, "resume", "accuracy", auto_run_id], capsys)
    assert resumed["item"]["action"] == "continue"
    shown = await _run([*command, "get", "accuracy", auto_run_id], capsys)
    assert shown["item"]["best_version"] == 2
    listed = await _run([*command, "list", "accuracy"], capsys)
    assert [item["id"] for item in listed["items"]] == [auto_run_id]
    finished = await _run([*command, "finish", "accuracy", auto_run_id], capsys)
    assert finished["item"]["stop_reason"] == "finished_by_user"
    # The server scored the test set, but its agreement stays in the UI.
    stopped = await _run([*command, "get", "accuracy", auto_run_id], capsys)
    relisted = await _run([*command, "list", "accuracy"], capsys)
    step = await _run([*command, "next", "accuracy", auto_run_id], capsys)
    for auto_run in (
        finished["item"],
        stopped["item"],
        relisted["items"][0],
        step["item"]["auto_run"],
    ):
        assert auto_run["status"] == "completed"
        assert auto_run["test"]["version"] == 2
        assert (
            auto_run["test"]["matches"],
            auto_run["test"]["labels"],
            auto_run["test"]["agreement"],
        ) == (None, None, None)
        assert auto_run["generalizes"] is None


def test_auto_calibrate_start_checks_the_target_locally(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Refuse a target above 1 before calling the server."""
    code = app_module.main(
        [
            "evaluator",
            "auto-calibrate",
            "start",
            "accuracy",
            "--target",
            "1.5",
            "--output",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert code != 0
    assert "invalid_arguments" in captured.out + captured.err
    assert "target_agreement" in captured.out + captured.err
