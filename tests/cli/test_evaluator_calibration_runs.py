#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""CLI tests for the calibration run commands."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.session import SessionStatus
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.held_out import TEST_RESULTS_IN_UI_ONLY
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_run_service,
    get_evaluator_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru_test_support import (
    FakeBlobRepository,
    FakeCalibrationRootCauseRepository,
    FakeCalibrationRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
    create_plugin,
    create_session,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)


@pytest.fixture
async def run_ids(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[list[str], None]:
    """Store two train runs of 'judge' with a label edited between, then a test run."""
    blobs = FakeBlobRepository()
    plugins = FakePluginRepository(blob_repository=blobs)
    evaluations = FakeEvaluationRepository(plugins)
    sessions = FakeSessionRepository(evaluations=evaluations)
    expectation_repository = FakeEvaluatorExpectationRepository(sessions, evaluations)
    run_repository = FakeCalibrationRunRepository(expectation_repository, evaluations)
    root_causes = FakeCalibrationRootCauseRepository(run_repository)
    expectations = EvaluatorExpectationService(
        repository=expectation_repository,
        plugin_repository=plugins,
        session_repository=sessions,
        root_cause_repository=root_causes,
    )
    runs = CalibrationRunService(
        repository=run_repository,
        plugin_repository=plugins,
        root_cause_repository=root_causes,
    )
    evaluator = await create_plugin(plugins, ACCOUNT.id, PluginKind.EVALUATOR, "judge")
    await plugins.create_version(
        evaluator.id,
        PackagePluginSource(requirement="judge==1.0.0", entrypoint="judge:run"),
        None,
    )
    session = await create_session(
        sessions, ACCOUNT.id, agent_id=uuid.uuid4(), status=SessionStatus.COMPLETED
    )
    expectation = await expectations.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session.id,
            name="judge",
            passed=True,
            split=ExpectationSplit.TRAIN,
        ),
        ACTOR,
    )
    first = await runs.start_run(evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR)
    await expectations.update_expectation(
        evaluator.id, expectation.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    second = await runs.start_run(
        evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR
    )
    held_out = await create_session(
        sessions, ACCOUNT.id, agent_id=uuid.uuid4(), status=SessionStatus.COMPLETED
    )
    held_out_label = await expectations.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=held_out.id,
            name="judge",
            passed=True,
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    await runs.start_run(evaluator.id, 1, ExpectationSplit.TEST, [], [], ACTOR)
    await expectations.update_expectation(
        evaluator.id, held_out_label.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    test = await runs.start_run(evaluator.id, 1, ExpectationSplit.TEST, [], [], ACTOR)

    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_evaluator_service] = lambda: PluginService(
        kind=PluginKind.EVALUATOR, repository=plugins, blob_repository=blobs
    )
    app.dependency_overrides[get_calibration_run_service] = lambda: runs
    app.dependency_overrides[authorize] = lambda: ACTOR

    @asynccontextmanager
    async def open_client() -> AsyncGenerator[KitaruAPIClient, None]:
        async with asgi_api_client(app) as cli_client:
            yield cli_client

    monkeypatch.setattr(invocation_context, "open_asset_client", open_client)
    yield [str(first.id), str(second.id), str(test.id)]


async def _run(args: list[str], capsys: pytest.CaptureFixture[str]) -> Any:
    """Run one command in a worker thread and parse its JSON output."""
    code = await asyncio.to_thread(app_module.main, [*args, "--output", "json"])
    captured = capsys.readouterr()
    output = json.loads(captured.out or captured.err)
    assert code == 0, output
    return output


async def test_runs_list_get_and_changes(
    run_ids: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """List runs, read the first one frozen, and list the second's changes."""
    first, second, _ = run_ids
    listed = await _run(
        [
            "evaluator",
            "calibration",
            "runs",
            "list",
            "judge",
            "--version",
            "1",
            "--split",
            "train",
        ],
        capsys,
    )
    shown = await _run(
        ["evaluator", "calibration", "runs", "get", "judge", first], capsys
    )
    changes = await _run(
        ["evaluator", "calibration", "runs", "changes", "judge", second], capsys
    )

    assert [item["id"] for item in listed["items"]] == [second, first]
    assert shown["item"]["run"]["status"] == "completed"
    assert shown["item"]["calibration"]["split"] == "train"
    assert [
        row["expectation"]["passed"] for row in shown["item"]["calibration"]["rows"]
    ] == [True]
    assert changes["item"]["previous_run_id"] == first
    assert [item["kind"] for item in changes["item"]["changes"]] == ["changed"]


async def test_test_runs_are_listed_without_results(
    run_ids: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """List a test run without label changes and refuse to read it."""
    test = run_ids[2]
    listed = await _run(["evaluator", "calibration", "runs", "list", "judge"], capsys)
    [listed_test] = [item for item in listed["items"] if item["id"] == test]
    assert listed_test["split"] == "test"
    assert listed_test["label_changes"] is None
    assert all(
        item["label_changes"] is not None
        for item in listed["items"]
        if item["split"] == "train" and item["previous_run_id"] is not None
    )

    for args in (
        ["runs", "get", "judge", test],
        ["runs", "changes", "judge", test],
        ["runs", "list", "judge", "--split", "test"],
    ):
        code = await asyncio.to_thread(
            app_module.main, ["evaluator", "calibration", *args, "--output", "json"]
        )
        captured = capsys.readouterr()
        error = json.loads(captured.out or captured.err)["error"]
        assert code != 0
        assert (error["kind"], error["message"]) == (
            "invalid_arguments",
            TEST_RESULTS_IN_UI_ONLY,
        )
