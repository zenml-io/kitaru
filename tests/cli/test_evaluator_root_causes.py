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
"""CLI tests for calibration root cause commands."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionStatus
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.client.api_client import KitaruAPIClient
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_root_cause_service,
    get_evaluator_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
)
from kitaru.server.application.services.calibration_root_cause_service import (
    CalibrationRootCauseService,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru.server.utils import hash_params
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
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


@pytest.fixture
async def run_ids(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[list[str], None]:
    """Store evaluator 'judge' with a run of v1 that fails one label, and a draft."""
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
    service = CalibrationRootCauseService(
        repository=root_causes,
        run_repository=run_repository,
        plugin_repository=plugins,
    )
    evaluator = await create_plugin(plugins, ACCOUNT.id, PluginKind.EVALUATOR, "judge")
    version = await plugins.create_version(evaluator.id, SOURCE, None)
    await plugins.create_version(
        evaluator.id, SOURCE, None, calibrated_from=1, state=PluginVersionState.DRAFT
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
    result = EvaluationResult(name="judge", score=False)
    await evaluations.create_task_evaluations(
        [
            Evaluation(
                owner_id=ACCOUNT.id,
                evaluator_version_id=version.id,
                session_id=session.id,
                name=result.name,
                data_type=result.data_type,
                score=result.score,
                evaluator_params={},
                params_hash=hash_params({}),
            )
        ],
        None,
    )
    run = await runs.start_run(evaluator.id, 1, ExpectationSplit.TRAIN, [], [], ACTOR)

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
    app.dependency_overrides[get_calibration_root_cause_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: ACTOR
    override_idempotency(app, ACCOUNT)

    @asynccontextmanager
    async def open_client() -> AsyncGenerator[KitaruAPIClient, None]:
        async with asgi_api_client(app) as cli_client:
            yield cli_client

    monkeypatch.setattr(invocation_context, "open_asset_client", open_client)
    yield [str(run.id), str(expectation.id)]


async def _run(args: list[str], capsys: pytest.CaptureFixture[str]) -> Any:
    """Run one command in a worker thread and parse its JSON output."""
    code = await asyncio.to_thread(app_module.main, [*args, "--output", "json"])
    captured = capsys.readouterr()
    output = json.loads(captured.out or captured.err)
    assert code == 0, output
    return output


async def test_assign_list_and_record_a_change(
    run_ids: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Assign a run's disagreement, list root causes, and record a change."""
    run_id, expectation_id = run_ids
    prefix = ["evaluator", "root-cause"]
    assigned = await _run(
        [
            *prefix,
            "assign",
            "judge",
            run_id,
            "--title",
            "Any policy",
            "--expectation",
            expectation_id,
        ],
        capsys,
    )
    root_cause_id = assigned["item"]["root_causes"][0]["id"]
    listed = await _run([*prefix, "list", "judge"], capsys)
    updated = await _run(
        [*prefix, "update", "judge", root_cause_id, "--description", "Why"], capsys
    )
    changed = await _run(
        [*prefix, "set-change", "judge", "2", "--title", "Any policy", "--change", "x"],
        capsys,
    )
    shown = await _run([*prefix, "changes", "judge", "2"], capsys)

    assert assigned["item"]["assignments"] == [
        {"expectation_id": expectation_id, "root_cause_id": root_cause_id}
    ]
    assert [item["id"] for item in listed["items"]] == [root_cause_id]
    assert assigned["item"]["root_causes"][0]["source"] == "human"
    assert updated["item"]["description"] == "Why"
    assert changed["item"]["changes"][0]["change"] == "x"
    assert shown["item"] == changed["item"]


async def test_create_and_assign_record_the_source(
    run_ids: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Store the source given with --source, human when omitted."""
    run_id, expectation_id = run_ids
    prefix = ["evaluator", "root-cause"]
    by_human = await _run([*prefix, "create", "judge", "--title", "Typo"], capsys)
    by_agent = await _run(
        [*prefix, "create", "judge", "--title", "Tone", "--source", "agent"], capsys
    )
    assigned = await _run(
        [
            *prefix,
            "assign",
            "judge",
            run_id,
            "--title",
            "Any policy",
            "--expectation",
            expectation_id,
            "--source",
            "agent",
        ],
        capsys,
    )

    assert by_human["item"]["source"] == "human"
    assert by_agent["item"]["source"] == "agent"
    assert assigned["item"]["root_causes"][0]["source"] == "agent"


async def test_set_change_needs_one_reference(
    run_ids: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Reject a change line naming no root cause."""
    _ = run_ids
    code = await asyncio.to_thread(
        app_module.main,
        ["evaluator", "root-cause", "set-change", "judge", "2", "--change", "x"],
    )
    assert code != 0
    capsys.readouterr()
