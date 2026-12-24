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
"""Tests for the root cause routes over fake repositories."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_root_cause_service,
    get_calibration_run_service,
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
from kitaru.server.domain.account import Account
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind, PluginVersion
from kitaru.server.utils import hash_params
from kitaru_test_support import (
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
TRAIN = ExpectationSplit.TRAIN


class Fakes:
    """Services over fake repositories, shared by the app and the test."""

    def __init__(self) -> None:
        """Wire the fakes and the services."""
        self.plugins = FakePluginRepository()
        self.evaluations = FakeEvaluationRepository(self.plugins)
        self.sessions = FakeSessionRepository(evaluations=self.evaluations)
        expectations = FakeEvaluatorExpectationRepository(
            self.sessions, self.evaluations
        )
        run_repository = FakeCalibrationRunRepository(expectations, self.evaluations)
        root_causes = FakeCalibrationRootCauseRepository(run_repository)
        self.expectations = EvaluatorExpectationService(
            repository=expectations,
            plugin_repository=self.plugins,
            session_repository=self.sessions,
            root_cause_repository=root_causes,
        )
        self.runs = CalibrationRunService(
            repository=run_repository,
            plugin_repository=self.plugins,
            root_cause_repository=root_causes,
        )
        self.root_causes = CalibrationRootCauseService(
            repository=root_causes,
            run_repository=run_repository,
            plugin_repository=self.plugins,
        )

    async def score(
        self, version: PluginVersion, session_id: uuid.UUID, passed: bool
    ) -> None:
        """Store an evaluation of a version."""
        result = EvaluationResult(name="accuracy", score=passed)
        await self.evaluations.create_task_evaluations(
            [
                Evaluation(
                    owner_id=ACCOUNT.id,
                    evaluator_version_id=version.id,
                    session_id=session_id,
                    name=result.name,
                    data_type=result.data_type,
                    score=result.score,
                    evaluator_params={},
                    params_hash=hash_params({}),
                )
            ],
            None,
        )


@pytest.fixture
def fakes() -> Fakes:
    """Provide fresh fakes."""
    return Fakes()


@pytest.fixture
async def client(fakes: Fakes) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with fake-backed services."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_calibration_run_service] = lambda: fakes.runs
    app.dependency_overrides[get_calibration_root_cause_service] = lambda: (
        fakes.root_causes
    )
    app.dependency_overrides[authorize] = lambda: ACTOR
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def _setup(fakes: Fakes) -> tuple[uuid.UUID, list[str], uuid.UUID]:
    """Score two labels with v1, run it, and return its ids.

    v1 fails the first label and passes the second, which matches.
    """
    evaluator = await create_plugin(
        fakes.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
    )
    version = await fakes.plugins.create_version(evaluator.id, SOURCE, None)
    labels = []
    for passed in (False, True):
        session = await create_session(
            fakes.sessions,
            ACCOUNT.id,
            agent_id=uuid.uuid4(),
            status=SessionStatus.COMPLETED,
        )
        expectation = await fakes.expectations.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(
                session_id=session.id, name="accuracy", passed=True, split=TRAIN
            ),
            ACTOR,
        )
        labels.append(str(expectation.id))
        await fakes.score(version, session.id, passed)
    run = await fakes.runs.start_run(evaluator.id, 1, TRAIN, [], [], ACTOR)
    return evaluator.id, labels, run.id


async def test_root_cause_routes(client: httpx.AsyncClient, fakes: Fakes) -> None:
    """Create, list, rename, and delete root causes."""
    evaluator_id, _, _ = await _setup(fakes)
    base = f"/api/v1/evaluators/{evaluator_id}/root-causes"
    response = await client.post(base, json={"title": "  Any policy  "})
    assert response.status_code == 201
    created = response.json()
    assert (created["title"], created["source"]) == ("Any policy", "human")
    duplicate = await client.post(base, json={"title": "Any policy"})
    assert duplicate.status_code == 409
    listed = (await client.get(base)).json()
    assert [item["id"] for item in listed["items"]] == [created["id"]]
    response = await client.patch(
        f"{base}/{created['id']}", json={"description": "Why it fails"}
    )
    assert response.status_code == 200
    assert response.json()["title"] == "Any policy"
    assert response.json()["description"] == "Why it fails"
    missing = await client.get(f"{base}/{uuid.uuid4()}")
    assert missing.status_code == 404
    assert (await client.delete(f"{base}/{created['id']}")).status_code == 204
    assert (await client.get(f"{base}/{created['id']}")).status_code == 404


async def test_assign_route_validates_disagreements(
    client: httpx.AsyncClient, fakes: Fakes
) -> None:
    """Assign a disagreement, and reject agreements and repeated expectations."""
    evaluator_id, labels, run_id = await _setup(fakes)
    path = f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}/root-causes"
    response = await client.post(
        path,
        json={
            "root_causes": [{"title": "Any policy", "expectation_ids": [labels[0]]}],
            "source": "agent",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["assignments"] == [
        {"expectation_id": labels[0], "root_cause_id": body["root_causes"][0]["id"]}
    ]
    assert body["root_causes"][0]["source"] == "agent"
    assert (await client.get(path)).json() == body

    agreement = await client.post(
        path,
        json={"root_causes": [{"title": "Other", "expectation_ids": [labels[1]]}]},
    )
    assert agreement.status_code == 409
    repeated = await client.post(
        path,
        json={
            "root_causes": [{"title": "Other", "expectation_ids": [labels[0]]}],
            "unassign_expectation_ids": [labels[0]],
        },
    )
    assert repeated.status_code == 422
    both = await client.post(
        path,
        json={
            "root_causes": [
                {
                    "title": "Other",
                    "root_cause_id": str(uuid.uuid4()),
                    "expectation_ids": [],
                }
            ]
        },
    )
    assert both.status_code == 422
    outside = await client.post(
        path,
        json={
            "root_causes": [{"title": "Other", "expectation_ids": [str(uuid.uuid4())]}]
        },
    )
    assert outside.status_code == 422

    calibration = (
        await client.get(
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}/calibration"
        )
    ).json()
    summary = calibration["splits"][0]
    assert summary["root_causes"] == [
        {
            "id": body["root_causes"][0]["id"],
            "title": "Any policy",
            "disagreements": 1,
            "compared_disagreements": None,
            "fixed": 0,
            "regressed": 0,
        }
    ]
    assert summary["unassigned_disagreements"] == 0
    assert calibration["rows"][0]["root_cause"] == {
        "id": body["root_causes"][0]["id"],
        "title": "Any policy",
    }
    assert calibration["rows"][1]["root_cause"] is None


async def test_change_routes_lock_after_the_draft_runs(
    client: httpx.AsyncClient, fakes: Fakes
) -> None:
    """Set change lines on a draft and refuse them on a version that ran."""
    evaluator_id, _, _ = await _setup(fakes)
    await fakes.plugins.create_version(
        evaluator_id, SOURCE, None, calibrated_from=1, state=PluginVersionState.DRAFT
    )
    base = f"/api/v1/evaluators/{evaluator_id}"
    root_cause = (
        await client.post(f"{base}/root-causes", json={"title": "Any policy"})
    ).json()
    response = await client.post(
        f"{base}/versions/2/changes",
        json={
            "changes": [
                {"root_cause_id": root_cause["id"], "change": "Checks the policy"}
            ]
        },
    )
    assert response.status_code == 200
    assert response.json() == {
        "evaluator_id": str(evaluator_id),
        "version": 2,
        "editable": True,
        "changes": [
            {
                "root_cause_id": root_cause["id"],
                "root_cause_title": "Any policy",
                "change": "Checks the policy",
            }
        ],
    }
    assert (await client.get(f"{base}/versions/2/changes")).json() == response.json()
    locked = await client.post(
        f"{base}/versions/1/changes",
        json={"changes": [{"title": "Any policy", "change": "x"}]},
    )
    assert locked.status_code == 409
    unknown = await client.post(
        f"{base}/versions/2/changes",
        json={"changes": [{"title": "Missing", "change": "x"}]},
    )
    assert unknown.status_code == 404
