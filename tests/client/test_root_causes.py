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
"""Round-trip tests for the root cause SDK resource."""

import uuid

from conftest import asgi_api_client
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseCreateRequest,
    CalibrationRootCauseListParams,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
)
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
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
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


async def test_root_cause_sdk_round_trip() -> None:
    """Assign a run's disagreement, read it back, and record a draft change."""
    plugins = FakePluginRepository()
    evaluations = FakeEvaluationRepository(plugins)
    sessions = FakeSessionRepository(evaluations=evaluations)
    expectation_repository = FakeEvaluatorExpectationRepository(sessions, evaluations)
    run_repository = FakeCalibrationRunRepository(expectation_repository, evaluations)
    root_cause_repository = FakeCalibrationRootCauseRepository(run_repository)
    expectations = EvaluatorExpectationService(
        repository=expectation_repository,
        plugin_repository=plugins,
        session_repository=sessions,
        root_cause_repository=root_cause_repository,
    )
    runs = CalibrationRunService(
        repository=run_repository,
        plugin_repository=plugins,
        root_cause_repository=root_cause_repository,
    )
    service = CalibrationRootCauseService(
        repository=root_cause_repository,
        run_repository=run_repository,
        plugin_repository=plugins,
    )
    evaluator = await create_plugin(plugins, ACCOUNT.id, PluginKind.EVALUATOR, "acc")
    version = await plugins.create_version(evaluator.id, SOURCE, None)
    await plugins.create_version(
        evaluator.id,
        SOURCE,
        None,
        calibrated_from=1,
        state=PluginVersionState.DRAFT,
    )
    session = await create_session(
        sessions, ACCOUNT.id, agent_id=uuid.uuid4(), status=SessionStatus.COMPLETED
    )
    expectation = await expectations.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session.id, name="acc", passed=True, split=ExpectationSplit.TRAIN
        ),
        ACTOR,
    )
    result = EvaluationResult(name="acc", score=False)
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
    app.dependency_overrides[get_calibration_run_service] = lambda: runs
    app.dependency_overrides[get_calibration_root_cause_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: ACTOR
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        assigned = await client.root_causes.assign(
            evaluator.id,
            run.id,
            CalibrationRootCauseAssignRequest.model_validate(
                {
                    "root_causes": [
                        {"title": "Any policy", "expectation_ids": [expectation.id]}
                    ],
                    "source": ExpectationSource.AGENT,
                }
            ),
        )
        root_cause = assigned.root_causes[0]
        assert root_cause.source is ExpectationSource.AGENT
        assert (
            await client.root_causes.list_run_assignments(evaluator.id, run.id)
            == assigned
        )

        other = await client.root_causes.create(
            evaluator.id, CalibrationRootCauseCreateRequest(title="Escalations")
        )
        renamed = await client.root_causes.update(
            evaluator.id,
            other.id,
            CalibrationRootCauseUpdateRequest(title="Allowed escalations"),
        )
        assert renamed.title == "Allowed escalations"
        assert (await client.root_causes.get(evaluator.id, other.id)) == renamed
        assert [
            item.id
            async for item in client.root_causes.iter(
                evaluator.id, CalibrationRootCauseListParams(size=1)
            )
        ] == [other.id, root_cause.id]
        await client.root_causes.delete(evaluator.id, other.id)

        changes = await client.root_causes.update_version_changes(
            evaluator.id,
            2,
            EvaluatorVersionChangesUpdateRequest.model_validate(
                {"changes": [{"root_cause_id": root_cause.id, "change": "Checks it"}]}
            ),
        )
        assert [(item.root_cause_title, item.change) for item in changes.changes] == [
            ("Any policy", "Checks it")
        ]
        assert (
            await client.root_causes.list_version_changes(evaluator.id, 2)
        ) == changes

        calibration = await client.evaluators.get_calibration_run_calibration(
            evaluator.id, run.id
        )
        assert calibration.rows[0].root_cause is not None
        assert calibration.rows[0].root_cause.title == "Any policy"
