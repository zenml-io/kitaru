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
"""PostgreSQL test for storing and restoring the control plane workspace."""

import json
import uuid
from typing import Any

import httpx
import pytest

from conftest import (
    capture_statements,
    control_plane_settings,
    drop_test_database,
    postgres_available,
)
from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.adapters.auth.control_plane import ControlPlaneUser
from kitaru.server.adapters.db.repositories.server_settings_repository import (
    SQLServerSettingsRepository,
)
from kitaru.server.api.app import create_app
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.database.service import DatabaseService
from kitaru_test_support import FakeControlPlaneClient


async def test_the_workspace_is_stored_at_sign_in_and_survives_a_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Store the workspace with a sign-in that commits and name it on restart.

    The first sent event carries it, a rename and a rename back are each
    stored, and an unchanged workspace is not written again.
    """
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    contexts: list[dict[str, Any]] = []
    set_context = AnalyticsClient.set_context

    def record_context(client: AnalyticsClient, context: dict[str, Any]) -> None:
        contexts.append(context)
        set_context(client, context)

    sent: list[dict[str, Any]] = []

    def record_batch(request: httpx.Request) -> httpx.Response:
        sent.extend(json.loads(request.content))
        return httpx.Response(200)

    monkeypatch.setattr(AnalyticsClient, "set_context", record_context)
    settings = control_plane_settings(use_db=True)
    workspace = WorkspaceIdentity(
        organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
    )
    renamed = workspace.model_copy(update={"workspace_name": "renamed"})
    user = ControlPlaneUser(id=uuid.uuid4(), username="alice")
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings.model_copy(update={"ANALYTICS_OPT_IN": True}))
        app.state.analytics._http = httpx.AsyncClient(
            base_url="https://analytics.test",
            transport=httpx.MockTransport(record_batch),
        )
        async with app.router.lifespan_context(app):
            await app.state.control_plane_client.close()
            control_plane = FakeControlPlaneClient()
            app.state.control_plane_client = control_plane
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": f"Bearer {CONTROL_PLANE_API_KEY_PREFIX}key"},
            ) as client:
                # Without a username the account mirror fails, and the request
                # rolls back the workspace it wrote and leaves the context alone.
                control_plane.user = user.model_copy(
                    update={"username": None, "workspace": workspace.model_dump()}
                )
                context_count = len(contexts)
                response = await client.get("/api/v1/accounts/me")
                assert response.status_code == 401, response.text
                assert len(contexts) == context_count
                async for session in app.state.database.get_async_session():
                    repository = SQLServerSettingsRepository(session)
                    assert await repository.get_workspace_identity() is None
                for identity in (workspace, renamed, workspace):
                    reported = {**identity.model_dump(mode="json"), "added_later": True}
                    control_plane.user = user.model_copy(update={"workspace": reported})
                    response = await client.get("/api/v1/accounts/me")
                    assert response.status_code == 200, response.text
                    assert contexts[-1].items() >= identity.model_dump().items()
                    async for session in app.state.database.get_async_session():
                        repository = SQLServerSettingsRepository(session)
                        assert await repository.get_workspace_identity() == identity
                with capture_statements(app.state.database.engine) as statements:
                    response = await client.get("/api/v1/accounts/me")
                assert response.status_code == 200, response.text
        assert not [
            statement
            for statement in statements
            if statement.startswith("UPDATE") and "workspace_name" in statement
        ]

        for overrides in ({}, {"WORKSPACE_NAME": "configured"}):
            restarted = create_app(settings.model_copy(update=overrides))
            async with restarted.router.lifespan_context(restarted):
                pass
    finally:
        await drop_test_database(settings)

    created = next(m for m in sent if m.get("event") == AnalyticsEvent.ACCOUNT_CREATED)
    assert created["properties"].items() >= workspace.model_dump(mode="json").items()
    # The stored workspace wins over a configured name.
    for restored in contexts[-2:]:
        assert restored.items() >= workspace.model_dump().items()
