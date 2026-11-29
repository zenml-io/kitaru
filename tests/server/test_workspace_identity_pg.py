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
"""Storing and restoring the workspace a server built without its names serves."""

import uuid
from typing import Any

import httpx
import pytest
from sqlalchemy import event

from conftest import control_plane_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.adapters.auth.control_plane import ControlPlaneUser
from kitaru.server.adapters.db.repositories.server_settings_repository import (
    SQLServerSettingsRepository,
)
from kitaru.server.api.app import create_app
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.database.service import DatabaseService
from kitaru_test_support import FakeControlPlaneClient

ACCOUNT_ID = uuid.uuid4()


async def test_restarted_server_names_the_stored_workspace() -> None:
    """Fall back to the stored workspace when the settings leave it blank."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = control_plane_settings(use_db=True)
    identity = WorkspaceIdentity(
        organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
    )
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            async for session in app.state.database.get_async_session():
                await SQLServerSettingsRepository(session).save_workspace_identity(
                    identity
                )
                await session.commit()

        restarted = create_app(settings)
        async with restarted.router.lifespan_context(restarted):
            context = restarted.state.analytics._context
    finally:
        await drop_test_database(settings)

    assert context["organization_id"] == identity.organization_id
    assert context["organization_name"] == "acme"
    assert context["workspace_name"] == "ml"


async def _authenticate_requests(
    workspaces: list[WorkspaceIdentity],
) -> tuple[list[list[str]], WorkspaceIdentity | None]:
    """Send one authenticated request per workspace the control plane names.

    Args:
        workspaces: Workspace the control plane names on each request.

    Returns:
        Workspace statements each request ran, and the workspace stored after.
    """
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = control_plane_settings(use_db=True)
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        if "workspace_name" in statement:
            statements.append(statement.split(maxsplit=1)[0].upper())

    per_request: list[list[str]] = []
    stored = None
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            live_client = app.state.control_plane_client
            fake_client = FakeControlPlaneClient()
            app.state.control_plane_client = fake_client
            engine = app.state.database.engine.sync_engine
            event.listen(engine, "before_cursor_execute", record)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": f"Bearer {CONTROL_PLANE_API_KEY_PREFIX}key"},
            ) as client:
                for workspace in workspaces:
                    fake_client.user = ControlPlaneUser(
                        id=ACCOUNT_ID, username="alice", workspace=workspace
                    )
                    response = await client.get("/api/v1/accounts/me")
                    assert response.status_code == 200, response.text
                    per_request.append(statements.copy())
                    statements.clear()
            event.remove(engine, "before_cursor_execute", record)
            await live_client.close()
            async for session in app.state.database.get_async_session():
                stored = await SQLServerSettingsRepository(
                    session
                ).get_workspace_identity()
    finally:
        await drop_test_database(settings)
    return per_request, stored


async def test_the_stored_workspace_is_read_until_a_later_request_confirms_it() -> None:
    """Write the workspace once, read it back once, then skip it on every call."""
    workspace = WorkspaceIdentity(
        organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
    )

    per_request, stored = await _authenticate_requests([workspace] * 4)

    assert per_request == [["SELECT", "UPDATE"], ["SELECT"], [], []]
    assert stored == workspace


async def test_a_workspace_renamed_back_is_stored_again() -> None:
    """Store the first workspace again after a rename away from it and back."""
    first = WorkspaceIdentity(
        organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
    )
    renamed = first.model_copy(update={"workspace_name": "renamed"})

    per_request, stored = await _authenticate_requests([first, first, renamed, first])

    assert per_request[2:] == [["SELECT", "UPDATE"], ["SELECT", "UPDATE"]]
    assert stored == first
