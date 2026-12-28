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
"""PostgreSQL tests for storing and restoring the control plane workspace."""

import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import (
    control_plane_settings,
    db_settings,
    drop_test_database,
    pg_session,
    postgres_available,
)
from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.adapters.auth.control_plane import (
    ControlPlaneAuthenticator,
    ControlPlaneUser,
)
from kitaru.server.adapters.db.analytics import register_analytics_listeners
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.server_settings_repository import (
    SQLServerSettingsRepository,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import AccountNotFound
from kitaru_test_support import FakeControlPlaneClient

pytestmark = pytest.mark.asyncio(loop_scope="module")

WORKSPACE = WorkspaceIdentity(
    organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
)
USER = ControlPlaneUser(id=uuid.uuid4(), username="alice")


async def _clone_template_database(
    template_name: str, target_settings: APISettings
) -> None:
    """Create a database copied from an already-migrated template database."""
    database_name = DatabaseService.application_database_name(target_settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(target_settings, use_default_db=True)
    )
    try:
        async with admin_engine.execution_options(
            isolation_level="AUTOCOMMIT"
        ).begin() as connection:
            await connection.execute(
                text(f'CREATE DATABASE "{database_name}" TEMPLATE "{template_name}"')
            )
    finally:
        await admin_engine.dispose()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create and migrate one empty PostgreSQL template database for the module."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings()
    await DatabaseService.create_db(template_settings)
    try:
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            # PostgreSQL requires zero open connections to copy a template database.
            await database.cleanup()
        yield DatabaseService.application_database_name(template_settings)
    finally:
        await drop_test_database(template_settings)


@pytest_asyncio.fixture(loop_scope="module")
async def settings(migrated_template_db: str) -> AsyncGenerator[APISettings, None]:
    """Provide settings with analytics on for a fresh database servers share."""
    values = control_plane_settings(
        use_db=True,
        ANALYTICS_OPT_IN=True,
        SKIP_DB_MIGRATION=True,
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    await _clone_template_database(migrated_template_db, values)
    try:
        yield values
    finally:
        await drop_test_database(values)


@pytest.fixture
def contexts(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Record the context of an analytics client each time it changes."""
    recorded: list[dict[str, Any]] = []
    for name in ("set_context", "update_context"):
        change = getattr(AnalyticsClient, name)

        def record(
            client: AnalyticsClient,
            values: dict[str, Any],
            change: Any = change,
        ) -> None:
            change(client, values)
            recorded.append(client._context)

        monkeypatch.setattr(AnalyticsClient, name, record)
    return recorded


async def _collect_analytics(
    client: AnalyticsClient, sent: list[dict[str, Any]]
) -> None:
    def record_batch(request: httpx.Request) -> httpx.Response:
        sent.extend(json.loads(request.content))
        return httpx.Response(200)

    # The analytics client takes no transport, so its HTTP client is replaced.
    await client._http.aclose()
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=httpx.MockTransport(record_batch)
    )


@asynccontextmanager
async def _serve(
    settings: APISettings, sent: list[dict[str, Any]]
) -> AsyncGenerator[tuple[FastAPI, httpx.AsyncClient, FakeControlPlaneClient], None]:
    """Run the app against a fake control plane, collecting sent analytics."""
    app = create_app(settings)
    await _collect_analytics(app.state.analytics, sent)
    async with app.router.lifespan_context(app):
        await app.state.control_plane_client.close()
        control_plane = FakeControlPlaneClient(user=USER, workspace=WORKSPACE)
        app.state.control_plane_client = control_plane
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {CONTROL_PLANE_API_KEY_PREFIX}key"},
        ) as client:
            yield app, client, control_plane


async def _get_stored(app: FastAPI) -> WorkspaceIdentity | None:
    async for session in app.state.database.get_async_session():
        stored = await SQLServerSettingsRepository(session).get_workspace_identity()
    return stored


async def test_a_sign_in_that_fails_leaves_the_workspace_alone(
    settings: APISettings, contexts: list[dict[str, Any]]
) -> None:
    """Roll back the written workspace and keep the names when sign-in fails."""
    async with _serve(settings, []) as (app, client, control_plane):
        # Without a username the account mirror fails after the workspace write.
        control_plane.user = USER.model_copy(update={"username": None})
        context_count = len(contexts)
        response = await client.get("/api/v1/accounts/me")
        assert response.status_code == 401, response.text
        assert len(contexts) == context_count
        assert await _get_stored(app) is None


async def test_a_login_to_another_workspace_changes_nothing(
    settings: APISettings,
) -> None:
    """Refuse the login without a token, an account write or a stored workspace."""
    async with _serve(settings, []) as (app, client, control_plane):
        response = await client.get("/api/v1/accounts/me")
        assert response.status_code == 200, response.text
        bob = ControlPlaneUser(id=uuid.uuid4(), username="bob")
        renamed = USER.model_copy(update={"username": "alicia"})
        control_plane.workspace = WORKSPACE.model_copy(update={"workspace_name": "x"})
        control_plane.workspace_id = uuid.uuid4()

        for user in (bob, renamed):
            control_plane.user = user
            response = await client.post("/api/v1/login")
            assert response.status_code == 401, response.text
            assert "access_token" not in response.json()

        assert await _get_stored(app) == WORKSPACE
        async for session in app.state.database.get_async_session():
            accounts = SQLAccountRepository(session)
            account = await accounts.get_by_external_id(USER.id, False)
            assert account.name == USER.username
            with pytest.raises(AccountNotFound):
                await accounts.get_by_external_id(bob.id, False)


async def test_the_first_event_of_a_new_account_names_the_workspace(
    settings: APISettings,
) -> None:
    """Send the account's creation event with the workspace it signed in to."""
    sent: list[dict[str, Any]] = []
    async with _serve(settings, sent) as (_, client, _):
        response = await client.get("/api/v1/accounts/me")
        assert response.status_code == 200, response.text

    created = next(m for m in sent if m.get("event") == AnalyticsEvent.ACCOUNT_CREATED)
    assert created["properties"].items() >= WORKSPACE.model_dump(mode="json").items()


async def test_a_renamed_workspace_is_stored_and_named(
    settings: APISettings, contexts: list[dict[str, Any]]
) -> None:
    """Store and name a rename and a rename back."""
    renamed = WORKSPACE.model_copy(update={"workspace_name": "renamed"})
    async with _serve(settings, []) as (app, client, control_plane):
        for identity in (WORKSPACE, renamed, WORKSPACE):
            control_plane.workspace = identity
            response = await client.get("/api/v1/accounts/me")
            assert response.status_code == 200, response.text
            assert contexts[-1].items() >= identity.model_dump().items()
            assert await _get_stored(app) == identity


async def test_a_read_only_route_that_fails_after_sign_in_names_the_workspace(
    settings: APISettings, contexts: list[dict[str, Any]]
) -> None:
    """Name the stored workspace although the read-only handler then fails."""
    async with _serve(settings, []) as (app, client, _):
        response = await client.get(f"/api/v1/ui/sessions/{uuid.uuid4()}")
        assert response.status_code == 404, response.text
        assert await _get_stored(app) == WORKSPACE
        assert contexts[-1].items() >= WORKSPACE.model_dump().items()


async def test_a_restarted_server_names_the_stored_workspace(
    settings: APISettings, contexts: list[dict[str, Any]]
) -> None:
    """Name the stored workspace at startup, over a configured workspace name."""
    async with _serve(settings, []) as (_, client, _):
        response = await client.get("/api/v1/accounts/me")
        assert response.status_code == 200, response.text

    for overrides in ({}, {"WORKSPACE_NAME": "configured"}):
        async with _serve(settings.model_copy(update=overrides), []):
            assert contexts[-1].items() >= WORKSPACE.model_dump().items()


async def test_a_sign_in_whose_commit_fails_leaves_the_workspace_alone(
    contexts: list[dict[str, Any]],
) -> None:
    """Keep the stored workspace and the analytics names when the commit fails."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    register_analytics_listeners()
    analytics_client = AnalyticsClient(enabled=True)
    await _collect_analytics(analytics_client, [])
    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        await repository.ensure_server_id(uuid.uuid4())
        await session.commit()
        authenticator = ControlPlaneAuthenticator(
            client=FakeControlPlaneClient(user=USER, workspace=WORKSPACE),
            account_repository=SQLAccountRepository(session),
            server_settings_repository=repository,
            server_id=uuid.uuid4(),
            analytics=ServerAnalytics(client=analytics_client, session=session),
        )

        await authenticator.authenticate("credential")
        # A deferred constraint makes PostgreSQL refuse the COMMIT itself.
        await session.execute(
            text("CREATE TEMP TABLE t (id int UNIQUE DEFERRABLE INITIALLY DEFERRED)")
        )
        await session.execute(text("INSERT INTO t VALUES (1), (1)"))
        with pytest.raises(IntegrityError):
            await session.commit()
        await session.rollback()

        assert await repository.get_workspace_identity() is None
        assert contexts == []
        await authenticator.authenticate("credential")
        await session.commit()
        assert await repository.get_workspace_identity() == WORKSPACE
        assert contexts[-1].items() >= WORKSPACE.model_dump().items()
    await analytics_client.aclose()
