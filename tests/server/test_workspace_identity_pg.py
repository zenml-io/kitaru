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
from fastapi import FastAPI, Request
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from conftest import (
    base_asgi_scope,
    capture_statements,
    control_plane_settings,
    drop_test_database,
    pg_session_with_engine,
    postgres_available,
)
from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.adapters.auth.control_plane import (
    ControlPlaneError,
    ControlPlaneUser,
)
from kitaru.server.adapters.db.analytics import register_analytics_listeners
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.server_settings_repository import (
    SQLServerSettingsRepository,
)
from kitaru.server.adapters.rest.dependencies import get_auth_service
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import AccountNotFound
from kitaru_test_support import FakeControlPlaneClient

WORKSPACE = WorkspaceIdentity(
    organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
)
USER = ControlPlaneUser(id=uuid.uuid4(), username="alice")


@pytest.fixture
async def settings() -> AsyncGenerator[APISettings, None]:
    """Provide settings with analytics on for a fresh database servers share."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    values = control_plane_settings(use_db=True, ANALYTICS_OPT_IN=True)
    await DatabaseService.create_db(values)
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


async def test_direct_key_reuses_authorization_across_request_sessions(
    settings: APISettings,
) -> None:
    """Skip repeat authorization and settings reads, but honor local account changes."""
    async with _serve(settings, []) as (app, client, control_plane):
        first = await client.get("/api/v1/accounts/me")
        assert first.status_code == 200, first.text
        assert not first.json()["is_admin"]
        async for session in app.state.database.get_async_session():
            await session.execute(
                text("UPDATE account SET is_admin = TRUE WHERE external_id = :id"),
                {"id": USER.id},
            )
            await session.commit()

        with capture_statements(app.state.database.engine) as statements:
            again = await client.get("/api/v1/accounts/me")
            assert again.status_code == 200, again.text
            assert again.json()["is_admin"]
            assert len(control_plane.received_credentials) == 1

            other = await client.get(
                "/api/v1/accounts/me",
                headers={
                    "Authorization": f"Bearer {CONTROL_PLANE_API_KEY_PREFIX}other"
                },
            )
            assert other.status_code == 200, other.text
            assert len(control_plane.received_credentials) == 2
        assert not any("server_settings.organization_id" in sql for sql in statements)

        async for session in app.state.database.get_async_session():
            await session.execute(
                text("UPDATE account SET active = FALSE WHERE external_id = :id"),
                {"id": USER.id},
            )
            await session.commit()
        assert (await client.get("/api/v1/accounts/me")).status_code == 401


async def test_login_rechecks_a_cached_key_and_evicts_it_after_rejection(
    settings: APISettings,
) -> None:
    """A direct request must never let a revoked key mint another session."""
    async with _serve(settings, []) as (_, client, control_plane):
        assert (await client.get("/api/v1/accounts/me")).status_code == 200
        control_plane.error = ControlPlaneError("Revoked.")
        assert (await client.post("/api/v1/login")).status_code == 401
        assert (await client.get("/api/v1/accounts/me")).status_code == 401
        assert len(control_plane.received_credentials) == 3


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
    """A rename learned on another key invalidates the first key's approval."""
    renamed = WORKSPACE.model_copy(update={"workspace_name": "renamed"})
    async with _serve(settings, []) as (app, client, control_plane):
        for key, identity in (("a", WORKSPACE), ("b", renamed), ("a", WORKSPACE)):
            control_plane.workspace = identity
            response = await client.get(
                "/api/v1/accounts/me",
                headers={
                    "Authorization": f"Bearer {CONTROL_PLANE_API_KEY_PREFIX}{key}"
                },
            )
            assert response.status_code == 200, response.text
            assert contexts[-1].items() >= identity.model_dump().items()
            assert await _get_stored(app) == identity
        assert len(control_plane.received_credentials) == 3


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
    async with pg_session_with_engine() as (session, engine):
        repository = SQLServerSettingsRepository(session)
        server_id = await repository.ensure_server_id(uuid.uuid4())
        await session.commit()
        app = FastAPI()
        app.state.settings = control_plane_settings(SERVER_ID=server_id)
        control_plane = FakeControlPlaneClient(user=USER, workspace=WORKSPACE)
        app.state.control_plane_client = control_plane
        service = get_auth_service(
            request=Request(base_asgi_scope(app=app)),
            auth_session=session,
            engine=engine,
            analytics=ServerAnalytics(client=analytics_client, session=session),
        )

        key = f"{CONTROL_PLANE_API_KEY_PREFIX}credential"
        await service.resolve(key)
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
        await service.resolve(key)
        async with session.begin_nested():
            await session.execute(text("SELECT 1"))
        assert not control_plane.auth_cache.accounts
        await session.commit()
        await service.resolve(key)
        assert control_plane.received_credentials == [key, key]
        assert await repository.get_workspace_identity() == WORKSPACE
        assert contexts[-1].items() >= WORKSPACE.model_dump().items()
    await analytics_client.aclose()
