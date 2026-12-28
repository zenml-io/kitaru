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
"""End-to-end device tests against PostgreSQL."""

from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio

from conftest import drop_test_database, local_settings, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass(frozen=True)
class DeviceServer:
    """Running FastAPI client and cached default-account bearer token."""

    client: httpx.AsyncClient
    token: str

    @property
    def auth_headers(self) -> dict[str, str]:
        """Authorization header for the default account."""
        return {"Authorization": f"Bearer {self.token}"}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def device_server() -> AsyncGenerator[DeviceServer, None]:
    """Boot the app lifespan once and cache one default-account JWT token."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = local_settings(
        use_db=True,
        DEFAULT_ACCOUNT_PASSWORD="secret",
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                response = await client.post(
                    "/api/v1/login",
                    data={"username": "default", "password": "secret"},
                )
                assert response.status_code == 200, response.text
                token = response.json()["access_token"]
                yield DeviceServer(client=client, token=token)
    finally:
        await drop_test_database(settings)


async def _create_verified_device(server: DeviceServer) -> dict[str, Any]:
    """Request a device authorization and verify it as the default account.

    Args:
        server: Running server client and cached default-account token.

    Returns:
        Device authorization body.
    """
    response = await server.client.post(
        "/api/v1/device_authorization", data={"hostname": "ci"}
    )
    assert response.status_code == 200
    authorization = response.json()

    response = await server.client.post(
        f"/api/v1/devices/{authorization['device_id']}/verify",
        json={"user_code": authorization["user_code"], "trusted": False},
        headers=server.auth_headers,
    )
    assert response.status_code == 200

    return authorization


async def test_device_authorization_persists_across_requests(
    device_server: DeviceServer,
) -> None:
    """Prove the per-request commit through the full device authorization flow."""
    client = device_server.client
    headers = device_server.auth_headers
    authorization = await _create_verified_device(device_server)

    response = await client.get(
        f"/api/v1/devices/{authorization['device_id']}", headers=headers
    )
    assert response.status_code == 200
    assert response.json()["status"] == "verified"

    response = await client.post(
        "/api/v1/login",
        data={
            "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
            "device_id": authorization["device_id"],
            "device_code": authorization["device_code"],
        },
    )
    assert response.status_code == 200

    response = await client.get(
        f"/api/v1/devices/{authorization['device_id']}", headers=headers
    )
    assert response.status_code == 200
    assert response.json()["status"] == "active"


async def test_update_persists_across_requests(device_server: DeviceServer) -> None:
    """Persist an update across requests."""
    client = device_server.client
    headers = device_server.auth_headers
    authorization = await _create_verified_device(device_server)

    response = await client.patch(
        f"/api/v1/devices/{authorization['device_id']}",
        json={"locked": True},
        headers=headers,
    )
    assert response.status_code == 200

    response = await client.get(
        f"/api/v1/devices/{authorization['device_id']}", headers=headers
    )
    assert response.status_code == 200
    assert response.json()["locked"] is True


async def test_delete_persists_across_requests(device_server: DeviceServer) -> None:
    """Persist a deletion across requests."""
    client = device_server.client
    headers = device_server.auth_headers
    authorization = await _create_verified_device(device_server)

    response = await client.delete(
        f"/api/v1/devices/{authorization['device_id']}", headers=headers
    )
    assert response.status_code == 204

    response = await client.get(
        f"/api/v1/devices/{authorization['device_id']}", headers=headers
    )
    assert response.status_code == 404


async def test_wrong_user_code_lock_survives_the_rolled_back_request(
    device_server: DeviceServer,
) -> None:
    """Persist the failed attempt counter even though each verify request fails.

    Each wrong code answers with HTTP 422, which rolls back the request
    transaction. The attempt counter has to survive that rollback or the
    device would never lock no matter how many codes are guessed.
    """
    client = device_server.client
    headers = device_server.auth_headers
    response = await client.post(
        "/api/v1/device_authorization", data={"hostname": "ci"}
    )
    assert response.status_code == 200
    authorization = response.json()

    for _ in range(3):
        response = await client.post(
            f"/api/v1/devices/{authorization['device_id']}/verify",
            json={"user_code": "WRONG-CODE", "trusted": False},
            headers=headers,
        )
        assert response.status_code == 422

    response = await client.post(
        f"/api/v1/devices/{authorization['device_id']}/verify",
        json={"user_code": authorization["user_code"], "trusted": False},
        headers=headers,
    )
    assert response.status_code == 422
    assert response.json() == {"detail": "Device is locked"}
