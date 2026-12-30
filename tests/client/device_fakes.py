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
"""Shared device fakes and app wiring for client SDK tests.

Not named conftest.py: a second conftest.py under tests/client would collide
with tests/conftest.py in sys.modules, since neither directory is a package.
"""

from typing import Any

from fastapi import FastAPI

from conftest import local_settings as base_local_settings
from conftest import stub_auth_session
from kitaru.server.adapters.auth.auth_service import AuthService
from kitaru.server.adapters.rest.dependencies import (
    get_auth_service,
    get_auth_session,
    get_device_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.device import DevicePolicy
from kitaru.server.application.services.device_service import DeviceService
from kitaru_test_support import (
    FakeAccountRepository,
    FakeApiKeyRepository,
    FakeDeviceRepository,
    FakePasswordHasher,
)


def build_device_auth_app(
    account_repository: FakeAccountRepository,
    api_key_repository: FakeApiKeyRepository,
    device_repository: FakeDeviceRepository,
    **overrides: Any,
) -> FastAPI:
    """Build the local-scheme app with auth and device services on fakes.

    Args:
        account_repository: Fake account repository.
        api_key_repository: Fake API key repository.
        device_repository: Fake device repository.
        **overrides: Additional API settings overrides.

    Returns:
        Application with get_auth_service and get_device_service overridden.
    """
    settings: APISettings = base_local_settings(**overrides)
    app = create_app(settings)
    device_service = DeviceService(
        repository=device_repository,
        policy=DevicePolicy(
            auth_timeout_seconds=settings.DEVICE_AUTH_TIMEOUT_SECONDS,
            polling_interval_seconds=settings.DEVICE_AUTH_POLLING_INTERVAL_SECONDS,
            max_failed_attempts=settings.MAX_FAILED_DEVICE_AUTH_ATTEMPTS,
            expiration_minutes=settings.DEVICE_EXPIRATION_MINUTES,
            trusted_expiration_minutes=settings.TRUSTED_DEVICE_EXPIRATION_MINUTES,
        ),
    )
    auth_service = AuthService(
        settings=settings,
        account_repository=account_repository,
        api_key_repository=api_key_repository,
        password_hasher=FakePasswordHasher(),
        device_service=device_service,
    )
    app.dependency_overrides[get_auth_service] = lambda: auth_service
    app.dependency_overrides[get_auth_session] = stub_auth_session
    app.dependency_overrides[get_device_service] = lambda: device_service
    return app
