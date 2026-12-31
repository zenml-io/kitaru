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
"""Public SDK surface."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient
    from kitaru.client.auth import (
        CredentialStoreTokenSource,
        RenewingTokenAuth,
        StaticTokenAuth,
        TokenAuth,
        TokenSource,
    )
    from kitaru.client.client import AgentRegistrationResult, KitaruClient
    from kitaru.client.config import (
        ClientConfig,
        get_server_url,
        load_config,
        save_config,
        set_server_url,
    )
    from kitaru.client.control_plane import (
        ControlPlaneLoginError,
        ControlPlaneSession,
    )
    from kitaru.client.control_plane_auth import control_plane_login
    from kitaru.client.credential_store import CredentialStore
    from kitaru.client.credentials import ApiToken, ApiType, ServerCredentials
    from kitaru.client.device_auth import device_login
    from kitaru.client.device_grant import DeviceLoginError
    from kitaru.client.exceptions import (
        AgentRegistrationError,
        AmbiguousReferenceError,
        APIError,
        AuthenticationError,
        AuthorizationError,
        InvalidReferenceError,
        KitaruClientError,
        NotFoundError,
        ReferenceNotFoundError,
        ServerError,
        TokenGrantError,
        ValidationError,
    )
    from kitaru.client.sync_client import KitaruSyncClient

_EXPORT_MODULES: dict[str, str] = {
    "APIError": "exceptions",
    "AgentRegistrationError": "exceptions",
    "AgentRegistrationResult": "client",
    "AmbiguousReferenceError": "exceptions",
    "ApiToken": "credentials",
    "ApiType": "credentials",
    "AuthenticationError": "exceptions",
    "AuthorizationError": "exceptions",
    "ClientConfig": "config",
    "ControlPlaneLoginError": "control_plane",
    "ControlPlaneSession": "control_plane",
    "CredentialStore": "credential_store",
    "CredentialStoreTokenSource": "auth",
    "DeviceLoginError": "device_grant",
    "InvalidReferenceError": "exceptions",
    "KitaruAPIClient": "api_client",
    "KitaruClient": "client",
    "KitaruClientError": "exceptions",
    "KitaruSyncClient": "sync_client",
    "NotFoundError": "exceptions",
    "ReferenceNotFoundError": "exceptions",
    "RenewingTokenAuth": "auth",
    "ServerCredentials": "credentials",
    "ServerError": "exceptions",
    "StaticTokenAuth": "auth",
    "TokenAuth": "auth",
    "TokenGrantError": "exceptions",
    "TokenSource": "auth",
    "ValidationError": "exceptions",
    "control_plane_login": "control_plane_auth",
    "device_login": "device_auth",
    "get_server_url": "config",
    "load_config": "config",
    "save_config": "config",
    "set_server_url": "config",
}

__all__ = [
    "APIError",
    "AgentRegistrationError",
    "AgentRegistrationResult",
    "AmbiguousReferenceError",
    "ApiToken",
    "ApiType",
    "AuthenticationError",
    "AuthorizationError",
    "ClientConfig",
    "ControlPlaneLoginError",
    "ControlPlaneSession",
    "CredentialStore",
    "CredentialStoreTokenSource",
    "DeviceLoginError",
    "InvalidReferenceError",
    "KitaruAPIClient",
    "KitaruClient",
    "KitaruClientError",
    "KitaruSyncClient",
    "NotFoundError",
    "ReferenceNotFoundError",
    "RenewingTokenAuth",
    "ServerCredentials",
    "ServerError",
    "StaticTokenAuth",
    "TokenAuth",
    "TokenGrantError",
    "TokenSource",
    "ValidationError",
    "control_plane_login",
    "device_login",
    "get_server_url",
    "load_config",
    "save_config",
    "set_server_url",
]


_SUBMODULES = frozenset(
    {
        "api_client",
        "auth",
        "client",
        "config",
        "control_plane",
        "control_plane_auth",
        "credential_store",
        "credentials",
        "dashboard_urls",
        "device_auth",
        "device_grant",
        "exceptions",
        "references",
        "resources",
        "sync_client",
    }
)


def __getattr__(name: str) -> Any:
    """Resolve public SDK exports and submodules lazily on first attribute access."""
    module_name = _EXPORT_MODULES.get(name)
    if module_name is not None:
        module = import_module(f"{__name__}.{module_name}")
        value = getattr(module, name)
        globals()[name] = value
        return value
    if name in _SUBMODULES:
        module = import_module(f"{__name__}.{name}")
        globals()[name] = module
        return module
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Return module attributes including lazy public exports."""
    return sorted({*globals(), *__all__})
