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
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient as KitaruAPIClient
    from kitaru.client.auth import (
        CredentialStoreTokenSource as CredentialStoreTokenSource,
    )
    from kitaru.client.auth import RenewingTokenAuth as RenewingTokenAuth
    from kitaru.client.auth import StaticTokenAuth as StaticTokenAuth
    from kitaru.client.auth import TokenAuth as TokenAuth
    from kitaru.client.auth import TokenSource as TokenSource
    from kitaru.client.client import AgentRegistrationResult as AgentRegistrationResult
    from kitaru.client.client import KitaruClient as KitaruClient
    from kitaru.client.config import ClientConfig as ClientConfig
    from kitaru.client.config import get_server_url as get_server_url
    from kitaru.client.config import load_config as load_config
    from kitaru.client.config import save_config as save_config
    from kitaru.client.config import set_server_url as set_server_url
    from kitaru.client.control_plane import (
        ControlPlaneLoginError as ControlPlaneLoginError,
    )
    from kitaru.client.control_plane import ControlPlaneSession as ControlPlaneSession
    from kitaru.client.control_plane_auth import (
        control_plane_login as control_plane_login,
    )
    from kitaru.client.credential_store import CredentialStore as CredentialStore
    from kitaru.client.credentials import ApiToken as ApiToken
    from kitaru.client.credentials import ApiType as ApiType
    from kitaru.client.credentials import ServerCredentials as ServerCredentials
    from kitaru.client.device_auth import device_login as device_login
    from kitaru.client.device_grant import DeviceLoginError as DeviceLoginError
    from kitaru.client.exceptions import (
        AgentRegistrationError as AgentRegistrationError,
    )
    from kitaru.client.exceptions import (
        AmbiguousReferenceError as AmbiguousReferenceError,
    )
    from kitaru.client.exceptions import APIError as APIError
    from kitaru.client.exceptions import AuthenticationError as AuthenticationError
    from kitaru.client.exceptions import AuthorizationError as AuthorizationError
    from kitaru.client.exceptions import InvalidReferenceError as InvalidReferenceError
    from kitaru.client.exceptions import KitaruClientError as KitaruClientError
    from kitaru.client.exceptions import NotFoundError as NotFoundError
    from kitaru.client.exceptions import (
        ReferenceNotFoundError as ReferenceNotFoundError,
    )
    from kitaru.client.exceptions import ServerError as ServerError
    from kitaru.client.exceptions import TokenGrantError as TokenGrantError
    from kitaru.client.exceptions import ValidationError as ValidationError
    from kitaru.client.sync_client import KitaruSyncClient as KitaruSyncClient

_EXPORTS = {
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
# Eager imports also exposed these submodules on the package.
_SUBMODULES = {*_EXPORTS.values(), "references", "resources"}
__all__ = sorted(_EXPORTS)


def __dir__() -> list[str]:
    """Include public names before their defining modules have been imported."""
    return sorted(globals().keys() | _EXPORTS.keys() | _SUBMODULES)


if not TYPE_CHECKING:

    def __getattr__(name: str) -> object:
        """Import and cache one public SDK export on first access."""
        if name in _SUBMODULES:
            return import_module(f".{name}", __name__)
        module = _EXPORTS.get(name)
        if module is None:
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        value = getattr(import_module(f".{module}", __name__), name)
        globals()[name] = value
        return value
