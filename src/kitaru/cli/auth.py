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
"""Authentication command orchestration over the existing SDK flows."""

import asyncio
import getpass
import uuid
from collections.abc import Callable
from typing import TextIO, cast

from kitaru.analytics.source import AnalyticsSource
from kitaru.api_models.v1.auth import DeviceAuthorizationResponse
from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.cli import local_runtime
from kitaru.cli.analytics import LoginTarget, report_login
from kitaru.cli.config import validate_server_url
from kitaru.cli.diagnostics import get_server_info
from kitaru.cli.output import CLIError, CommandResult, write_interaction
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.config import normalize_server_url, set_server_url
from kitaru.client.control_plane import (
    MANAGED_CLOUD_API_URL,
    ControlPlaneDeviceAuthorization,
    ControlPlaneSession,
    ControlPlaneWorkspace,
)
from kitaru.client.control_plane_auth import (
    control_plane_login,
    exchange_control_plane_credential,
)
from kitaru.client.credential_store import CredentialStore
from kitaru.client.credentials import ApiToken
from kitaru.client.device_auth import device_login

_WORKSPACE_POLL_INTERVAL_SECONDS = 5
_WORKSPACE_POLL_ATTEMPTS = 36


async def login(
    *,
    server: str | None,
    local: bool,
    port: int | None = None,
    username: str | None,
    password_stdin: bool,
    api_key_stdin: bool,
    credential_store: CredentialStore,
    timeout: float,
    non_interactive: bool,
    no_browser: bool,
    stdin: TextIO,
    upgrade: bool = False,
    refresh: bool = False,
    password_prompt: Callable[[str], str] = getpass.getpass,
    package_version: str = "",
) -> CommandResult:
    """Authenticate with one server and store its credential when required.

    Args:
        server: Full managed or self-hosted server URL.
        local: Provision and target the local server.
        port: Host port for the local server.
        upgrade: Replace an existing local server with the requested image.
        refresh: Skip stored control plane credentials and force a new device
            login flow.
        username: Local account name for password authentication.
        password_stdin: Read a local password from standard input.
        api_key_stdin: Read an API key from standard input.
        credential_store: Existing secret credential store.
        timeout: Request timeout in seconds.
        non_interactive: Whether prompts and browser actions are forbidden.
        no_browser: Whether browser launch is forbidden.
        stdin: Stream used for secret input.
        password_prompt: Hidden password prompt implementation.
        package_version: Installed Kitaru version used for the local image.

    Returns:
        Secret-safe login receipt.
    """
    if local and server:
        raise CLIError("invalid_arguments", "Pass either SERVER or --local, not both.")
    if upgrade and not local:
        raise CLIError("invalid_arguments", "--upgrade requires --local.")
    if port is not None and not local:
        raise CLIError("invalid_arguments", "--port requires --local.")
    if password_stdin and api_key_stdin:
        raise CLIError(
            "invalid_arguments",
            "--password-stdin and --api-key-stdin cannot be combined.",
        )
    if not local and server is None:
        result = await _login_managed_cloud(
            credential_store=credential_store,
            timeout=timeout,
            non_interactive=non_interactive,
            no_browser=no_browser,
            username=username,
            password_stdin=password_stdin,
            api_key_stdin=api_key_stdin,
        )
        login_target: LoginTarget = "managed_cloud"
    elif local:
        _reject_auth_inputs(
            username=username,
            password_stdin=password_stdin,
            api_key_stdin=api_key_stdin,
            scheme=AuthScheme.NONE,
        )
        item, warnings = await local_runtime.start_local_runtime(
            package_version=package_version,
            upgrade=upgrade,
            timeout=timeout,
            port=port,
            progress=None if non_interactive else write_interaction,
        )
        server_url = cast(str, item["server_url"])
        client = KitaruAPIClient(
            base_url=server_url,
            timeout=timeout,
            analytics_source=AnalyticsSource.CLI,
        )
        try:
            info = await client.info.get()
            if info.auth_scheme is not AuthScheme.NONE:
                raise CLIError(
                    "conflict",
                    "The CLI-owned local deployment unexpectedly requires "
                    "authentication.",
                    hint="Run `kitaru local logs` to inspect its configuration.",
                )
            set_server_url(server_url)
        except OSError as error:
            raise CLIError(
                "invalid_configuration",
                f"The local server started but could not be selected: {error}",
            ) from error
        finally:
            await client.close()
        item["auth_scheme"] = info.auth_scheme.value
        item["server_version"] = info.version
        if not no_browser and not non_interactive:
            opened = await local_runtime.open_local_dashboard(server_url)
            if not opened:
                warnings.append(
                    f"The dashboard could not be opened. Visit {server_url}."
                )
        result = CommandResult(
            item=item,
            warnings=warnings,
            links={"dashboard": server_url},
            next_actions=["Run `kitaru status` to inspect the local server."],
        )
        login_target = "local"
    else:
        server_url = validate_server_url(str(server))
        client = KitaruAPIClient(
            base_url=server_url, timeout=timeout, analytics_source=AnalyticsSource.CLI
        )
        credential_stored = False
        credential_kind = "none"
        try:
            info = await get_server_info(client, server_url)
            if info.auth_scheme is AuthScheme.NONE:
                _reject_auth_inputs(
                    username=username,
                    password_stdin=password_stdin,
                    api_key_stdin=api_key_stdin,
                    scheme=info.auth_scheme,
                )
                authentication = "not_required"
            elif info.auth_scheme is AuthScheme.LOCAL:
                authentication, credential_kind = await _login_local(
                    client=client,
                    server_url=server_url,
                    store=credential_store,
                    username=username,
                    password_stdin=password_stdin,
                    api_key_stdin=api_key_stdin,
                    non_interactive=non_interactive,
                    no_browser=no_browser,
                    stdin=stdin,
                    password_prompt=password_prompt,
                )
                credential_stored = True
            else:
                _reject_control_plane_password(username, password_stdin)
                api_key = _read_secret(stdin, "API key") if api_key_stdin else None
                if api_key is None and non_interactive:
                    raise CLIError(
                        "interaction_required",
                        "Control-plane device login requires interaction.",
                        hint="Use --api-key-stdin or run interactively.",
                    )
                _, credential_kind = await control_plane_login(
                    client,
                    server_url,
                    credential_store,
                    api_key=api_key,
                    open_browser=not no_browser and not non_interactive,
                    prompt=_show_device_prompt,
                    refresh=refresh,
                )
                authentication = "authenticated"
                credential_stored = True
            set_server_url(server_url)
        except OSError as error:
            raise CLIError(
                "invalid_configuration",
                "Authentication succeeded but local connection state could not be "
                f"stored: {error}",
            ) from error
        finally:
            await client.close()

        result = CommandResult(
            item={
                "server_url": server_url,
                "auth_scheme": info.auth_scheme.value,
                "authentication": authentication,
                "credential_kind": credential_kind,
                "credential_stored": credential_stored,
            }
        )
        login_target = _get_server_login_target(info)

    await report_login(
        login_target=login_target,
        auth_scheme=str(result.item.get("auth_scheme", "")),
        credential_kind=str(result.item.get("credential_kind", "none")),
    )
    return result


def _get_server_login_target(info: ServerInfoResponse) -> LoginTarget:
    """Classify an explicit server target as managed cloud or self-hosted."""
    if (
        info.auth_scheme is AuthScheme.CONTROL_PLANE
        and info.control_plane_api_url is not None
        and normalize_server_url(info.control_plane_api_url)
        == normalize_server_url(MANAGED_CLOUD_API_URL)
    ):
        return "managed_cloud"
    return "server"


async def _login_managed_cloud(
    *,
    credential_store: CredentialStore,
    timeout: float,
    non_interactive: bool,
    no_browser: bool,
    username: str | None,
    password_stdin: bool,
    api_key_stdin: bool,
) -> CommandResult:
    """Authorize with managed cloud and connect to the selected workspace."""
    _reject_control_plane_password(username, password_stdin)
    if api_key_stdin:
        raise CLIError(
            "invalid_arguments",
            "Bare managed-cloud login does not accept --api-key-stdin.",
            hint="Pass the workspace URL when logging in with an API key.",
        )
    if non_interactive:
        raise CLIError(
            "interaction_required",
            "Managed-cloud device login requires interaction.",
            hint="Run `kitaru login` in an interactive terminal.",
        )

    session = ControlPlaneSession(
        MANAGED_CLOUD_API_URL,
        credential_store,
        timeout=timeout,
    )
    try:
        device_login = await session.device_login_with_metadata(
            open_browser=not no_browser,
            prompt=_show_device_prompt,
        )
        workspace_id = _get_selected_workspace_id(device_login.device_metadata or {})
        workspace = await _wait_for_managed_workspace(
            session,
            workspace_id,
            device_login.access_token,
        )
    finally:
        await session.close()

    server_url = _validate_managed_server_url(cast(str, workspace.server_url))
    client = KitaruAPIClient(
        base_url=server_url,
        timeout=timeout,
        analytics_source=AnalyticsSource.CLI,
    )
    try:
        info = await client.info.get()
        if (
            info.auth_scheme is not AuthScheme.CONTROL_PLANE
            or info.id != workspace_id
            or info.control_plane_api_url != MANAGED_CLOUD_API_URL
        ):
            raise CLIError(
                "invalid_configuration",
                f"Managed workspace {workspace.name!r} returned inconsistent "
                "Kitaru connection details.",
            )
        await exchange_control_plane_credential(
            client,
            server_url,
            credential_store,
            MANAGED_CLOUD_API_URL,
            device_login.access_token,
        )
        set_server_url(server_url)
    except OSError as error:
        raise CLIError(
            "invalid_configuration",
            "Authentication succeeded but local connection state could not be "
            f"stored: {error}",
        ) from error
    finally:
        await client.close()

    return CommandResult(
        item={
            "server_url": server_url,
            "workspace_id": str(workspace.id),
            "workspace_name": workspace.name,
            "auth_scheme": info.auth_scheme.value,
            "authentication": "authenticated",
            "credential_kind": "device",
            "credential_stored": True,
        },
        next_actions=["Run `kitaru status` to inspect the managed workspace."],
    )


def _get_selected_workspace_id(device_metadata: dict[str, str]) -> uuid.UUID:
    """Read the workspace selected in the browser device flow."""
    value = device_metadata.get("tenant_id")
    if value is None:
        raise CLIError(
            "invalid_configuration",
            "Managed-cloud login completed without a selected Kitaru workspace.",
            hint="Run `kitaru login` again and select or create a workspace.",
        )
    try:
        return uuid.UUID(value)
    except ValueError as error:
        raise CLIError(
            "invalid_configuration",
            "Managed-cloud login returned an invalid workspace ID.",
        ) from error


def _validate_managed_server_url(server_url: str) -> str:
    """Validate a managed server URL before forwarding a bearer token."""
    server_url = validate_server_url(server_url, configuration=True)
    if not server_url.startswith("https://"):
        raise CLIError(
            "invalid_configuration",
            "Managed workspace server URLs must use HTTPS.",
        )
    return server_url


async def _wait_for_managed_workspace(
    session: ControlPlaneSession,
    workspace_id: uuid.UUID,
    access_token: str,
) -> ControlPlaneWorkspace:
    """Wait for the selected managed workspace to expose its server URL."""
    waiting = False
    for attempt in range(_WORKSPACE_POLL_ATTEMPTS):
        workspace = await session.get_workspace(workspace_id, access_token)
        if workspace.workspace_type != "kitaru":
            raise CLIError(
                "invalid_configuration",
                "The workspace selected during login is not a Kitaru workspace.",
            )
        if workspace.status == "available" and workspace.server_url:
            return workspace
        if workspace.status not in {"not_initialized", "pending", "available"}:
            raise CLIError(
                "invalid_configuration",
                f"Managed workspace {workspace.name!r} is {workspace.status}.",
                hint="Open https://cloud.kitaru.ai to inspect the workspace.",
            )
        if attempt == _WORKSPACE_POLL_ATTEMPTS - 1:
            break
        if not waiting:
            write_interaction(
                f"Waiting for managed workspace {workspace.name!r} to be ready."
            )
            waiting = True
        await asyncio.sleep(_WORKSPACE_POLL_INTERVAL_SECONDS)
    raise CLIError(
        "timeout",
        "The managed workspace is taking longer than expected to become ready.",
        hint=(
            "Open https://cloud.kitaru.ai to inspect it, then run `kitaru login` again."
        ),
    )


async def logout(
    *,
    server_url: str | None,
    all_servers: bool,
    credential_store: CredentialStore,
    delete_volumes: bool = False,
    allow_orphan_cleanup: bool = False,
) -> CommandResult:
    """Remove local credentials without changing server state.

    Args:
        server_url: Resolved server whose credential should be removed.
        all_servers: Whether to clear the complete credential store.
        delete_volumes: Whether to delete CLI-owned local deployment data.
        allow_orphan_cleanup: Whether a targetless volume deletion may remove
            labeled resources when ownership state is missing.
        credential_store: Existing secret credential store.

    Returns:
        Logout receipt.
    """
    if all_servers and server_url is not None:
        raise CLIError("invalid_arguments", "SERVER and --all cannot be combined.")
    if all_servers and delete_volumes:
        raise CLIError("invalid_arguments", "--all and --volumes cannot be combined.")
    try:
        if all_servers:
            count = len(credential_store.list())
            credential_store.clear_all()
            return CommandResult(item={"credentials_removed": count, "scope": "all"})
        if server_url is None:
            raise CLIError(
                "invalid_configuration", "No server was resolved for logout."
            )
        orphan_cleanup = (
            allow_orphan_cleanup
            and delete_volumes
            and not local_runtime.has_local_runtime_state()
        )
        if local_runtime.is_local_runtime_url(server_url) or orphan_cleanup:
            item = await local_runtime.stop_local_runtime(delete_volumes=delete_volumes)
            credential_store.clear(server_url)
            set_server_url(None)
            warnings = (
                ["The local Kitaru database and its stored data were deleted."]
                if delete_volumes
                else []
            )
            return CommandResult(item=item, warnings=warnings)
        if delete_volumes:
            raise CLIError(
                "invalid_arguments",
                "--volumes is only valid for the CLI-owned local deployment.",
            )
        existed = credential_store.get(server_url) is not None
        credential_store.clear(server_url)
    except OSError as error:
        raise CLIError(
            "invalid_configuration", f"Could not update the credential store: {error}"
        ) from error
    return CommandResult(
        item={
            "server_url": server_url,
            "credential_removed": existed,
        }
    )


async def _login_local(
    *,
    client: KitaruAPIClient,
    server_url: str,
    store: CredentialStore,
    username: str | None,
    password_stdin: bool,
    api_key_stdin: bool,
    non_interactive: bool,
    no_browser: bool,
    stdin: TextIO,
    password_prompt: Callable[[str], str],
) -> tuple[str, str]:
    """Run one of the local-auth credential flows."""
    if api_key_stdin:
        if username:
            raise CLIError(
                "invalid_arguments", "--username cannot be used with --api-key-stdin."
            )
        api_key = _read_secret(stdin, "API key")
        await client.auth.exchange_api_key(api_key)
        store.set_api_key(server_url, api_key)
        return "authenticated", "api_key"
    if password_stdin and not username:
        raise CLIError("invalid_arguments", "--password-stdin requires --username.")
    if username:
        if password_stdin:
            password = _read_secret(stdin, "password")
        elif non_interactive:
            raise CLIError(
                "interaction_required",
                "Password login requires a hidden prompt or --password-stdin.",
            )
        else:
            password = password_prompt("Password: ")
            if not password:
                raise CLIError("invalid_arguments", "Password cannot be empty.")
        response = await client.auth.login(username, password)
        store.set_token(server_url, ApiToken.from_response(response))
        return "authenticated", "password"
    if password_stdin:
        raise CLIError("invalid_arguments", "--password-stdin requires --username.")
    if non_interactive:
        raise CLIError(
            "interaction_required",
            "Local device login requires interaction.",
            hint="Use --username with --password-stdin or --api-key-stdin.",
        )
    await device_login(
        client,
        server_url,
        store,
        open_browser=not no_browser,
        prompt=_show_device_prompt,
    )
    return "authenticated", "device"


def _read_secret(stream: TextIO, label: str) -> str:
    """Read exactly one non-empty secret line from standard input."""
    value = stream.readline().rstrip("\r\n")
    if not value:
        raise CLIError("invalid_arguments", f"{label} from stdin cannot be empty.")
    return value


def _show_device_prompt(
    authorization: DeviceAuthorizationResponse | ControlPlaneDeviceAuthorization,
) -> None:
    """Show a device verification instruction without exposing its grant code."""
    if isinstance(authorization, ControlPlaneDeviceAuthorization):
        uri = authorization.verification_uri_complete or authorization.verification_uri
    else:
        uri = authorization.verification_uri_complete
    message = f"Open {uri} to continue."
    write_interaction(message)


def _reject_auth_inputs(
    *,
    username: str | None,
    password_stdin: bool,
    api_key_stdin: bool,
    scheme: AuthScheme,
) -> None:
    """Reject credentials supplied to a server that does not use them."""
    if username or password_stdin or api_key_stdin:
        raise CLIError(
            "invalid_arguments",
            f"Server authentication scheme {scheme.value!r} does not accept "
            "these credentials.",
        )


def _reject_control_plane_password(username: str | None, password_stdin: bool) -> None:
    """Reject local password options for control-plane authentication."""
    if username or password_stdin:
        raise CLIError(
            "invalid_arguments",
            "Control-plane login does not accept --username or --password-stdin.",
        )
