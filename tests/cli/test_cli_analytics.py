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
"""Tests for client-side CLI lifecycle analytics events."""

import json
from typing import Any

import httpx
import pytest

from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.environment import get_environment
from kitaru.cli import app as app_module
from kitaru.cli import auth as auth_commands
from kitaru.cli import root_commands
from kitaru.cli.analytics import LoginTarget, report_install, report_login
from kitaru.cli.output import CLIError, CommandResult
from kitaru.client.config import (
    ENV_CLIENT_ANALYTICS_DEBUG,
    get_analytics_id,
    get_client_id,
    set_server_url,
)


def _recording_client(
    *, debug: bool = False
) -> tuple[AnalyticsClient, list[httpx.Request]]:
    """Build an analytics client whose requests stay in memory."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    client = AnalyticsClient(debug=debug)
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=httpx.MockTransport(handler)
    )
    return client, requests


async def test_installer_run_sends_one_event_joinable_to_usage_and_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Group install with later usage via analytics_id and keep the login id."""
    monkeypatch.setenv("KITARU_INSTALL_METHOD", "script")
    client, requests = _recording_client()

    await report_install("project", client)

    assert len(requests) == 1
    assert requests[0].headers["Source-Context"] == "kitaru-cli"
    (message,) = json.loads(requests[0].content)
    assert message["event"] == "Install Script Completed"
    assert message["user_id"] == str(get_analytics_id())
    assert message["properties"]["client_id"] == str(get_analytics_id())
    assert message["properties"]["login_client_id"] == str(get_client_id())
    assert message["properties"]["install_method"] == "script"
    assert message["properties"]["install_scope"] == "project"
    assert message["properties"]["environment"] == get_environment()
    assert message["properties"]["new_config"] is True


async def test_rerun_with_existing_config_marks_new_config_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Distinguish upgrades and re-runs from fresh installations."""
    set_server_url("http://localhost:8000")
    monkeypatch.setenv("KITARU_INSTALL_METHOD", "script")
    client, requests = _recording_client()

    await report_install("user", client)

    assert len(requests) == 1
    (message,) = json.loads(requests[0].content)
    assert message["properties"]["new_config"] is False


@pytest.mark.parametrize(("debug_env", "expected"), [(None, False), ("1", True)])
async def test_debug_env_var_controls_debug_flag(
    monkeypatch: pytest.MonkeyPatch, debug_env: str | None, expected: bool
) -> None:
    """Forward KITARU_CLIENT_ANALYTICS_DEBUG to the default AnalyticsClient."""
    monkeypatch.setenv("KITARU_INSTALL_METHOD", "script")
    if debug_env is not None:
        monkeypatch.setenv(ENV_CLIENT_ANALYTICS_DEBUG, debug_env)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    def build_client(*, debug: bool = False, timeout: float = 3.0) -> AnalyticsClient:
        client = AnalyticsClient(debug=debug, timeout=timeout)
        client._http = httpx.AsyncClient(
            base_url="https://analytics.test", transport=httpx.MockTransport(handler)
        )
        return client

    monkeypatch.setattr("kitaru.cli.analytics.AnalyticsClient", build_client)

    await report_install("user")

    assert len(requests) == 1
    (message,) = json.loads(requests[0].content)
    assert message["debug"] is expected


@pytest.mark.parametrize(
    "environment",
    [
        {},
        {"KITARU_INSTALL_METHOD": "script", "DO_NOT_TRACK": "1"},
        {"KITARU_INSTALL_METHOD": "script", "KITARU_DISABLE_CLIENT_ANALYTICS": "1"},
    ],
)
async def test_manual_setup_and_opt_out_send_nothing(
    monkeypatch: pytest.MonkeyPatch, environment: dict[str, str]
) -> None:
    """Stay silent outside the installer and when analytics are disabled."""
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    client, requests = _recording_client()

    await report_install("user", client)
    await client.aclose()

    assert requests == []


async def test_unreachable_analytics_server_does_not_fail_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Swallow delivery failures."""
    monkeypatch.setenv("KITARU_INSTALL_METHOD", "script")

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("unreachable", request=request)

    client = AnalyticsClient()
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=httpx.MockTransport(handler)
    )

    await report_install("user", client)


@pytest.mark.parametrize(
    ("login_target", "auth_scheme", "credential_kind"),
    [
        ("managed_cloud", "control_plane", "device"),
        ("local", "none", "none"),
        ("server", "local", "api_key"),
    ],
)
async def test_login_sends_anonymous_event_joinable_to_install(
    monkeypatch: pytest.MonkeyPatch,
    login_target: LoginTarget,
    auth_scheme: str,
    credential_kind: str,
) -> None:
    """Emit Login Completed with the same analytics and login ids as install."""
    monkeypatch.setenv("KITARU_INSTALL_METHOD", "script")
    install_client, install_requests = _recording_client()
    await report_install("user", install_client)
    (install_message,) = json.loads(install_requests[0].content)

    login_client, login_requests = _recording_client()
    await report_login(
        login_target=login_target,
        auth_scheme=auth_scheme,
        credential_kind=credential_kind,
        client=login_client,
    )

    assert len(login_requests) == 1
    assert login_requests[0].headers["Source-Context"] == "kitaru-cli"
    (login_message,) = json.loads(login_requests[0].content)
    assert login_message["event"] == "Login Completed"
    assert login_message["user_id"] == install_message["user_id"]
    assert (
        login_message["properties"]["client_id"]
        == install_message["properties"]["client_id"]
    )
    assert (
        login_message["properties"]["login_client_id"]
        == install_message["properties"]["login_client_id"]
    )
    assert login_message["properties"]["login_target"] == login_target
    assert login_message["properties"]["auth_scheme"] == auth_scheme
    assert login_message["properties"]["credential_kind"] == credential_kind
    assert login_message["properties"]["environment"] == get_environment()
    assert "account_id" not in login_message["properties"]
    assert "server_url" not in login_message["properties"]


@pytest.mark.parametrize("opt_out", ["DO_NOT_TRACK", "KITARU_DISABLE_CLIENT_ANALYTICS"])
async def test_login_respects_client_analytics_opt_out(
    monkeypatch: pytest.MonkeyPatch, opt_out: str
) -> None:
    """Stay silent when client analytics are disabled."""
    monkeypatch.setenv(opt_out, "1")
    client, requests = _recording_client()

    await report_login(
        login_target="managed_cloud",
        auth_scheme="control_plane",
        credential_kind="device",
        client=client,
    )
    await client.aclose()

    assert requests == []


@pytest.mark.parametrize(("debug_env", "expected"), [(None, False), ("1", True)])
async def test_login_forwards_debug_env_var(
    monkeypatch: pytest.MonkeyPatch, debug_env: str | None, expected: bool
) -> None:
    """Forward KITARU_CLIENT_ANALYTICS_DEBUG on login events too."""
    if debug_env is not None:
        monkeypatch.setenv(ENV_CLIENT_ANALYTICS_DEBUG, debug_env)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    def build_client(*, debug: bool = False, timeout: float = 3.0) -> AnalyticsClient:
        client = AnalyticsClient(debug=debug, timeout=timeout)
        client._http = httpx.AsyncClient(
            base_url="https://analytics.test", transport=httpx.MockTransport(handler)
        )
        return client

    monkeypatch.setattr("kitaru.cli.analytics.AnalyticsClient", build_client)

    await report_login(
        login_target="managed_cloud",
        auth_scheme="control_plane",
        credential_kind="device",
    )

    assert len(requests) == 1
    (message,) = json.loads(requests[0].content)
    assert message["debug"] is expected


async def test_unreachable_analytics_server_does_not_fail_login() -> None:
    """Swallow delivery failures on login."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("unreachable", request=request)

    client = AnalyticsClient()
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=httpx.MockTransport(handler)
    )

    await report_login(
        login_target="managed_cloud",
        auth_scheme="control_plane",
        credential_kind="device",
        client=client,
    )


@pytest.mark.parametrize(
    ("argv", "item", "expected_target", "expected_scheme", "expected_kind"),
    [
        (
            ["login", "--output", "json"],
            {
                "server_url": "https://managed.example.com",
                "auth_scheme": "control_plane",
                "credential_kind": "device",
            },
            "managed_cloud",
            "control_plane",
            "device",
        ),
        (
            ["login", "--local", "--output", "json"],
            {"server_url": "http://localhost:8000", "auth_scheme": "none"},
            "local",
            "none",
            "none",
        ),
        (
            ["login", "https://kitaru.example.com", "--output", "json"],
            {
                "server_url": "https://kitaru.example.com",
                "auth_scheme": "local",
                "credential_kind": "api_key",
            },
            "server",
            "local",
            "api_key",
        ),
    ],
)
def test_login_command_reports_completed_event(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    item: dict[str, Any],
    expected_target: str,
    expected_scheme: str,
    expected_kind: str,
) -> None:
    """Report Login Completed with non-sensitive metadata after login succeeds."""
    reported: list[dict[str, Any]] = []

    async def fake_login(**options: Any) -> CommandResult:
        return CommandResult(item=item)

    async def fake_report_login(**kwargs: Any) -> None:
        reported.append(kwargs)

    monkeypatch.setattr(auth_commands, "login", fake_login)
    monkeypatch.setattr(root_commands, "report_login", fake_report_login)

    assert app_module.main(argv) == 0
    assert reported == [
        {
            "login_target": expected_target,
            "auth_scheme": expected_scheme,
            "credential_kind": expected_kind,
        }
    ]


def test_failed_login_command_does_not_report_analytics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip Login Completed when authentication fails."""
    reported: list[dict[str, Any]] = []

    async def fail_login(**options: Any) -> CommandResult:
        raise CLIError("authentication_failed", "Bad credentials.")

    async def fake_report_login(**kwargs: Any) -> None:
        reported.append(kwargs)

    monkeypatch.setattr(auth_commands, "login", fail_login)
    monkeypatch.setattr(root_commands, "report_login", fake_report_login)

    assert app_module.main(["login", "--output", "json"]) != 0
    assert reported == []
