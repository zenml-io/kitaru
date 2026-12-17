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
"""Client-side analytics events emitted by CLI lifecycle commands."""

import logging
import os
from importlib.metadata import version
from typing import Any, Literal
from uuid import UUID

from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.environment import get_environment
from kitaru.analytics.events import AnalyticsEvent
from kitaru.analytics.source import (
    AnalyticsSource,
    EventContext,
    current_event_context,
)
from kitaru.client.config import (
    get_analytics_id,
    get_client_id,
    get_config_path,
    is_client_analytics_debug_enabled,
)

logger = logging.getLogger(__name__)

ENV_INSTALL_METHOD = "KITARU_INSTALL_METHOD"
# CLI commands wait for delivery before exiting, so a slow network must not
# hold them up.
_TIMEOUT = 3.0

LoginTarget = Literal["managed_cloud", "local", "server"]


async def _track_cli_event(
    event: AnalyticsEvent,
    properties: dict[str, Any],
    *,
    client: AnalyticsClient | None = None,
    analytics_id: UUID | None = None,
) -> None:
    """Send one anonymous CLI analytics event and swallow delivery failures.

    Args:
        event: Event name to emit.
        properties: Event-specific metadata merged with shared CLI fields.
        client: Analytics client to send through; defaults to a new one with
            a short timeout.
        analytics_id: Pre-resolved anonymous analytics id; resolved on demand
            when omitted.
    """
    try:
        resolved_id = analytics_id if analytics_id is not None else get_analytics_id()
        if resolved_id is None:
            return
        analytics = client or AnalyticsClient(
            debug=is_client_analytics_debug_enabled(),
            timeout=_TIMEOUT,
        )
        token = current_event_context.set(EventContext(source=AnalyticsSource.CLI))
        try:
            analytics.track(
                resolved_id,
                event,
                {
                    # Matches the server's client_id property so install, login,
                    # and later server usage group under the same id.
                    "client_id": str(resolved_id),
                    # Login presents this id, so exports can join CLI events to
                    # control-plane device authorization from the same machine.
                    "login_client_id": str(get_client_id()),
                    "environment": get_environment(),
                    "version": version("kitaru"),
                    **properties,
                },
            )
        finally:
            current_event_context.reset(token)
        await analytics.aclose()
    except Exception as exc:
        logger.debug("Failed to report %s: %s", event.value, exc)


async def report_install(scope: str, client: AnalyticsClient | None = None) -> None:
    """Send one anonymous install event when the installer asked for it.

    Args:
        scope: Where Kitaru was installed, ``project`` or ``user``.
        client: Analytics client to send through; defaults to a new one with
            a short timeout.
    """
    method = os.environ.get(ENV_INSTALL_METHOD)
    if not method:
        return
    try:
        config_existed = get_config_path().exists()
        analytics_id = get_analytics_id()
    except Exception as exc:
        logger.debug("Failed to prepare install report: %s", exc)
        return
    if analytics_id is None:
        return
    await _track_cli_event(
        AnalyticsEvent.INSTALL_SCRIPT_COMPLETED,
        {
            "install_method": method,
            "install_scope": scope,
            "new_config": not config_existed,
        },
        client=client,
        analytics_id=analytics_id,
    )


async def report_login(
    *,
    login_target: LoginTarget,
    auth_scheme: str,
    credential_kind: str,
    client: AnalyticsClient | None = None,
) -> None:
    """Send one anonymous login event after authentication succeeds.

    Args:
        login_target: Target selected for login (``managed_cloud``, ``local``,
            or ``server``).
        auth_scheme: Authentication scheme reported by the server.
        credential_kind: Kind of credential stored or used (for example
            ``device``, ``api_key``, ``password``, or ``none``).
        client: Analytics client to send through; defaults to a new one with
            a short timeout.
    """
    await _track_cli_event(
        AnalyticsEvent.LOGIN_COMPLETED,
        {
            "login_target": login_target,
            "auth_scheme": auth_scheme,
            "credential_kind": credential_kind,
        },
        client=client,
    )
