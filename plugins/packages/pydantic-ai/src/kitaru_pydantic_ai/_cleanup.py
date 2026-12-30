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
"""Cancellation-shielded cleanup helpers for PydanticAI recording."""

from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from kitaru.api_models.v1.session import SessionStatus, SessionUpdateRequest
from kitaru.api_models.v1.session_node import NodeStatus


async def run_shielded(coro: Awaitable[Any]) -> None:
    """Run an async cleanup operation shielded from AnyIO cancellation."""
    try:
        from anyio import CancelScope
    except ImportError:
        with suppress(BaseException):
            await coro
        return
    with CancelScope(shield=True), suppress(BaseException):
        await coro


async def cleanup_failed_wrap_run(
    *,
    state: Any,
    setup_complete: bool,
    error_text: str,
    finish: Callable[..., Awaitable[None]],
    close: Callable[[], Awaitable[None]],
) -> None:
    """Finalize an interrupted or failed wrap_run and close its client safely."""
    if state.session_id is not None and not state.finished:
        if setup_complete:
            await run_shielded(
                finish(
                    node_status=NodeStatus.FAILED,
                    session_status=SessionStatus.FAILED,
                    outputs=None,
                    error=error_text,
                )
            )
        else:
            await run_shielded(
                state.client.sessions.update(
                    state.session_id,
                    SessionUpdateRequest(
                        status=SessionStatus.FAILED,
                        error=error_text,
                        ended_at=datetime.now(UTC),
                    ),
                )
            )
    await run_shielded(close())
