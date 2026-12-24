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
"""Tests for retrying transient provider failures."""

import asyncio

import httpx
import pytest

from kitaru.task.import_progress import fail_on_rate_limits
from kitaru.task.importer import retry_rate_limited


def _server_error(status_code: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "https://provider.test")
    return httpx.HTTPStatusError(
        "failed", request=request, response=httpx.Response(status_code, request=request)
    )


@pytest.mark.parametrize(
    ("error", "attempts"),
    [
        (httpx.ConnectTimeout(""), 7),
        (httpx.ReadError(""), 7),
        (_server_error(503), 7),
        (_server_error(408), 7),
        (_server_error(400), 1),
    ],
)
async def test_retry_rate_limited_retries_transient_failures(
    monkeypatch: pytest.MonkeyPatch, error: Exception, attempts: int
) -> None:
    sleeps: list[float] = []

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    calls = 0

    async def _call() -> None:
        nonlocal calls
        calls += 1
        raise error

    with pytest.raises(type(error)):
        await retry_rate_limited(_call, lambda exc: None)
    assert calls == attempts
    assert sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0][: attempts - 1]

    calls = 0
    with fail_on_rate_limits(), pytest.raises(type(error)):
        await retry_rate_limited(_call, lambda exc: None)
    assert calls == 1
