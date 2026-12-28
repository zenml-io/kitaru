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
"""Tests for rate-limit retries against the importer task deadline."""

import asyncio
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast

import pytest

from kitaru.api_models.v1.task import (
    BlobImportSourceSpec,
    ImportTaskDetails,
    ScriptPluginSpec,
    TaskKind,
    TaskSpecResponse,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.task import importer
from kitaru.task.importer import (
    RATE_LIMIT_TIMEOUT_MARGIN_FRACTION,
    RATE_LIMIT_TIMEOUT_MARGIN_SECONDS,
    SessionImportError,
    retry_rate_limited,
    run,
    stream_bounded,
)


class RateLimitError(Exception):
    """Stand-in provider rate-limit error."""

    def __init__(self, label: str, retry_after: float = 0.01) -> None:
        """Store the retry delay on the error."""
        super().__init__(label)
        self.retry_after = retry_after


def _retry_after(exc: Exception) -> float | None:
    """Return the wait for RateLimitError, else None."""
    if isinstance(exc, RateLimitError):
        return exc.retry_after
    return None


def _rate_limit_error(retry_after: float = 0.01, label: str = "429") -> RateLimitError:
    """Build a rate-limit error carrying its retry delay."""
    return RateLimitError(label, retry_after)


@pytest.fixture(autouse=True)
def _reset_rate_limit_deadline() -> Iterator[None]:
    """Clear the module deadline around each test."""
    token = importer._RATE_LIMIT_DEADLINE.set(None)
    try:
        yield
    finally:
        importer._RATE_LIMIT_DEADLINE.reset(token)


def _set_deadline_in(seconds: float) -> None:
    """Set the rate-limit deadline a short interval from now.

    Args:
        seconds: Seconds from the current loop time until the deadline.
    """
    importer._RATE_LIMIT_DEADLINE.set(asyncio.get_running_loop().time() + seconds)


async def test_persistent_rate_limits_raise_before_the_deadline() -> None:
    """Persistent 429s raise the original rate-limit error before the deadline."""
    original = _rate_limit_error(retry_after=0.03)

    async def _call() -> None:
        raise original

    started = asyncio.get_running_loop().time()
    _set_deadline_in(0.12)
    with pytest.raises(RateLimitError) as raised:
        await retry_rate_limited(_call, _retry_after)
    assert raised.value is original
    # Ten retries of 0.03s would outlast the deadline if retries ignored it.
    assert asyncio.get_running_loop().time() - started < 0.25


async def test_slow_retry_is_cut_off_at_the_deadline() -> None:
    """A slow retry is cancelled at the deadline and raises the last 429."""
    last_error = _rate_limit_error(retry_after=0.01, label="last-429")
    calls = 0

    async def _call() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise last_error
        await asyncio.sleep(1)
        raise AssertionError("slow retry should have been cancelled")

    _set_deadline_in(0.08)
    with pytest.raises(RateLimitError) as raised:
        await retry_rate_limited(_call, _retry_after)
    assert raised.value is last_error
    assert calls == 2


async def test_rate_limit_that_clears_before_the_deadline_succeeds() -> None:
    """A 429 that clears shortly before the deadline still succeeds."""
    calls = 0

    async def _call() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise _rate_limit_error(retry_after=0.02)
        await asyncio.sleep(0.01)
        return "done"

    _set_deadline_in(0.2)
    assert await retry_rate_limited(_call, _retry_after) == "done"
    assert calls == 2


async def test_retry_after_past_the_deadline_raises_without_sleeping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry_after past the deadline raises without sleeping."""
    sleeps: list[float] = []

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    original = _rate_limit_error(retry_after=1.0)

    async def _call() -> None:
        raise original

    _set_deadline_in(0.05)
    with pytest.raises(RateLimitError) as raised:
        await retry_rate_limited(_call, _retry_after)
    assert raised.value is original
    assert sleeps == []


async def test_timeout_error_from_the_call_propagates_unchanged() -> None:
    """A TimeoutError raised by the retry itself is not rewritten."""
    calls = 0
    timeout_error = TimeoutError("provider timed out")

    async def _call() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise _rate_limit_error(retry_after=0.01)
        raise timeout_error

    _set_deadline_in(0.5)
    with pytest.raises(TimeoutError) as raised:
        await retry_rate_limited(_call, _retry_after)
    assert raised.value is timeout_error
    assert calls == 2


async def test_slow_first_call_is_not_cut_off() -> None:
    """A slow first call still runs after the deadline has passed."""

    async def _call() -> str:
        await asyncio.sleep(0.08)
        return "done"

    _set_deadline_in(0.03)
    assert await retry_rate_limited(_call, _retry_after) == "done"


async def test_without_a_deadline_retries_until_max_retries() -> None:
    """With no deadline, rate-limit retries still stop at max_retries."""
    calls = 0

    async def _call() -> None:
        nonlocal calls
        calls += 1
        raise _rate_limit_error(retry_after=0)

    with pytest.raises(RateLimitError):
        await retry_rate_limited(_call, _retry_after, max_retries=2)
    assert calls == 3


async def test_deadline_applies_to_calls_started_through_stream_bounded() -> None:
    """Retries started by stream_bounded observe the same deadline."""
    original = _rate_limit_error(retry_after=0.03)

    async def _limited() -> None:
        raise original

    async def _retrying() -> None:
        await retry_rate_limited(_limited, _retry_after)

    started = asyncio.get_running_loop().time()
    _set_deadline_in(0.12)
    with pytest.raises(RateLimitError) as raised:
        async for _ in stream_bounded([_retrying()], 1):
            pass
    assert raised.value is original
    assert asyncio.get_running_loop().time() - started < 0.25


async def test_run_sets_the_deadline_from_timeout_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run() stores a deadline derived from the task spec timeout."""
    timeout_seconds = 200
    task_id = uuid.uuid4()
    spec = TaskSpecResponse(
        task_id=task_id,
        kind=TaskKind.IMPORTER,
        timeout_seconds=timeout_seconds,
        run=None,
        env={},
        secret_env={},
        details=ImportTaskDetails(
            plugin=ScriptPluginSpec(
                entrypoint="importer", blob_id=uuid.uuid4(), sha256="x"
            ),
            source=BlobImportSourceSpec(blob_id=uuid.uuid4(), sha256="y"),
            agent_id=uuid.uuid4(),
            params={},
        ),
    )
    captured: dict[str, float] = {}

    async def _get_spec(requested_task_id: uuid.UUID) -> TaskSpecResponse:
        assert requested_task_id == task_id
        captured["before"] = asyncio.get_running_loop().time()
        return spec

    def _resolve_importer(details: ImportTaskDetails) -> tuple[Any, None]:
        del details
        captured["after"] = asyncio.get_running_loop().time()
        deadline = importer._RATE_LIMIT_DEADLINE.get()
        assert deadline is not None
        captured["deadline"] = deadline
        raise SessionImportError("stop after the deadline is set")

    monkeypatch.setattr(importer, "_resolve_importer", _resolve_importer)
    client = SimpleNamespace(tasks=SimpleNamespace(get_spec=_get_spec))
    with pytest.raises(SessionImportError, match="stop after the deadline is set"):
        await run(cast(KitaruAPIClient, client), str(task_id))

    margin = min(
        RATE_LIMIT_TIMEOUT_MARGIN_SECONDS,
        timeout_seconds * RATE_LIMIT_TIMEOUT_MARGIN_FRACTION,
    )
    expected_budget = timeout_seconds - margin
    assert captured["before"] + expected_budget <= captured["deadline"]
    assert captured["deadline"] <= captured["after"] + expected_budget
