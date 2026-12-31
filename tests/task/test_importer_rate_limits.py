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
import math
import uuid
from collections.abc import AsyncGenerator, Iterator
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
def _reset_rate_limit_deadline(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Clear the module and environment deadlines around each test."""
    monkeypatch.delenv("KITARU_TASK_DEADLINE", raising=False)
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


async def test_capped_rate_limit_wait_is_reported_only_if_it_fits_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply the wait cap before checking the deadline and reporting progress."""
    waits: list[float] = []
    sleeps: list[float] = []
    original = _rate_limit_error(retry_after=3600)
    calls = 0

    async def _record_wait(seconds: float) -> None:
        waits.append(seconds)

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async def _call() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise original
        return "done"

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    _set_deadline_in(600)
    assert (
        await retry_rate_limited(_call, _retry_after, on_rate_limited=_record_wait)
        == "done"
    )
    assert waits == sleeps == [300.0]

    calls = 0
    _set_deadline_in(60)
    with pytest.raises(RateLimitError) as raised:
        await retry_rate_limited(_call, _retry_after, on_rate_limited=_record_wait)
    assert raised.value is original
    assert waits == sleeps == [300.0]


_INVALID_RETRY_AFTER = [math.nan, math.inf, -math.inf, -5]


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record asyncio.sleep durations instead of sleeping."""
    recorded: list[float] = []

    async def _sleep(seconds: float) -> None:
        recorded.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    return recorded


@pytest.mark.parametrize(
    ("retry_after", "expected"),
    [*((value, 60) for value in _INVALID_RETRY_AFTER), (0, 0)],
)
async def test_invalid_retry_after_falls_back_to_60_seconds(
    sleeps: list[float], retry_after: float, expected: float
) -> None:
    """An invalid retry_after waits 60 seconds, while zero stays valid."""
    calls = 0

    async def _call() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise _rate_limit_error(retry_after=retry_after)
        return "done"

    assert await retry_rate_limited(_call, _retry_after) == "done"
    assert sleeps == [expected]


@pytest.mark.parametrize("retry_after", _INVALID_RETRY_AFTER)
async def test_invalid_retry_after_past_the_deadline_raises_without_sleeping(
    sleeps: list[float], retry_after: float
) -> None:
    """The 60 second fallback is checked against the deadline."""
    original = _rate_limit_error(retry_after=retry_after)

    async def _call() -> None:
        raise original

    _set_deadline_in(30)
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


_GUARD_SECONDS = 5.0


class _Batch:
    """Batch that runs until a test finishes or fails it."""

    def __init__(self, value: str) -> None:
        """Prepare a batch that returns value once released."""
        self.value = value
        self.started = asyncio.Event()
        self.outcome: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        self.canceled = False

    async def run(self) -> str:
        """Wait for the outcome and record a cancellation."""
        self.started.set()
        try:
            return await self.outcome
        except asyncio.CancelledError:
            self.canceled = True
            raise

    async def finish(self) -> None:
        """Let the batch succeed and give the stream time to notice."""
        self.outcome.set_result(self.value)
        await _settle()

    async def fail(self, error: Exception) -> None:
        """Fail the batch and give the stream time to notice."""
        self.outcome.set_exception(error)
        await _settle()


async def _settle() -> None:
    """Run every callback that is ready on the event loop."""
    for _ in range(10):
        await asyncio.sleep(0)


async def _drain(stream: AsyncGenerator[str, None], results: list[str]) -> None:
    """Append every result of a stream to results."""
    async for result in stream:
        results.append(result)


def _start_consumer(
    batches: list[_Batch], results: list[str] | None = None
) -> asyncio.Task[None]:
    """Consume the batches concurrently in a background task."""
    stream = stream_bounded([batch.run() for batch in batches], concurrency=3)
    return asyncio.create_task(_drain(stream, [] if results is None else results))


async def test_later_rate_limit_is_raised_at_the_deadline() -> None:
    """A later 429 surfaces at the deadline and cancels the running head."""
    head = _Batch("head")
    original = _rate_limit_error(retry_after=60)

    async def _limited() -> str:
        raise original

    loop = asyncio.get_running_loop()
    deadline = loop.time() + 0.1
    importer._RATE_LIMIT_DEADLINE.set(deadline)
    stream = stream_bounded(
        [head.run(), retry_rate_limited(_limited, _retry_after)], concurrency=2
    )
    with pytest.raises(RateLimitError) as raised:
        async with asyncio.timeout(_GUARD_SECONDS):
            await anext(stream)
    assert raised.value is original
    # Event loop timers may fire up to one clock tick early.
    assert loop.time() >= deadline - 0.02
    assert head.canceled


async def test_later_failure_after_the_deadline_is_raised_immediately() -> None:
    """A later batch failing after the deadline surfaces without waiting."""
    head, later = _Batch("head"), _Batch("later")
    error = ValueError("late failure")
    _set_deadline_in(-1)
    async with asyncio.timeout(_GUARD_SECONDS):
        consumer = _start_consumer([head, later])
        await later.started.wait()
        await _settle()
        assert not consumer.done()

        await later.fail(error)
        with pytest.raises(ValueError) as raised:
            await consumer
    assert raised.value is error
    assert head.canceled


@pytest.mark.parametrize(
    "deadline_in", [60.0, None], ids=["before-deadline", "no-deadline"]
)
async def test_head_is_yielded_before_a_later_error(
    deadline_in: float | None,
) -> None:
    """Without a passed deadline, the head's result precedes a later error."""
    head, later = _Batch("head"), _Batch("later")
    error = _rate_limit_error()
    if deadline_in is not None:
        _set_deadline_in(deadline_in)
    results: list[str] = []
    async with asyncio.timeout(_GUARD_SECONDS):
        consumer = _start_consumer([head, later], results)
        await later.started.wait()

        await later.fail(error)
        assert not consumer.done()
        await head.finish()
        with pytest.raises(RateLimitError) as raised:
            await consumer
    assert raised.value is error
    assert results == ["head"]


@pytest.mark.parametrize("deadline_in", [-1.0, 0.02], ids=["passed", "passing"])
async def test_results_stay_in_order_after_the_deadline(deadline_in: float) -> None:
    """After the deadline, successful results still arrive in input order."""
    batches = [_Batch(str(index)) for index in range(4)]
    _set_deadline_in(deadline_in)
    results: list[str] = []
    async with asyncio.timeout(_GUARD_SECONDS):
        consumer = _start_consumer(batches, results)
        await batches[2].started.wait()
        await asyncio.sleep(0.05)

        await batches[2].finish()
        await batches[1].finish()
        assert results == []
        assert not consumer.done()
        await batches[0].finish()
        await batches[3].finish()
        await consumer
    assert results == ["0", "1", "2", "3"]


@pytest.mark.parametrize(
    "deadline_in", [None, 60.0, -1.0], ids=["no-deadline", "before", "after"]
)
async def test_canceling_a_waiting_consumer_cancels_every_batch(
    deadline_in: float | None,
) -> None:
    """Canceling a consumer blocked on the head cancels every running batch."""
    batches = [_Batch(str(index)) for index in range(3)]
    if deadline_in is not None:
        _set_deadline_in(deadline_in)
    async with asyncio.timeout(_GUARD_SECONDS):
        consumer = _start_consumer(batches)
        await batches[2].started.wait()
        await _settle()

        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer
    assert all(batch.canceled for batch in batches)


@pytest.mark.parametrize(
    "deadline_in", [None, 60.0, -1.0], ids=["no-deadline", "before", "after"]
)
async def test_closing_the_stream_cancels_every_batch(
    deadline_in: float | None,
) -> None:
    """Closing a paused stream cancels every running batch."""
    batches = [_Batch(str(index)) for index in range(3)]
    if deadline_in is not None:
        _set_deadline_in(deadline_in)
    stream = stream_bounded([batch.run() for batch in batches], concurrency=3)
    async with asyncio.timeout(_GUARD_SECONDS):
        await batches[0].finish()
        assert await anext(stream) == "0"
        await batches[2].started.wait()

        await stream.aclose()
    assert all(batch.canceled for batch in batches[1:])


async def test_failed_head_does_not_start_a_new_batch() -> None:
    """An already failed head raises before a newly queued batch starts."""
    a, b, c = _Batch("a"), _Batch("b"), _Batch("c")
    error = ValueError("b failed")
    stream = stream_bounded([a.run(), b.run(), c.run()], concurrency=2)
    async with asyncio.timeout(_GUARD_SECONDS):
        await a.finish()
        assert await anext(stream) == "a"
        await b.fail(error)
        with pytest.raises(ValueError) as raised:
            await anext(stream)
    assert raised.value is error
    assert not c.started.is_set()


async def test_later_failure_past_the_deadline_does_not_start_a_new_batch() -> None:
    """Past the deadline, a known later failure starts no new batch."""
    a, b, c, d = _Batch("a"), _Batch("b"), _Batch("c"), _Batch("d")
    error = ValueError("c failed")
    _set_deadline_in(60)
    stream = stream_bounded([a.run(), b.run(), c.run(), d.run()], concurrency=3)
    async with asyncio.timeout(_GUARD_SECONDS):
        await a.finish()
        assert await anext(stream) == "a"
        await c.fail(error)
        _set_deadline_in(-1)
        with pytest.raises(ValueError) as raised:
            await anext(stream)
    assert raised.value is error
    assert not d.started.is_set()
    assert b.canceled


_TIMEOUT_SECONDS = 200
_MARGIN_SECONDS = 15
_NOW = 1_800_000_000.0


class _FakeClock:
    """Wall clock that only moves when a test advances it."""

    def __init__(self) -> None:
        """Start at a fixed time."""
        self.now = _NOW

    def time(self) -> float:
        """Return the current fake wall-clock time."""
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _FakeClock:
    """Replace the wall clock the importer reads."""
    fake = _FakeClock()
    monkeypatch.setattr(importer, "time", fake)
    return fake


async def _assert_run_budget(
    monkeypatch: pytest.MonkeyPatch, expected_budget: float
) -> None:
    """Assert run() sets its deadline expected_budget seconds ahead."""
    task_id = uuid.uuid4()
    spec = TaskSpecResponse(
        task_id=task_id,
        kind=TaskKind.IMPORTER,
        timeout_seconds=_TIMEOUT_SECONDS,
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

    assert captured["before"] + expected_budget <= captured["deadline"]
    assert captured["deadline"] <= captured["after"] + expected_budget


async def test_run_sets_the_deadline_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, clock: _FakeClock
) -> None:
    """run() prefers KITARU_TASK_DEADLINE over the task spec timeout."""
    monkeypatch.setenv("KITARU_TASK_DEADLINE", str(clock.now + 120.5))
    await _assert_run_budget(monkeypatch, 120.5 - _MARGIN_SECONDS)


async def test_run_falls_back_to_timeout_seconds_without_a_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run() uses the task spec timeout when KITARU_TASK_DEADLINE is unset."""
    await _assert_run_budget(monkeypatch, _TIMEOUT_SECONDS - _MARGIN_SECONDS)


@pytest.mark.parametrize("value", ["", "soon", "nan", "inf"])
async def test_run_falls_back_to_timeout_seconds_on_an_invalid_deadline(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """run() uses the task spec timeout when KITARU_TASK_DEADLINE is invalid."""
    monkeypatch.setenv("KITARU_TASK_DEADLINE", value)
    await _assert_run_budget(monkeypatch, _TIMEOUT_SECONDS - _MARGIN_SECONDS)


async def test_time_spent_before_run_shortens_the_deadline(
    monkeypatch: pytest.MonkeyPatch, clock: _FakeClock
) -> None:
    """Time between setting KITARU_TASK_DEADLINE and run() is subtracted."""
    monkeypatch.setenv("KITARU_TASK_DEADLINE", str(clock.now + _TIMEOUT_SECONDS))
    clock.now += 45
    await _assert_run_budget(monkeypatch, _TIMEOUT_SECONDS - 45 - _MARGIN_SECONDS)
