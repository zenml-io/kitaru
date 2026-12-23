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
"""Throttled progress reporting for a running import task."""

import asyncio
import logging
import time
import uuid
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

from kitaru.api_models.v1.imports import ImportPhase, ImportStats
from kitaru.api_models.v1.task import TaskUpdateRequest
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError

__all__ = [
    "ImportProgress",
    "RateLimitListener",
    "fail_on_rate_limits",
    "get_rate_limit_listener",
    "listen_for_rate_limits",
    "waits_out_rate_limits",
]

logger = logging.getLogger(__name__)

REPORT_INTERVAL_SECONDS = 5.0
MIN_REPORT_GAP_SECONDS = 1.0

RateLimitListener = Callable[[float], Awaitable[None]]

# A server without progress reports (404, 405), a superseded attempt (409), or
# a rejected body (422) answers the same way on every retry.
_FINAL_STATUSES = frozenset({404, 405, 409, 422})
_rate_limit_listener: ContextVar[RateLimitListener | None] = ContextVar(
    "kitaru_import_rate_limit_listener", default=None
)


_waits_out_rate_limits: ContextVar[bool] = ContextVar(
    "kitaru_import_waits_out_rate_limits", default=True
)


def waits_out_rate_limits() -> bool:
    """Return whether rate-limited calls in this context wait and retry.

    Returns:
        False inside `fail_on_rate_limits`, True otherwise.
    """
    return _waits_out_rate_limits.get()


@contextmanager
def fail_on_rate_limits() -> Generator[None, None, None]:
    """Raise rate-limit errors inside the block instead of waiting them out.

    Yields:
        None.
    """
    token = _waits_out_rate_limits.set(False)
    try:
        yield
    finally:
        _waits_out_rate_limits.reset(token)


def get_rate_limit_listener() -> RateLimitListener | None:
    """Return the listener notified of rate-limit waits in the current context.

    Returns:
        Listener taking the wait in seconds, None outside a reporting import.
    """
    return _rate_limit_listener.get()


@contextmanager
def listen_for_rate_limits(listener: RateLimitListener) -> Generator[None, None, None]:
    """Notify a listener of every rate-limit wait started inside the block.

    Tasks created inside the block copy the context, so concurrent fetches an
    importer starts there notify the listener too.

    Args:
        listener: Listener taking the wait in seconds.

    Yields:
        Nothing.
    """
    token = _rate_limit_listener.set(listener)
    try:
        yield
    finally:
        _rate_limit_listener.reset(token)


class ImportProgress:
    """Pushes partial import stats to the task while it runs.

    Reports are throttled: a phase change or rate-limit wait reports at most
    once per ``min_gap`` seconds and counter changes at most once per
    ``interval`` seconds. A failed report never fails the import, and a
    server that rejects reports stops receiving them.
    """

    def __init__(
        self,
        client: KitaruAPIClient,
        task_id: uuid.UUID,
        snapshot: Callable[[], ImportStats],
        interval: float = REPORT_INTERVAL_SECONDS,
        min_gap: float = MIN_REPORT_GAP_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Initialize the reporter.

        Args:
            client: Task-token API client.
            task_id: Id of the running import task.
            snapshot: Builds the stats gathered so far.
            interval: Seconds between counter reports.
            min_gap: Minimum seconds between any two reports.
            clock: Monotonic clock in seconds.
        """
        self._client = client
        self._task_id = task_id
        self._snapshot = snapshot
        self._interval = interval
        self._min_gap = min_gap
        self._clock = clock
        self._phase = ImportPhase.DISCOVERING
        self._entered: set[ImportPhase] = {self._phase}
        self._rate_limited_until: datetime | None = None
        self._last_report: float | None = None
        self._enabled = True
        self._lock = asyncio.Lock()

    def get_stats(self) -> ImportStats:
        """Build the stats a report carries now.

        Returns:
            Stats gathered so far with the current phase.
        """
        phase = self._phase
        rate_limited_until = self._rate_limited_until
        if rate_limited_until is not None and rate_limited_until <= datetime.now(UTC):
            rate_limited_until = None
        if rate_limited_until is not None:
            phase = ImportPhase.RATE_LIMITED
        return self._snapshot().model_copy(
            update={"phase": phase, "rate_limited_until": rate_limited_until}
        )

    async def set_phase(self, phase: ImportPhase) -> None:
        """Move to a phase, reporting the change unless one was just sent.

        Args:
            phase: Phase the import entered.
        """
        if phase is self._phase:
            return
        self._phase = phase
        # Imports alternate between fetching and ingesting per payload, so
        # only a phase entered for the first time skips the regular interval.
        first = phase not in self._entered
        self._entered.add(phase)
        await self._report(self._min_gap if first else self._interval)

    async def tick(self) -> None:
        """Report the counters when the interval has elapsed since the last report."""
        await self._report(self._interval)

    async def note_rate_limited(self, seconds: float) -> None:
        """Record a rate-limit wait and report it unless a report was just sent.

        Args:
            seconds: Seconds the provider asked the import to wait.
        """
        now = datetime.now(UTC)
        until = now + timedelta(seconds=seconds)
        waiting = (
            self._rate_limited_until is not None and self._rate_limited_until > now
        )
        if self._rate_limited_until is None or until > self._rate_limited_until:
            self._rate_limited_until = until
        # The very first provider request may stall immediately after discovery
        # starts. Report it even if the normal progress interval has not elapsed.
        await self._report(self._min_gap if waiting else 0)

    async def _report(self, gap: float) -> None:
        """Send the current stats when at least gap seconds passed since the last.

        Args:
            gap: Seconds that must have passed since the last report.
        """
        now = self._clock()
        if not self._enabled or (
            self._last_report is not None and now - self._last_report < gap
        ):
            return
        # Concurrent fetches report rate limits at once; one report suffices
        # and the others must not queue behind a slow request.
        if self._lock.locked():
            return
        async with self._lock:
            self._last_report = now
            try:
                await self._client.tasks.update(
                    self._task_id,
                    TaskUpdateRequest(result=self.get_stats().model_dump(mode="json")),
                )
            except APIError as exc:
                if exc.status_code in _FINAL_STATUSES:
                    logger.info("Import progress reports stopped: %s", exc)
                    self._enabled = False
                else:
                    logger.warning("Import progress report failed: %s", exc)
            except Exception as exc:
                # Progress is advisory, so no transport or decoding error may
                # end the import that is reporting it.
                logger.warning("Import progress report failed: %s", exc)
