#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Process-lifetime state and bounded MCP handler execution."""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import TypeVar

from kitaru.client.api_client import KitaruAPIClient
from kitaru.exports.operation import (
    ExportOperationRevoked,
    ExportOperationState,
    ExportOperationStateMachine,
)
from kitaru.mcp.cache import TTLCache
from kitaru.mcp.models.failure_matrix import GroupRecords
from kitaru.mcp.settings import MCPSettings

ResultT = TypeVar("ResultT")


class MCPServerState:
    """Server settings, an optional Kitaru client, and bounded concurrency.

    A state built without a client runs only tools that need no Kitaru server;
    reading `client` from it raises.
    """

    def __init__(
        self, settings: MCPSettings, client: KitaruAPIClient | None = None
    ) -> None:
        """Create the semaphore from the configured maximum concurrency."""
        self.settings = settings
        self._client = client
        self.semaphore = asyncio.Semaphore(settings.max_concurrency)
        # Cell drill-downs must read the records the visible matrix was built
        # from, so each matrix keeps its records briefly under a snapshot id.
        self.matrix_snapshots: TTLCache[tuple[GroupRecords, ...]] = TTLCache(
            max_entries=4, ttl_seconds=300
        )
        self._handler_deadline: ContextVar[float | None] = ContextVar(
            "kitaru_mcp_handler_deadline", default=None
        )
        self._closed = False
        self._active_exports: dict[
            asyncio.Task[object], ExportOperationStateMachine
        ] = {}

    @property
    def client(self) -> KitaruAPIClient:
        """The Kitaru client.

        Raises:
            RuntimeError: The state was built without a client.
        """
        if self._client is None:
            raise RuntimeError("This MCP server state has no Kitaru client.")
        return self._client

    async def execute(self, operation: Callable[[], Awaitable[ResultT]]) -> ResultT:
        """Run one handler with bounded concurrency and timeout."""
        async with asyncio.timeout(self.settings.handler_timeout) as timeout:
            token = self._handler_deadline.set(timeout.when())
            try:
                async with self.semaphore:
                    return await operation()
            finally:
                self._handler_deadline.reset(token)

    def get_remaining_handler_time(self) -> float | None:
        """Return the remaining time for the current handler, if any."""
        deadline = self._handler_deadline.get()
        if deadline is None:
            return None
        return max(0.0, deadline - asyncio.get_running_loop().time())

    @property
    def active_export_count(self) -> int:
        """Return the number of export workers that have not joined."""
        return len(self._active_exports)

    async def execute_export(
        self,
        operation: Callable[[ExportOperationStateMachine], Awaitable[ResultT]],
    ) -> ResultT:
        """Run an export until revocation is acknowledged or commit finishes."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.handler_timeout
        async with asyncio.timeout_at(deadline):
            await self.semaphore.acquire()
        if self._closed:
            self.semaphore.release()
            raise RuntimeError("The MCP server is closing.")

        export_state = ExportOperationStateMachine()

        async def run() -> ResultT:
            return await operation(export_state)

        worker = asyncio.create_task(run())
        self._active_exports[worker] = export_state
        try:
            try:
                async with asyncio.timeout_at(deadline):
                    return await asyncio.shield(worker)
            except TimeoutError as timeout_error:
                revocation_won = export_state.request_revocation()
                try:
                    result = await self._join_export(worker)
                except ExportOperationRevoked:
                    if (
                        revocation_won
                        and export_state.state is ExportOperationState.CANCELLED
                    ):
                        raise timeout_error from None
                    raise
                if revocation_won:
                    if export_state.state is ExportOperationState.CANCELLED:
                        raise
                    raise RuntimeError(
                        "The export did not acknowledge timeout revocation."
                    ) from None
                return result
            except asyncio.CancelledError as cancellation:
                current = asyncio.current_task()
                if current is not None:
                    current.uncancel()
                revocation_won = export_state.request_revocation()
                try:
                    result = await self._join_export(worker)
                except ExportOperationRevoked:
                    if (
                        revocation_won
                        and export_state.state is ExportOperationState.CANCELLED
                    ):
                        raise cancellation from None
                    raise
                if revocation_won:
                    if export_state.state is ExportOperationState.CANCELLED:
                        raise
                    raise RuntimeError(
                        "The export did not acknowledge caller cancellation."
                    ) from None
                return result
        finally:
            self._active_exports.pop(worker, None)
            self.semaphore.release()

    async def _join_export(self, worker: asyncio.Task[ResultT]) -> ResultT:
        """Join one shielded worker despite repeated caller cancellation."""
        while True:
            try:
                return await asyncio.shield(worker)
            except asyncio.CancelledError:
                if worker.done():
                    return worker.result()
                current = asyncio.current_task()
                if current is not None:
                    current.uncancel()

    async def close(self) -> None:
        """Join active exports, then close the lifecycle client exactly once."""
        if not self._closed:
            self._closed = True
            active = tuple(self._active_exports.items())
            for _, operation in active:
                operation.request_revocation()
            if active:
                await asyncio.gather(
                    *(self._join_export(worker) for worker, _ in active),
                    return_exceptions=True,
                )
            if self._client is not None:
                await self._client.close()
