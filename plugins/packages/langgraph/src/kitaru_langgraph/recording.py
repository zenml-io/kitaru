#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
"""Invocation-local Kitaru recording lifecycle for LangGraph."""

import asyncio
import json
import logging
import os
import uuid
from collections.abc import Coroutine, Mapping
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from importlib.metadata import version
from itertools import chain
from typing import Any, Protocol, TypeVar

from langchain_core.callbacks.manager import AsyncCallbackManager, CallbackManager
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.messages.ai import UsageMetadata, add_usage
from langchain_core.outputs import ChatGeneration, LLMResult
from langgraph.config import get_config
from langgraph.types import GraphOutput

from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.api_models.v1.replay_config import ReplayOverride
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionOrigin,
    SessionStatus,
    SessionUpdateRequest,
    TokenUsage,
)
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeBatchRequest,
    SessionNodeCreateRequest,
)
from kitaru.api_models.v1.task import AgentTaskDetails
from kitaru.client import KitaruAPIClient

from .capability import UnsupportedWorkerInterruptError
from .capture import CaptureBudget, CapturePolicy, capture_execution_view, capture_value
from .pricing import estimate_cost

ADAPTER_VERSION = version("kitaru-langgraph")
FRAMEWORK = "langgraph"
ROOT_EXTERNAL_ID = "root"
_LOGGER = logging.getLogger(__name__)
_CACHE_WRITE_DETAIL_KEYS = (
    "cache_creation",
    "ephemeral_5m_input_tokens",
    "ephemeral_1h_input_tokens",
)


def _error_text(error: BaseException) -> str:
    """Return a useful stored error message with a class-name fallback."""
    return str(error) or type(error).__name__


@dataclass(frozen=True)
class RecordingFailure:
    """Safe diagnostic for the first contained adapter failure."""

    stage: str
    exception_class: str


@dataclass(frozen=True)
class PendingRun:
    """Public callback data retained until a run completes."""

    external_id: str
    parent_external_id: str
    name: str
    started_at: datetime
    inputs: Any
    node_type: NodeType
    inputs_lossy: bool = False
    requested_model: str | None = None
    model_provider: str | None = None
    interrupted_end: tuple[NodeStatus, datetime] | None = None

    def create_chain_end(
        self, status: NodeStatus, ended_at: datetime
    ) -> SessionNodeCreateRequest:
        """Create a terminal snapshot with the chain's original identity."""
        return SessionNodeCreateRequest(
            external_id=self.external_id,
            parent_external_id=self.parent_external_id,
            node_type=NodeType.SPAN,
            name=self.name,
            status=status,
            started_at=self.started_at,
            ended_at=ended_at,
            inputs=self.inputs,
            outputs=None,
            attributes={},
        )


BridgeResultT = TypeVar("BridgeResultT")


class SyncBridge(Protocol):
    """Minimal bridge contract used by synchronous middleware."""

    def run(self, coroutine: Coroutine[Any, Any, BridgeResultT]) -> BridgeResultT: ...


@dataclass
class InvocationRecorder:
    """Mutable recording state isolated to one graph invocation."""

    client: KitaruAPIClient
    policy: CapturePolicy
    batch_size: int
    task_id: uuid.UUID | None
    replay: ReplayResponse | None
    override: ReplayOverride | None
    effective_input: Any
    captured_input: Any
    config_view: Any
    session_id: uuid.UUID
    started_at: datetime
    budget: CaptureBudget
    history_occurrences: dict[str, int] = field(default_factory=dict)
    history_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    buffer: dict[str, tuple[SessionNodeCreateRequest, int]] = field(
        default_factory=dict
    )
    run_external_ids: dict[uuid.UUID, str] = field(default_factory=dict)
    pending_runs: dict[uuid.UUID, PendingRun] = field(default_factory=dict)
    tool_attempts: dict[uuid.UUID, dict[str, PendingRun]] = field(default_factory=dict)
    run_parents: dict[uuid.UUID, uuid.UUID | None] = field(default_factory=dict)
    failure: RecordingFailure | None = None
    writes_disabled: bool = False
    finished: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    flush_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    sync_bridge: SyncBridge | None = None

    @classmethod
    async def setup(
        cls,
        caller_input: Any,
        config: dict[str, Any] | None,
        *,
        agent_id: uuid.UUID | None,
        agent_version_id: uuid.UUID | None,
        session_name: str | None,
        batch_size: int,
        policy: CapturePolicy,
    ) -> "InvocationRecorder":
        """Resolve execution context and persist the root before delegation."""
        task_value = (os.environ.get("KITARU_TASK_ID") or "").strip()
        task_id = uuid.UUID(task_value) if task_value else None
        if agent_id is None and agent_version_id is None and task_id is None:
            raise ValueError(
                "This run is not inside a Kitaru worker task, so it needs an agent: "
                "pass agent_id=<agent UUID> (or agent_version_id=<version UUID>; "
                "see `kitaru agent get <name>`)."
            )
        client = KitaruAPIClient()
        session_id: uuid.UUID | None = None
        try:
            replay_value = os.environ.get("KITARU_REPLAY_ID")
            replay_id = uuid.UUID(replay_value) if replay_value else None
            replay = await client.replays.get(replay_id) if replay_id else None
            raw_inputs = os.environ.get("KITARU_TASK_INPUTS")
            if raw_inputs is not None:
                effective_input = json.loads(raw_inputs)
            elif task_id is not None:
                task = await client.tasks.get_spec(task_id)
                if not isinstance(task.details, AgentTaskDetails):
                    raise RuntimeError(f"Task {task_id} is not an agent task")
                effective_input = task.details.inputs
            else:
                effective_input = caller_input
            input_capture = capture_value(effective_input, policy)
            config_capture = capture_execution_view(config, policy)
            started_at = datetime.now(UTC)
            session = await client.sessions.create(
                SessionCreateRequest(
                    agent_id=agent_id,
                    agent_version_id=agent_version_id,
                    origin=(
                        SessionOrigin.REPLAY
                        if replay is not None
                        else SessionOrigin.RECORDED
                    ),
                    name=session_name,
                    inputs=input_capture.value,
                    outputs=None,
                    started_at=started_at,
                    metadata={"execution": config_capture.value},
                    framework=FRAMEWORK,
                    adapter_version=ADAPTER_VERSION,
                )
            )
            session_id = session.id
            await client.sessions.ingest_nodes(
                session.id,
                SessionNodeBatchRequest(
                    nodes=[
                        SessionNodeCreateRequest(
                            external_id=ROOT_EXTERNAL_ID,
                            parent_external_id=None,
                            node_type=NodeType.SPAN,
                            name="invoke",
                            status=NodeStatus.IN_PROGRESS,
                            started_at=started_at,
                            inputs=input_capture.value,
                            outputs=None,
                            attributes={"execution": config_capture.value},
                        )
                    ]
                ),
            )
        except BaseException as error:
            if session_id is not None:
                with suppress(BaseException):
                    await client.sessions.update(
                        session_id,
                        SessionUpdateRequest(
                            status=SessionStatus.FAILED,
                            error=type(error).__name__,
                            ended_at=datetime.now(UTC),
                        ),
                    )
            with suppress(BaseException):
                await client.close()
            raise
        return cls(
            client=client,
            policy=policy,
            batch_size=min(batch_size, 500),
            task_id=task_id,
            replay=replay,
            override=replay.override if replay is not None else None,
            effective_input=effective_input,
            captured_input=input_capture.value,
            config_view=config_capture.value,
            session_id=session.id,
            started_at=started_at,
            budget=CaptureBudget(policy),
        )

    def latch(self, stage: str, error: BaseException) -> None:
        """Remember the first recording failure and stop ordinary writes."""
        if self.failure is None:
            self.failure = RecordingFailure(stage, type(error).__name__)
        self.writes_disabled = True

    async def reserve_node_budget(self) -> bool:
        """Reserve one bounded child node slot."""
        async with self.lock:
            return not self.writes_disabled and self.budget.reserve_node()

    async def buffer_node(
        self,
        node: SessionNodeCreateRequest,
        *,
        finishing: tuple[uuid.UUID, PendingRun] | None = None,
    ) -> bool:
        """Return whether the recorder accepted this node for upload."""
        if self.writes_disabled:
            return False
        try:
            size = len(node.model_dump_json().encode())
            limit = self.policy.max_buffer_bytes
            # A UTC end timestamp takes at most 32 bytes. Near the limit,
            # admit a start only if its payload-free completion can fit.
            if node.status is NodeStatus.IN_PROGRESS and size <= limit < size + 32:
                minimum = node.model_copy(
                    update={
                        "status": NodeStatus.COMPLETED,
                        "inputs": None,
                        "ended_at": datetime.max.replace(tzinfo=UTC),
                    }
                )
                if len(minimum.model_dump_json().encode()) > limit:
                    self.budget.dropped_bytes += size
                    return False
            while True:
                async with self.lock:
                    if self.writes_disabled:
                        return False
                    # Replacing a buffered start only costs the difference.
                    previous = self.buffer.get(node.external_id)
                    extra = size - (previous[1] if previous else 0)
                    if self.budget.reserve_bytes(extra):
                        self.buffer[node.external_id] = (node, size)
                        should_flush = len(self.buffer) >= self.batch_size
                        break
                    if size > limit:
                        self.budget.dropped_bytes += extra
                        return False
                # Another callback can refill the buffer during the upload.
                try:
                    await self._flush_buffer(required_bytes=extra)
                except asyncio.CancelledError:
                    # The waiting node hasn't entered the buffer yet. Preserve
                    # chain status without retaining another payload.
                    self.budget.dropped_bytes += size
                    if finishing is not None and node.ended_at is not None:
                        run_id, pending = finishing
                        self.pending_runs[run_id] = replace(
                            pending,
                            inputs=None,
                            interrupted_end=(node.status, node.ended_at),
                        )
                    raise
            if should_flush:
                await self._flush_buffer()
            return True
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            self.latch("node_buffer", error)
            return False

    async def start_chain(
        self,
        *,
        run_id: uuid.UUID,
        parent_run_id: uuid.UUID | None,
        name: str,
        inputs: Any,
    ) -> None:
        """Map the outer graph to the root or buffer a nested chain span."""
        if self.writes_disabled:
            return
        if parent_run_id is None and not self.run_external_ids:
            self.run_parents[run_id] = None
            self.run_external_ids[run_id] = ROOT_EXTERNAL_ID
            self._track_tool_attempts(run_id, ROOT_EXTERNAL_ID, self.started_at, inputs)
            return
        if not await self.reserve_node_budget():
            return
        self.run_parents[run_id] = parent_run_id
        external_id = str(run_id)
        parent_external_id = self.run_external_ids.get(parent_run_id, ROOT_EXTERNAL_ID)
        started_at = datetime.now(UTC)
        captured = capture_value(inputs, self.policy)
        self.run_external_ids[run_id] = external_id
        self.pending_runs[run_id] = PendingRun(
            external_id=external_id,
            parent_external_id=parent_external_id,
            name=name,
            started_at=started_at,
            inputs=captured.value,
            node_type=NodeType.SPAN,
            inputs_lossy=captured.lossy,
        )
        recorded = await self.buffer_node(
            SessionNodeCreateRequest(
                external_id=external_id,
                parent_external_id=parent_external_id,
                node_type=NodeType.SPAN,
                name=name,
                status=NodeStatus.IN_PROGRESS,
                started_at=started_at,
                inputs=captured.value,
                outputs=None,
                attributes={},
            )
        )
        if not recorded:
            # A chain over the byte limit cannot be a parent in the trace.
            self.pending_runs.pop(run_id, None)
            self.run_external_ids[run_id] = parent_external_id
        self._track_tool_attempts(
            run_id, self.run_external_ids[run_id], started_at, inputs
        )

    def _track_tool_attempts(
        self, run_id: uuid.UUID, external_id: str, started_at: datetime, inputs: Any
    ) -> None:
        """Retain bounded arguments from a tool-call batch."""
        if not isinstance(inputs, list):
            return
        attempts: dict[str, PendingRun] = {}
        for call in inputs[: self.policy.max_collection_items]:
            if not isinstance(call, Mapping) or call.get("type") != "tool_call":
                continue
            call_id = call.get("id")
            name = call.get("name")
            if not isinstance(call_id, str) or not isinstance(name, str):
                continue
            if call_id in attempts:
                # Conflicting IDs cannot be matched to a result reliably.
                return
            arguments = capture_value(call.get("args", {}), self.policy)
            attempts[call_id] = PendingRun(
                external_id=f"{run_id}:{call_id}",
                parent_external_id=external_id,
                name=name,
                started_at=started_at,
                inputs=arguments.value,
                node_type=NodeType.TOOL_CALL,
                inputs_lossy=arguments.lossy,
            )
        if attempts:
            self.tool_attempts[run_id] = attempts

    def _mark_tool_observed(self, run_id: uuid.UUID | None, call_id: str) -> None:
        """Remove an attempt from its callback run and enclosing runs."""
        while run_id is not None:
            self.tool_attempts.get(run_id, {}).pop(call_id, None)
            run_id = self.run_parents.get(run_id)

    async def _record_unexecuted_tools(self, run_id: uuid.UUID, outputs: Any) -> None:
        """Record native results returned without a tool execution callback."""
        attempts = self.tool_attempts.get(run_id)
        if not attempts or not isinstance(outputs, Mapping):
            self.tool_attempts.pop(run_id, None)
            return
        messages = outputs.get("messages")
        if not isinstance(messages, list):
            self.tool_attempts.pop(run_id, None)
            return
        for message in messages[: self.policy.max_collection_items]:
            if not isinstance(message, ToolMessage):
                continue
            attempt = attempts.get(message.tool_call_id)
            if attempt is None:
                continue
            self._mark_tool_observed(run_id, message.tool_call_id)
            if not await self.reserve_node_budget():
                continue
            output = self._encode_tool_result(
                message, inputs_lossy=attempt.inputs_lossy
            )
            await self.buffer_node(
                SessionNodeCreateRequest(
                    external_id=attempt.external_id,
                    parent_external_id=attempt.parent_external_id,
                    node_type=NodeType.TOOL_CALL,
                    name=attempt.name,
                    status=NodeStatus.COMPLETED,
                    started_at=attempt.started_at,
                    ended_at=datetime.now(UTC),
                    inputs=attempt.inputs,
                    outputs=output,
                    tool_name=attempt.name,
                    attributes={"execution": "short_circuited"},
                )
            )
        self.tool_attempts.pop(run_id, None)

    async def finish_chain(
        self, *, run_id: uuid.UUID, outputs: Any, error: BaseException | None
    ) -> None:
        """Update one nested public ancestor when it completes."""
        if error is None and not self.writes_disabled:
            try:
                await self._record_unexecuted_tools(run_id, outputs)
            except asyncio.CancelledError:
                # The chain completed before its short-circuited tools uploaded.
                self.budget.dropped_nodes += len(self.tool_attempts.pop(run_id, {}))
                if pending := self.pending_runs.get(run_id):
                    self.budget.dropped_bytes += capture_value(
                        outputs, self.policy
                    ).encoded_bytes
                    self.pending_runs[run_id] = replace(
                        pending,
                        interrupted_end=(NodeStatus.COMPLETED, datetime.now(UTC)),
                    )
                raise
        else:
            self.tool_attempts.pop(run_id, None)
        self.run_parents.pop(run_id, None)
        pending = self.pending_runs.pop(run_id, None)
        if pending is None or self.writes_disabled:
            return
        status = NodeStatus.FAILED if error is not None else NodeStatus.COMPLETED
        ended_at = datetime.now(UTC)
        node = pending.create_chain_end(status, ended_at)
        if error is not None:
            captured = capture_value(_error_text(error), self.policy).value
            node.error = captured if isinstance(captured, str) else type(error).__name__
        else:
            node.outputs = capture_value(outputs, self.policy).value
        finishing = (run_id, pending)
        if await self.buffer_node(node, finishing=finishing) or self.writes_disabled:
            return
        # A start may already be on the server. Close it even when the
        # complete snapshot is too large for an otherwise empty buffer.
        node.inputs = node.outputs = None
        if error is not None:
            for text in (node.error, type(error).__name__, None):
                node.error = text
                if len(node.model_dump_json().encode()) <= self.policy.max_buffer_bytes:
                    break
        await self.buffer_node(node, finishing=finishing)

    async def start_call(
        self,
        *,
        run_id: uuid.UUID,
        parent_run_id: uuid.UUID | None,
        name: str,
        inputs: Any,
        node_type: NodeType,
        requested_model: str | None = None,
        model_provider: str | None = None,
        tool_call_id: str | None = None,
    ) -> None:
        """Reserve one observable model or tool call."""
        if tool_call_id is not None:
            self._mark_tool_observed(parent_run_id, tool_call_id)
        if run_id in self.pending_runs:
            return
        if not await self.reserve_node_budget():
            return
        self.run_parents[run_id] = parent_run_id
        captured = capture_value(inputs, self.policy)
        self.pending_runs[run_id] = PendingRun(
            external_id=str(run_id),
            parent_external_id=self.run_external_ids.get(
                parent_run_id, ROOT_EXTERNAL_ID
            ),
            name=name,
            started_at=datetime.now(UTC),
            inputs=captured.value,
            node_type=node_type,
            inputs_lossy=captured.lossy,
            requested_model=requested_model,
            model_provider=model_provider,
        )

    def _encode_tool_result(self, result: Any, *, inputs_lossy: bool) -> dict[str, Any]:
        """Encode a native result and mark lossy arguments as non-replayable."""
        from .codec import encode_tool_outcome

        output = encode_tool_outcome(result, policy=self.policy)
        if inputs_lossy:
            output["replayable"] = False
            output["loss_reasons"] = list(
                dict.fromkeys([*output.get("loss_reasons", []), "lossy_tool_arguments"])
            )
        return output

    async def finish_call(
        self,
        *,
        run_id: uuid.UUID,
        outputs: Any,
        error: BaseException | None,
    ) -> None:
        """Buffer one completed observable model or tool call."""
        pending = self.pending_runs.pop(run_id, None)
        if pending is None or self.writes_disabled:
            self.run_parents.pop(run_id, None)
            return
        if pending.node_type is NodeType.TOOL_CALL:
            from langgraph.types import Command

            if isinstance(outputs, ToolMessage):
                self._mark_tool_observed(run_id, outputs.tool_call_id)
            if isinstance(outputs, (ToolMessage, Command)):
                output = self._encode_tool_result(
                    outputs, inputs_lossy=pending.inputs_lossy
                )
            else:
                output = capture_value(outputs, self.policy).value
        else:
            output = capture_value(outputs, self.policy).value
        model_fields: dict[str, Any] = (
            {
                **_describe_model_call(pending, outputs),
                "output_text_selector": _get_output_text_selector(output),
            }
            if pending.node_type is NodeType.LLM_CALL
            else {}
        )
        self.run_parents.pop(run_id, None)
        await self.buffer_node(
            SessionNodeCreateRequest(
                external_id=pending.external_id,
                parent_external_id=pending.parent_external_id,
                node_type=pending.node_type,
                name=pending.name,
                status=NodeStatus.FAILED if error is not None else NodeStatus.COMPLETED,
                error=_error_text(error) if error is not None else None,
                started_at=pending.started_at,
                ended_at=datetime.now(UTC),
                inputs=pending.inputs,
                outputs=output if error is None else None,
                tool_name=(
                    pending.name if pending.node_type is NodeType.TOOL_CALL else None
                ),
                attributes=model_fields.pop("attributes", {}),
                **model_fields,
            )
        )

    async def record_tool_substitution(
        self,
        *,
        tool_call_id: str,
        tool_name: str,
        arguments: Any,
        result: Any,
        policy_name: str,
        error: BaseException | None = None,
    ) -> None:
        """Record a middleware short-circuit that emits no live callback."""
        try:
            callbacks = get_config().get("callbacks")
        except RuntimeError:
            callbacks = None
        if isinstance(callbacks, (CallbackManager, AsyncCallbackManager)):
            self._mark_tool_observed(callbacks.parent_run_id, tool_call_id)
        if not await self.reserve_node_budget():
            return
        input_capture = capture_value(arguments, self.policy)
        if error is None:
            from langchain_core.messages import ToolMessage
            from langgraph.types import Command

            from .codec import encode_tool_outcome

            output = (
                encode_tool_outcome(result, policy=self.policy)
                if isinstance(result, (ToolMessage, Command))
                else capture_value(result, self.policy).value
            )
        else:
            output = None
        await self.buffer_node(
            SessionNodeCreateRequest(
                external_id=tool_call_id,
                parent_external_id=ROOT_EXTERNAL_ID,
                node_type=NodeType.TOOL_CALL,
                name=tool_name,
                status=NodeStatus.FAILED if error is not None else NodeStatus.COMPLETED,
                error=_error_text(error) if error is not None else None,
                started_at=datetime.now(UTC),
                ended_at=datetime.now(UTC),
                inputs=input_capture.value,
                outputs=output,
                tool_name=tool_name,
                attributes={"mocked": True, "policy": policy_name},
            )
        )

    async def _flush_buffer(self, *, required_bytes: int = 0) -> None:
        """Flush buffered nodes without holding the mutation lock over I/O."""
        async with self.flush_lock:
            async with self.lock:
                if not self.buffer or self.writes_disabled:
                    return
                # A concurrent upload may already have freed enough space.
                available = self.policy.max_buffer_bytes - self.budget.buffered_bytes
                if required_bytes and required_bytes <= available:
                    return
                items = list(self.buffer.values())
                self.buffer.clear()
            # Concurrent callbacks may have filled more than one batch while
            # an earlier flush was waiting for the server.
            for offset in range(0, len(items), self.batch_size):
                batch = items[offset : offset + self.batch_size]
                try:
                    await self.client.sessions.ingest_nodes(
                        self.session_id,
                        SessionNodeBatchRequest(nodes=[node for node, _ in batch]),
                    )
                except asyncio.CancelledError:
                    # Finalization can retry these idempotent writes. Keep any
                    # newer snapshot that arrived during the cancelled upload.
                    async with self.lock:
                        for node, size in items[offset:]:
                            if node.external_id in self.buffer:
                                self.budget.release_bytes(size)
                            else:
                                self.buffer[node.external_id] = (node, size)
                    raise
                async with self.lock:
                    self.budget.release_bytes(sum(size for _, size in batch))

    async def finalize(
        self, *, result: Any = None, error: BaseException | None = None
    ) -> None:
        """Finish the root and session without replacing the graph outcome."""
        if self.finished:
            return
        self.finished = True
        ended_at = datetime.now(UTC)
        interrupted = _has_interrupt(result)
        output_capture = capture_value(result, self.policy)
        error_text = _error_text(error) if error is not None else None
        node_status = NodeStatus.FAILED if error is not None else NodeStatus.COMPLETED
        session_status = (
            SessionStatus.FAILED if error is not None else SessionStatus.COMPLETED
        )
        if interrupted and self.task_id is not None:
            node_status = NodeStatus.FAILED
            session_status = SessionStatus.FAILED
            error_text = UnsupportedWorkerInterruptError.__name__
        for pending in list(self.pending_runs.values()):
            if pending.interrupted_end is not None:
                end = pending.create_chain_end(*pending.interrupted_end)
                if not await self.buffer_node(end) and not self.writes_disabled:
                    end.inputs = None
                    await self.buffer_node(end)
        metadata: dict[str, Any] = {
            "interrupted": interrupted,
            "recording_truncated": (
                output_capture.truncated
                or self.budget.dropped_nodes > 0
                or self.budget.dropped_bytes > 0
            ),
            "dropped_nodes": self.budget.dropped_nodes,
            "dropped_bytes": self.budget.dropped_bytes,
        }
        if self.failure is None:
            try:
                root = SessionNodeCreateRequest(
                    external_id=ROOT_EXTERNAL_ID,
                    parent_external_id=None,
                    node_type=NodeType.SPAN,
                    name="invoke",
                    status=node_status,
                    error=error_text,
                    started_at=self.started_at,
                    ended_at=ended_at,
                    inputs=self.captured_input,
                    outputs=output_capture.value if error is None else None,
                    attributes={"execution": self.config_view},
                    metadata=metadata,
                )
                await self._flush_buffer()
                await self.client.sessions.ingest_nodes(
                    self.session_id, SessionNodeBatchRequest(nodes=[root])
                )
                await self.client.sessions.update(
                    self.session_id,
                    SessionUpdateRequest(
                        status=session_status,
                        outputs=output_capture.value if error is None else None,
                        error=error_text,
                        ended_at=ended_at,
                        metadata=metadata,
                    ),
                )
            except asyncio.CancelledError:
                raise
            except BaseException as recording_error:
                self.latch("finalize", recording_error)
        if self.failure is not None:
            await self._mark_incomplete(ended_at)
        await self._close()
        if self.failure is not None:
            self.warn(graph_succeeded=error is None)

    async def _close(self) -> None:
        """Close the invocation client without absorbing task cancellation."""
        try:
            await self.client.close()
        except asyncio.CancelledError:
            raise
        except BaseException as close_error:
            self.latch("close", close_error)

    async def _mark_incomplete(self, ended_at: datetime) -> None:
        """Attempt one bounded marker after ordinary recording has stopped."""
        try:
            await self.client.sessions.update(
                self.session_id,
                SessionUpdateRequest(
                    status=SessionStatus.FAILED,
                    error="RecordingIncomplete",
                    ended_at=ended_at,
                    metadata={
                        "recording_incomplete": True,
                        "recording_truncated": True,
                    },
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            return

    def warn(self, *, graph_succeeded: bool) -> None:
        """Attempt one private warning containing only safe structured fields."""
        failure = self.failure
        if failure is None:
            return
        with suppress(BaseException):
            _LOGGER.warning(
                "Kitaru LangGraph recording incomplete",
                extra={
                    "kitaru_stage": failure.stage,
                    "kitaru_exception_class": failure.exception_class,
                    "kitaru_graph_succeeded": graph_succeeded,
                    "kitaru_session_id": str(self.session_id),
                },
            )


def get_text_field(mapping: dict[str, Any] | None, key: str) -> str | None:
    """Return one non-empty string value from a loosely typed mapping."""
    value = mapping.get(key) if mapping else None
    return value if isinstance(value, str) and value else None


def _get_cache_write_tokens(details: Mapping[str, Any]) -> int | None:
    """Sum LangChain's prompt-cache write counts.

    langchain-anthropic zeroes ``cache_creation`` when Anthropic splits the
    writes by cache lifetime and reports each part under its own key.
    """
    counts = [details.get(key) for key in _CACHE_WRITE_DETAIL_KEYS]
    present = [count for count in counts if isinstance(count, int)]
    return sum(present) if present else None


def _get_output_text_selector(output: Any) -> str | None:
    """Select the reply text of a captured ``LLMResult`` with one generation.

    LangChain joins a message's text content blocks into ``generation.text``
    and leaves reasoning and tool-call blocks out. A call that returned several
    generations has no single reply to point at.
    """
    match output:
        case {"generations": [[{"text": str(text)}]]} if text:
            return "/generations/0/0/text"
    return None


def _describe_model_call(pending: PendingRun, response: Any) -> dict[str, Any]:
    """Return model identity, usage, and cost fields for one model node.

    Chat models report the served model, provider, and usage on their response
    messages. The start callback's ``ls_*`` metadata names the requested model
    and fills the provider when a response omits it.
    """
    served_model: str | None = None
    provider = pending.model_provider
    usage: UsageMetadata | None = None
    if isinstance(response, LLMResult):
        for generation in chain.from_iterable(response.generations):
            if not isinstance(generation, ChatGeneration):
                continue
            message = generation.message
            metadata = message.response_metadata
            served_model = served_model or get_text_field(metadata, "model_name")
            provider = get_text_field(metadata, "model_provider") or provider
            if isinstance(message, AIMessage) and message.usage_metadata:
                usage = add_usage(usage, message.usage_metadata)
        served_model = served_model or get_text_field(response.llm_output, "model_name")
    model = served_model or pending.requested_model
    fields: dict[str, Any] = {
        "requested_model": pending.requested_model,
        "model": model,
        "model_provider": provider,
        "attributes": {},
    }
    if usage is None:
        return fields
    tokens = TokenUsage(
        input_tokens=usage["input_tokens"],
        output_tokens=usage["output_tokens"],
        cached_input_tokens=usage.get("input_token_details", {}).get("cache_read"),
        cache_write_input_tokens=_get_cache_write_tokens(
            usage.get("input_token_details", {})
        ),
        reasoning_tokens=usage.get("output_token_details", {}).get("reasoning"),
    )
    cost, cost_attributes = estimate_cost(tokens, model, provider, pending.started_at)
    return {**fields, "tokens": tokens, "cost": cost, "attributes": cost_attributes}


def _has_interrupt(result: Any) -> bool:
    """Detect only locked public LangGraph interrupt return forms."""
    if isinstance(result, GraphOutput):
        return bool(result.interrupts)
    return isinstance(result, dict) and bool(result.get("__interrupt__"))


_ACTIVE_INVOCATION: ContextVar[InvocationRecorder | None] = ContextVar(
    "kitaru_langgraph_invocation", default=None
)


def get_active_invocation() -> InvocationRecorder | None:
    """Return invocation state only while the upstream graph is executing."""
    return _ACTIVE_INVOCATION.get()
