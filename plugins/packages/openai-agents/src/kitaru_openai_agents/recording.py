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
"""Run-scoped Kitaru lifecycle and OpenAI activity recording."""

import asyncio
import contextlib
import inspect
import json
import os
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Generic, TypeVar

from agents import (
    Agent,
    AgentHookContext,
    HandoffOutputItem,
    MessageOutputItem,
    ModelResponse,
    MultiProvider,
    OpenAIChatCompletionsModel,
    OpenAIProvider,
    OpenAIResponsesModel,
    ReasoningItem,
    RunConfig,
    RunContextWrapper,
    RunErrorDetails,
    RunHooks,
    RunResult,
    Tool,
    ToolCallItem,
    ToolCallOutputItem,
    TResponseInputItem,
)
from agents.models import get_default_model
from agents.tool_context import ToolContext
from openai.types.responses import ResponseFunctionToolCall

from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionOrigin,
    SessionResponse,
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

from .capture import (
    MAX_COLLECTION_ITEMS,
    MAX_DEPTH,
    MAX_STRING_BYTES,
)
from .capture import (
    capture_error as _capture_error,
)
from .capture import (
    capture_model_response as _capture_model_response,
)
from .capture import (
    capture_tool_input as _capture_tool_input,
)
from .capture import (
    capture_usage as _capture_usage,
)
from .capture import (
    capture_value as _capture,
)
from .capture import (
    get_raw_id as _raw_id,
)
from .capture import (
    get_raw_type as _raw_type,
)
from .inputs import normalize_openai_input
from .pricing import estimate_cost

TContext = TypeVar("TContext")
SessionObserver = Callable[[SessionResponse], Awaitable[None] | None]

FRAMEWORK = "openai-agents"
ADAPTER_VERSION = "0.19"
ROOT_EXTERNAL_ID = "root"
FINALIZATION_TIMEOUT_SECONDS = 2.0

__all__ = [
    "ADAPTER_VERSION",
    "FINALIZATION_TIMEOUT_SECONDS",
    "FRAMEWORK",
    "MAX_COLLECTION_ITEMS",
    "MAX_DEPTH",
    "MAX_STRING_BYTES",
    "ROOT_EXTERNAL_ID",
    "KitaruRecordingError",
    "RecordingRunHooks",
    "ResolvedRunInput",
    "RunRecorder",
    "SessionObserver",
    "UnsupportedInterruptionError",
    "finalize_failure",
    "resolve_run_input",
]


def _mint_external_id() -> str:
    """Return a synthetic external id for a node with no provider identity."""
    return str(uuid.uuid4())


class KitaruRecordingError(RuntimeError):
    """Report a Kitaru failure after the native OpenAI run succeeded."""

    def __init__(
        self,
        *,
        result: RunResult,
        session_id: uuid.UUID | None,
        phase: str,
    ) -> None:
        self.result = result
        self.session_id = session_id
        self.phase = phase
        self.retry_safe = False
        self.side_effects_possible = True
        super().__init__(
            f"Kitaru recording failed during {phase} after OpenAI execution; "
            "automatic retry is unsafe because model or tool side effects may "
            "already have occurred."
        )


class UnsupportedInterruptionError(RuntimeError):
    """Reject an OpenAI interruption or checkpoint that Kitaru cannot resume."""

    def __init__(self, result: RunResult) -> None:
        self.result = result
        checkpoint_reason = getattr(result, "checkpoint_reason", None)
        if checkpoint_reason:
            message = (
                f"OpenAI checkpoint ({checkpoint_reason}) is not supported because "
                "Kitaru v2 cannot persist and resume paused runs."
            )
        else:
            message = (
                "OpenAI approval interruptions are not supported because Kitaru v2 "
                "cannot persist and resume interrupted runs."
            )
        super().__init__(message)


@dataclass(frozen=True)
class ResolvedRunInput:
    """Kitaru and OpenAI inputs resolved before session creation."""

    recorded: Any
    openai: str | list[TResponseInputItem]
    replay: ReplayResponse | None
    task_bound: bool


async def resolve_run_input(
    client: KitaruAPIClient,
    caller_input: str | list[TResponseInputItem],
) -> ResolvedRunInput:
    """Resolve task and replay state before creating a Kitaru session."""
    task_value = os.environ.get("KITARU_TASK_ID")
    task_id = uuid.UUID(task_value) if task_value else None
    replay_value = os.environ.get("KITARU_REPLAY_ID")
    replay_id = uuid.UUID(replay_value) if replay_value else None
    replay = await client.replays.get(replay_id) if replay_id is not None else None

    raw_inputs = os.environ.get("KITARU_TASK_INPUTS")
    if raw_inputs is not None:
        recorded = json.loads(raw_inputs)
    elif task_id is not None:
        spec = await client.tasks.get_spec(task_id)
        if not isinstance(spec.details, AgentTaskDetails):
            raise RuntimeError(f"Task {task_id} is not an agent task")
        recorded = spec.details.inputs
    else:
        recorded = caller_input

    return ResolvedRunInput(
        recorded=recorded,
        openai=normalize_openai_input(recorded),
        replay=replay,
        task_bound=task_id is not None,
    )


@dataclass(frozen=True)
class _ModelIdentity:
    requested_model: str | None = None
    model: str | None = None
    provider: str | None = None


def _resolve_model_identity(
    agent: Agent[Any], run_config: RunConfig | None
) -> _ModelIdentity:
    """Name the model one call uses, following the Agents SDK resolution order.

    The SDK drops the served model name from its model responses, so the
    configured name is the most specific name available.
    """
    configured = run_config.model if run_config is not None else None
    if configured is None:
        configured = agent.model
    if isinstance(configured, OpenAIResponsesModel | OpenAIChatCompletionsModel):
        name = str(configured.model)
        return _ModelIdentity(requested_model=name, model=name, provider="openai")
    if configured is None:
        configured = get_default_model()
    if not isinstance(configured, str):
        return _ModelIdentity()
    model_provider = run_config.model_provider if run_config is not None else None
    # Only the stock providers are known to route these names to OpenAI; a
    # prefixed or custom-routed name may reach any backend. A missing run
    # config means the SDK's default MultiProvider.
    stock = model_provider is None or isinstance(model_provider, MultiProvider)
    name = configured.removeprefix("openai/") if stock else configured
    if isinstance(model_provider, OpenAIProvider) or (stock and "/" not in name):
        return _ModelIdentity(requested_model=configured, model=name, provider="openai")
    return _ModelIdentity(requested_model=configured)


@dataclass
class _ModelObservation:
    started_at: datetime
    system_prompt: str | None
    input_items: list[TResponseInputItem]
    identity: _ModelIdentity
    ended_at: datetime | None = None


@dataclass(frozen=True)
class _ToolObservation:
    agent: Agent[Any]
    tool_name: str
    call_id: str | None
    raw_call: ResponseFunctionToolCall | None
    result: object


@dataclass(frozen=True)
class _HandoffObservation:
    source_agent: str
    target_agent: str
    started_at: datetime


@dataclass
class RunRecorder:
    """Store one OpenAI invocation as one isolated Kitaru session."""

    client: KitaruAPIClient
    batch_size: int
    observer: SessionObserver | None = None
    session: SessionResponse | None = None
    started_at: datetime | None = None
    root_inputs: Any = None
    buffer: list[SessionNodeCreateRequest] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    model_observations: list[_ModelObservation] = field(default_factory=list)
    observed_responses: list[tuple[Agent[Any], ModelResponse]] = field(
        default_factory=list
    )
    observed_tool_outputs: list[_ToolObservation] = field(default_factory=list)
    observed_handoffs: list[_HandoffObservation] = field(default_factory=list)
    closed: bool = False
    _seen: set[tuple[str, str]] = field(default_factory=set, repr=False)

    async def start(
        self,
        *,
        inputs: Any,
        agent_id: uuid.UUID | None,
        agent_version_id: uuid.UUID | None,
        session_name: str | None,
        replay: bool,
    ) -> SessionResponse:
        """Create the session and root before model execution."""
        started_at = datetime.now(UTC)
        root_inputs = _capture(inputs)
        session = await self.client.sessions.create(
            SessionCreateRequest(
                agent_id=agent_id,
                agent_version_id=agent_version_id,
                origin=SessionOrigin.REPLAY if replay else SessionOrigin.RECORDED,
                status=SessionStatus.IN_PROGRESS,
                name=session_name,
                inputs=root_inputs,
                outputs=None,
                started_at=started_at,
                framework=FRAMEWORK,
                adapter_version=ADAPTER_VERSION,
            )
        )
        self.session = session
        self.started_at = started_at
        self.root_inputs = root_inputs
        await self.client.sessions.ingest_nodes(
            session.id,
            SessionNodeBatchRequest(
                nodes=[
                    SessionNodeCreateRequest(
                        external_id=ROOT_EXTERNAL_ID,
                        parent_external_id=None,
                        node_type=NodeType.SPAN,
                        name="run",
                        status=NodeStatus.IN_PROGRESS,
                        started_at=started_at,
                        inputs=root_inputs,
                        outputs=None,
                        attributes={},
                    )
                ]
            ),
        )
        if self.observer is not None:
            observed = self.observer(session)
            if inspect.isawaitable(observed):
                await observed
        return session

    def compose_hooks(
        self, caller: RunHooks[TContext] | None, run_config: RunConfig | None = None
    ) -> "RecordingRunHooks[TContext]":
        """Compose recorder bookkeeping with caller-owned run hooks."""
        return RecordingRunHooks(self, caller, run_config)

    def has_observed_steps(self) -> bool:
        """Report whether run hooks captured model, tool, or handoff completions."""
        return bool(
            self.observed_responses
            or self.observed_tool_outputs
            or self.observed_handoffs
        )

    async def reconcile_observed(self) -> None:
        """Reconcile steps captured by run hooks when ``run_data`` is absent."""
        if self.started_at is None:
            raise RuntimeError("Recorder session was not started")
        run_started_at = self.started_at
        raw_responses = [response for _, response in self.observed_responses]
        (
            tool_parent_external_ids,
            model_started_at,
        ) = await self._reconcile_model_responses(raw_responses, run_started_at)
        raw_calls_by_id: dict[str, ResponseFunctionToolCall] = {}
        for response in raw_responses[:MAX_COLLECTION_ITEMS]:
            for output_item in response.output[:MAX_COLLECTION_ITEMS]:
                if (
                    isinstance(output_item, ResponseFunctionToolCall)
                    and output_item.call_id
                ):
                    raw_calls_by_id[output_item.call_id] = output_item

        call_order = {call_id: idx for idx, call_id in enumerate(raw_calls_by_id)}
        ordered_tool_outputs = sorted(
            enumerate(self.observed_tool_outputs[:MAX_COLLECTION_ITEMS]),
            key=lambda pair: (
                call_order.get(pair[1].call_id or "", len(call_order)),
                pair[0],
            ),
        )
        for position, obs in ordered_tool_outputs:
            call_id = obs.call_id or f"observed-tool-{position}"
            if ("tool", call_id) in self._seen:
                continue
            self._seen.add(("tool", call_id))
            raw_item: Any = (
                obs.raw_call
                or raw_calls_by_id.get(call_id)
                or {
                    "type": "function_call",
                    "call_id": call_id,
                    "name": obs.tool_name,
                }
            )
            call = ToolCallItem(agent=obs.agent, raw_item=raw_item)
            tool_inputs, tool_attributes = _capture_tool_input(call)
            parent_external_id = tool_parent_external_ids.get(call_id, ROOT_EXTERNAL_ID)
            await self._append_node(
                node_type=NodeType.TOOL_CALL,
                name=call.tool_name or obs.tool_name or "hosted_tool",
                parent_external_id=parent_external_id,
                external_id=call.call_id or _raw_id(call.raw_item) or call_id,
                started_at=model_started_at.get(parent_external_id, run_started_at),
                ended_at=None,
                inputs=tool_inputs,
                outputs=_capture(obs.result),
                tool_name=call.tool_name or obs.tool_name,
                attributes=tool_attributes,
            )

        for position, handoff in enumerate(
            self.observed_handoffs[:MAX_COLLECTION_ITEMS]
        ):
            identity = f"handoff-{position}"
            if ("handoff", identity) in self._seen:
                continue
            self._seen.add(("handoff", identity))
            await self._append_node(
                node_type=NodeType.SUBAGENT_CALL,
                name="handoff",
                parent_external_id=ROOT_EXTERNAL_ID,
                external_id=identity,
                started_at=handoff.started_at,
                ended_at=None,
                inputs={"source_agent": handoff.source_agent},
                outputs={"target_agent": handoff.target_agent},
                subagent_id=handoff.target_agent,
            )

    async def _reconcile_model_responses(
        self,
        raw_responses: list[ModelResponse],
        run_started_at: datetime,
    ) -> tuple[dict[str, str], dict[str, datetime]]:
        """Append LLM nodes for model responses and return tool-parent lookup maps."""
        tool_parent_external_ids: dict[str, str] = {}
        # Result items carry no timing, so a node takes the start of the
        # model call that produced it, or of the run.
        model_started_at: dict[str, datetime] = {}
        for position, response in enumerate(raw_responses[:MAX_COLLECTION_ITEMS]):
            identity = response.response_id or f"model-{position}"
            if ("model", identity) in self._seen:
                continue
            self._seen.add(("model", identity))
            observation = (
                self.model_observations[position]
                if position < len(self.model_observations)
                else None
            )
            model_started_at[identity] = (
                observation.started_at if observation else run_started_at
            )
            model = observation.identity if observation else _ModelIdentity()
            tokens = _capture_usage(response)
            cost, cost_attributes = estimate_cost(
                tokens, model.model, model.provider, model_started_at[identity]
            )
            outputs, output_text_selector, reasoning_selectors = (
                _capture_model_response(response)
            )
            await self._append_node(
                node_type=NodeType.LLM_CALL,
                name="model",
                parent_external_id=ROOT_EXTERNAL_ID,
                external_id=identity,
                started_at=model_started_at[identity],
                ended_at=observation.ended_at if observation else None,
                inputs=(
                    {
                        "system_prompt": _capture(observation.system_prompt),
                        "items": _capture(observation.input_items),
                    }
                    if observation
                    else None
                ),
                outputs=outputs,
                output_text_selector=output_text_selector,
                reasoning_selectors=reasoning_selectors,
                requested_model=model.requested_model,
                model=model.model,
                model_provider=model.provider,
                tokens=tokens,
                cost=cost,
                attributes=cost_attributes,
            )
            for output_item in response.output[:MAX_COLLECTION_ITEMS]:
                output_id = _raw_id(output_item)
                if output_id is not None:
                    tool_parent_external_ids[output_id] = identity
        return tool_parent_external_ids, model_started_at

    async def reconcile(self, result: RunResult | RunErrorDetails) -> None:
        """Translate public result objects into stable buffered nodes."""
        if self.started_at is None:
            raise RuntimeError("Recorder session was not started")
        run_started_at = self.started_at
        raw_responses = result.raw_responses[:MAX_COLLECTION_ITEMS]
        new_items = result.new_items[:MAX_COLLECTION_ITEMS]
        (
            tool_parent_external_ids,
            model_started_at,
        ) = await self._reconcile_model_responses(raw_responses, run_started_at)

        calls: list[ToolCallItem] = [
            item for item in new_items if isinstance(item, ToolCallItem)
        ]
        outputs = {
            item.call_id: item
            for item in new_items
            if isinstance(item, ToolCallOutputItem) and item.call_id is not None
        }
        for position, call in enumerate(calls):
            call_id = call.call_id or f"tool-{position}"
            if ("tool", call_id) in self._seen:
                continue
            self._seen.add(("tool", call_id))
            output = outputs.get(call.call_id)
            tool_inputs, tool_attributes = _capture_tool_input(call)
            parent_external_id = tool_parent_external_ids.get(call_id, ROOT_EXTERNAL_ID)
            await self._append_node(
                node_type=NodeType.TOOL_CALL,
                name=call.tool_name or _raw_type(call.raw_item) or "hosted_tool",
                parent_external_id=parent_external_id,
                external_id=call.call_id or _raw_id(call.raw_item) or call_id,
                started_at=model_started_at.get(parent_external_id, run_started_at),
                ended_at=None,
                inputs=tool_inputs,
                outputs=_capture(output.output) if output is not None else None,
                tool_name=call.tool_name,
                attributes=tool_attributes,
            )

        for position, item in enumerate(new_items):
            if not isinstance(item, HandoffOutputItem):
                continue
            identity = _raw_id(item.raw_item) or f"handoff-{position}"
            if ("handoff", identity) in self._seen:
                continue
            self._seen.add(("handoff", identity))
            target_name = item.target_agent.name
            await self._append_node(
                node_type=NodeType.SUBAGENT_CALL,
                name="handoff",
                parent_external_id=ROOT_EXTERNAL_ID,
                external_id=identity,
                started_at=run_started_at,
                ended_at=None,
                inputs={"source_agent": item.source_agent.name},
                outputs={"target_agent": target_name},
                subagent_id=target_name,
            )

        # Reasoning belongs to the model call that produced it and is stored in
        # that call's outputs, not as a separate step.
        known = (
            MessageOutputItem,
            ReasoningItem,
            ToolCallItem,
            ToolCallOutputItem,
            HandoffOutputItem,
        )
        for position, item in enumerate(new_items):
            if isinstance(item, known):
                continue
            identity = f"{type(item).__module__}.{type(item).__qualname__}:{position}"
            if ("unknown", identity) in self._seen:
                continue
            self._seen.add(("unknown", identity))
            await self._append_node(
                node_type=NodeType.SPAN,
                name="unsupported_openai_item",
                parent_external_id=ROOT_EXTERNAL_ID,
                external_id=identity,
                started_at=run_started_at,
                ended_at=None,
                inputs=None,
                outputs=None,
                attributes={"item_type": identity.rsplit(":", 1)[0]},
            )

        omitted_responses = len(result.raw_responses) - len(raw_responses)
        omitted_items = len(result.new_items) - len(new_items)
        if omitted_responses or omitted_items:
            await self._append_node(
                node_type=NodeType.SPAN,
                name="openai_capture_truncated",
                parent_external_id=ROOT_EXTERNAL_ID,
                external_id=None,
                started_at=run_started_at,
                ended_at=None,
                inputs=None,
                outputs=None,
                attributes={
                    "reason": "max_items",
                    "omitted_raw_responses": omitted_responses,
                    "omitted_new_items": omitted_items,
                },
            )

    async def complete(self, output: Any) -> None:
        """Persist buffered nodes and mark the session completed."""
        await self.flush()
        if self.session is None:
            raise RuntimeError("Recorder session was not started")
        ended_at = datetime.now(UTC)
        output_payload = _capture(output)
        await self.client.sessions.ingest_nodes(
            self.session.id,
            SessionNodeBatchRequest(
                nodes=[
                    SessionNodeCreateRequest(
                        external_id=ROOT_EXTERNAL_ID,
                        parent_external_id=None,
                        node_type=NodeType.SPAN,
                        name="run",
                        status=NodeStatus.COMPLETED,
                        started_at=self.started_at,
                        ended_at=ended_at,
                        inputs=self.root_inputs,
                        outputs=output_payload,
                        attributes={},
                    )
                ]
            ),
        )
        await self.client.sessions.update(
            self.session.id,
            SessionUpdateRequest(
                status=SessionStatus.COMPLETED,
                outputs=output_payload,
                ended_at=ended_at,
            ),
        )

    async def fail(self, error: BaseException) -> None:
        """Best-effort persist a failed root and failed session."""
        if self.session is None:
            return
        error_text = _capture_error(error)
        first_error: BaseException | None = None
        try:
            await self.flush()
            await self.client.sessions.ingest_nodes(
                self.session.id,
                SessionNodeBatchRequest(
                    nodes=[
                        SessionNodeCreateRequest(
                            external_id=ROOT_EXTERNAL_ID,
                            parent_external_id=None,
                            node_type=NodeType.SPAN,
                            name="run",
                            status=NodeStatus.FAILED,
                            error=error_text,
                            started_at=self.started_at,
                            ended_at=datetime.now(UTC),
                            inputs=self.root_inputs,
                            outputs=None,
                            attributes={},
                        )
                    ]
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException as failure:
            first_error = failure
        try:
            await self.client.sessions.update(
                self.session.id,
                SessionUpdateRequest(
                    status=SessionStatus.FAILED,
                    error=error_text,
                    ended_at=datetime.now(UTC),
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException as failure:
            first_error = first_error or failure
        if first_error is not None:
            raise first_error

    async def flush(self) -> None:
        """Send buffered nodes in deterministic batches."""
        if self.session is None:
            return
        async with self.lock:
            nodes = self.buffer
            self.buffer = []
        try:
            for offset in range(0, len(nodes), self.batch_size):
                await self.client.sessions.ingest_nodes(
                    self.session.id,
                    SessionNodeBatchRequest(
                        nodes=nodes[offset : offset + self.batch_size]
                    ),
                )
        except BaseException:
            async with self.lock:
                self.buffer = nodes + self.buffer
            raise

    async def close(self) -> None:
        """Close the run-scoped client exactly once."""
        if self.closed:
            return
        await self.client.close()
        self.closed = True

    async def _append_node(
        self,
        *,
        node_type: NodeType,
        name: str,
        parent_external_id: str,
        external_id: str | None,
        started_at: datetime,
        ended_at: datetime | None,
        inputs: Any,
        outputs: Any,
        output_text_selector: str | None = None,
        reasoning_selectors: list[str] | None = None,
        requested_model: str | None = None,
        model: str | None = None,
        model_provider: str | None = None,
        tokens: TokenUsage | None = None,
        cost: Decimal | None = None,
        tool_name: str | None = None,
        subagent_id: str | None = None,
        attributes: Any = None,
    ) -> None:
        async with self.lock:
            self.buffer.append(
                SessionNodeCreateRequest(
                    external_id=external_id or _mint_external_id(),
                    parent_external_id=parent_external_id,
                    node_type=node_type,
                    name=name,
                    status=NodeStatus.COMPLETED,
                    started_at=started_at,
                    ended_at=ended_at,
                    inputs=inputs,
                    outputs=outputs,
                    output_text_selector=output_text_selector,
                    reasoning_selectors=reasoning_selectors or [],
                    requested_model=requested_model,
                    model=model,
                    model_provider=model_provider,
                    tokens=tokens,
                    cost=cost,
                    tool_name=tool_name,
                    subagent_id=subagent_id,
                    attributes=attributes or {},
                )
            )


class RecordingRunHooks(RunHooks[TContext], Generic[TContext]):
    """Record narrow hook timing and forward caller hooks exactly once."""

    def __init__(
        self,
        recorder: RunRecorder,
        caller: RunHooks[TContext] | None,
        run_config: RunConfig | None = None,
    ) -> None:
        self._recorder = recorder
        self._caller = caller
        self._run_config = run_config

    async def on_agent_start(
        self, context: AgentHookContext[TContext], agent: Agent[TContext]
    ) -> None:
        if self._caller is not None:
            await self._caller.on_agent_start(context, agent)

    async def on_agent_end(
        self,
        context: AgentHookContext[TContext],
        agent: Agent[TContext],
        output: Any,
    ) -> None:
        if self._caller is not None:
            await self._caller.on_agent_end(context, agent, output)

    async def on_handoff(
        self,
        context: RunContextWrapper[TContext],
        from_agent: Agent[TContext],
        to_agent: Agent[TContext],
    ) -> None:
        if len(self._recorder.observed_handoffs) < MAX_COLLECTION_ITEMS:
            self._recorder.observed_handoffs.append(
                _HandoffObservation(
                    source_agent=from_agent.name,
                    target_agent=to_agent.name,
                    started_at=datetime.now(UTC),
                )
            )
        if self._caller is not None:
            await self._caller.on_handoff(context, from_agent, to_agent)

    async def on_llm_start(
        self,
        context: RunContextWrapper[TContext],
        agent: Agent[TContext],
        system_prompt: str | None,
        input_items: list[TResponseInputItem],
    ) -> None:
        if len(self._recorder.model_observations) < MAX_COLLECTION_ITEMS:
            self._recorder.model_observations.append(
                _ModelObservation(
                    started_at=datetime.now(UTC),
                    system_prompt=system_prompt,
                    input_items=input_items,
                    identity=_resolve_model_identity(agent, self._run_config),
                )
            )
        if self._caller is not None:
            await self._caller.on_llm_start(context, agent, system_prompt, input_items)

    async def on_llm_end(
        self,
        context: RunContextWrapper[TContext],
        agent: Agent[TContext],
        response: ModelResponse,
    ) -> None:
        for observation in self._recorder.model_observations:
            if observation.ended_at is None:
                observation.ended_at = datetime.now(UTC)
                break
        if len(self._recorder.observed_responses) < MAX_COLLECTION_ITEMS:
            self._recorder.observed_responses.append((agent, response))
        if self._caller is not None:
            await self._caller.on_llm_end(context, agent, response)

    async def on_tool_start(
        self,
        context: RunContextWrapper[TContext],
        agent: Agent[TContext],
        tool: Tool,
    ) -> None:
        if self._caller is not None:
            await self._caller.on_tool_start(context, agent, tool)

    async def on_tool_end(
        self,
        context: RunContextWrapper[TContext],
        agent: Agent[TContext],
        tool: Tool,
        result: object,
    ) -> None:
        if len(self._recorder.observed_tool_outputs) < MAX_COLLECTION_ITEMS:
            if isinstance(context, ToolContext):
                call_id: str | None = context.tool_call_id
                raw_call = context.tool_call
                tool_name = context.tool_name or tool.name
            else:
                call_id = None
                raw_call = None
                tool_name = tool.name
            self._recorder.observed_tool_outputs.append(
                _ToolObservation(
                    agent=agent,
                    tool_name=tool_name,
                    call_id=call_id,
                    raw_call=raw_call,
                    result=result,
                )
            )
        if self._caller is not None:
            await self._caller.on_tool_end(context, agent, tool, result)


async def finalize_failure(
    recorder: RunRecorder, error: BaseException
) -> BaseException | None:
    """Persist a failure within a time bound and return any secondary error."""
    task = asyncio.create_task(recorder.fail(error))
    current_task = asyncio.current_task()
    cancellation_count = current_task.cancelling() if current_task is not None else 0
    try:
        await asyncio.wait_for(
            asyncio.shield(task), timeout=FINALIZATION_TIMEOUT_SECONDS
        )
    except TimeoutError as failure:
        await _cancel_and_join_failure_task(task)
        return failure
    except asyncio.CancelledError as failure:
        caller_cancelled = (
            current_task is not None and current_task.cancelling() > cancellation_count
        )
        if caller_cancelled:
            await _cancel_and_join_failure_task(task)
            return failure
        return failure
    except BaseException as failure:
        return failure
    return None


async def _cancel_and_join_failure_task(task: asyncio.Task[None]) -> None:
    """Cancel a persistence task and observe it for one bounded interval."""
    if not task.done():
        task.cancel()
    done, _ = await asyncio.wait({task}, timeout=FINALIZATION_TIMEOUT_SECONDS)
    if task in done:
        _consume_task_exception(task)
    else:
        task.add_done_callback(_consume_task_exception)


def _consume_task_exception(task: asyncio.Task[None]) -> None:
    """Retrieve a detached task result so it cannot emit a warning."""
    with contextlib.suppress(BaseException):
        task.result()
