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
"""PydanticAI capability implementing Kitaru recording and replay."""

import asyncio
import json
import os
import uuid
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from importlib.metadata import version
from typing import Any, cast

from pydantic import TypeAdapter
from pydantic_ai import UserPromptNode
from pydantic_ai.capabilities import (
    AbstractCapability,
    CapabilityOrdering,
    WrapModelRequestHandler,
    WrapRunHandler,
    WrapToolExecuteHandler,
)
from pydantic_ai.messages import (
    AudioUrl,
    BinaryContent,
    CachePoint,
    DocumentUrl,
    ImageUrl,
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelRequestPart,
    ModelResponse,
    NativeToolCallPart,
    NativeToolReturnPart,
    SystemPromptPart,
    TextContent,
    TextPart,
    ToolCallPart,
    UploadedFile,
    UserContent,
    UserPromptPart,
    VideoUrl,
)
from pydantic_ai.models import ModelRequestContext, infer_model
from pydantic_ai.run import AgentRunResult
from pydantic_ai.settings import ModelSettings
from pydantic_ai.tools import RunContext, ToolDefinition

from kitaru.api_models.v1.replay import (
    ReplayResponse,
    ToolLookupMatch,
    ToolLookupRequest,
)
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    HistoryScope,
    LLMConfig,
    PassthroughConfig,
    ReplayOverride,
    StaticCase,
    StaticConfig,
    StaticMatchMode,
    ToolConfig,
    ToolPolicyOnMiss,
)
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
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.client import KitaruAPIClient

from .pricing import (
    CostCalculator,
    PydanticAIUsageSummary,
    estimate_catalog_price,
    normalize_cost,
)

ADAPTER_VERSION = version("kitaru-pydantic-ai")
FRAMEWORK = "pydantic_ai"
ROOT_EXTERNAL_ID = "root"
_JSON_ADAPTER = TypeAdapter(Any)
# Enough to show which argument changed without flooding the error.
_MISS_ARGS_PREVIEW_CHARS = 500
_USER_CONTENT_TYPES = (
    str,
    TextContent,
    ImageUrl,
    AudioUrl,
    DocumentUrl,
    VideoUrl,
    BinaryContent,
    UploadedFile,
    CachePoint,
)


class ToolPolicyError(RuntimeError):
    """Raised when a replay tool policy cannot be applied."""


class ToolPolicyMissError(ToolPolicyError):
    """Raised when a replay tool lookup misses with fail behavior."""


def _jsonable(value: Any) -> Any:
    """Convert framework and user values to JSON-compatible data."""
    return _JSON_ADAPTER.dump_python(
        value, mode="json", warnings=False, fallback=str, serialize_as_any=True
    )


def _pydantic_prompt(value: Any) -> str | Sequence[UserContent] | None:
    """Convert arbitrary Kitaru JSON to a valid PydanticAI user prompt."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, Sequence) and all(
        isinstance(item, _USER_CONTENT_TYPES) for item in value
    ):
        return value
    return json.dumps(_jsonable(value), sort_keys=True)


def _message_content(value: Any, role: str) -> Any:
    """Extract one role's content from common provider message shapes."""
    if not isinstance(value, dict):
        return value
    messages = value.get("messages")
    if isinstance(messages, list):
        for message in reversed(messages):
            if (
                isinstance(message, dict)
                and message.get("role") == role
                and "content" in message
            ):
                return cast(dict[str, Any], message).get("content")
    if value.get("role") in (None, role) and "content" in value:
        return value["content"]
    return value


def _assistant_text(value: Any) -> str:
    """Convert a recorded assistant output into a PydanticAI text part."""
    content = _message_content(value, "assistant")
    if isinstance(content, str):
        return content
    return json.dumps(_jsonable(content), sort_keys=True)


def _project_conversation_input(
    value: Any,
) -> tuple[Any, list[ModelMessage]]:
    """Project an imported session onto final prompt plus prior history."""
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        return value, []
    turns = value.get("turns")
    if not isinstance(turns, list) or not turns:
        return value, []

    history: list[ModelMessage] = []
    for raw_turn in turns[:-1]:
        if not isinstance(raw_turn, dict):
            continue
        prior_input = _message_content(raw_turn.get("inputs"), "user")
        if prior_input is not None:
            prompt = _pydantic_prompt(prior_input)
            if prompt is not None:
                history.append(ModelRequest(parts=[UserPromptPart(prompt)]))
        prior_output = raw_turn.get("outputs")
        if prior_output is not None:
            history.append(
                ModelResponse(parts=[TextPart(_assistant_text(prior_output))])
            )
    final_turn = turns[-1]
    if not isinstance(final_turn, dict):
        return value, history
    return _message_content(final_turn.get("inputs"), "user"), history


def _prepend_history(
    messages: list[ModelMessage], history: list[ModelMessage]
) -> list[ModelMessage]:
    """Insert replay history after the original system prompt."""
    if not history:
        return messages
    result = list(messages)
    for index, message in enumerate(result):
        if not isinstance(message, ModelRequest):
            continue
        system_parts = [
            part for part in message.parts if isinstance(part, SystemPromptPart)
        ]
        if not system_parts and message.instructions is None:
            return [*history, *result]
        remaining_parts = [
            part for part in message.parts if not isinstance(part, SystemPromptPart)
        ]
        result[index] = replace(
            message,
            parts=remaining_parts,
            instructions=None,
        )
        prefix = ModelRequest(
            parts=system_parts,
            instructions=message.instructions,
        )
        return [prefix, *history, *result]
    return [*history, *result]


def _messages_json(messages: list[ModelMessage]) -> list[dict[str, Any]]:
    """Serialize PydanticAI messages with its public type adapter."""
    return ModelMessagesTypeAdapter.dump_python(messages, mode="json", fallback=str)


def _child_selector(selector: str, key: str | int) -> str:
    """Append a child token to an RFC 6901 JSON Pointer."""
    token = str(key).replace("~", "~0").replace("/", "~1")
    return f"{selector}/{token}"


def _part_selector(value: Any, part_kind: str, selector: str = "") -> str | None:
    """Select the last textual PydanticAI message part of one kind."""
    matches: list[str] = []

    def _collect(item: Any, path: str) -> None:
        if isinstance(item, list):
            for index, child in enumerate(item):
                _collect(child, _child_selector(path, index))
            return
        if not isinstance(item, dict):
            return
        if item.get("part_kind") == part_kind:
            content = item.get("content")
            if isinstance(content, str) and content.strip():
                matches.append(_child_selector(path, "content"))
        for key, child in item.items():
            _collect(child, _child_selector(path, key))

    _collect(value, selector)
    return matches[-1] if matches else None


def _payload_selector(value: Any, keys: tuple[str, ...]) -> str | None:
    """Select text from a PydanticAI payload or common tool field."""
    if isinstance(value, str):
        return "" if value.strip() else None
    if not isinstance(value, dict):
        return None
    for key in keys:
        if isinstance(value.get(key), str) and value[key].strip():
            return _child_selector("", key)
    return None


def _input_text_selector(value: Any) -> str | None:
    """Select the primary user input from a PydanticAI payload."""
    return _part_selector(value, "user-prompt") or _payload_selector(
        value, ("prompt", "query", "question", "user_input", "message")
    )


def _output_text_selector(value: Any) -> str | None:
    """Select the primary model or tool output from a PydanticAI payload."""
    return _part_selector(value, "text") or _payload_selector(
        value, ("answer", "result", "response", "output", "text", "content")
    )


def _system_prompt_selector(value: Any) -> str | None:
    """Select the latest system prompt from serialized model inputs."""
    return _part_selector(value, "system-prompt")


def _reasoning_selectors(value: Any, selector: str = "") -> list[str]:
    """Select every visible reasoning PydanticAI message part in document order."""
    matches: list[str] = []

    def _collect(item: Any, path: str) -> None:
        if isinstance(item, list):
            for index, child in enumerate(item):
                _collect(child, _child_selector(path, index))
            return
        if not isinstance(item, dict):
            return
        if item.get("part_kind") == "thinking":
            content = item.get("content")
            if isinstance(content, str) and content.strip():
                matches.append(_child_selector(path, "content"))
        for key, child in item.items():
            _collect(child, _child_selector(path, key))

    _collect(value, selector)
    return matches


def _error_text(error: BaseException) -> str:
    """Return a useful message for an exception, including empty exceptions."""
    return str(error) or type(error).__name__


def _mint_external_id() -> str:
    """Return a synthetic external id for a node with no provider identity."""
    return str(uuid.uuid4())


def _case_matches(case: StaticCase, arguments: dict[str, Any]) -> bool:
    """Check whether a static replay case matches validated tool arguments."""
    if case.match is None:
        return True
    if case.match_mode is StaticMatchMode.EXACT:
        return arguments == case.match
    if not isinstance(case.match, dict):
        return False
    return all(
        name in arguments and arguments[name] == value
        for name, value in case.match.items()
    )


def _model_identifier(request_context: ModelRequestContext) -> str:
    """Return the best public identifier for a requested model."""
    return request_context.model_id or request_context.model.model_id


def _replace_request_context(
    request_context: ModelRequestContext,
    *,
    model: Any,
    messages: list[ModelMessage],
    model_settings: ModelSettings | None,
    model_replaced: bool,
) -> ModelRequestContext:
    """Copy a request context while preserving its read-only run flags."""
    updated = replace(
        request_context,
        model=model,
        messages=messages,
        model_settings=model_settings,
    )
    updated.model_id = None if model_replaced else request_context.model_id
    updated.streaming = request_context.streaming
    return updated


def _replace_system_prompt(
    messages: list[ModelMessage], system_prompt: str
) -> list[ModelMessage]:
    """Replace all materialized system prompts and instructions with one prompt."""
    result: list[ModelMessage] = []
    first_request = True
    for message in messages:
        if not isinstance(message, ModelRequest):
            result.append(message)
            continue
        parts: list[ModelRequestPart] = [
            part for part in message.parts if not isinstance(part, SystemPromptPart)
        ]
        if first_request:
            parts.insert(0, SystemPromptPart(system_prompt))
            first_request = False
        result.append(replace(message, parts=parts, instructions=None))
    return result


def _token_usage(response: ModelResponse) -> TokenUsage:
    """Translate PydanticAI request usage into Kitaru's token fields."""
    usage = response.usage
    reasoning = usage.details.get("reasoning_tokens") if usage.details else None
    return TokenUsage(
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cached_input_tokens=usage.cache_read_tokens,
        cache_write_input_tokens=usage.cache_write_tokens,
        reasoning_tokens=reasoning if isinstance(reasoning, int) else None,
    )


def _calculate_cost(
    response: ModelResponse,
    model: str,
    started_at: datetime,
    calculator: CostCalculator | None,
    estimate_costs: bool,
) -> tuple[Decimal | None, dict[str, Any]]:
    """Calculate model cost without interrupting the wrapped model request."""
    tokens = _token_usage(response)
    summary = PydanticAIUsageSummary(
        model=model,
        provider=response.provider_name,
        input_tokens=tokens.input_tokens or 0,
        output_tokens=tokens.output_tokens or 0,
        cached_input_tokens=tokens.cached_input_tokens or 0,
        cache_write_input_tokens=tokens.cache_write_input_tokens or 0,
        reasoning_tokens=tokens.reasoning_tokens,
    )
    source = "user" if calculator is not None else "genai-prices"
    if calculator is None and not estimate_costs:
        return None, {"cost": {"status": "disabled"}}
    try:
        if calculator is not None:
            cost = normalize_cost(calculator(summary))
        else:
            cost = normalize_cost(estimate_catalog_price(summary, started_at))
    except Exception as error:
        return None, {
            "cost": {
                "status": "unavailable",
                "source": source,
                "error_type": type(error).__name__,
            }
        }
    if cost is None:
        return None, {"cost": {"status": "unavailable", "source": source}}
    return cost, {"cost": {"status": "estimated", "source": source}}


def _unpaired_native_calls(response: ModelResponse) -> list[dict[str, Any]]:
    """Serialize native calls whose provider result is not publicly exposed."""
    returned_ids = {
        part.tool_call_id
        for part in response.parts
        if isinstance(part, NativeToolReturnPart)
    }
    return [
        {
            "external_id": part.tool_call_id,
            "tool_name": part.tool_name,
            "inputs": _jsonable(part.args_as_dict()),
            "provider": part.provider_name,
            "provider_details": _jsonable(part.provider_details),
        }
        for part in response.parts
        if isinstance(part, NativeToolCallPart)
        and part.tool_call_id not in returned_ids
    ]


@dataclass
class _RunState:
    """Mutable state isolated to one PydanticAI run."""

    client: KitaruAPIClient
    task_id: uuid.UUID | None
    replay: ReplayResponse | None
    override: ReplayOverride | None
    effective_input: Any
    prompt_input: Any
    message_history: list[ModelMessage]
    session_id: uuid.UUID | None = None
    started_at: datetime | None = None
    latest_llm_external_id: str | None = None
    history_occurrences: dict[str, int] = field(default_factory=dict)
    history_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    buffer: list[SessionNodeCreateRequest] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    finished: bool = False
    closed: bool = False


async def _lookup_history_match(
    state: _RunState, tool_name: str, cache_key: str, occurrence: int | None
) -> ToolLookupMatch | None:
    assert state.replay is not None
    response = await state.client.replays.tool_lookup(
        state.replay.id,
        ToolLookupRequest(
            tool_name=tool_name, cache_key=cache_key, occurrence=occurrence
        ),
    )
    if "match" not in response.model_fields_set:
        raise ToolPolicyError(
            "Kitaru server tool lookup response does not include "
            "'match'; upgrade the server before using history replay"
        )
    return response.match


@dataclass
class _KitaruCapability(AbstractCapability[Any]):
    """Run-local PydanticAI hooks for Kitaru recording and replay."""

    agent_id: uuid.UUID | None
    agent_version_id: uuid.UUID | None
    session_name: str | None
    batch_size: int
    cost_calculator: CostCalculator | None
    estimate_costs: bool
    use_task_inputs_as_prompt: bool
    _state: _RunState | None = field(default=None, repr=False)

    @classmethod
    def get_serialization_name(cls) -> None:
        """Exclude this runtime capability from PydanticAI agent specs."""
        return

    def get_ordering(self) -> CapabilityOrdering:
        """Record outside other capabilities so their final behavior is observed."""
        return CapabilityOrdering(position="outermost")

    async def for_run(self, ctx: RunContext[Any]) -> "_KitaruCapability":
        """Create isolated client and replay state for one run."""
        client = KitaruAPIClient()
        try:
            task_value = os.environ.get("KITARU_TASK_ID")
            task_id = uuid.UUID(task_value) if task_value else None
            replay_value = os.environ.get("KITARU_REPLAY_ID")
            replay_id = uuid.UUID(replay_value) if replay_value else None
            replay = await client.replays.get(replay_id) if replay_id else None
            raw_inputs = os.environ.get("KITARU_TASK_INPUTS")
            if raw_inputs is not None:
                effective_input = json.loads(raw_inputs)
            elif task_id is not None:
                spec = await client.tasks.get_spec(task_id)
                if not isinstance(spec.details, AgentTaskDetails):
                    raise RuntimeError(f"Task {task_id} is not an agent task")
                effective_input = spec.details.inputs
            else:
                effective_input = ctx.prompt
            if self.use_task_inputs_as_prompt:
                prompt_input, message_history = _project_conversation_input(
                    effective_input
                )
            else:
                prompt_input, message_history = ctx.prompt, []
            override = replay.override if replay is not None else None
            if override is not None and override.prompt is not None:
                prompt_input = override.prompt
        except BaseException:
            await client.close()
            raise
        return replace(
            self,
            _state=_RunState(
                client=client,
                task_id=task_id,
                replay=replay,
                override=override,
                effective_input=effective_input,
                prompt_input=prompt_input,
                message_history=message_history,
            ),
        )

    async def wrap_run(
        self, ctx: RunContext[Any], *, handler: WrapRunHandler
    ) -> AgentRunResult[Any]:
        """Create the Kitaru session before executing the agent."""
        state = self._require_state()
        started_at = datetime.now(UTC)
        try:
            session = await state.client.sessions.create(
                SessionCreateRequest(
                    agent_id=self.agent_id,
                    agent_version_id=self.agent_version_id,
                    origin=(
                        SessionOrigin.REPLAY
                        if state.replay is not None
                        else SessionOrigin.RECORDED
                    ),
                    name=self.session_name,
                    inputs=_jsonable(state.effective_input),
                    outputs=None,
                    started_at=started_at,
                    framework=FRAMEWORK,
                    adapter_version=ADAPTER_VERSION,
                )
            )
            state.session_id = session.id
            state.started_at = started_at
            await state.client.sessions.ingest_nodes(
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
                            inputs=_jsonable(state.effective_input),
                            outputs=None,
                            attributes={},
                        )
                    ]
                ),
            )
        except BaseException as error:
            if state.session_id is not None:
                with suppress(BaseException):
                    await state.client.sessions.update(
                        state.session_id,
                        SessionUpdateRequest(
                            status=SessionStatus.FAILED,
                            error=_error_text(error),
                            ended_at=datetime.now(UTC),
                        ),
                    )
            with suppress(BaseException):
                await self._close()
            raise
        return await handler()

    async def after_run(
        self, ctx: RunContext[Any], *, result: AgentRunResult[Any]
    ) -> AgentRunResult[Any]:
        """Complete the Kitaru session with the final PydanticAI output."""
        try:
            await self._finish(
                node_status=NodeStatus.COMPLETED,
                session_status=SessionStatus.COMPLETED,
                outputs=result.output,
                error=None,
            )
        finally:
            await self._close()
        return result

    async def on_run_error(
        self, ctx: RunContext[Any], *, error: BaseException
    ) -> AgentRunResult[Any]:
        """Fail the Kitaru session, then propagate the original agent error."""
        try:
            await self._finish(
                node_status=NodeStatus.FAILED,
                session_status=SessionStatus.FAILED,
                outputs=None,
                error=_error_text(error),
            )
        except BaseException as recording_error:
            raise error from recording_error
        finally:
            await self._close()
        raise error

    async def before_node_run(self, ctx: RunContext[Any], *, node: Any) -> Any:
        """Replace the initial PydanticAI prompt with replay-resolved inputs."""
        state = self._require_state()
        if isinstance(node, UserPromptNode):
            return replace(node, user_prompt=_pydantic_prompt(state.prompt_input))
        return node

    async def wrap_model_request(
        self,
        ctx: RunContext[Any],
        *,
        request_context: ModelRequestContext,
        handler: WrapModelRequestHandler,
    ) -> ModelResponse:
        """Apply replay overrides and record one model request."""
        state = self._require_state()
        requested_model = _model_identifier(request_context)
        effective = _replace_request_context(
            request_context,
            model=request_context.model,
            messages=_prepend_history(request_context.messages, state.message_history),
            model_settings=request_context.model_settings,
            model_replaced=False,
        )
        override = state.override
        if override is not None:
            replacement: str | None = None
            if isinstance(override.model, str):
                replacement = override.model
            elif isinstance(override.model, dict):
                replacement = override.model.get(requested_model)
            model = infer_model(replacement) if replacement else request_context.model
            messages = effective.messages
            if override.system_prompt is not None:
                messages = _replace_system_prompt(messages, override.system_prompt)
            model_settings = effective.model_settings
            if override.model_params is not None:
                model_settings = cast(ModelSettings, dict(override.model_params))
            effective = _replace_request_context(
                effective,
                model=model,
                messages=messages,
                model_settings=model_settings,
                model_replaced=replacement is not None,
            )

        external_id = _mint_external_id()
        started_at = datetime.now(UTC)
        input_payload = _messages_json(effective.messages)
        input_text_selector = _input_text_selector(input_payload)
        system_prompt_selector = _system_prompt_selector(input_payload)
        try:
            response = await handler(effective)
        except BaseException as error:
            try:
                await self._buffer_node(
                    SessionNodeCreateRequest(
                        external_id=external_id,
                        parent_external_id=ROOT_EXTERNAL_ID,
                        node_type=NodeType.LLM_CALL,
                        name="model_request",
                        status=NodeStatus.FAILED,
                        error=_error_text(error),
                        started_at=started_at,
                        ended_at=datetime.now(UTC),
                        input_text_selector=input_text_selector,
                        system_prompt_selector=system_prompt_selector,
                        inputs=input_payload,
                        outputs=None,
                        requested_model=requested_model,
                        model=_model_identifier(effective),
                        model_params=_jsonable(effective.model_settings),
                        attributes={},
                    )
                )
            except BaseException as recording_error:
                raise error from recording_error
            raise

        unpaired_native_calls = _unpaired_native_calls(response)
        model_name = response.model_name or _model_identifier(effective)
        cost, cost_attributes = _calculate_cost(
            response,
            model_name,
            started_at,
            self.cost_calculator,
            self.estimate_costs,
        )
        attributes: dict[str, Any] = dict(cost_attributes)
        if unpaired_native_calls:
            attributes["provider_native_calls"] = unpaired_native_calls
        output_payload = _jsonable(response)
        llm_node = SessionNodeCreateRequest(
            external_id=external_id,
            parent_external_id=ROOT_EXTERNAL_ID,
            node_type=NodeType.LLM_CALL,
            name="model_request",
            status=NodeStatus.COMPLETED,
            started_at=started_at,
            ended_at=datetime.now(UTC),
            input_text_selector=input_text_selector,
            output_text_selector=_output_text_selector(output_payload),
            system_prompt_selector=system_prompt_selector,
            reasoning_selectors=_reasoning_selectors(output_payload),
            inputs=input_payload,
            outputs=output_payload,
            requested_model=requested_model,
            model=model_name,
            model_provider=response.provider_name,
            tokens=_token_usage(response),
            cost=cost,
            model_params=_jsonable(effective.model_settings),
            attributes=attributes,
        )
        await self._buffer_node(llm_node)
        state.latest_llm_external_id = external_id
        unsupported_native = await self._record_native_tools(response, external_id)
        if unsupported_native is not None:
            raise unsupported_native
        return response

    async def wrap_tool_execute(
        self,
        ctx: RunContext[Any],
        *,
        call: ToolCallPart,
        tool_def: ToolDefinition,
        args: dict[str, Any],
        handler: WrapToolExecuteHandler,
    ) -> Any:
        """Apply a replay policy around local function-tool execution."""
        del ctx, tool_def
        state = self._require_state()
        started_at = datetime.now(UTC)
        policy = self._tool_policy(call.tool_name)
        json_args = cast(dict[str, Any], _jsonable(args))
        mocked_policy: str | None = None
        failed_result = False
        try:
            if policy is None or isinstance(policy, PassthroughConfig):
                result = await handler(args)
            elif isinstance(policy, StaticConfig):
                matching = next(
                    (case for case in policy.cases if _case_matches(case, json_args)),
                    None,
                )
                if matching is not None:
                    result = matching.result
                    mocked_policy = policy.type
                else:
                    result, mocked_policy, failed_result = await self._handle_miss(
                        policy.type, policy.on_miss, call.tool_name, args, handler
                    )
            elif isinstance(policy, HistoryConfig):
                assert state.replay is not None
                cache_key = compute_tool_cache_key(
                    call.tool_name, json_args, policy.ignore_args
                )
                if cache_key is None:
                    result, mocked_policy, failed_result = await self._handle_miss(
                        policy.type, policy.on_miss, call.tool_name, args, handler
                    )
                else:
                    if policy.scope is HistoryScope.BASELINE:
                        # Hold the lock across the lookup so identical parallel
                        # calls claim successive occurrences; a claim is final
                        # only once the server matches.
                        lock = state.history_locks.setdefault(cache_key, asyncio.Lock())
                        async with lock:
                            occurrence = state.history_occurrences.get(cache_key, 0)
                            match = await _lookup_history_match(
                                state, call.tool_name, cache_key, occurrence
                            )
                            if match is not None:
                                state.history_occurrences[cache_key] = occurrence + 1
                    else:
                        match = await _lookup_history_match(
                            state, call.tool_name, cache_key, None
                        )
                    if match is not None:
                        mocked_policy = policy.type
                        if match.status is NodeStatus.COMPLETED:
                            result = match.result
                        elif match.status is NodeStatus.FAILED:
                            raise ToolPolicyError(
                                match.error
                                or f"Recorded tool call '{call.tool_name}' failed"
                            )
                        else:
                            raise ToolPolicyError(
                                f"History lookup for tool '{call.tool_name}' returned "
                                f"unexpected status '{match.status.value}'"
                            )
                    else:
                        result, mocked_policy, failed_result = await self._handle_miss(
                            policy.type, policy.on_miss, call.tool_name, args, handler
                        )
            elif isinstance(policy, LLMConfig):
                raise ToolPolicyError(
                    "Tool policy 'llm' is not supported by the PydanticAI adapter"
                )
            else:  # pragma: no cover - discriminated DTO union guards this branch
                raise ToolPolicyError(f"Unsupported tool policy '{policy.type}'")
        except BaseException as error:
            try:
                await self._record_tool(
                    parent_external_id=state.latest_llm_external_id or ROOT_EXTERNAL_ID,
                    tool_name=call.tool_name,
                    arguments=json_args,
                    result=None,
                    started_at=started_at,
                    status=NodeStatus.FAILED,
                    error=_error_text(error),
                    attributes=(
                        {"mocked": True, "policy": mocked_policy}
                        if mocked_policy
                        else {}
                    ),
                    external_id=call.tool_call_id,
                )
            except BaseException as recording_error:
                raise error from recording_error
            raise

        attributes = {"mocked": True, "policy": mocked_policy} if mocked_policy else {}
        await self._record_tool(
            parent_external_id=state.latest_llm_external_id or ROOT_EXTERNAL_ID,
            tool_name=call.tool_name,
            arguments=json_args,
            result=result,
            started_at=started_at,
            status=NodeStatus.FAILED if failed_result else NodeStatus.COMPLETED,
            error=(
                json.dumps(_jsonable(result), sort_keys=True) if failed_result else None
            ),
            attributes=attributes,
            external_id=call.tool_call_id,
        )
        return result

    async def _handle_miss(
        self,
        policy_type: str,
        on_miss: ToolPolicyOnMiss,
        tool_name: str,
        args: dict[str, Any],
        handler: WrapToolExecuteHandler,
    ) -> tuple[Any, str | None, bool]:
        """Apply static/history miss behavior."""
        if on_miss is ToolPolicyOnMiss.PASSTHROUGH:
            return await handler(args), None, False
        message = f"No {policy_type} result for tool '{tool_name}'"
        if on_miss is ToolPolicyOnMiss.ERROR_RESULT:
            return {"error": message}, policy_type, True
        try:
            called = json.dumps(_jsonable(args), sort_keys=True)
        except (TypeError, ValueError):
            called = None
        if called is not None:
            message += f" called with {called[:_MISS_ARGS_PREVIEW_CHARS]}"
        raise ToolPolicyMissError(message)

    def _tool_policy(self, tool_name: str) -> ToolConfig | None:
        """Select a replay policy by exact tool name, then default."""
        state = self._require_state()
        if state.replay is None:
            return None
        config = state.replay.tool_policy
        return config.tools.get(tool_name, config.default)

    async def _record_native_tools(
        self, response: ModelResponse, parent_external_id: str
    ) -> ToolPolicyError | None:
        """Record public provider-native call/return parts truthfully."""
        calls = {
            part.tool_call_id: part
            for part in response.parts
            if isinstance(part, NativeToolCallPart)
        }
        returns = {
            part.tool_call_id: part
            for part in response.parts
            if isinstance(part, NativeToolReturnPart)
        }
        unsupported: str | None = None
        for call_id, call in calls.items():
            policy = self._tool_policy(call.tool_name)
            if isinstance(policy, LLMConfig):
                unsupported = call.tool_name
            result = returns.get(call_id)
            if result is None:
                continue
            status = (
                NodeStatus.COMPLETED
                if result.outcome == "success"
                else NodeStatus.FAILED
            )
            await self._record_tool(
                parent_external_id=parent_external_id,
                tool_name=call.tool_name,
                arguments=call.args_as_dict(),
                result=result.content,
                started_at=response.timestamp,
                status=status,
                error=(
                    None
                    if status is NodeStatus.COMPLETED
                    else json.dumps(_jsonable(result.content), sort_keys=True)
                ),
                attributes={
                    "provider_native": True,
                    **(
                        {"provider": call.provider_name}
                        if call.provider_name is not None
                        else {}
                    ),
                    **(
                        {"provider_details": _jsonable(call.provider_details)}
                        if call.provider_details is not None
                        else {}
                    ),
                },
                external_id=call_id,
            )
        if unsupported is None:
            return None
        return ToolPolicyError(
            f"Tool policy 'llm' is not supported for provider-native tool "
            f"'{unsupported}'"
        )

    async def _record_tool(
        self,
        *,
        parent_external_id: str,
        tool_name: str,
        arguments: Any,
        result: Any,
        started_at: datetime,
        status: NodeStatus,
        error: str | None,
        attributes: dict[str, Any],
        external_id: str,
    ) -> None:
        """Buffer a terminal tool-call node."""
        input_payload = _jsonable(arguments)
        output_payload = _jsonable(result)
        await self._buffer_node(
            SessionNodeCreateRequest(
                external_id=external_id,
                parent_external_id=parent_external_id,
                node_type=NodeType.TOOL_CALL,
                name=tool_name,
                status=status,
                error=error,
                started_at=started_at,
                ended_at=datetime.now(UTC),
                input_text_selector=_input_text_selector(input_payload),
                output_text_selector=_output_text_selector(output_payload),
                inputs=input_payload,
                outputs=output_payload,
                tool_name=tool_name,
                attributes=attributes,
            )
        )

    async def _buffer_node(self, node: SessionNodeCreateRequest) -> None:
        """Buffer one node and flush at the configured batch size."""
        state = self._require_state()
        async with state.lock:
            state.buffer.append(node)
            if len(state.buffer) >= self.batch_size:
                await self._flush_locked(state)

    async def _flush_locked(self, state: _RunState) -> None:
        """Flush buffered nodes while the caller holds the state lock."""
        if not state.buffer or state.session_id is None:
            return
        count = len(state.buffer)
        batch = SessionNodeBatchRequest(nodes=list(state.buffer))
        await state.client.sessions.ingest_nodes(state.session_id, batch)
        del state.buffer[:count]

    async def _finish(
        self,
        *,
        node_status: NodeStatus,
        session_status: SessionStatus,
        outputs: Any,
        error: str | None,
    ) -> None:
        """Write the terminal root, flush children, and finish the session."""
        state = self._require_state()
        if state.finished or state.session_id is None:
            return
        state.finished = True
        ended_at = datetime.now(UTC)
        input_payload = _jsonable(state.effective_input)
        output_payload = _jsonable(outputs)
        async with state.lock:
            # The root must precede every buffered child in this flush, so
            # insert it first rather than appending it after them.
            state.buffer.insert(
                0,
                SessionNodeCreateRequest(
                    external_id=ROOT_EXTERNAL_ID,
                    parent_external_id=None,
                    node_type=NodeType.SPAN,
                    name="run",
                    status=node_status,
                    error=error,
                    started_at=state.started_at,
                    ended_at=ended_at,
                    input_text_selector=_input_text_selector(input_payload),
                    output_text_selector=_output_text_selector(output_payload),
                    inputs=input_payload,
                    outputs=output_payload,
                    attributes={},
                ),
            )
            try:
                await self._flush_locked(state)
            except BaseException as recording_error:
                with suppress(BaseException):
                    await state.client.sessions.update(
                        state.session_id,
                        SessionUpdateRequest(
                            status=SessionStatus.FAILED,
                            error=_error_text(recording_error),
                            ended_at=ended_at,
                        ),
                    )
                raise
        await state.client.sessions.update(
            state.session_id,
            SessionUpdateRequest(
                status=session_status,
                outputs=_jsonable(outputs),
                error=error,
                ended_at=ended_at,
            ),
        )

    async def _close(self) -> None:
        """Close the per-run client exactly once."""
        state = self._state
        if state is None or state.closed:
            return
        state.closed = True
        await state.client.close()

    def _require_state(self) -> _RunState:
        """Return run-local state or fail on a broken capability lifecycle."""
        if self._state is None:
            raise RuntimeError("Kitaru capability has no active run state")
        return self._state
