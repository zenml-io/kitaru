"""Callback recording and ancestry contracts."""

import asyncio
import uuid
from decimal import Decimal
from typing import Any

import pytest
from deepagents import create_deep_agent
from langchain.agents import create_agent
from langchain.agents.middleware import ModelCallLimitMiddleware
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, LLMResult
from langchain_core.runnables import RunnableConfig, RunnableLambda
from langchain_core.tools import tool

from kitaru.api_models.v1.session import TokenUsage
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.json_pointer import resolve_json_pointer
from kitaru_langgraph import KitaruGraphRunner
from kitaru_langgraph.callbacks import AsyncKitaruCallback
from kitaru_langgraph.capture import CapturePolicy
from kitaru_langgraph.recording import ROOT_EXTERNAL_ID, InvocationRecorder


class ToolCallingFakeModel(FakeMessagesListChatModel):
    """Allow the agent factory to bind tools to a deterministic fake model."""

    def bind_tools(self, tools: Any, **kwargs: Any) -> Any:
        return self


def _make_agent_runner() -> KitaruGraphRunner[Any, Any]:
    model = ToolCallingFakeModel(responses=[AIMessage(content="done")])
    return KitaruGraphRunner.from_agent_factory(
        create_agent,
        factory_kwargs={
            "model": model,
            "tools": [],
            "middleware": [ModelCallLimitMiddleware(run_limit=10)],
        },
        agent_id=uuid.uuid4(),
    )


def _assert_recorded_chain_names(fake_client: Any) -> None:
    client = fake_client.instances[0]
    nodes = [node for _, batch in client.sessions.node_batches for node in batch.nodes]
    span_names = {node.name for node in nodes if node.node_type is NodeType.SPAN}
    assert "ModelCallLimitMiddleware.before_model" in span_names
    assert "model" in span_names
    assert "ModelCallLimitMiddleware.after_model" in span_names
    assert "graph" not in span_names


def test_agent_factory_records_chain_names(fake_client: Any) -> None:
    runner = _make_agent_runner()

    runner.invoke({"messages": [{"role": "user", "content": "hi"}]})

    _assert_recorded_chain_names(fake_client)


async def test_agent_factory_records_chain_names_async(fake_client: Any) -> None:
    runner = _make_agent_runner()

    await runner.ainvoke({"messages": [{"role": "user", "content": "hi"}]})

    _assert_recorded_chain_names(fake_client)


async def test_key_loss_in_recorded_copy_preserves_native_tool_result(
    fake_client: Any,
) -> None:
    artifact = {1: "first", "1": "second"}
    native_results: list[ToolMessage] = []

    @tool(response_format="content_and_artifact")
    def lookup() -> tuple[str, dict[Any, str]]:
        """Return a mapping with distinct native keys."""
        return "done", artifact

    async def run(_: Any, config: RunnableConfig) -> ToolMessage:
        result = await lookup.ainvoke(
            {"name": "lookup", "args": {}, "id": "call-1", "type": "tool_call"},
            config,
        )
        assert isinstance(result, ToolMessage)
        native_results.append(result)
        return result

    returned = await KitaruGraphRunner(
        RunnableLambda(run), agent_id=uuid.uuid4()
    ).ainvoke("hello")

    assert returned is native_results[0]
    assert returned.artifact == {1: "first", "1": "second"}
    assert artifact == {1: "first", "1": "second"}
    client = fake_client.instances[0]
    nodes = [node for _, batch in client.sessions.node_batches for node in batch.nodes]
    recorded = next(node for node in nodes if node.node_type is NodeType.TOOL_CALL)
    assert recorded.outputs["replayable"] is False
    assert set(recorded.outputs["loss_reasons"]) == {
        "non_string_key",
        "key_collision",
    }


async def _start_recorder(
    *, batch_size: int = 20, policy: CapturePolicy | None = None
) -> InvocationRecorder:
    return await InvocationRecorder.setup(
        {"input": True},
        None,
        agent_id=uuid.uuid4(),
        agent_version_id=None,
        session_name=None,
        batch_size=batch_size,
        policy=policy or CapturePolicy(),
    )


@pytest.mark.parametrize("batch_size", [2, 20])
async def test_batches_nested_chain_and_model_with_parent_links(
    fake_client: Any, batch_size: int
) -> None:
    recorder = await _start_recorder(
        batch_size=batch_size, policy=CapturePolicy(max_buffer_bytes=10_000)
    )
    callback = AsyncKitaruCallback(recorder)
    root_id = uuid.uuid4()
    nested_id = uuid.uuid4()
    model_id = uuid.uuid4()

    await callback.on_chain_start({}, {}, run_id=root_id)
    # Either snapshot of the chain fits, but retaining both exceeds the limit.
    inputs = {"context": "x" * 6_000}
    await callback.on_chain_start(
        {"name": "nested"}, inputs, run_id=nested_id, parent_run_id=root_id
    )
    inputs.clear()
    client = fake_client.instances[0]
    assert len(client.sessions.node_batches) == 1
    await callback.on_llm_start(
        {"name": "model"}, ["prompt"], run_id=model_id, parent_run_id=nested_id
    )
    await callback.on_llm_end(
        LLMResult(generations=[]),
        run_id=model_id,
        parent_run_id=nested_id,
    )
    await callback.on_chain_end({}, run_id=nested_id, parent_run_id=root_id)
    assert len(client.sessions.node_batches) == (2 if batch_size == 2 else 1)
    await recorder.finalize(result={"done": True})

    batches = [batch.nodes for _, batch in client.sessions.node_batches]
    assert [len(batch) for batch in batches] == (
        [1, 2, 1, 1] if batch_size == 2 else [1, 2, 1]
    )
    nested, model = batches[1]
    assert model.node_type is NodeType.LLM_CALL
    assert model.parent_external_id == nested.external_id == str(nested_id)
    assert nested.parent_external_id == ROOT_EXTERNAL_ID
    if batch_size == 2:
        assert nested.status is NodeStatus.IN_PROGRESS
        [completed] = batches[2]
        assert completed.external_id == nested.external_id
    else:
        completed = nested
    assert completed.status is NodeStatus.COMPLETED
    assert completed.inputs == {"context": "x" * 6_000}
    assert completed.outputs == {}
    assert client.sessions.updated[-1][1].status.value == "completed"
    assert client.sessions.updated[-1][1].metadata["dropped_bytes"] == 0


@pytest.mark.parametrize("pressure_at", ["start", "finish"])
async def test_chain_retries_after_flushing_a_full_buffer(
    fake_client: Any, pressure_at: str
) -> None:
    recorder = await _start_recorder(policy=CapturePolicy(max_buffer_bytes=4_000))
    callback = AsyncKitaruCallback(recorder)
    root_id, parent_id, child_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    large = {"context": "x" * 2_000, "password": "private"}
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "parent"}, large, run_id=parent_id, parent_run_id=root_id
    )
    await callback.on_chain_start(
        {"name": "child"},
        large if pressure_at == "start" else {},
        run_id=child_id,
        parent_run_id=parent_id,
    )
    await callback.on_chain_end(
        large if pressure_at == "finish" else {}, run_id=child_id
    )
    await callback.on_chain_end({}, run_id=parent_id)
    await recorder.finalize(result={})

    sessions = fake_client.instances[0].sessions
    latest = {
        node.name: node for _, batch in sessions.node_batches for node in batch.nodes
    }
    child = latest["child"]
    assert child.parent_external_id == latest["parent"].external_id == str(parent_id)
    assert child.status is latest["parent"].status is NodeStatus.COMPLETED
    payload = child.inputs if pressure_at == "start" else child.outputs
    assert payload == {"context": "x" * 2_000, "password": "[REDACTED]"}
    assert sessions.updated[-1][1].metadata["dropped_bytes"] == 0
    assert recorder.budget.buffered_bytes == 0


@pytest.mark.parametrize("kind", [NodeType.LLM_CALL, NodeType.TOOL_CALL])
async def test_call_finish_flushes_buffered_chain_to_make_room(
    fake_client: Any, kind: NodeType
) -> None:
    recorder = await _start_recorder(policy=CapturePolicy(max_buffer_bytes=4_000))
    callback = AsyncKitaruCallback(recorder)
    root_id, chain_id, call_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "chain"}, {"data": "x" * 2_000}, run_id=chain_id, parent_run_id=root_id
    )
    if kind is NodeType.LLM_CALL:
        await callback.on_llm_start(
            {}, ["x" * 2_000], run_id=call_id, parent_run_id=chain_id
        )
        response = LLMResult(
            generations=[[ChatGeneration(message=_openai_message("ok"))]]
        )
        await callback.on_llm_end(response, run_id=call_id)
    else:
        await callback.on_tool_start(
            {}, "x" * 2_000, run_id=call_id, parent_run_id=chain_id
        )
        await callback.on_tool_end(ToolMessage("ok", tool_call_id="t"), run_id=call_id)
    await callback.on_chain_end({}, run_id=chain_id)
    await recorder.finalize(result={})

    sessions = fake_client.instances[0].sessions
    [call] = [
        node
        for _, batch in sessions.node_batches
        for node in batch.nodes
        if node.node_type is kind
    ]
    assert call.parent_external_id == str(chain_id)
    assert call.status is NodeStatus.COMPLETED
    if kind is NodeType.LLM_CALL:
        assert call.tokens.output_tokens == 500
    else:
        assert call.outputs["replayable"]
    assert sessions.updated[-1][1].metadata["dropped_bytes"] == 0


async def test_parallel_chains_share_a_flush_when_in_flight_bytes_are_released(
    fake_client: Any,
) -> None:
    recorder = await _start_recorder(policy=CapturePolicy(max_buffer_bytes=3_500))
    callback = AsyncKitaruCallback(recorder)
    root_id, full_id, first_id, second_id = (uuid.uuid4() for _ in range(4))
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "full"}, {"large": "x" * 2_500}, run_id=full_id, parent_run_id=root_id
    )
    await callback.on_chain_end({}, run_id=full_id)
    sessions = fake_client.instances[0].sessions
    ingest = sessions.ingest_nodes
    started, release = asyncio.Event(), asyncio.Event()

    async def hold_upload(*args: Any) -> None:
        started.set()
        await release.wait()
        await ingest(*args)

    sessions.ingest_nodes = hold_upload
    first = asyncio.create_task(
        callback.on_chain_start(
            {"name": "first"}, {}, run_id=first_id, parent_run_id=root_id
        )
    )
    await asyncio.wait_for(started.wait(), timeout=1)
    asyncio.get_running_loop().call_soon(release.set)
    await callback.on_chain_start(
        {"name": "second"}, {}, run_id=second_id, parent_run_id=root_id
    )
    await first
    await callback.on_chain_end({}, run_id=first_id)
    await callback.on_chain_end({}, run_id=second_id)
    await recorder.finalize(result={})

    children = [batch.nodes for _, batch in sessions.node_batches[1:-1]]
    assert [[node.name for node in batch] for batch in children] == [
        ["full"],
        ["first", "second"],
    ]
    assert all(
        node.status is NodeStatus.COMPLETED for batch in children for node in batch
    )
    assert sessions.updated[-1][1].metadata["dropped_bytes"] == 0


@pytest.mark.parametrize("batch_size", [1, 20])
@pytest.mark.parametrize("failed", [False, True])
async def test_oversized_chain_finish_keeps_terminal_status(
    fake_client: Any, batch_size: int, failed: bool
) -> None:
    policy = CapturePolicy(max_buffer_bytes=2_000)
    recorder = await _start_recorder(batch_size=batch_size, policy=policy)
    callback = AsyncKitaruCallback(recorder)
    root_id, child_id = uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "child"},
        {"password": "private"},
        run_id=child_id,
        parent_run_id=root_id,
    )
    if failed:
        await callback.on_chain_error(RuntimeError("private" * 1_000), run_id=child_id)
    else:
        await callback.on_chain_end({"big": "x" * 6_000}, run_id=child_id)
    await recorder.finalize(result={})

    sessions = fake_client.instances[0].sessions
    child = [
        node
        for _, batch in sessions.node_batches
        for node in batch.nodes
        if node.external_id == str(child_id)
    ][-1]
    assert child.status is (NodeStatus.FAILED if failed else NodeStatus.COMPLETED)
    assert child.ended_at is not None
    assert child.parent_external_id == ROOT_EXTERNAL_ID
    assert child.outputs is None
    assert child.error == ("RuntimeError" if failed else None)
    assert "private" not in child.model_dump_json()
    assert len(child.model_dump_json().encode()) <= policy.max_buffer_bytes
    assert sessions.updated[-1][1].metadata["recording_truncated"]
    assert sessions.updated[-1][1].metadata["dropped_bytes"] > 0
    assert recorder.budget.buffered_bytes == 0


async def test_oversized_chain_finish_keeps_a_redacted_error_that_fits(
    fake_client: Any,
) -> None:
    policy = CapturePolicy(
        max_buffer_bytes=2_000,
        redactor=lambda value: (
            value.replace("private", "safe") if isinstance(value, str) else value
        ),
    )
    recorder = await _start_recorder(policy=policy)
    callback = AsyncKitaruCallback(recorder)
    root_id, child_id = uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "child"}, {"data": "x" * 1_300}, run_id=child_id, parent_run_id=root_id
    )
    await callback.on_chain_error(RuntimeError("private" * 100), run_id=child_id)
    await recorder.finalize(result={})

    sessions = fake_client.instances[0].sessions
    [child] = sessions.node_batches[-2][1].nodes
    assert child.status is NodeStatus.FAILED
    assert child.error == "safe" * 100
    assert child.inputs is None


@pytest.mark.parametrize(
    ("limit", "name", "inputs"),
    [
        (3_000, "large", {"context": "x" * 6_000}),
        # The start alone fits, but even an empty finish needs an end timestamp.
        (600, "x" * 50, {}),
    ],
)
async def test_children_link_to_a_recorded_parent_when_a_chain_exceeds_budget(
    fake_client: Any,
    limit: int,
    name: str,
    inputs: dict[str, str],
) -> None:
    recorder = await _start_recorder(policy=CapturePolicy(max_buffer_bytes=limit))
    callback = AsyncKitaruCallback(recorder)
    root_id, parent_id, child_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": name},
        inputs,
        run_id=parent_id,
        parent_run_id=root_id,
    )
    await callback.on_chain_start(
        {"name": "small"}, {}, run_id=child_id, parent_run_id=parent_id
    )
    await callback.on_chain_end({}, run_id=child_id)
    await callback.on_chain_end({}, run_id=parent_id)
    await recorder.finalize(result={})

    client = fake_client.instances[0]
    [child] = client.sessions.node_batches[1][1].nodes
    assert child.name == "small"
    assert child.parent_external_id == ROOT_EXTERNAL_ID
    assert client.sessions.updated[-1][1].metadata["recording_truncated"]


@pytest.mark.parametrize("finish", ["chain", "tool", "short_circuited_tool"])
async def test_cancelled_pressure_flush_accounts_for_the_waiting_finish(
    fake_client: Any,
    finish: str,
) -> None:
    recorder = await _start_recorder(policy=CapturePolicy(max_buffer_bytes=4_000))
    callback = AsyncKitaruCallback(recorder)
    root_id, prior_id, child_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "prior"}, {"data": "x" * 2_000}, run_id=prior_id, parent_run_id=root_id
    )
    await callback.on_chain_end({}, run_id=prior_id)
    if finish == "tool":
        await callback.on_tool_start({}, "{}", run_id=child_id, parent_run_id=root_id)
    elif finish == "short_circuited_tool":
        await recorder.start_chain(
            name="child",
            inputs=[{"type": "tool_call", "name": "lookup", "id": "t", "args": {}}],
            run_id=child_id,
            parent_run_id=root_id,
        )
    else:
        await callback.on_chain_start(
            {"name": "child"}, {}, run_id=child_id, parent_run_id=root_id
        )
    sessions = fake_client.instances[0].sessions
    ingest = sessions.ingest_nodes
    cancellation = asyncio.CancelledError()

    async def cancel(*_: Any) -> None:
        raise cancellation

    sessions.ingest_nodes = cancel
    with pytest.raises(asyncio.CancelledError) as caught:
        if finish == "tool":
            await callback.on_tool_end({"data": "x" * 2_000}, run_id=child_id)
        elif finish == "short_circuited_tool":
            result = ToolMessage("x" * 2_000, tool_call_id="t")
            await callback.on_chain_end({"messages": [result]}, run_id=child_id)
        else:
            await callback.on_chain_end({"data": "x" * 2_000}, run_id=child_id)
    assert caught.value is cancellation
    sessions.ingest_nodes = ingest
    await recorder.finalize(error=cancellation)

    latest = {
        node.name: node for _, batch in sessions.node_batches for node in batch.nodes
    }
    assert latest["prior"].status is NodeStatus.COMPLETED
    if finish != "tool":
        assert latest["child"].status is NodeStatus.COMPLETED
        assert latest["child"].ended_at is not None
    assert latest["invoke"].status is NodeStatus.FAILED
    assert sessions.updated[-1][1].metadata["recording_truncated"]
    assert sessions.updated[-1][1].metadata["dropped_bytes"] > 0
    assert recorder.budget.buffered_bytes == 0


async def test_cancelled_short_circuited_tool_preserves_chain_inputs(
    fake_client: Any,
) -> None:
    recorder = await _start_recorder(batch_size=1)
    root_id, child_id = uuid.uuid4(), uuid.uuid4()
    await recorder.start_chain(
        name="root", inputs={}, run_id=root_id, parent_run_id=None
    )
    calls = [
        {"type": "tool_call", "name": "lookup", "id": call_id, "args": {}}
        for call_id in ("t", "next")
    ]
    await recorder.start_chain(
        name="child",
        inputs=calls,
        run_id=child_id,
        parent_run_id=root_id,
    )
    sessions = fake_client.instances[0].sessions
    ingest = sessions.ingest_nodes

    async def cancel(*_: Any) -> None:
        raise asyncio.CancelledError

    sessions.ingest_nodes = cancel
    with pytest.raises(asyncio.CancelledError):
        await recorder.finish_chain(
            run_id=child_id,
            outputs={
                "messages": [
                    ToolMessage("ok", tool_call_id=call["id"]) for call in calls
                ]
            },
            error=None,
        )
    sessions.ingest_nodes = ingest
    await recorder.finalize(error=asyncio.CancelledError())
    chain = [
        node
        for _, batch in sessions.node_batches
        for node in batch.nodes
        if node.name == "child"
    ]
    assert chain[-1].status is NodeStatus.COMPLETED
    assert chain[-1].inputs == chain[0].inputs == calls
    assert sessions.updated[-1][1].metadata["recording_truncated"]
    assert sessions.updated[-1][1].metadata["dropped_nodes"] == 1
    assert sessions.updated[-1][1].metadata["dropped_bytes"] > 0


async def test_cancelled_chain_upload_drains_on_failure(fake_client: Any) -> None:
    recorder = await _start_recorder(batch_size=2)
    callback = AsyncKitaruCallback(recorder)
    root_id, nested_id, next_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "nested"}, {}, run_id=nested_id, parent_run_id=root_id
    )
    await callback.on_chain_end({}, run_id=nested_id)
    client = fake_client.instances[0]
    original_ingest = client.sessions.ingest_nodes

    async def cancel_upload(*_: Any) -> None:
        # A newer snapshot arrived while the original batch was in flight.
        await callback.on_chain_end({"done": True}, run_id=next_id)
        raise asyncio.CancelledError

    client.sessions.ingest_nodes = cancel_upload
    with pytest.raises(asyncio.CancelledError):
        await callback.on_chain_start(
            {"name": "next"}, {}, run_id=next_id, parent_run_id=root_id
        )
    client.sessions.ingest_nodes = original_ingest
    await recorder.finalize(error=asyncio.CancelledError())

    children = {node.name: node for node in client.sessions.node_batches[1][1].nodes}
    assert children["nested"].status is NodeStatus.COMPLETED
    assert children["next"].outputs == {"done": True}
    assert client.sessions.updated[-1][1].status.value == "failed"


async def test_callback_failures_preserve_error_text(fake_client: Any) -> None:
    """Persist useful messages for failed chains and tool calls."""
    recorder = await _start_recorder()
    callback = AsyncKitaruCallback(recorder)
    root_id = uuid.uuid4()
    nested_id = uuid.uuid4()
    tool_id = uuid.uuid4()

    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_chain_start(
        {"name": "nested"}, {}, run_id=nested_id, parent_run_id=root_id
    )
    await callback.on_chain_error(RuntimeError("chain failed"), run_id=nested_id)
    await callback.on_tool_start(
        {"name": "weather"},
        "{}",
        run_id=tool_id,
        parent_run_id=root_id,
    )
    await callback.on_tool_error(RuntimeError("service down"), run_id=tool_id)
    await recorder.finalize(error=RuntimeError("graph failed"))

    client = fake_client.instances[0]
    nodes = [node for _, batch in client.sessions.node_batches for node in batch.nodes]
    nested = next(node for node in reversed(nodes) if node.name == "nested")
    tool = next(node for node in reversed(nodes) if node.name == "weather")
    root = next(
        node for node in reversed(nodes) if node.external_id == ROOT_EXTERNAL_ID
    )
    assert nested.error == "chain failed"
    assert tool.error == "service down"
    assert root.error == "graph failed"
    assert client.sessions.updated[-1][1].error == "graph failed"


class OpenAIStyleFakeModel(ToolCallingFakeModel):
    """Report model identity and usage the way ChatOpenAI does."""

    def _get_ls_params(self, stop: list[str] | None = None, **kwargs: Any) -> Any:
        return {
            **super()._get_ls_params(stop=stop, **kwargs),
            "ls_provider": "openai",
            "ls_model_name": "gpt-5-nano",
        }


def _model_nodes(fake_client: Any) -> list[Any]:
    batches = fake_client.instances[0].sessions.node_batches
    return [
        node
        for _, batch in batches
        for node in batch.nodes
        if node.node_type is NodeType.LLM_CALL
    ]


def _openai_message(content: str, **fields: Any) -> AIMessage:
    return AIMessage(
        content=content,
        response_metadata={
            "model_name": "gpt-5-nano-2025-08-07",
            "model_provider": "openai",
        },
        usage_metadata={
            "input_tokens": 1000,
            "output_tokens": 500,
            "total_tokens": 1500,
            "input_token_details": {"cache_read": 200},
            "output_token_details": {"reasoning": 300},
        },
        **fields,
    )


@pytest.mark.parametrize("factory", [create_deep_agent, create_agent])
def test_agent_factory_model_calls_record_model_usage_and_cost(
    fake_client: Any, factory: Any
) -> None:
    @tool
    def lookup_order(order_id: str) -> str:
        """Look up an order."""
        return f"{order_id} shipped"

    call = {"name": "lookup_order", "args": {"order_id": "ORD-1007"}, "id": "c-1"}
    model = OpenAIStyleFakeModel(
        responses=[_openai_message("", tool_calls=[call]), _openai_message("Shipped.")]
    )
    runner = KitaruGraphRunner.from_agent_factory(
        factory,
        factory_kwargs={"model": model, "tools": [lookup_order]},
        agent_id=uuid.uuid4(),
    )

    result = runner.invoke({"messages": [{"role": "user", "content": "ORD-1007?"}]})

    assert result["messages"][-1].content == "Shipped."
    model_nodes = _model_nodes(fake_client)
    assert len(model_nodes) == 2
    for node in model_nodes:
        assert node.requested_model == "gpt-5-nano"
        assert node.model == "gpt-5-nano-2025-08-07"
        assert node.model_provider == "openai"
        assert node.tokens == TokenUsage(
            input_tokens=1000,
            output_tokens=500,
            cached_input_tokens=200,
            reasoning_tokens=300,
        )
        # 800 uncached and 200 cached input tokens plus 500 output tokens at
        # gpt-5-nano's $0.05 / $0.005 / $0.40 per million token prices.
        assert node.cost == Decimal("0.000241")
        assert node.attributes == {
            "cost": {"status": "estimated", "source": "genai-prices"}
        }


@pytest.mark.parametrize(
    "cache_writes",
    [
        {"cache_creation": 300},
        # langchain-anthropic's shape when Anthropic splits writes by lifetime.
        {
            "cache_creation": 0,
            "ephemeral_5m_input_tokens": 200,
            "ephemeral_1h_input_tokens": 100,
        },
    ],
)
def test_model_call_records_and_prices_cache_writes(
    fake_client: Any, cache_writes: dict[str, int]
) -> None:
    message = AIMessage(
        content="done",
        response_metadata={
            "model_name": "claude-sonnet-4-5",
            "model_provider": "anthropic",
        },
        usage_metadata={
            "input_tokens": 1000,
            "output_tokens": 500,
            "total_tokens": 1500,
            "input_token_details": {"cache_read": 200, **cache_writes},
        },
    )
    model = OpenAIStyleFakeModel(responses=[message])
    runner = KitaruGraphRunner.from_agent_factory(
        create_agent,
        factory_kwargs={"model": model, "tools": []},
        agent_id=uuid.uuid4(),
    )

    runner.invoke({"messages": [{"role": "user", "content": "hi"}]})

    [node] = _model_nodes(fake_client)
    assert node.tokens == TokenUsage(
        input_tokens=1000,
        output_tokens=500,
        cached_input_tokens=200,
        cache_write_input_tokens=300,
    )
    # 500 uncached, 200 cache-read, and 300 cache-write input tokens plus 500
    # output tokens at claude-sonnet-4-5's $3 / $0.30 / $3.75 / $15 per million.
    assert node.cost == Decimal("0.010185")


def test_model_call_without_usage_records_identity_but_no_cost(
    fake_client: Any,
) -> None:
    model = OpenAIStyleFakeModel(responses=[AIMessage(content="done")])
    runner = KitaruGraphRunner.from_agent_factory(
        create_agent,
        factory_kwargs={"model": model, "tools": []},
        agent_id=uuid.uuid4(),
    )

    runner.invoke({"messages": [{"role": "user", "content": "hi"}]})

    [node] = _model_nodes(fake_client)
    assert (node.requested_model, node.model, node.model_provider) == (
        "gpt-5-nano",
        "gpt-5-nano",
        "openai",
    )
    assert node.tokens is None
    assert node.cost is None


def test_model_calls_point_at_their_joined_reply_text(fake_client: Any) -> None:
    @tool
    def lookup_order(order_id: str) -> str:
        """Look up an order."""
        return f"{order_id} shipped"

    def call(call_id: str) -> dict[str, Any]:
        return {"name": "lookup_order", "args": {"order_id": "ORD-1"}, "id": call_id}

    blocks: list[str | dict[str, Any]] = [
        {"type": "thinking", "thinking": "Check the order.", "signature": "sig"},
        {"type": "text", "text": "Looking it up. "},
        {"type": "text", "text": "One moment."},
    ]
    model = ToolCallingFakeModel(
        responses=[
            AIMessage(content="", tool_calls=[call("c-1")]),
            AIMessage(content=blocks, tool_calls=[call("c-2")]),
            AIMessage(content="Shipped."),
        ]
    )
    runner = KitaruGraphRunner.from_agent_factory(
        create_agent,
        factory_kwargs={"model": model, "tools": [lookup_order]},
        agent_id=uuid.uuid4(),
    )

    runner.invoke({"messages": [{"role": "user", "content": "ORD-1?"}]})

    replies = [
        None
        if node.output_text_selector is None
        else resolve_json_pointer(node.outputs, node.output_text_selector)
        for node in _model_nodes(fake_client)
    ]
    assert replies == [
        None,
        (True, "Looking it up. One moment."),
        (True, "Shipped."),
    ]


async def test_model_call_with_several_generations_has_no_reply_pointer(
    fake_client: Any,
) -> None:
    recorder = await InvocationRecorder.setup(
        {"input": True},
        None,
        agent_id=uuid.uuid4(),
        agent_version_id=None,
        session_name=None,
        batch_size=1,
        policy=CapturePolicy(),
    )
    callback = AsyncKitaruCallback(recorder)
    root_id = uuid.uuid4()
    model_id = uuid.uuid4()
    candidates = [ChatGeneration(message=AIMessage(content=text)) for text in "AB"]

    await callback.on_chain_start({}, {}, run_id=root_id)
    await callback.on_llm_start(
        {"name": "model"}, ["prompt"], run_id=model_id, parent_run_id=root_id
    )
    await callback.on_llm_end(
        LLMResult(generations=[candidates]), run_id=model_id, parent_run_id=root_id
    )
    await recorder.finalize(result={"done": True})

    [node] = _model_nodes(fake_client)
    assert node.output_text_selector is None
