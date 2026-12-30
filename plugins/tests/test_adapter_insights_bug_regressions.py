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
"""Regression tests for adapter and insights plugin bugs."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import anyio
import anyio.lowlevel
import pytest
from agents import Agent as OpenAIAgent
from agents import HandoffCallItem, HandoffOutputItem, RunResult
from agents.items import TResponseInputItem
from claude_agent_sdk import ToolUseBlock
from pydantic_ai import Agent as PydanticAIAgent
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import FunctionModel

import kitaru_langgraph.agent as langgraph_agent_mod
import kitaru_pydantic_ai.capability as pydantic_ai_cap_mod
from kitaru.api_models.v1.insight import CategoricalArtifact
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionOrigin,
    SessionStatus,
)
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru_claude_agent_sdk.recording import InvocationRecorder
from kitaru_langgraph.agent import KitaruGraphRunner
from kitaru_openai_agents.recording import RunRecorder
from kitaru_post_import_insights.profiling import profile_sessions
from kitaru_post_import_insights.resource_inputs import FindingLimits, SessionView
from kitaru_post_import_insights.tool_health import ToolHealth
from kitaru_pydantic_ai import KitaruAgent


class _FakeSessionsAPI:
    def __init__(
        self,
        owner: "_FakeAPIClient",
        *,
        ingest_errors: list[Exception] | None = None,
    ) -> None:
        self._owner = owner
        self.session_id = uuid.uuid4()
        self.created: list[Any] = []
        self.batches: list[Any] = []
        self.updated: list[Any] = []
        self._ingest_errors = list(ingest_errors or [])

    def _assert_open(self) -> None:
        if self._owner.closed:
            raise RuntimeError("Cannot send a request, as the client has been closed.")

    async def create(self, request: Any) -> Any:
        self._assert_open()
        await asyncio.sleep(0)
        self.created.append(request)
        return SimpleNamespace(id=self.session_id)

    async def ingest_nodes(self, _session_id: uuid.UUID, batch: Any) -> None:
        self._assert_open()
        await asyncio.sleep(0)
        self.batches.append(batch)
        if self._ingest_errors:
            raise self._ingest_errors.pop(0)

    async def update(self, _session_id: uuid.UUID, request: Any) -> None:
        self._assert_open()
        await asyncio.sleep(0)
        self.updated.append(request)


class _FakeAPIClient:
    def __init__(self, *, ingest_errors: list[Exception] | None = None) -> None:
        self.closed = False
        self.sessions = _FakeSessionsAPI(self, ingest_errors=ingest_errors)

    async def close(self) -> None:
        await asyncio.sleep(0)
        self.closed = True


async def test_claude_finalize_preserves_first_persistence_error() -> None:
    """Keep unfinished-nodes batch error when root-span persistence also fails."""
    batch_error = RuntimeError("unfinished batch failed")
    root_error = RuntimeError("root persist failed")
    client = _FakeAPIClient()
    recorder = InvocationRecorder(
        client=cast(Any, client),
        session_id=client.sessions.session_id,
        started_at=datetime.now(UTC),
        captured_inputs="hi",
        effective_prompt="hi",
        safe_options={},
        replayable_tool_names=frozenset(),
    )
    # Seed an unfinished tool node so finalize() attempts the failed-nodes batch.
    await recorder.record_tool_hook(
        {"tool_use_id": "tool-1", "tool_name": "lookup", "tool_input": {"id": 1}},
        event="before",
    )
    # Clear the hook ingest error slot; inject the two finalize failures now.
    client.sessions._ingest_errors = [batch_error, root_error]

    with pytest.raises(RuntimeError, match="unfinished batch failed"):
        await recorder.finalize(error=RuntimeError("query crashed"))
    assert client.closed is True


async def test_claude_redelivered_tool_use_does_not_steal_next_replay_event() -> None:
    """Do not pop another call's replay metadata for a node that already has one."""
    client = _FakeAPIClient()
    recorder = InvocationRecorder(
        client=cast(Any, client),
        session_id=client.sessions.session_id,
        started_at=datetime.now(UTC),
        captured_inputs="hi",
        effective_prompt="hi",
        safe_options={},
        replayable_tool_names=frozenset({"lookup"}),
    )
    await recorder.record_tool_policy(
        tool_name="lookup", arguments={"id": 1}, policy="history", live=False
    )
    await recorder.record_tool_policy(
        tool_name="lookup", arguments={"id": 1}, policy="passthrough", live=True
    )

    block_1 = ToolUseBlock(id="call-1", name="lookup", input={"id": 1})
    block_2 = ToolUseBlock(id="call-2", name="lookup", input={"id": 1})
    await recorder._record_tool_use(block_1, "root")
    # Redelivering block_1 or running hooks must not steal call-2's event.
    await recorder._record_tool_use(block_1, "root")
    await recorder.set_effective_tool_arguments(
        tool_id="call-1", tool_name="lookup", arguments={"id": 1}
    )
    await recorder.record_tool_hook(
        {"tool_use_id": "call-1", "tool_name": "lookup", "tool_input": {"id": 1}},
        event="after",
    )
    await recorder._record_tool_use(block_2, "root")

    assert recorder._tool_nodes["call-1"].attributes["replay"] == {
        "policy": "history",
        "live": False,
    }
    assert recorder._tool_nodes["call-2"].attributes["replay"] == {
        "policy": "passthrough",
        "live": True,
    }

    # Changing effective arguments to a new cache key must update replay metadata.
    await recorder.record_tool_policy(
        tool_name="lookup", arguments={"id": 2}, policy="passthrough", live=True
    )
    await recorder.set_effective_tool_arguments(
        tool_id="call-1", tool_name="lookup", arguments={"id": 2}
    )
    assert recorder._tool_nodes["call-1"].attributes["replay"] == {
        "policy": "passthrough",
        "live": True,
    }


def test_langgraph_rejects_none_factory_when_deepagents_is_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject factory=None with ValueError instead of crashing with TypeError."""
    sentinel_create_agent = object()
    monkeypatch.setattr(
        langgraph_agent_mod,
        "_import_supported_factories",
        lambda: (sentinel_create_agent, None),
    )

    with pytest.raises(ValueError, match="kitaru-langgraph\\[deepagents\\]"):
        KitaruGraphRunner.from_agent_factory(cast(Any, None), factory_kwargs={})
    with pytest.raises(ValueError, match="local subagent factory is unsupported"):
        KitaruGraphRunner._call_supported_factory(cast(Any, None), {})


async def test_openai_agents_handoff_call_item_emits_no_unsupported_span() -> None:
    """Treat HandoffCallItem as known so handoffs do not emit unsupported spans."""
    client = _FakeAPIClient()
    source = OpenAIAgent(name="triage")
    target = OpenAIAgent(name="billing")
    recorder = RunRecorder(client=cast(Any, client), batch_size=10)
    await recorder.start(
        inputs="help",
        agent_id=uuid.uuid4(),
        agent_version_id=None,
        session_name="handoff-test",
        replay=False,
    )
    items = [
        HandoffCallItem(
            agent=source,
            raw_item=cast(
                Any,
                {
                    "type": "function_call",
                    "id": "hc-1",
                    "call_id": "hc-1",
                    "name": "transfer_to_billing",
                    "arguments": "{}",
                },
            ),
        ),
        HandoffOutputItem(
            agent=target,
            raw_item=cast(TResponseInputItem, {"type": "handoff_output_item"}),
            source_agent=source,
            target_agent=target,
        ),
    ]
    await recorder.reconcile(
        cast(
            RunResult,
            SimpleNamespace(raw_responses=[], new_items=items, final_output="done"),
        )
    )
    await recorder.complete("done")

    nodes = [node for batch in client.sessions.batches for node in batch.nodes]
    assert any(
        node.node_type is NodeType.SUBAGENT_CALL and node.name == "handoff"
        for node in nodes
    )
    assert all(node.name != "unsupported_openai_item" for node in nodes)


def _make_timed_session(
    number: int, component_durations: list[tuple[str, int]]
) -> SessionWithNodesResponse:
    base = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=number)
    nodes: list[SessionNodeResponse] = []
    cursor = 0
    for idx, (tool_name, seconds) in enumerate(component_durations):
        nodes.append(
            SessionNodeResponse(
                id=uuid.uuid5(uuid.NAMESPACE_DNS, f"s-{number}-n-{idx}"),
                session_id=uuid.uuid5(uuid.NAMESPACE_DNS, f"s-{number}"),
                external_id=f"n-{idx}",
                node_type=NodeType.TOOL_CALL,
                name=tool_name,
                tool_name=tool_name,
                status=NodeStatus.COMPLETED,
                started_at=base + timedelta(seconds=cursor),
                ended_at=base + timedelta(seconds=cursor + seconds),
                links=[],
                metadata={},
            )
        )
        cursor += seconds
    return SessionWithNodesResponse(
        session=SessionDetailResponse(
            id=uuid.uuid5(uuid.NAMESPACE_DNS, f"s-{number}"),
            number=number,
            agent_id=uuid.uuid5(uuid.NAMESPACE_DNS, "agent-1"),
            owner_id=uuid.uuid5(uuid.NAMESPACE_DNS, "owner-1"),
            origin=SessionOrigin.IMPORTED,
            status=SessionStatus.COMPLETED,
            started_at=base,
            ended_at=base + timedelta(seconds=max(cursor, 1)),
            llm_call_count=0,
            tool_call_count=len(nodes),
            inputs=None,
            outputs=None,
            metadata={},
            created=base,
            updated=base,
        ),
        nodes=nodes,
    )


def test_time_share_aligns_chart_rows_and_caveat_with_eight_row_cap() -> None:
    """Match chart rows and caveat copy when >8 components exceed the 8-row cap."""
    # 10 components: tool_0 dominates (>=25%), tool_1..tool_6 are #2..#7,
    # and tool_7..tool_9 combine into "Other categories (combined)" (8 bars total).
    durations = [("tool_0", 100)] + [(f"tool_{i}", 20 - i) for i in range(1, 10)]
    sessions = [_make_timed_session(n, durations) for n in range(1, 6)]
    result = profile_sessions(sessions)
    candidate = next(
        item for item in result.candidates if item.id == "component-time-share"
    )
    assert isinstance(candidate.data, CategoricalArtifact)
    labels = [item.label for item in candidate.data.values]
    assert len(labels) == 8
    for idx in range(7):
        assert f"tool_{idx} (tool)" in labels
    assert labels[-1] == "Other categories (combined)"
    assert "shows the 7 components" in (candidate.caveat or "")


def test_tool_health_counts_cycle_only_occurrences_and_untruncated_evidence() -> None:
    """Count cycle-only occurrences and preserve evidence count across truncation."""
    limits = FindingLimits(contributors=50, evidence=2, max_prompt_characters=10_000)
    health = ToolHealth(limits)
    base = datetime(2026, 1, 1, tzinfo=UTC)

    # Create 6 sessions with only A->B->A->B->A->B cycles (12 cycle events > 2*4=8).
    for idx in range(6):
        session_id = uuid.uuid5(uuid.NAMESPACE_DNS, f"cycle-session-{idx}")
        seq = ["alpha", "beta"] * 3
        calls = [
            SessionNodeResponse(
                id=uuid.uuid5(uuid.NAMESPACE_DNS, f"cycle-{idx}-{pos}"),
                session_id=session_id,
                external_id=f"c-{pos}",
                node_type=NodeType.TOOL_CALL,
                name=name,
                tool_name=name,
                status=NodeStatus.COMPLETED,
                inputs={"k": name},
                links=[],
                metadata={},
            )
            for pos, name in enumerate(seq)
        ]
        session = SessionDetailResponse(
            id=session_id,
            number=idx + 1,
            agent_id=uuid.uuid5(uuid.NAMESPACE_DNS, "agent-cycle"),
            owner_id=uuid.uuid5(uuid.NAMESPACE_DNS, "owner-cycle"),
            origin=SessionOrigin.IMPORTED,
            status=SessionStatus.COMPLETED,
            llm_call_count=0,
            tool_call_count=len(calls),
            inputs=None,
            outputs=None,
            metadata={},
            created=base,
            updated=base,
        )
        view = SessionView(
            session=session,
            nodes=calls,
            model_calls=[],
            tool_calls=calls,
            tool_identities=[(name, '{"k":"' + name + '"}') for name in seq],
        )
        health.consume(view)

    findings = health.build(
        lambda session_ids, *, reserved_ids=(): list(session_ids.retained)[
            : limits.contributors
        ]
    )
    assert len(findings) == 1
    finding = findings[0]
    assert finding.coverage.affected_sessions == 6
    assert finding.coverage.occurrences == 6
    assert finding.coverage.evidence_available == 12
    assert "6 sessions with repeating tool cycles" in finding.fallback_description


def test_tool_health_evidence_available_does_not_double_count_retries() -> None:
    """Use exact recorded evidence count for mixed failure, retry, and cycle runs."""
    limits = FindingLimits(contributors=50, evidence=10, max_prompt_characters=10_000)
    health = ToolHealth(limits)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    session_id = uuid.uuid5(uuid.NAMESPACE_DNS, "mixed-trouble-session")
    # Failed alpha, identical retry alpha (1 failure + 1 retry/repeat = 2 evidence),
    # then beta/alpha/beta/alpha/beta cycle (+2 cycle evidence) => 4 total evidence.
    seq = [
        ("alpha", NodeStatus.FAILED),
        ("alpha", NodeStatus.COMPLETED),
        ("beta", NodeStatus.COMPLETED),
        ("alpha", NodeStatus.COMPLETED),
        ("beta", NodeStatus.COMPLETED),
        ("alpha", NodeStatus.COMPLETED),
        ("beta", NodeStatus.COMPLETED),
    ]
    calls = [
        SessionNodeResponse(
            id=uuid.uuid5(uuid.NAMESPACE_DNS, f"mix-{pos}"),
            session_id=session_id,
            external_id=f"m-{pos}",
            node_type=NodeType.TOOL_CALL,
            name=name,
            tool_name=name,
            status=status,
            inputs={"k": name},
            links=[],
            metadata={},
        )
        for pos, (name, status) in enumerate(seq)
    ]
    session = SessionDetailResponse(
        id=session_id,
        number=1,
        agent_id=uuid.uuid5(uuid.NAMESPACE_DNS, "agent-mix"),
        owner_id=uuid.uuid5(uuid.NAMESPACE_DNS, "owner-mix"),
        origin=SessionOrigin.IMPORTED,
        status=SessionStatus.COMPLETED,
        llm_call_count=0,
        tool_call_count=len(calls),
        inputs=None,
        outputs=None,
        metadata={},
        created=base,
        updated=base,
    )
    view = SessionView(
        session=session,
        nodes=calls,
        model_calls=[],
        tool_calls=calls,
        tool_identities=[(name, '{"k":"' + name + '"}') for name, _ in seq],
    )
    health.consume(view)

    findings = health.build(
        lambda session_ids, *, reserved_ids=(): list(session_ids.retained)[
            : limits.contributors
        ]
    )
    assert len(findings) == 1
    assert findings[0].coverage.evidence_available == 4


async def test_pydantic_ai_wrap_run_finalizes_and_closes_on_iter_early_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close client and fail session when agent.iter() exits before completion."""
    fake_client = _FakeAPIClient()
    monkeypatch.setattr(pydantic_ai_cap_mod, "KitaruAPIClient", lambda: fake_client)

    def _model_fn(_messages: list[ModelMessage], _info: Any) -> ModelResponse:
        return ModelResponse(parts=[TextPart("hello")])

    agent = KitaruAgent(
        PydanticAIAgent(FunctionModel(_model_fn)), agent_id=uuid.uuid4()
    )

    async with agent.iter("hi") as run:
        # Break after the first yielded node without letting the run finish.
        async for _node in run:
            break

    assert fake_client.closed is True
    assert fake_client.sessions.updated
    assert fake_client.sessions.updated[-1].status is SessionStatus.FAILED


async def test_pydantic_ai_wrap_run_shields_cleanup_and_preserves_after_run_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complete cleanup under AnyIO cancellation and preserve older after_run order."""

    def _make_cap() -> pydantic_ai_cap_mod._KitaruCapability:
        return pydantic_ai_cap_mod._KitaruCapability(
            agent_id=uuid.uuid4(),
            agent_version_id=None,
            session_name=None,
            batch_size=10,
            cost_calculator=None,
            estimate_costs=False,
            use_task_inputs_as_prompt=False,
        )

    # Case 1: AnyIO cancel scope cancels mid-handler while async client suspends.
    cancel_client = _FakeAPIClient()
    monkeypatch.setattr(pydantic_ai_cap_mod, "KitaruAPIClient", lambda: cancel_client)
    cap = _make_cap()
    run_cap = await cap.for_run(cast(Any, SimpleNamespace(prompt="hi")))

    with anyio.CancelScope() as scope:

        async def _cancelled_handler() -> Any:
            scope.cancel()
            await anyio.lowlevel.checkpoint()
            return SimpleNamespace(output="never")

        await run_cap.wrap_run(cast(Any, SimpleNamespace()), handler=_cancelled_handler)

    assert cancel_client.closed is True
    assert cancel_client.sessions.updated
    assert cancel_client.sessions.updated[-1].status is SessionStatus.FAILED

    # Case 2: PydanticAI 2.14-2.53 calls after_run AFTER wrap_run returns.
    success_client = _FakeAPIClient()
    monkeypatch.setattr(pydantic_ai_cap_mod, "KitaruAPIClient", lambda: success_client)
    cap2 = _make_cap()
    run_cap2 = await cap2.for_run(cast(Any, SimpleNamespace(prompt="hi")))

    async def _ok_handler() -> Any:
        return SimpleNamespace(output="ok")

    result = await run_cap2.wrap_run(cast(Any, SimpleNamespace()), handler=_ok_handler)
    assert success_client.closed is False
    await run_cap2.after_run(cast(Any, SimpleNamespace()), result=result)
    assert success_client.closed is True
    assert success_client.sessions.updated[-1].status is SessionStatus.COMPLETED
