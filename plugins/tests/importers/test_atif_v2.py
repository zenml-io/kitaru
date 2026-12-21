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
"""ATIF v2.0 consolidated NDJSON importer tests and property checks."""

import json
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedSession, flatten_nodes
from kitaru_atif_importer import parse


def _encode_ndjson(records: list[dict[str, Any]]) -> bytes:
    return ("\n".join(json.dumps(rec) for rec in records) + "\n").encode("utf-8")


def _meta(
    *,
    schema_version: str = "ATIF-v2.0",
    document_type: str = "trajectories",
    **extra: Any,
) -> dict[str, Any]:
    return {
        "type": "meta",
        "meta": {
            "schema_version": schema_version,
            "document_type": document_type,
            "create_time": "2026-10-30T18:00:07Z",
            **extra,
        },
    }


def _traj(tid: str, **fields: Any) -> dict[str, Any]:
    return {
        "type": "trajectory",
        "trajectory_id": tid,
        "trajectory": {"agent": {"name": "agent"}, **fields},
    }


def _step(
    tid: str, step_id: int, source: str = "agent", **fields: Any
) -> dict[str, Any]:
    return {
        "type": "step",
        "trajectory_id": tid,
        "step": {"step_id": step_id, "source": source, **fields},
    }


def _reference_session_records() -> list[dict[str, Any]]:
    """Mirror the official ATIF v2.0 session.atif.jsonl reference fixture."""
    return [
        _meta(
            manifest={
                "sessions": [
                    {
                        "type": "session",
                        "session_id": "sess-1",
                        "session": {"start_time": "2026-10-30T18:00:01Z"},
                    }
                ],
                "trajectories": [
                    {
                        "type": "trajectory",
                        "session_id": "sess-1",
                        "trajectory_id": "traj-1",
                        "trajectory": {"status": "completed", "step_count": 3},
                    }
                ],
            }
        ),
        {
            "type": "session",
            "session_id": "sess-1",
            "session": {
                "title": "Auth pytest fix",
                "start_time": "2026-10-30T18:00:01Z",
                "end_time": "2026-10-30T18:00:06Z",
                "tags": ["ci", "auth"],
                "final_metrics": {
                    "total_input_tokens": 3800,
                    "total_output_tokens": 75,
                    "total_cache_read_tokens": 3400,
                    "total_steps": 4,
                    "total_llm_calls": 3,
                    "total_duration_ms": 5000.0,
                },
            },
        },
        {
            "type": "trajectory",
            "session_id": "sess-1",
            "trajectory_id": "traj-1",
            "trajectory": {
                "ancestor_trajectory_ids": [],
                "child_trajectory_ids": ["traj-1#retry-1"],
                "trajectory_depth": 0,
                "status": "completed",
                "start_time": "2026-10-30T18:00:01Z",
                "end_time": "2026-10-30T18:00:06Z",
                "step_count": 3,
                "first_step_id": 1,
                "agent": {
                    "name": "claude-code",
                    "version": "2.0.15",
                    "model": {
                        "name": "claude-sonnet-4-5",
                        "provider": "anthropic",
                        "parameters": {"temperature": 0.2},
                    },
                },
                "environments": [{"os": "linux", "cwd": "/workspace"}],
                "final_metrics": {
                    "total_input_tokens": 2500,
                    "total_output_tokens": 65,
                    "total_cache_read_tokens": 2200,
                    "total_cost_usd": 0.0023,
                    "cost_source": "reported",
                    "total_steps": 3,
                    "total_llm_calls": 2,
                    "total_duration_ms": 5000.0,
                },
            },
        },
        {
            "type": "step",
            "session_id": "sess-1",
            "trajectory_id": "traj-1",
            "step": {
                "step_id": 1,
                "event_ids": ["ev-1"],
                "source": "user",
                "start_time": "2026-10-30T18:00:01Z",
                "end_time": "2026-10-30T18:00:01Z",
                "content": [{"type": "text", "text": "Run pytest on auth."}],
            },
        },
        {
            "type": "step",
            "session_id": "sess-1",
            "trajectory_id": "traj-1",
            "step": {
                "step_id": 2,
                "event_ids": ["ev-2", "ev-3"],
                "source": "agent",
                "start_time": "2026-10-30T18:00:02Z",
                "end_time": "2026-10-30T18:00:04Z",
                "content": [
                    {
                        "type": "reasoning",
                        "reasoning": {"text": "I'll run pytest on test_auth.py."},
                    },
                    {"type": "text", "text": "Running pytest now."},
                    {"type": "action", "action_id": "toolu_01"},
                ],
                "actions": [
                    {
                        "action_id": "toolu_01",
                        "event_ids": ["ev-3", "ev-4"],
                        "type": "tool",
                        "executor": "environment",
                        "name": "Bash",
                        "arguments": {"command": "pytest test_auth.py"},
                        "output": [{"type": "text", "text": "1 passed in 0.12s"}],
                        "start_time": "2026-10-30T18:00:02Z",
                        "end_time": "2026-10-30T18:00:04Z",
                        "canonical": {
                            "type": "shell_command",
                            "shell_command": {
                                "cwd": "/workspace",
                                "command": "pytest test_auth.py",
                                "exit_code": 0,
                            },
                        },
                    }
                ],
                "stop_reason": "tools",
                "metrics": {
                    "input_tokens": 1200,
                    "output_tokens": 45,
                    "cache_read_tokens": 1000,
                    "cache_write_tokens": 100,
                    "reasoning_tokens": 15,
                    "cost_usd": 0.0015,
                    "cost_source": "reported",
                    "response_id": "msg_01",
                },
            },
        },
        {
            "type": "step",
            "session_id": "sess-1",
            "trajectory_id": "traj-1",
            "step": {
                "step_id": 3,
                "event_ids": ["ev-6"],
                "source": "agent",
                "start_time": "2026-10-30T18:00:06Z",
                "end_time": "2026-10-30T18:00:06Z",
                "content": [{"type": "text", "text": "All auth tests pass."}],
                "stop_reason": "completed",
                "metrics": {
                    "input_tokens": 1300,
                    "output_tokens": 20,
                    "cache_read_tokens": 1200,
                    "cost_usd": 0.0008,
                    "cost_source": "reported",
                    "response_id": "msg_02",
                },
            },
        },
        {
            "type": "trajectory",
            "session_id": "sess-1",
            "trajectory_id": "traj-1#retry-1",
            "trajectory": {
                "parent_trajectory_id": "traj-1",
                "parent_reason": "retry",
                "parent_event_id": "ev-4",
                "parent_step_id": 2,
                "parent_steps_excluded": True,
                "ancestor_trajectory_ids": ["traj-1"],
                "trajectory_depth": 1,
                "status": "cancelled",
                "start_time": "2026-10-30T18:00:05Z",
                "end_time": "2026-10-30T18:00:05Z",
                "step_count": 1,
                "first_step_id": 3,
                "agent": {
                    "name": "claude-code",
                    "version": "2.0.15",
                    "model": {"name": "claude-sonnet-4-5", "provider": "anthropic"},
                },
                "final_metrics": {
                    "total_input_tokens": 1300,
                    "total_output_tokens": 10,
                    "total_cache_read_tokens": 1200,
                    "total_steps": 1,
                    "total_llm_calls": 1,
                },
            },
        },
        {
            "type": "step",
            "session_id": "sess-1",
            "trajectory_id": "traj-1#retry-1",
            "step": {
                "step_id": 3,
                "event_ids": ["ev-5"],
                "source": "agent",
                "start_time": "2026-10-30T18:00:05Z",
                "end_time": "2026-10-30T18:00:05Z",
                "content": [{"type": "text", "text": "accidental extra edit..."}],
                "stop_reason": "cancelled",
                "metrics": {
                    "input_tokens": 1300,
                    "output_tokens": 10,
                    "cache_read_tokens": 1200,
                    "response_id": "msg_bad",
                },
            },
        },
        {
            "type": "extension",
            "session_id": "sess-1",
            "trajectory_id": "traj-1",
            "extension": {
                "namespace": "com.example.annotation",
                "data": {"id": "ann-1", "step_id": 3, "verdict": "POSITIVE"},
            },
        },
    ]


def test_parses_official_v2_session_with_delta_retry_and_extension() -> None:
    """Import trunk and Delta Mode retry branch with tokens, actions, and extensions."""
    items = list(parse(_encode_ndjson(_reference_session_records()), {}))
    assert len(items) == 2
    assert all(isinstance(item, ImportedSession) for item in items)
    trunk, retry = items[0], items[1]
    assert isinstance(trunk, ImportedSession)
    assert isinstance(retry, ImportedSession)

    assert trunk.external_id == "traj-1"
    assert trunk.status is SessionStatus.COMPLETED
    assert trunk.error is None
    assert trunk.input_text_selector == "/messages/0/content/0/text"
    assert trunk.output_text_selector == "/content/0/text"
    assert trunk.metadata["atif"]["session"]["title"] == "Auth pytest fix"
    assert trunk.metadata["atif"]["trajectory_extensions"][0]["namespace"] == (
        "com.example.annotation"
    )

    nodes = flatten_nodes(trunk.nodes)
    llm_nodes = [n for n in nodes if n.node_type is NodeType.LLM_CALL]
    tool_nodes = [n for n in nodes if n.node_type is NodeType.TOOL_CALL]
    assert len(llm_nodes) == 2
    assert len(tool_nodes) == 1

    step2 = llm_nodes[0]
    assert step2.model == "claude-sonnet-4-5"
    assert step2.model_provider == "anthropic"
    assert step2.model_params == {"temperature": 0.2}
    assert step2.reasoning_selectors == ["/content/0/reasoning/text"]
    assert step2.output_text_selector == "/content/1/text"
    assert step2.tokens is not None
    assert step2.tokens.input_tokens == 1200
    assert step2.tokens.output_tokens == 45
    assert step2.tokens.cached_input_tokens == 1000
    assert step2.tokens.cache_write_input_tokens == 100
    assert step2.tokens.reasoning_tokens == 15
    assert step2.cost == Decimal("0.0015")

    bash = tool_nodes[0]
    assert bash.parent_external_id == step2.external_id
    assert bash.tool_name == "Bash"
    assert bash.status is NodeStatus.COMPLETED
    assert bash.input_text_selector == "/command"
    assert bash.output_text_selector == "/output/0/text"
    assert bash.metadata["atif"]["canonical"]["type"] == "shell_command"
    assert bash.metadata["atif"]["executor"] == "environment"

    assert retry.external_id == "traj-1#retry-1"
    assert retry.status is SessionStatus.FAILED
    assert retry.error is not None and "cancelled" in retry.error
    retry_nodes = flatten_nodes(retry.nodes)
    assert len(retry_nodes) == 2  # root span + native step 3 only
    assert retry_nodes[1].node_type is NodeType.LLM_CALL
    assert retry_nodes[1].status is NodeStatus.FAILED


def test_rejects_v2_events_streams_with_consolidation_guidance() -> None:
    """Declared and headerless .atif-e.jsonl streams yield a clear ImportFailure."""
    declared = _encode_ndjson(
        [
            _meta(document_type="events"),
            {
                "type": "event",
                "trajectory_id": "traj-1",
                "event": {
                    "event_id": "ev-1",
                    "timestamp": "2026-10-30T18:00:00Z",
                    "step": {"source": "user", "content": [{"text": "Hi"}]},
                },
            },
        ]
    )
    headerless = _encode_ndjson(
        [
            {
                "type": "event",
                "trajectory_id": "traj-1",
                "event": {
                    "event_id": "ev-1",
                    "timestamp": "2026-10-30T18:00:00Z",
                    "step": {"source": "user", "content": [{"text": "Hi"}]},
                },
            }
        ]
    )
    for payload in (declared, headerless):
        items = list(parse(payload, {}))
        assert len(items) == 1
        assert isinstance(items[0], ImportFailure)
        assert "consolidate" in items[0].error.lower()


def test_accepts_minor_v2_version_unknown_record_types_and_protojson_ints() -> None:
    """Follow ATIF v2.0 Universal Reader forward-compatibility and protojson rules."""
    records = [
        _meta(schema_version="ATIF-v2.3", unknown_header_field={"ignored": True}),
        {"type": "future_checkpoint", "payload": {"x": 1}},
        {
            "type": "trajectory",
            "trajectory_id": "traj-proto",
            "trajectory": {
                "title": "Protojson test",
                "status": "completed",
                "step_count": "1",
                "first_step_id": "1",
                "agent": {"name": "codex-cli"},
            },
        },
        {
            "type": "step",
            "trajectory_id": "traj-proto",
            "step": {
                "step_id": "1",
                "source": "agent",
                "content": [{"type": "text", "text": "Done."}],
                "metrics": {
                    "input_tokens": "500",
                    "output_tokens": "50",
                    "cache_read_tokens": "200",
                    "reasoning_tokens": "10",
                },
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {"namespace": "eval-run"}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    assert session.name == "Protojson test"
    assert session.external_id == '["ns","eval-run","traj-proto"]'
    step = next(
        n for n in flatten_nodes(session.nodes) if n.node_type is NodeType.LLM_CALL
    )
    assert step.tokens is not None
    assert step.tokens.input_tokens == 500
    assert step.tokens.cached_input_tokens == 200
    assert step.tokens.reasoning_tokens == 10


def test_nests_in_file_subagent_and_preserves_external_canonical_subagent() -> None:
    """Attach in-file subagents to their spawning action without duplicating refs."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "root",
            "trajectory": {"agent": {"name": "coordinator"}},
        },
        {
            "type": "step",
            "trajectory_id": "root",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [
                    {"type": "action", "action_id": "call-local"},
                    {"type": "action", "action_id": "call-ext"},
                ],
                "actions": [
                    {
                        "action_id": "call-local",
                        "name": "delegate",
                        "output": [{"type": "text", "text": "done"}],
                        "canonical": {
                            "type": "subagent",
                            "subagent": {
                                "agent_name": "worker",
                                "trajectory_id": "sub-1",
                            },
                        },
                    },
                    {
                        "action_id": "call-ext",
                        "name": "delegate_external",
                        "output": [{"type": "text", "text": "done"}],
                        "canonical": {
                            "type": "subagent",
                            "subagent": {
                                "agent_name": "remote-worker",
                                "trajectory_id": "ext-99",
                            },
                        },
                    },
                ],
            },
        },
        {
            "type": "trajectory",
            "trajectory_id": "sub-1",
            "trajectory": {
                "parent_trajectory_id": "root",
                "parent_reason": "subagent",
                "parent_action_id": "call-local",
                "parent_step_id": 1,
                "agent": {"name": "worker"},
            },
        },
        {
            "type": "step",
            "trajectory_id": "sub-1",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [{"type": "text", "text": "Subagent result."}],
                "metrics": {"input_tokens": 100, "output_tokens": 20},
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    nodes = flatten_nodes(session.nodes)
    subagents = [n for n in nodes if n.node_type is NodeType.SUBAGENT_CALL]
    assert len(subagents) == 2

    local_sub = next(n for n in subagents if n.subagent_id == "sub-1")
    ext_sub = next(n for n in subagents if n.subagent_id == "ext-99")
    assert local_sub.metadata["resolution"] == "in_file"
    assert ext_sub.metadata["resolution"] == "external_or_unresolved"
    assert any(n.parent_external_id == local_sub.external_id for n in nodes)
    assert not any(n.parent_external_id == ext_sub.external_id for n in nodes)


def test_nests_intra_step_parent_actions_and_handles_approvals_and_errors() -> None:
    """Preserve nested parent_action_id trees, approvals, and tool-internal usage."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "t-actions",
            "trajectory": {"agent": {"name": "agent"}},
        },
        {
            "type": "step",
            "trajectory_id": "t-actions",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [
                    {"type": "reasoning", "reasoning": {"text": "First thought."}},
                    {"type": "reasoning", "reasoning": {"signature": "opaque-sig"}},
                    {"type": "reasoning", "reasoning": {"text": "Second thought."}},
                    {"type": "text", "text": "Running tools."},
                ],
                "actions": [
                    {
                        "action_id": "outer",
                        "name": "batch",
                        "output": [{"type": "text", "text": "ok"}],
                    },
                    {
                        "action_id": "inner",
                        "parent_action_id": "outer",
                        "name": "llm_helper",
                        "model": {"name": "mini-model", "provider": "openai"},
                        "metrics": {
                            "input_tokens": 40,
                            "output_tokens": 10,
                            "cost_usd": 0.0001,
                        },
                        "output": [{"type": "text", "text": "summary"}],
                    },
                    {
                        "action_id": "rejected",
                        "name": "rm",
                        "approval": {
                            "decision": "rejected",
                            "authority": "user",
                            "reason": "Too destructive",
                        },
                    },
                    {
                        "action_id": "pending",
                        "name": "wait",
                    },
                ],
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    nodes = flatten_nodes(session.nodes)
    step = next(n for n in nodes if n.node_type is NodeType.LLM_CALL)
    assert step.reasoning_selectors == [
        "/content/0/reasoning/text",
        "/content/2/reasoning/text",
    ]
    by_name = {n.name: n for n in nodes}
    assert by_name["llm_helper"].parent_external_id == by_name["batch"].external_id
    assert by_name["llm_helper"].node_type is NodeType.TOOL_CALL
    assert by_name["llm_helper"].cost is None
    assert (
        by_name["llm_helper model call"].parent_external_id
        == by_name["llm_helper"].external_id
    )
    assert by_name["llm_helper model call"].node_type is NodeType.LLM_CALL
    assert by_name["llm_helper model call"].model == "mini-model"
    assert by_name["llm_helper model call"].model_provider == "openai"
    assert by_name["llm_helper model call"].cost == Decimal("0.0001")
    assert by_name["rm"].status is NodeStatus.FAILED
    assert by_name["rm"].error == "Too destructive"
    assert by_name["wait"].status is NodeStatus.IN_PROGRESS


def test_copied_steps_do_not_count_execution_or_trigger_final_cost_fallback() -> None:
    """Steps with original_trajectory_id remain spans without duplicating usage."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "fork-1",
            "trajectory": {
                "parent_trajectory_id": "orig-1",
                "parent_reason": "fork",
                "agent": {"name": "agent"},
                "final_metrics": {"total_cost_usd": 0.25},
            },
        },
        {
            "type": "step",
            "trajectory_id": "fork-1",
            "step": {
                "step_id": 1,
                "original_trajectory_id": "orig-1",
                "original_trajectory_reason": "fork",
                "source": "agent",
                "content": [{"type": "text", "text": "Historical step."}],
                "actions": [{"action_id": "old-a1", "name": "Bash"}],
                "metrics": {"input_tokens": 500, "output_tokens": 50, "cost_usd": 0.1},
            },
        },
        {
            "type": "step",
            "trajectory_id": "fork-1",
            "step": {
                "step_id": 2,
                "source": "agent",
                "content": [{"type": "text", "text": "New fork turn."}],
                "metrics": {"input_tokens": 600, "output_tokens": 30},
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    nodes = flatten_nodes(session.nodes)
    step1 = next(n for n in nodes if n.name == "agent step 1")
    step2 = next(n for n in nodes if n.name == "agent step 2")
    old_action = next(n for n in nodes if n.name == "Bash")

    assert step1.node_type is NodeType.SPAN
    assert step1.tokens is None
    assert step1.cost is None
    assert old_action.node_type is NodeType.SPAN
    assert step2.node_type is NodeType.LLM_CALL
    assert step2.tokens is not None and step2.tokens.input_tokens == 600
    # Final cost fallback suppressed because copied context exists.
    assert all(n.cost is None for n in nodes)


def test_final_cost_fallback_applies_when_no_step_reports_cost() -> None:
    """Assign trajectory final_metrics.total_cost_usd to root span when safe."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "t-cost",
            "trajectory": {
                "agent": {"name": "agent"},
                "final_metrics": {"total_cost_usd": 0.42},
            },
        },
        {
            "type": "step",
            "trajectory_id": "t-cost",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [{"type": "text", "text": "Hi."}],
                "metrics": {"input_tokens": 10, "output_tokens": 5},
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    nodes = flatten_nodes(session.nodes)
    assert nodes[0].cost == Decimal("0.42")
    assert "final_metrics" in session.metadata["normalization"]["cost"]


def test_step_model_override_does_not_misattribute_agent_provider() -> None:
    """Do not attach agent.model.provider when step.model names another model."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "t-model",
            "trajectory": {
                "agent": {
                    "name": "router",
                    "model": {"name": "claude-sonnet-4-5", "provider": "anthropic"},
                }
            },
        },
        {
            "type": "step",
            "trajectory_id": "t-model",
            "step": {
                "step_id": 1,
                "source": "agent",
                "model": {"name": "gpt-5"},
                "content": [{"type": "text", "text": "Routed."}],
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportedSession)
    step = next(
        n for n in flatten_nodes(items[0].nodes) if n.node_type is NodeType.LLM_CALL
    )
    assert step.model == "gpt-5"
    assert step.model_provider is None


def test_allows_zero_step_trajectory_and_running_status() -> None:
    """ATIF v2.0 permits step_count 0 and running status."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "t-empty",
            "trajectory": {
                "status": "running",
                "step_count": 0,
                "agent": {"name": "agent"},
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    assert session.status is SessionStatus.IN_PROGRESS
    assert session.outputs is None
    assert len(flatten_nodes(session.nodes)) == 1


@pytest.mark.parametrize(
    ("metrics", "match"),
    [
        ({"cache_read_tokens": 10}, "input_tokens"),
        (
            {"input_tokens": 100, "cache_read_tokens": 70, "cache_write_tokens": 40},
            "exceed",
        ),
        ({"reasoning_tokens": 5}, "output_tokens"),
        ({"output_tokens": 10, "reasoning_tokens": 11}, "exceed"),
    ],
)
def test_enforces_v2_inclusive_token_accounting(
    metrics: dict[str, Any], match: str
) -> None:
    """Reject metrics violating ATIF v2.0 inclusive token accounting invariants."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "t-bad-tokens",
            "trajectory": {"agent": {"name": "agent"}},
        },
        {
            "type": "step",
            "trajectory_id": "t-bad-tokens",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [{"type": "text", "text": "Hi"}],
                "metrics": metrics,
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportFailure)
    assert match in items[0].error


def test_isolates_invalid_trajectory_while_keeping_valid_siblings() -> None:
    """A malformed trajectory fails independently without discarding valid siblings."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "good",
            "trajectory": {"agent": {"name": "agent"}},
        },
        {
            "type": "step",
            "trajectory_id": "good",
            "step": {
                "step_id": 1,
                "source": "user",
                "content": [{"type": "text", "text": "Hello"}],
            },
        },
        {
            "type": "trajectory",
            "trajectory_id": "bad",
            "trajectory": {"agent": {"name": "agent"}},
        },
        {
            "type": "step",
            "trajectory_id": "bad",
            "step": {
                "step_id": 1,
                "source": "agent",
                "actions": [
                    {"action_id": "dup", "name": "a"},
                    {"action_id": "dup", "name": "b"},
                ],
            },
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert [type(item) for item in items] == [ImportedSession, ImportFailure]
    assert isinstance(items[0], ImportedSession) and items[0].external_id == "good"
    assert isinstance(items[1], ImportFailure) and items[1].external_id == "bad"


@pytest.mark.parametrize(
    "bad_records",
    [
        # Duplicate meta after line 1.
        [_meta(), _meta()],
        # Event record inside trajectories document.
        [
            _meta(),
            {
                "type": "event",
                "trajectory_id": "t1",
                "event": {"event_id": "e1", "timestamp": "2026-10-30T18:00:00Z"},
            },
        ],
        # Header-only document with no trajectories.
        [_meta()],
        # Delta mode referencing missing parent.
        [
            _meta(),
            _traj("child", parent_trajectory_id="missing", parent_steps_excluded=True),
        ],
        # Action output containing forbidden 'action' content part.
        [
            _meta(),
            _traj("t1"),
            _step(
                "t1",
                1,
                actions=[
                    {
                        "action_id": "a1",
                        "name": "bash",
                        "output": [{"type": "action", "action_id": "a1"}],
                    }
                ],
            ),
        ],
        # Parent action cycle inside a step.
        [
            _meta(),
            _traj("t1"),
            _step(
                "t1",
                1,
                actions=[
                    {"action_id": "a1", "parent_action_id": "a2", "name": "x"},
                    {"action_id": "a2", "parent_action_id": "a1", "name": "y"},
                ],
            ),
        ],
        # Subagent cycle across trajectories.
        [
            _meta(),
            _traj("a", parent_trajectory_id="b", parent_reason="subagent"),
            _traj("b", parent_trajectory_id="a", parent_reason="subagent"),
        ],
        # Delta child of a subagent-cycle parent must also fail.
        [
            _meta(),
            _traj("a", parent_trajectory_id="b", parent_reason="subagent"),
            _traj("b", parent_trajectory_id="a", parent_reason="subagent"),
            _traj("c", parent_trajectory_id="a", parent_steps_excluded=True),
        ],
        # Self-parenting trajectory.
        [_meta(), _traj("self", parent_trajectory_id="self")],
        # Naive timestamp without timezone offset (invalid RFC 3339).
        [_meta(), _traj("t1", start_time="2026-10-30T18:00:00")],
    ],
)
def test_rejects_invalid_v2_invariants(bad_records: list[dict[str, Any]]) -> None:
    """Spec violations yield ImportFailure without raising unhandled exceptions."""
    items = list(parse(_encode_ndjson(bad_records), {}))
    assert items
    assert all(isinstance(item, ImportFailure) for item in items)
    for item in items:
        item.model_dump_json()


def test_delta_mode_step_gap_fails_only_the_child_trajectory() -> None:
    """A Delta Mode child exceeding parent steps fails while its parent imports."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "trajectory_id": "parent",
            "trajectory": {"agent": {"name": "a"}},
        },
        {
            "type": "step",
            "trajectory_id": "parent",
            "step": {"step_id": 1, "source": "user"},
        },
        {
            "type": "trajectory",
            "trajectory_id": "child",
            "trajectory": {
                "parent_trajectory_id": "parent",
                "parent_steps_excluded": True,
                "agent": {"name": "a"},
            },
        },
        {
            "type": "step",
            "trajectory_id": "child",
            "step": {"step_id": 3, "source": "agent"},
        },
    ]
    items = list(parse(_encode_ndjson(records), {}))
    assert [type(item) for item in items] == [ImportedSession, ImportFailure]
    assert isinstance(items[0], ImportedSession) and items[0].external_id == "parent"
    assert isinstance(items[1], ImportFailure) and items[1].external_id == "child"


@given(
    mutations=st.lists(
        st.sampled_from(["drop_line", "duplicate_line", "shuffle", "corrupt_line"]),
        min_size=1,
        max_size=3,
    ),
    seed_idx=st.integers(min_value=0, max_value=8),
)
def test_v2_ndjson_mutations_never_crash_or_break_contract(
    mutations: list[str], seed_idx: int
) -> None:
    """Any mutation of a valid ATIF v2.0 NDJSON file obeys the parse() contract."""
    raw_lines = [json.dumps(r) for r in _reference_session_records()]
    for mutation in mutations:
        if not raw_lines:
            break
        idx = seed_idx % len(raw_lines)
        if mutation == "drop_line":
            raw_lines.pop(idx)
        elif mutation == "duplicate_line":
            raw_lines.insert(idx, raw_lines[idx])
        elif mutation == "shuffle" and len(raw_lines) > 2:
            raw_lines[1:] = list(reversed(raw_lines[1:]))
        elif mutation == "corrupt_line":
            raw_lines[idx] = raw_lines[idx][: max(1, len(raw_lines[idx]) // 2)]
    payload = "\n".join(raw_lines).encode("utf-8")
    items = list(parse(payload, {}))
    for item in items:
        assert isinstance(item, (ImportedSession, ImportFailure))
        json.loads(item.model_dump_json())
        if isinstance(item, ImportedSession):
            flatten_nodes(item.nodes)
