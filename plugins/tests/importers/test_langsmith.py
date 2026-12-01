#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""LangSmith run-export importer plugin tests."""

import json
from decimal import Decimal
from typing import Any

import pytest

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession
from kitaru_langsmith_importer.importer import (
    InvalidImport,
    LangSmithRunImporter,
    importer,
    parse,
)


def jsonl(*records: dict[str, Any]) -> bytes:
    """Encode run records as JSONL."""
    return b"\n".join(json.dumps(record).encode() for record in records)


def run(
    run_id: str,
    trace_id: str,
    *,
    parent_run_id: str | None = None,
    run_type: str = "chain",
    name: str | None = None,
    thread_id: str | None = "thread-1",
    project_id: str | None = "project-1",
    start_time: str = "2026-08-05T10:00:00Z",
    inputs: Any = None,
    outputs: Any = None,
    **extra: Any,
) -> dict[str, Any]:
    """Build one representative LangSmith bulk-export row."""
    metadata = extra.pop("metadata", {})
    if thread_id is not None:
        metadata = {"thread_id": thread_id, **metadata}
    record: dict[str, Any] = {
        "id": run_id,
        "trace_id": trace_id,
        "parent_run_id": parent_run_id,
        "session_id": project_id,
        "name": name or run_id,
        "run_type": run_type,
        "start_time": start_time,
        "end_time": "2026-08-05T10:00:01Z",
        "status": "success",
        "inputs": inputs,
        "outputs": outputs,
        "extra": {"metadata": metadata},
        **extra,
    }
    return record


def sessions(
    content: bytes, params: dict[str, Any] | None = None
) -> list[ImportedSession]:
    """Return imported sessions from one payload."""
    return [
        item
        for item in LangSmithRunImporter().parse(content, params or {})
        if isinstance(item, ImportedSession)
    ]


def failures(
    content: bytes, params: dict[str, Any] | None = None
) -> list[ImportFailure]:
    """Return isolated failures from one payload."""
    return [
        item
        for item in LangSmithRunImporter().parse(content, params or {})
        if isinstance(item, ImportFailure)
    ]


def flatten(nodes: list[ImportedNode]) -> list[ImportedNode]:
    """Flatten imported nodes depth-first."""
    return [node for root in nodes for node in (root, *flatten(root.children))]


def test_importer_instance_parse_matches_module_parse() -> None:
    """Yield the same sessions from the module-level instance as from parse."""
    content = jsonl(run("root", "trace-1", inputs="hello", outputs="world"))

    assert list(importer.parse(content, {})) == list(parse(content, {}))


def test_groups_thread_traces_into_ordered_turns_and_nodes() -> None:
    """Map LangSmith projects, threads, traces, and run hierarchy."""
    content = jsonl(
        run(
            "tool-2",
            "trace-2",
            parent_run_id="llm-2",
            run_type="tool",
            name="lookup_policy",
            start_time="2026-08-05T10:01:00.200000Z",
            inputs={"policy": "returns"},
            outputs={"status": "active"},
            tags=["support"],
        ),
        run(
            "root-1",
            "trace-1",
            name="support-agent",
            start_time="2026-08-05T10:00:00Z",
            inputs={"message": "hello"},
            outputs={"answer": "hi"},
            metadata={"user_id": "user-7"},
        ),
        run(
            "root-2",
            "trace-2",
            name="support-agent",
            start_time="2026-08-05T10:01:00Z",
            inputs={"message": "return policy"},
            outputs={"answer": "30 days"},
        ),
        run(
            "llm-2",
            "trace-2",
            parent_run_id="root-2",
            run_type="llm",
            name="chat-model",
            start_time="2026-08-05T10:01:00.100000Z",
            inputs={"messages": [{"role": "user", "content": "return policy"}]},
            outputs={"message": "Checking policy"},
            prompt_tokens=12,
            completion_tokens=4,
            total_cost="0.004",
            extra={
                "metadata": {
                    "thread_id": "thread-1",
                    "ls_provider": "openai",
                    "ls_model_name": "gpt-5-mini",
                },
                "invocation_params": {"model": "gpt-5-mini", "temperature": 0},
            },
        ),
    )

    [session] = sessions(content)

    assert session.external_id == "project-1:thread-1"
    assert session.status is SessionStatus.COMPLETED
    assert [turn["source_trace_id"] for turn in session.inputs["turns"]] == [
        "trace-1",
        "trace-2",
    ]
    assert session.outputs == {"answer": "30 days"}
    assert session.metadata["langsmith.tags"] == ["support"]
    assert session.metadata["langsmith.user_ids"] == ["user-7"]
    assert session.metadata["langsmith.join_paths"] == ["extra.metadata.thread_id"]
    nodes = {node.external_id: node for node in flatten(session.nodes)}
    assert nodes["trace-2:llm-2"].node_type is NodeType.LLM_CALL
    assert nodes["trace-2:llm-2"].model_provider == "openai"
    assert nodes["trace-2:llm-2"].model == "gpt-5-mini"
    assert nodes["trace-2:llm-2"].tokens is not None
    assert nodes["trace-2:llm-2"].tokens.input_tokens == 12
    assert nodes["trace-2:llm-2"].cost == Decimal("0.004")
    assert nodes["trace-2:tool-2"].node_type is NodeType.TOOL_CALL
    assert nodes["trace-2:tool-2"].tool_name == "lookup_policy"
    assert nodes["trace-2:tool-2"] in nodes["trace-2:llm-2"].children


def test_uses_configurable_nested_join_path() -> None:
    """Group traces through a user-selected dotted JSON path."""
    first = run(
        "root-1",
        "trace-1",
        thread_id=None,
        inputs="one",
        metadata={"customer": {"case_id": "case-9"}},
    )
    second = run(
        "root-2",
        "trace-2",
        thread_id=None,
        start_time="2026-08-05T10:01:00Z",
        inputs="two",
        metadata={"customer": {"case_id": "case-9"}},
    )

    [session] = sessions(
        jsonl(first, second),
        {"join_on": "extra.metadata.customer.case_id"},
    )

    assert session.external_id == "project-1:case-9"
    assert session.metadata["source_trace_count"] == 2
    assert session.metadata["langsmith.join_paths"] == [
        "extra.metadata.customer.case_id"
    ]


def test_reads_configurable_join_path_from_trace_root() -> None:
    """Do not require root grouping metadata on every child run."""
    root = run(
        "root",
        "trace",
        thread_id=None,
        inputs="hello",
        metadata={"customer": {"case_id": "case-9"}},
    )
    child = run(
        "child",
        "trace",
        parent_run_id="root",
        thread_id=None,
        run_type="llm",
        inputs="hello",
        outputs="hi",
    )

    [session] = sessions(
        jsonl(root, child),
        {"join_on": "extra.metadata.customer.case_id"},
    )

    assert session.external_id == "project-1:case-9"


def test_accepts_json_pointer_join_path() -> None:
    """Accept JSON Pointer syntax for keys containing dots or slashes."""
    record = run(
        "root",
        "trace",
        thread_id=None,
        inputs="hello",
        metadata={"external/session.id": "session-7"},
    )

    [session] = sessions(
        jsonl(record),
        {"join_on": "/extra/metadata/external~1session.id"},
    )

    assert session.external_id == "project-1:session-7"


def test_falls_back_to_trace_id_with_warning() -> None:
    """Keep unthreaded traces separate and record the grouping assumption."""
    parsed = sessions(
        jsonl(
            run("root-1", "trace-1", thread_id=None, inputs="one"),
            run("root-2", "trace-2", thread_id=None, inputs="two"),
        )
    )

    assert [session.external_id for session in parsed] == [
        "project-1:trace-1",
        "project-1:trace-2",
    ]
    assert all(
        "grouped by trace id" in session.metadata["normalization_warnings"][0]
        for session in parsed
    )


def test_sessions_are_emitted_in_first_appearance_order() -> None:
    """Emit sessions in payload order rather than sorted by grouping key."""
    parsed = sessions(
        jsonl(
            run("root-a", "trace-a", thread_id="zzz-thread", inputs="a"),
            run(
                "root-b",
                "trace-b",
                thread_id="aaa-thread",
                start_time="2026-08-05T10:01:00Z",
                inputs="b",
            ),
        )
    )

    assert [session.external_id for session in parsed] == [
        "project-1:zzz-thread",
        "project-1:aaa-thread",
    ]


def test_isolates_trace_missing_selected_join_value() -> None:
    """Preserve valid traces when another lacks the selected grouping field."""
    valid = run(
        "valid-root",
        "valid-trace",
        thread_id=None,
        inputs="valid",
        metadata={"case_id": "case-1"},
    )
    invalid = run(
        "invalid-root",
        "invalid-trace",
        thread_id=None,
        inputs="invalid",
    )
    parsed = LangSmithRunImporter().parse(
        jsonl(valid, invalid), {"join_on": "extra.metadata.case_id"}
    )

    assert [
        item.external_id for item in parsed if isinstance(item, ImportedSession)
    ] == ["project-1:case-1"]
    [failure] = [item for item in parsed if isinstance(item, ImportFailure)]
    assert failure.external_id == "invalid-trace"
    assert "join_on path" in failure.error


def test_marks_implicit_tool_activity_partial() -> None:
    """Avoid a ready result when tool calls have no explicit tool runs."""
    [session] = sessions(
        jsonl(
            run("root", "trace", inputs="hello"),
            run(
                "llm",
                "trace",
                parent_run_id="root",
                run_type="llm",
                inputs={"messages": []},
                outputs={"tool_calls": [{"name": "search", "args": {}}]},
            ),
        )
    )

    assert "no explicit tool runs" in session.metadata["normalization_warnings"][0]


def test_maps_failed_root_status_and_error() -> None:
    """Use the latest root outcome as the session outcome."""
    record = run("root", "trace", inputs="hello")
    record.update(status="error", error="model unavailable")

    [session] = sessions(jsonl(record))

    assert session.status is SessionStatus.FAILED
    assert session.error == "model unavailable"
    assert session.nodes[0].status is NodeStatus.FAILED


def test_parses_query_envelope_and_json_encoded_payloads() -> None:
    """Accept run-query envelopes and JSON-encoded input/output fields."""
    record = run(
        "root",
        "trace",
        inputs=json.dumps({"message": "hello"}),
        outputs=json.dumps({"answer": "hi"}),
    )

    [session] = sessions(json.dumps({"runs": [record]}).encode())

    assert session.inputs["turns"][0]["inputs"] == {"message": "hello"}
    assert session.outputs == {"answer": "hi"}


def test_uses_terminal_child_output_when_root_has_none() -> None:
    """Surface a model result when the trace wrapper omits its output."""
    [session] = sessions(
        jsonl(
            run("root", "trace", inputs={"message": "hello"}),
            run(
                "model",
                "trace",
                parent_run_id="root",
                run_type="llm",
                inputs={"messages": [{"role": "user", "content": "hello"}]},
                outputs={"role": "assistant", "content": "hi"},
            ),
        )
    )

    assert session.outputs == {"role": "assistant", "content": "hi"}


def test_node_order_is_stable_for_out_of_order_rows() -> None:
    """Produce the same node order regardless of export row order."""
    root = run("root", "trace", inputs="hello")
    child = run(
        "child",
        "trace",
        parent_run_id="root",
        run_type="tool",
        inputs={"query": "x"},
        outputs={"result": "y"},
    )

    forward = sessions(jsonl(root, child))[0]
    reverse = sessions(jsonl(child, root))[0]

    assert [node.external_id for node in forward.nodes] == [
        node.external_id for node in reverse.nodes
    ]


def test_source_instance_override_supports_exports_without_project_id() -> None:
    """Use an explicit source instance when the export omits project identity."""
    record = run("root", "trace", project_id=None, inputs="hello")

    [session] = sessions(jsonl(record), {"source_instance": "selected-project"})

    assert session.external_id == "selected-project:thread-1"


@pytest.mark.parametrize(
    ("project_id", "params", "expected"),
    [
        (None, {"project_name": "named-project"}, "named-project"),
        (
            None,
            {"source_instance": "", "project_name": "named-project"},
            "named-project",
        ),
        ("embedded", {"project_name": "named-project"}, "named-project"),
        ("embedded", {}, "embedded"),
        (
            "embedded",
            {"source_instance": "selected", "project_name": "named-project"},
            "selected",
        ),
    ],
)
def test_project_name_alias_preserves_identity_precedence(
    project_id: str | None, params: dict[str, Any], expected: str
) -> None:
    """Explicit import identity takes precedence over embedded project identity."""
    [session] = sessions(jsonl(run("root", "trace", project_id=project_id)), params)

    assert session.external_id == f"{expected}:thread-1"


def test_missing_project_identity_explains_import_params() -> None:
    """Include a copyable remedy when the export omits its project identity."""
    [failure] = failures(jsonl(run("root", "trace", project_id=None)))

    assert '--params \'{"source_instance":"my-project"}\'' in failure.error
    assert "project_name" in failure.error


def test_unified_parse_yields_worker_contract_models() -> None:
    """Expose imported sessions through the standard plugin entrypoint."""
    parsed = list(parse(jsonl(run("root", "trace", inputs="hello")), {}))

    assert len(parsed) == 1
    assert isinstance(parsed[0], ImportedSession)


def assert_bad_run_isolated(row: dict[str, Any]) -> None:
    """Assert malformed input leaves both neighboring sessions available."""
    result = list(
        parse(
            json.dumps(
                [
                    run("good1", "good1", thread_id="good1"),
                    row,
                    run("good2", "good2", thread_id="good2"),
                ]
            ).encode(),
            {},
        )
    )
    assert {
        item.external_id for item in result if isinstance(item, ImportedSession)
    } == {"project-1:good1", "project-1:good2"}
    assert len([item for item in result if isinstance(item, ImportFailure)]) == 1
    for item in result:
        item.model_dump_json()


@pytest.mark.parametrize("value", ["NaN", "sNaN", "Infinity", "-Infinity", "-0.1"])
def test_invalid_cost_is_isolated(value: str) -> None:
    assert_bad_run_isolated(run("bad", "bad", total_cost=value))


@pytest.mark.parametrize("field", ["prompt_tokens", "completion_tokens"])
@pytest.mark.parametrize("value", [-1, -0.25, float("inf")])
def test_invalid_tokens_are_isolated(field: str, value: Any) -> None:
    assert_bad_run_isolated(run("bad", "bad", **{field: value}))


@pytest.mark.parametrize(
    "fields",
    [{"outputs": "\ud800"}, {"id": "\ud800", "trace_id": "\ud800"}, {"name": "\udfff"}],
)
def test_surrogates_are_isolated(fields: dict[str, Any]) -> None:
    row = run("bad", "bad")
    row.update(fields)
    assert_bad_run_isolated(row)


@pytest.mark.parametrize("depth", [63, 64, 65, 1200])
def test_tree_depth_boundary(depth: int) -> None:
    rows = [
        run(f"node{i}", "bad", parent_run_id=f"node{i - 1}" if i else None)
        for i in range(depth)
    ]
    result = list(
        parse(json.dumps([*rows, run("good", "good", thread_id="good")]).encode(), {})
    )
    imported = [item for item in result if isinstance(item, ImportedSession)]
    assert len(imported) == (2 if depth <= 64 else 1)
    assert len(result) == 2
    for item in result:
        item.model_dump_json()


@pytest.mark.parametrize("copies", [2, 3])
@pytest.mark.parametrize("reverse", [False, True])
def test_duplicate_run_rejects_entire_trace(copies: int, reverse: bool) -> None:
    rows = [run("bad", "bad") for _ in range(copies)]
    rows.append(run("good", "good"))
    if reverse:
        rows.reverse()
    result = list(parse(json.dumps(rows).encode(), {}))
    imported = [item for item in result if isinstance(item, ImportedSession)]
    assert len(imported) == 1
    assert imported[0].metadata["langsmith.trace_ids"] == ["good"]
    assert len([item for item in result if isinstance(item, ImportFailure)]) == 1


def test_same_run_id_in_separate_traces_is_valid() -> None:
    assert (
        len(
            sessions(
                jsonl(
                    run("same", "first", thread_id="first"),
                    run("same", "second", thread_id="second"),
                )
            )
        )
        == 2
    )


def test_self_parent_is_a_root() -> None:
    result = sessions(jsonl(run("root", "trace", parent_run_id="root")))
    assert len(result) == 1
    assert len(result[0].nodes) == 1
    assert result[0].nodes[0].children == []


@pytest.mark.parametrize("encoded", [False, True])
def test_deep_tool_payload_is_isolated(encoded: bool) -> None:
    output: Any = "answer"
    for _ in range(66):
        output = [output]
    if encoded:
        output = json.dumps(output)
    assert_bad_run_isolated(run("bad", "bad", run_type="llm", outputs=output))


@pytest.mark.parametrize("value", [None, 0, 2])
def test_valid_numeric_values_are_preserved(value: int | None) -> None:
    result = sessions(
        jsonl(run("valid", "valid", total_cost=value, prompt_tokens=value))
    )
    assert len(result) == 1
    node = result[0].nodes[0]
    assert node.cost == (Decimal(value) if value is not None else None)
    assert (node.tokens.input_tokens if node.tokens else None) == value


def test_cached_negative_tokens_are_isolated() -> None:
    assert_bad_run_isolated(
        run("bad", "bad", outputs={"usage_metadata": {"cached_input_tokens": -1}})
    )


@pytest.mark.parametrize(
    "outputs",
    [
        {"llm_output": {"token_usage": {"cache_creation_input_tokens": 300}}},
        {
            "usage_metadata": {
                "input_tokens": 2300,
                "input_token_details": {"cache_read": 800, "cache_creation": 300},
            }
        },
        {
            "usage_metadata": {
                "input_token_details": {
                    "cache_creation": 0,
                    "ephemeral_5m_input_tokens": 200,
                    "ephemeral_1h_input_tokens": 100,
                },
            }
        },
        {
            "usage_metadata": {
                "input_token_details": {"ephemeral_5m_input_tokens": 300},
            }
        },
    ],
)
def test_maps_cache_write_tokens(outputs: dict[str, Any]) -> None:
    """Read cache writes from Anthropic usage, LangChain, or the lifetime split."""
    [session] = sessions(jsonl(run("llm", "llm", run_type="llm", outputs=outputs)))

    tokens = session.nodes[0].tokens
    assert tokens is not None
    assert tokens.cache_write_input_tokens == 300


def test_embedded_json_decoder_recursion_is_isolated() -> None:
    nested = "[" * 10000 + "0" + "]" * 10000
    assert_bad_run_isolated(run("bad", "bad", inputs=nested))


def test_deep_outer_json_raises_import_error() -> None:
    with pytest.raises(InvalidImport):
        list(parse(("[" * 10000 + "0" + "]" * 10000).encode(), {}))


def test_valid_unicode_survives() -> None:
    result = sessions(
        jsonl(
            run(
                "valid",
                "valid",
                outputs="你好 🌍",
                metadata={"ls_model_name": "模型 🌍"},
            )
        )
    )
    assert result[0].nodes[0].outputs == "你好 🌍"
    assert result[0].nodes[0].model == "模型 🌍"
    result[0].model_dump_json()


@pytest.mark.parametrize("same_trace", [False, True])
def test_override_does_not_hide_embedded_project_conflicts(same_trace: bool) -> None:
    """Reject conflicting embedded projects within a trace or grouped session."""
    content = jsonl(
        run("root-a", "trace-a", project_id="first"),
        run("root-b", "trace-a" if same_trace else "trace-b", project_id="second"),
    )
    result = list(parse(content, {"source_instance": "explicit"}))
    assert len(result) == 1
    assert isinstance(result[0], ImportFailure)
    assert "conflicting project identities" in result[0].error


def test_embedded_project_id_takes_priority_over_name() -> None:
    """A record can contain both a project ID and its different display name."""
    [session] = sessions(jsonl(run("root", "trace", session_name="display-name")))
    assert session.external_id == "project-1:thread-1"


def test_project_on_one_run_supplies_identity_for_trace() -> None:
    """A child without project identity inherits the trace's embedded project."""
    [session] = sessions(
        jsonl(
            run("root", "trace"),
            run("child", "trace", parent_run_id="root", project_id=None),
        )
    )
    assert session.external_id == "project-1:thread-1"


def test_embedded_project_id_aliases_cannot_conflict_in_one_run() -> None:
    """Different values for project ID aliases are conflicting embedded identity."""
    record = run("root", "trace")
    record["project_id"] = "other-project"
    [failure] = list(parse(jsonl(record), {"source_instance": "explicit"}))
    assert isinstance(failure, ImportFailure)
    assert "conflicting project identities" in failure.error


def test_project_id_on_one_run_takes_priority_over_child_project_name() -> None:
    """Do not compare a project's display name with its ID across related runs."""
    [session] = sessions(
        jsonl(
            run("root", "trace"),
            run(
                "child",
                "trace",
                parent_run_id="root",
                project_id=None,
                project_name="display-name",
            ),
        )
    )
    assert session.external_id == "project-1:thread-1"


def test_v2_parent_run_ids_and_top_level_thread_id_build_tree() -> None:
    """Parse LangSmith v2 parent_run_ids chains and top-level thread_id."""
    root = {
        "id": "root-1",
        "trace_id": "trace-v2",
        "project_id": "project-1",
        "is_root": True,
        "parent_run_ids": [],
        "name": "agent",
        "run_type": "CHAIN",
        "status": "SUCCESS",
        "start_time": "2026-07-24T10:00:00Z",
        "end_time": "2026-07-24T10:00:03Z",
        "thread_id": "thread-v2",
        "inputs": {"messages": [{"role": "user", "content": "Hi"}]},
        "outputs": {"role": "assistant", "content": "Done."},
    }
    mid = {
        "id": "mid-1",
        "trace_id": "trace-v2",
        "project_id": "project-1",
        "is_root": False,
        "parent_run_ids": ["root-1"],
        "name": "planner",
        "run_type": "CHAIN",
        "status": "SUCCESS",
        "start_time": "2026-07-24T10:00:01Z",
        "end_time": "2026-07-24T10:00:02Z",
    }
    leaf = {
        "id": "leaf-1",
        "trace_id": "trace-v2",
        "project_id": "project-1",
        "is_root": False,
        "parent_run_ids": ["root-1", "mid-1"],
        "name": "chat",
        "run_type": "LLM",
        "status": "SUCCESS",
        "start_time": "2026-07-24T10:00:01.500000Z",
        "end_time": "2026-07-24T10:00:01.900000Z",
        "prompt_tokens": 10,
        "completion_tokens": 4,
    }
    [session] = sessions(jsonl(root, mid, leaf))
    assert session.external_id == "project-1:thread-v2"
    assert session.metadata["langsmith.join_paths"] == ["thread_id"]
    assert session.metadata["normalization_warnings"] == []
    assert [node.name for node in session.nodes] == ["agent"]
    assert [node.name for node in session.nodes[0].children] == ["planner"]
    assert [node.name for node in session.nodes[0].children[0].children] == ["chat"]
    assert session.nodes[0].metadata["langsmith.thread_id"] == "thread-v2"
