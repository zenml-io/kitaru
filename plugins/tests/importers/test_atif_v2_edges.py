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
"""Edge-case, framing, lineage, and regression tests for ATIF v2.0 import."""

import json
from decimal import Decimal
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from kitaru.api_models.v1.imports import ImportFailure, ImportStats
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeType
from kitaru.task.importer import ImportedSession, flatten_nodes
from kitaru_atif_importer import parse


def _ndjson(records: list[dict[str, Any]], *, sep: str = "\n") -> bytes:
    return (sep.join(json.dumps(r, ensure_ascii=False) for r in records) + sep).encode(
        "utf-8"
    )


def _meta(**extra: Any) -> dict[str, Any]:
    return {
        "type": "meta",
        "meta": {
            "schema_version": "ATIF-v2.0",
            "document_type": "trajectories",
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


def test_ndjson_preserves_unicode_line_separators_crlf_and_bom() -> None:
    """U+2028, U+2029, U+0085, CRLF, and UTF-8 BOM do not break NDJSON framing."""
    tricky_text = "line1\u2028line2\u2029line3\u0085end"
    records = [
        _meta(extensions={"com.example": {"note": tricky_text}}),
        _traj("t1", start_time="2026-10-30t18:00:00z"),
        _step("t1", 1, content=[{"type": "text", "text": tricky_text}]),
    ]
    payload = b"\xef\xbb\xbf" + _ndjson(records, sep="\r\n")
    items = list(parse(payload, {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    assert session.outputs == {"content": [{"type": "text", "text": tricky_text}]}
    assert session.started_at is not None


def test_huge_integer_and_overflowing_float_do_not_crash_parser() -> None:
    """A 310-digit integer does not raise OverflowError; 1e999 is rejected cleanly."""
    huge_int = 10**310
    records = [
        _meta(),
        _traj("good-before"),
        _step("good-before", 1, content=[{"type": "text", "text": "ok"}]),
        _traj("bad-int"),
        _step(
            "bad-int",
            1,
            content=[{"type": "text", "text": "huge"}],
            metrics={"duration_ms": huge_int},
        ),
        _traj("good-after"),
        _step("good-after", 1, content=[{"type": "text", "text": "still ok"}]),
    ]
    items = list(parse(_ndjson(records), {}))
    assert len(items) == 3
    assert all(isinstance(item, ImportedSession) for item in items)

    overflow_line = (
        b'{"type":"meta","meta":{"schema_version":"ATIF-v2.0",'
        b'"document_type":"trajectories"}}\n'
        b'{"type":"trajectory","trajectory_id":"t1",'
        b'"trajectory":{"agent":{"name":"a"}}}\n'
        b'{"type":"step","trajectory_id":"t1","step":{"step_id":1,"source":"agent",'
        b'"actions":[{"action_id":"a1","name":"tool","arguments":{"n":1e999}}]}}\n'
    )
    overflow_items = list(parse(overflow_line, {}))
    assert len(overflow_items) == 1
    assert isinstance(overflow_items[0], ImportFailure)


def test_lone_surrogates_in_v2_identifiers_produce_serializable_failures() -> None:
    """Surrogate escapes in NDJSON never break ImportStats.model_dump_json()."""
    payload = (
        b'{"type":"meta","meta":{"schema_version":"ATIF-v2.0",'
        b'"document_type":"trajectories"}}\n'
        b'{"type":"step","trajectory_id":"\\ud800","step":{"step_id":1,"source":"user"}}\n'
        b'{"type":"trajectory","trajectory_id":"\\ud800",'
        b'"trajectory":{"agent":{"name":"a"}}}\n'
    )
    items = list(parse(payload, {}))
    assert items
    assert all(isinstance(item, ImportFailure) for item in items)
    stats = ImportStats(
        created=0,
        skipped=0,
        failed=len(items),
        failures=[item for item in items if isinstance(item, ImportFailure)],
    )
    json.loads(stats.model_dump_json())


def test_premature_step_invalidates_eventual_trajectory() -> None:
    """A step appearing before its trajectory taints the trajectory once declared."""
    records = [
        _meta(),
        _step("t-late", 1, source="user"),
        _traj("t-late"),
        _traj("t-ok"),
        _step("t-ok", 1, source="user", content=[{"type": "text", "text": "fine"}]),
    ]
    items = list(parse(_ndjson(records), {}))
    sessions = [i for i in items if isinstance(i, ImportedSession)]
    failures = [i for i in items if isinstance(i, ImportFailure)]
    assert [s.external_id for s in sessions] == ["t-ok"]
    assert all(f.external_id == "t-late" for f in failures)


def test_harbor_v2_identity_stays_stable_when_sibling_is_repaired() -> None:
    """Repairing an invalid sibling never changes the valid sibling's external_id."""
    broken_envelope = {
        "trajectories": [
            {
                "source_id": "trial-1/agent/run.atif.jsonl",
                "records": [
                    _meta(),
                    _traj("A"),
                    _step("A", 1, content=[{"type": "text", "text": "ok"}]),
                    _traj("B"),
                    _step("B", 2, content=[{"type": "text", "text": "gap"}]),
                ],
                "harbor_result": {"id": "trial-1"},
            }
        ]
    }
    first_items = list(parse(json.dumps(broken_envelope).encode(), {}))
    first_session = next(i for i in first_items if isinstance(i, ImportedSession))
    first_failure = next(i for i in first_items if isinstance(i, ImportFailure))
    assert first_session.external_id == '["src","trial-1/agent/run.atif.jsonl","A"]'
    assert first_failure.external_id == '["src","trial-1/agent/run.atif.jsonl","B"]'
    assert first_failure.line == 1
    assert "(record line 5)" in first_failure.error

    fixed_envelope = {
        "trajectories": [
            {
                "source_id": "trial-1/agent/run.atif.jsonl",
                "records": [
                    _meta(),
                    _traj("A"),
                    _step("A", 1, content=[{"type": "text", "text": "ok"}]),
                    _traj("B"),
                    _step("B", 1, content=[{"type": "text", "text": "fixed"}]),
                ],
                "harbor_result": {"id": "trial-1"},
            }
        ]
    }
    second_items = list(parse(json.dumps(fixed_envelope).encode(), {}))
    second_sessions = [i for i in second_items if isinstance(i, ImportedSession)]
    assert [s.external_id for s in second_sessions] == [
        '["src","trial-1/agent/run.atif.jsonl","A"]',
        '["src","trial-1/agent/run.atif.jsonl","B"]',
    ]


def test_harbor_trial_exception_applies_only_to_root_trajectory() -> None:
    """Trial-level Harbor exceptions and intervals do not overwrite branch outcomes."""
    envelope = {
        "trajectories": [
            {
                "source_id": "trial-1/agent/run.atif.jsonl",
                "records": [
                    _meta(),
                    _traj(
                        "root",
                        status="completed",
                        start_time="2026-10-30T10:00:00Z",
                        end_time="2026-10-30T10:01:00Z",
                    ),
                    _step("root", 1, content=[{"type": "text", "text": "done"}]),
                    _traj(
                        "branch",
                        parent_trajectory_id="root",
                        parent_reason="candidate",
                        status="completed",
                        start_time="2026-10-30T10:00:10Z",
                        end_time="2026-10-30T10:00:20Z",
                    ),
                    _step("branch", 1, content=[{"type": "text", "text": "alt"}]),
                ],
                "harbor_result": {
                    "id": "trial-1",
                    "exception_info": {"exception_message": "Trial timed out"},
                    "agent_execution": {
                        "started_at": "2026-10-30T10:00:00Z",
                        "finished_at": "2026-10-30T10:05:00Z",
                    },
                },
            }
        ]
    }
    items = list(parse(json.dumps(envelope).encode(), {}))
    sessions = [i for i in items if isinstance(i, ImportedSession)]
    assert len(sessions) == 2
    root_s, branch_s = sessions
    assert root_s.status is SessionStatus.FAILED
    assert root_s.error == "Trial timed out"
    assert root_s.ended_at is not None and root_s.ended_at.minute == 5
    assert branch_s.status is SessionStatus.COMPLETED
    assert branch_s.error is None
    assert branch_s.ended_at is not None and branch_s.ended_at.second == 20
    assert branch_s.metadata["harbor_result"]["id"] == "trial-1"


def test_invalid_in_file_parent_taints_subagent_and_cycle_descendant() -> None:
    """In-file subagents of invalid or cyclic parents fail instead of promoting."""
    records_invalid_parent = [
        _meta(),
        _traj("p"),
        _step("p", 2, source="user"),  # invalid: non-delta starting at 2
        _traj("c", parent_trajectory_id="p", parent_reason="subagent"),
        _step("c", 1, content=[{"type": "text", "text": "sub"}]),
    ]
    items = list(parse(_ndjson(records_invalid_parent), {}))
    assert len(items) == 2
    assert all(isinstance(i, ImportFailure) for i in items)

    # C -> A <-> B must deterministically taint all three regardless of iteration order.
    records_cycle_desc = [
        _meta(),
        _traj("c", parent_trajectory_id="a", parent_reason="subagent"),
        _traj("a", parent_trajectory_id="b", parent_reason="subagent"),
        _traj("b", parent_trajectory_id="a", parent_reason="subagent"),
    ]
    cycle_items = list(parse(_ndjson(records_cycle_desc), {}))
    assert len(cycle_items) == 3
    assert all(isinstance(i, ImportFailure) for i in cycle_items)


def test_canonical_subagent_dedupes_when_child_omits_parent_action_id() -> None:
    """Infer spawning action from canonical.subagent without emitting a duplicate."""
    records = [
        _meta(),
        _traj("root"),
        _step(
            "root",
            1,
            content=[{"type": "action", "action_id": "a1"}],
            stop_reason="tools",
            actions=[
                {
                    "action_id": "a1",
                    "name": "delegate",
                    "output": [{"type": "text", "text": "ok"}],
                    "canonical": {
                        "type": "subagent",
                        "subagent": {"trajectory_id": "child-1", "agent_name": "sub"},
                    },
                }
            ],
        ),
        _traj(
            "child-1",
            parent_trajectory_id="root",
            parent_reason="subagent",
            parent_step_id=1,
        ),
        _step("child-1", 1, content=[{"type": "text", "text": "done"}]),
    ]
    items = list(parse(_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportedSession)
    nodes = flatten_nodes(items[0].nodes)
    subagents = [n for n in nodes if n.node_type is NodeType.SUBAGENT_CALL]
    assert len(subagents) == 1
    tool = next(n for n in nodes if n.node_type is NodeType.TOOL_CALL)
    assert subagents[0].parent_external_id == tool.external_id


def test_delta_three_generation_empty_branch_prefix_rules() -> None:
    """Empty delta child inherits 1..(parent_step_id ?? 0), never full parent_max."""
    # Empty child WITHOUT parent_step_id provides 0 inherited steps -> grandchild fails.
    bad_chain = [
        _meta(),
        _traj("root"),
        _step("root", 1, source="user"),
        _step("root", 2, source="agent", content=[{"type": "text", "text": "ok"}]),
        _traj("mid", parent_trajectory_id="root", parent_steps_excluded=True),
        _traj("leaf", parent_trajectory_id="mid", parent_steps_excluded=True),
        _step("leaf", 2, source="agent", content=[{"type": "text", "text": "nope"}]),
    ]
    bad_items = list(parse(_ndjson(bad_chain), {}))
    assert [type(i) for i in bad_items] == [
        ImportedSession,
        ImportedSession,
        ImportFailure,
    ]

    # Empty child WITH parent_step_id=2 provides 1..2 -> grandchild at step 3 passes.
    good_chain = [
        _meta(),
        _traj("root"),
        _step("root", 1, source="user"),
        _step("root", 2, source="agent", content=[{"type": "text", "text": "ok"}]),
        _traj(
            "mid",
            parent_trajectory_id="root",
            parent_step_id=2,
            parent_steps_excluded=True,
        ),
        _traj(
            "leaf",
            parent_trajectory_id="mid",
            parent_step_id=2,
            parent_steps_excluded=True,
        ),
        _step("leaf", 3, source="agent", content=[{"type": "text", "text": "ok"}]),
    ]
    good_items = list(parse(_ndjson(good_chain), {}))
    assert len(good_items) == 3
    assert all(isinstance(i, ImportedSession) for i in good_items)


def test_v2_final_cost_fallback_ignores_in_file_subagent_costs() -> None:
    """In ATIF v2.0, parent final_metrics covers only the parent's own steps."""
    records = [
        _meta(),
        _traj("root", final_metrics={"total_cost_usd": 2.0}),
        _step("root", 1, content=[{"type": "text", "text": "Delegating."}]),
        _traj("sub", parent_trajectory_id="root", parent_reason="subagent"),
        _step(
            "sub",
            1,
            content=[{"type": "text", "text": "Done."}],
            metrics={"input_tokens": 10, "output_tokens": 5, "cost_usd": 1.0},
        ),
    ]
    items = list(parse(_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportedSession)
    nodes = flatten_nodes(items[0].nodes)
    assert nodes[0].cost == Decimal("2.0")
    assert sum(n.cost for n in nodes if n.cost is not None) == Decimal("3.0")


def test_non_tool_actions_and_action_only_steps_match_spec_call_counts() -> None:
    """Non-tool actions stay spans; action-only steps without metrics stay spans."""
    records = [
        _meta(),
        _traj("t1"),
        _step(
            "t1",
            1,
            content=[{"type": "action", "action_id": "sys-1"}],
            actions=[
                {
                    "action_id": "sys-1",
                    "type": "internal",
                    "name": "env_check",
                    "output": [{"type": "text", "text": "ready"}],
                }
            ],
        ),
    ]
    items = list(parse(_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportedSession)
    nodes = flatten_nodes(items[0].nodes)
    assert not any(n.node_type is NodeType.LLM_CALL for n in nodes)
    assert not any(n.node_type is NodeType.TOOL_CALL for n in nodes)


def test_deep_parent_action_chain_exceeding_max_depth_fails_fast() -> None:
    """Reject overly deep parent_action_id chains in linear time."""
    actions = [
        {
            "action_id": f"a{i}",
            **({"parent_action_id": f"a{i - 1}"} if i > 0 else {}),
            "name": "nested",
        }
        for i in range(40)
    ]
    records = [_meta(), _traj("deep"), _step("deep", 1, actions=actions)]
    items = list(parse(_ndjson(records), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportFailure)
    assert "nesting exceeds" in items[0].error


def test_subagent_chain_beyond_python_recursion_limit_does_not_crash() -> None:
    """Iterative depth resolution rejects chains > MAX_DEPTH without RecursionError."""
    chain_len = 1200
    # Name descendants lexicographically before ancestors (s-0000 -> s-0001 -> ...).
    records = [
        _meta(),
        _traj("unrelated"),
        _step("unrelated", 1, content=[{"type": "text", "text": "ok"}]),
    ]
    records.append(_traj(f"s-{chain_len:04d}"))
    for i in range(chain_len - 1, -1, -1):
        records.append(
            _traj(
                f"s-{i:04d}",
                parent_trajectory_id=f"s-{i + 1:04d}",
                parent_reason="subagent",
            )
        )
    items = list(parse(_ndjson(records), {}))
    sessions = [item for item in items if isinstance(item, ImportedSession)]
    failures = [item for item in items if isinstance(item, ImportFailure)]
    assert {s.external_id for s in sessions} == {"unrelated"}
    assert len(failures) == chain_len + 1
    assert any("nesting exceeds" in f.error for f in failures)


def test_session_record_after_trajectory_is_rejected() -> None:
    """A session record arriving after a trajectory with that session_id fails."""
    records = [
        _meta(),
        {
            "type": "trajectory",
            "session_id": "s1",
            "trajectory_id": "t1",
            "trajectory": {"agent": {"name": "a"}},
        },
        {"type": "session", "session_id": "s1", "session": {"title": "Late"}},
    ]
    items = list(parse(_ndjson(records), {}))
    assert any(isinstance(i, ImportFailure) and "precede" in i.error for i in items)


def test_harbor_v2_envelope_assigns_unique_ids_for_multi_trajectory_trials() -> None:
    """Multi-trajectory v2 Harbor bundles preserve metadata without ID collisions."""
    envelope = {
        "trajectories": [
            {
                "source_id": "trial-1/agent/trajectory.atif.jsonl",
                "records": [
                    _meta(),
                    _traj("traj-1", status="completed"),
                    _step(
                        "traj-1",
                        1,
                        source="user",
                        content=[{"type": "text", "text": "Hi"}],
                    ),
                    _traj(
                        "traj-1#retry-1",
                        parent_trajectory_id="traj-1",
                        parent_reason="retry",
                        parent_step_id=1,
                        parent_steps_excluded=True,
                        status="cancelled",
                    ),
                    _step(
                        "traj-1#retry-1", 2, content=[{"type": "text", "text": "Retry"}]
                    ),
                ],
                "harbor_result": {
                    "id": "trial-1",
                    "verifier_result": {"rewards": {"reward": 0}},
                },
            }
        ]
    }
    items = list(parse(json.dumps(envelope).encode("utf-8"), {}))
    assert len(items) == 2
    assert all(isinstance(item, ImportedSession) for item in items)
    sessions = [item for item in items if isinstance(item, ImportedSession)]
    assert [s.external_id for s in sessions] == [
        '["src","trial-1/agent/trajectory.atif.jsonl","traj-1"]',
        '["src","trial-1/agent/trajectory.atif.jsonl","traj-1#retry-1"]',
    ]
    assert all(s.framework == "harbor" for s in sessions)
    assert sessions[0].status is SessionStatus.COMPLETED


@given(
    traj_id=st.one_of(
        st.text(min_size=1, max_size=24),
        st.sampled_from(["t#1", "a/b/c", "\u2028id", "\ud800bad"]),
    ),
    text=st.one_of(
        st.text(max_size=60),
        st.sampled_from(["a\u2028b\u2029c\u0085", "x\ud800y", ""]),
    ),
    use_crlf=st.booleans(),
)
def test_v2_ndjson_unicode_and_id_property(
    traj_id: str, text: str, use_crlf: bool
) -> None:
    """Standalone ATIF v2.0 NDJSON always yields serializable items on weird Unicode."""
    records = [
        _meta(),
        _traj(traj_id),
        _step(traj_id, 1, content=[{"type": "text", "text": text}]),
    ]
    sep = "\r\n" if use_crlf else "\n"
    payload = sep.join(json.dumps(r, ensure_ascii=True) for r in records).encode(
        "utf-8"
    )
    items = list(parse(payload, {}))
    assert items
    for item in items:
        assert isinstance(item, (ImportedSession, ImportFailure))
        json.loads(item.model_dump_json())
        if isinstance(item, ImportedSession):
            flatten_nodes(item.nodes)


def test_alternating_subagent_and_delta_lineage_taints_to_fixed_point() -> None:
    """Alternating subagent -> delta -> subagent chains propagate invalidity to end."""
    records = [
        _meta(),
        # A fails -> B (subagent) -> C (delta) -> D (subagent).
        {"type": "trajectory", "trajectory_id": "A", "trajectory": {"agent": {}}},
        _traj("B", parent_trajectory_id="A", parent_reason="subagent"),
        _step("B", 1, content=[{"type": "text", "text": "b1"}]),
        _traj(
            "C",
            parent_trajectory_id="B",
            parent_reason="retry",
            parent_step_id=1,
            parent_steps_excluded=True,
        ),
        _step("C", 2, content=[{"type": "text", "text": "c2"}]),
        _traj("D", parent_trajectory_id="C", parent_reason="subagent"),
        _step("D", 1, content=[{"type": "text", "text": "d1"}]),
        _traj("independent"),
        _step("independent", 1, content=[{"type": "text", "text": "ok"}]),
    ]
    items = list(parse(_ndjson(records), {}))
    sessions = [i for i in items if isinstance(i, ImportedSession)]
    failures = [i for i in items if isinstance(i, ImportFailure)]
    assert [s.external_id for s in sessions] == ["independent"]
    assert {f.external_id for f in failures} == {"A", "B", "C", "D"}


def test_invalid_in_file_subagent_taints_parent_and_sibling() -> None:
    """An invalid in-file subagent fails its parent so half-sessions never stick."""
    records = [
        _meta(),
        _traj("root"),
        _step("root", 1, content=[{"type": "text", "text": "parent"}]),
        _traj("bad-sub", parent_trajectory_id="root", parent_reason="subagent"),
        _step("bad-sub", 2, content=[{"type": "text", "text": "bad step id"}]),
        _traj("good-sub", parent_trajectory_id="root", parent_reason="subagent"),
        _step("good-sub", 1, content=[{"type": "text", "text": "good sibling sub"}]),
        _traj("other-root"),
        _step("other-root", 1, content=[{"type": "text", "text": "healthy"}]),
    ]
    items = list(parse(_ndjson(records), {}))
    sessions = [i for i in items if isinstance(i, ImportedSession)]
    failures = [i for i in items if isinstance(i, ImportFailure)]
    assert [s.external_id for s in sessions] == ["other-root"]
    assert {f.external_id for f in failures} == {"root", "bad-sub", "good-sub"}


def test_many_premature_steps_collapse_into_single_failure() -> None:
    """Hundreds of premature or orphan steps emit one failure per trajectory."""
    records: list[dict[str, Any]] = [_meta()]
    for idx in range(1, 51):
        records.append(
            _step("late-traj", idx, content=[{"type": "text", "text": f"s{idx}"}])
        )
    records.append(_traj("late-traj"))
    for idx in range(1, 51):
        records.append(
            _step("ghost-traj", idx, content=[{"type": "text", "text": f"g{idx}"}])
        )
    items = list(parse(_ndjson(records), {}))
    failures = [i for i in items if isinstance(i, ImportFailure)]
    assert len(failures) == 2
    by_id = {f.external_id: f for f in failures}
    assert "50 step records" in by_id["late-traj"].error
    assert "50 step records" in by_id["ghost-traj"].error


def test_v2_external_ids_never_collide_across_namespace_source_id_and_raw() -> None:
    """Namespace, Harbor source_id, ns+src, and raw JSON IDs stay distinct."""
    standalone_ns = next(
        parse(
            _ndjson([_meta(), _traj("run"), _step("run", 1)]),
            {"namespace": "job"},
        )
    )
    harbor_src = next(
        parse(
            json.dumps(
                {
                    "trajectories": [
                        {
                            "source_id": "job",
                            "records": [_meta(), _traj("run"), _step("run", 1)],
                        }
                    ]
                }
            ).encode(),
            {},
        )
    )
    harbor_ns_src = next(
        parse(
            json.dumps(
                {
                    "trajectories": [
                        {
                            "source_id": "job",
                            "records": [_meta(), _traj("run"), _step("run", 1)],
                        }
                    ]
                }
            ).encode(),
            {"namespace": "ns"},
        )
    )
    raw_lookalike = next(
        parse(
            _ndjson(
                [
                    _meta(),
                    _traj('["ns","job","run"]'),
                    _step('["ns","job","run"]', 1),
                ]
            ),
            {},
        )
    )
    assert all(
        isinstance(item, ImportedSession)
        for item in (standalone_ns, harbor_src, harbor_ns_src, raw_lookalike)
    )
    ids = {
        item.external_id
        for item in (standalone_ns, harbor_src, harbor_ns_src, raw_lookalike)
        if isinstance(item, ImportedSession)
    }
    assert len(ids) == 4


def test_v2_step_outputs_omit_duplicate_action_output() -> None:
    """Action outputs live on the action node instead of repeating in step outputs."""
    records = [
        _meta(),
        _traj("t1"),
        _step(
            "t1",
            1,
            content=[{"type": "action", "action_id": "a1"}],
            actions=[
                {
                    "action_id": "a1",
                    "name": "bash",
                    "arguments": {"command": "cat big.txt"},
                    "output": [{"type": "text", "text": "LARGE_TOOL_OUTPUT"}],
                }
            ],
        ),
    ]
    session = next(parse(_ndjson(records), {}))
    assert isinstance(session, ImportedSession)
    nodes = flatten_nodes(session.nodes)
    step_node = next(n for n in nodes if n.name == "agent step 1")
    action_node = next(n for n in nodes if n.node_type is NodeType.TOOL_CALL)
    assert "output" not in step_node.outputs["actions"][0]
    assert action_node.outputs == {
        "output": [{"type": "text", "text": "LARGE_TOOL_OUTPUT"}]
    }


@given(
    edges=st.lists(
        st.tuples(
            st.one_of(st.none(), st.integers(min_value=0, max_value=5)),
            st.sampled_from(["subagent", "retry", "fork"]),
            st.booleans(),
            st.booleans(),
        ),
        min_size=1,
        max_size=6,
    )
)
def test_v2_lineage_graph_fuzz_invariants(
    edges: list[tuple[int | None, str, bool, bool]],
) -> None:
    """Random ATIF v2.0 lineage graphs obey parse and failure-isolation invariants."""
    records: list[dict[str, Any]] = [_meta()]
    declared_subagents: dict[str, str] = {}
    for idx, (parent_idx, reason, delta, corrupt_step) in enumerate(edges):
        tid = f"t{idx}"
        parent_id = (
            f"t{parent_idx}"
            if parent_idx is not None and parent_idx < len(edges)
            else None
        )
        extra: dict[str, Any] = {}
        if parent_id is not None:
            extra["parent_trajectory_id"] = parent_id
            extra["parent_reason"] = reason
            if delta:
                extra["parent_steps_excluded"] = True
            if reason == "subagent":
                declared_subagents[tid] = parent_id
        records.append(_traj(tid, **extra))
        step_id = 3 if corrupt_step else 1
        records.append(_step(tid, step_id, content=[{"type": "text", "text": tid}]))

    items = list(parse(_ndjson(records), {}))
    assert items
    session_ids: set[str] = set()
    failed_ids: set[str] = set()
    for item in items:
        assert isinstance(item, (ImportedSession, ImportFailure))
        json.loads(item.model_dump_json())
        if isinstance(item, ImportedSession):
            flatten_nodes(item.nodes)
            session_ids.add(item.external_id)
        elif item.external_id is not None:
            failed_ids.add(item.external_id)

    for child_id, parent_id in declared_subagents.items():
        if parent_id in failed_ids:
            assert child_id not in session_ids
        if child_id in failed_ids:
            assert parent_id not in session_ids


def test_harbor_v2_batch_rejects_conflicting_duplicate_identities() -> None:
    """Conflicting v2 batch entries with the same external_id fail cleanly."""
    entry_a = {
        "source_id": "trial-1/agent/run.atif.jsonl",
        "records": [
            _meta(),
            _traj("t1"),
            _step("t1", 1, content=[{"type": "text", "text": "version A"}]),
        ],
    }
    entry_b = {
        "source_id": "trial-1/agent/run.atif.jsonl",
        "records": [
            _meta(),
            _traj("t1"),
            _step("t1", 1, content=[{"type": "text", "text": "version B"}]),
        ],
    }
    items = list(parse(json.dumps({"trajectories": [entry_a, entry_b]}).encode(), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportFailure)
    assert items[0].external_id == '["src","trial-1/agent/run.atif.jsonl","t1"]'
    assert "conflicting duplicate" in items[0].error
