"""Session bulk row tests."""

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.session_node import SessionNodeORM
from kitaru.server.application.session_bulk_rows import (
    NODE_COLUMNS,
    SESSION_COLUMNS,
    BulkParseContext,
    parse_session_line,
)

CONTEXT = BulkParseContext(
    owner_id=uuid.uuid4(),
    agent_id=uuid.uuid4(),
    agent_version_id=None,
    task_id=uuid.uuid4(),
    import_id=uuid.uuid4(),
    payload_threshold_bytes=100,
    now=datetime.now(UTC),
)


def _node(external_id: str, node_type: str = "span", **fields: Any) -> dict[str, Any]:
    return {
        "external_id": external_id,
        "node_type": node_type,
        "name": "n",
        "status": "completed",
        "inputs": {"a": 1},
        "outputs": None,
        "attributes": None,
        **fields,
    }


def _line(nodes: list[dict[str, Any]], **session: Any) -> bytes:
    return json.dumps(
        {
            "line": 1,
            "session": {"origin": "imported", "inputs": None, "outputs": None}
            | session,
            "nodes": nodes,
        }
    ).encode()


def test_columns_match_tables() -> None:
    """Column orders match the tables the rows are copied into."""
    assert list(NODE_COLUMNS) == [c.name for c in SessionNodeORM.__table__.columns]
    assert list(SESSION_COLUMNS) == [c.name for c in SessionORM.__table__.columns]


def test_parse_builds_rows_and_rollups() -> None:
    """Rows have one value per column and usage sums the measured nodes."""
    parsed = parse_session_line(
        _line(
            [
                _node("a", "llm_call", cost="0.10", tokens={"input_tokens": 2}),
                _node("b", "llm_call", cost="0.2", tokens={"input_tokens": 3}),
                _node("c", "tool_call", tool_name="t"),
            ]
        ),
        CONTEXT,
    )
    assert parsed is not None
    assert len(parsed.session) == len(SESSION_COLUMNS)
    assert all(len(row) == len(NODE_COLUMNS) for row in parsed.nodes)
    values = dict(zip(SESSION_COLUMNS, parsed.session, strict=True))
    assert str(values["cost"]) == "0.30"
    assert values["input_tokens"] == 5
    assert values["output_tokens"] is None
    assert (values["llm_call_count"], values["tool_call_count"]) == (2, 1)
    assert dict(zip(NODE_COLUMNS, parsed.nodes[2], strict=True))["cache_key"]


def test_unmeasured_llm_call_leaves_usage_unknown() -> None:
    """An LLM call without cost makes the session cost unknown."""
    parsed = parse_session_line(
        _line([_node("a", "llm_call", cost="1"), _node("b", "llm_call")]), CONTEXT
    )
    assert parsed is not None
    assert dict(zip(SESSION_COLUMNS, parsed.session, strict=True))["cost"] is None


def test_large_payload_is_queued_for_offload() -> None:
    """A payload over the threshold has no inline text."""
    parsed = parse_session_line(_line([_node("a", inputs={"x": "y" * 500})]), CONTEXT)
    assert parsed is not None
    assert len(parsed.node_offloads) == 1
    assert parsed.nodes[0][NODE_COLUMNS.index("inputs")] is None


def test_exact_decimal_sum() -> None:
    """Costs beyond the default decimal precision still sum exactly."""
    big = "123456789012345678901234567890.5"
    parsed = parse_session_line(
        _line([_node("a", cost=big), _node("b", cost="0.0000001")]), CONTEXT
    )
    assert parsed is not None
    cost = dict(zip(SESSION_COLUMNS, parsed.session, strict=True))["cost"]
    assert str(cost) == "123456789012345678901234567890.5000001"


def test_unhandled_lines_return_none() -> None:
    """Lines the validating path must judge are not parsed."""
    assert parse_session_line(b"{not json", CONTEXT) is None
    assert parse_session_line(_line([_node("a"), _node("a")]), CONTEXT) is None
    assert (
        parse_session_line(_line([_node("a", parent_external_id="a")]), CONTEXT) is None
    )
    assert parse_session_line(_line([_node("a", cost=1.5)]), CONTEXT) is None
    assert parse_session_line(_line([_node("a", unknown=1)]), CONTEXT) is None
    assert parse_session_line(_line([_node("a", links=None)]), CONTEXT) is None
    assert parse_session_line(_line([], origin="bogus"), CONTEXT) is None
    assert parse_session_line(_line([], agent_id=str(uuid.uuid4())), CONTEXT) is None
    finished = _line([_node("a")], status="completed", origin="recorded")
    assert parse_session_line(finished, CONTEXT) is None
    assert (
        parse_session_line(_line([_node("a", subagent_id="x" * 256)]), CONTEXT) is None
    )
    assert parse_session_line(_line([_node("a", name="bad\x00name")]), CONTEXT) is None
