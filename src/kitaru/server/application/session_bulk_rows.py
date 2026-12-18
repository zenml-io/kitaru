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
"""Direct row building for normalized session lines."""

import hashlib
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Context, Decimal, Inexact
from typing import Any

from pydantic_core import from_json, to_json

from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.server.domain.ids import uuid7

_ORIGINS = frozenset(origin.value for origin in SessionOrigin)
_STATUSES = frozenset(status.value for status in SessionStatus)
_NODE_TYPES = frozenset(node_type.value for node_type in NodeType)
_NODE_STATUSES = frozenset(status.value for status in NodeStatus)

_LINE_KEYS = frozenset({"line", "session", "nodes"})
_SESSION_KEYS = frozenset(
    {
        "agent_id",
        "agent_version_id",
        "origin",
        "status",
        "name",
        "input_text_selector",
        "output_text_selector",
        "inputs",
        "outputs",
        "error",
        "started_at",
        "ended_at",
        "external_id",
        "metadata",
        "imported_from",
        "framework",
        "adapter_version",
    }
)
_NODE_KEYS = frozenset(
    {
        "external_id",
        "parent_external_id",
        "links",
        "trace_id",
        "node_type",
        "name",
        "status",
        "error",
        "started_at",
        "ended_at",
        "input_text_selector",
        "output_text_selector",
        "system_prompt_selector",
        "reasoning_selectors",
        "inputs",
        "outputs",
        "requested_model",
        "model",
        "model_provider",
        "tokens",
        "cost",
        "model_params",
        "tool_name",
        "subagent_id",
        "attributes",
        "metadata",
    }
)
_NODE_REQUIRED = ("external_id", "node_type", "name", "status")
_TOKEN_KEYS = (
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "reasoning_tokens",
)
_LINK_KEYS = frozenset({"external_id", "kind"})
_MAX_LINK_KIND_LENGTH = 64
_MAX_SUBAGENT_ID_LENGTH = 255

_DATETIME = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})\Z"
)
_DECIMAL = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d{1,3})?\Z")
# Sums of costs must match SQL numeric sums, so any rounding rejects the line.
_EXACT_SUM = Context(prec=1000, traps=[Inexact])

NODE_COLUMNS = (
    "created",
    "updated",
    "id",
    "session_id",
    "external_id",
    "parent_external_id",
    "links",
    "trace_id",
    "node_type",
    "name",
    "status",
    "error",
    "started_at",
    "ended_at",
    "input_text_selector",
    "output_text_selector",
    "system_prompt_selector",
    "reasoning_selectors",
    "inputs",
    "inputs_blob_id",
    "outputs",
    "outputs_blob_id",
    "requested_model",
    "model",
    "model_provider",
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "reasoning_tokens",
    "cost",
    "model_params",
    "tool_name",
    "cache_key",
    "subagent_id",
    "attributes",
    "attributes_blob_id",
    "metadata",
)
SESSION_COLUMNS = (
    "created",
    "updated",
    "id",
    "owner_id",
    "agent_id",
    "number",
    "agent_version_id",
    "task_id",
    "import_id",
    "origin",
    "status",
    "name",
    "input_text_selector",
    "output_text_selector",
    "inputs",
    "inputs_blob_id",
    "outputs",
    "outputs_blob_id",
    "error",
    "started_at",
    "ended_at",
    "external_id",
    "metadata",
    "imported_from",
    "framework",
    "adapter_version",
    "cost",
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "reasoning_tokens",
    "llm_call_count",
    "tool_call_count",
)
SESSION_ID_INDEX = SESSION_COLUMNS.index("id")
SESSION_OWNER_ID_INDEX = SESSION_COLUMNS.index("owner_id")
SESSION_NUMBER_INDEX = SESSION_COLUMNS.index("number")
SESSION_ORIGIN_INDEX = SESSION_COLUMNS.index("origin")
SESSION_STATUS_INDEX = SESSION_COLUMNS.index("status")
SESSION_STARTED_AT_INDEX = SESSION_COLUMNS.index("started_at")
SESSION_ENDED_AT_INDEX = SESSION_COLUMNS.index("ended_at")
SESSION_EXTERNAL_ID_INDEX = SESSION_COLUMNS.index("external_id")
SESSION_IMPORTED_FROM_INDEX = SESSION_COLUMNS.index("imported_from")
SESSION_FRAMEWORK_INDEX = SESSION_COLUMNS.index("framework")
SESSION_ADAPTER_VERSION_INDEX = SESSION_COLUMNS.index("adapter_version")
_SESSION_INPUTS_INDEX = SESSION_COLUMNS.index("inputs")
_SESSION_OUTPUTS_INDEX = SESSION_COLUMNS.index("outputs")
_SESSION_COST_INDEX = SESSION_COLUMNS.index("cost")
_SESSION_TOKENS_INDEX = SESSION_COLUMNS.index("input_tokens")
_SESSION_LLM_COUNT_INDEX = SESSION_COLUMNS.index("llm_call_count")
_SESSION_TOOL_COUNT_INDEX = SESSION_COLUMNS.index("tool_call_count")
_NODE_TYPE_INDEX = NODE_COLUMNS.index("node_type")
_NODE_TOKENS_INDEX = NODE_COLUMNS.index("input_tokens")
_NODE_COST_INDEX = NODE_COLUMNS.index("cost")
_NODE_EXTERNAL_ID_INDEX = NODE_COLUMNS.index("external_id")
_INPUTS_INDEX = NODE_COLUMNS.index("inputs")
_OUTPUTS_INDEX = NODE_COLUMNS.index("outputs")
_ATTRIBUTES_INDEX = NODE_COLUMNS.index("attributes")


class _Rejected(Exception):
    """Line the direct path does not handle."""


@dataclass(frozen=True)
class BulkParseContext:
    """Values every line of a bulk load shares."""

    owner_id: uuid.UUID
    agent_id: uuid.UUID
    agent_version_id: uuid.UUID | None
    task_id: uuid.UUID
    import_id: uuid.UUID
    payload_threshold_bytes: int
    now: datetime


PreparedOffload = tuple[bytes, str]


@dataclass
class ParsedSession:
    """Rows of one session line."""

    session: list[Any]
    session_offloads: list[tuple[int, PreparedOffload]] = field(default_factory=list)
    nodes: list[list[Any]] = field(default_factory=list)
    node_offloads: list[tuple[list[Any], int, PreparedOffload]] = field(
        default_factory=list
    )


def _get_optional_str(source: dict[str, Any], key: str) -> str | None:
    """Read a string-or-null field.

    Args:
        source: Object holding the field.
        key: Field name.

    Raises:
        _Rejected: The value is neither a string nor null.

    Returns:
        The value.
    """
    value = source.get(key)
    if value is not None and type(value) is not str:
        raise _Rejected
    return value


def _get_datetime(source: dict[str, Any], key: str) -> datetime | None:
    """Read an aware timestamp field in canonical ISO form.

    Args:
        source: Object holding the field.
        key: Field name.

    Raises:
        _Rejected: The value is not a canonical aware timestamp.

    Returns:
        The timestamp, None when absent or null.
    """
    value = source.get(key)
    if value is None:
        return None
    if type(value) is not str or not _DATETIME.match(value):
        raise _Rejected
    return datetime.fromisoformat(value)


def _get_object(source: dict[str, Any], key: str, default: Any) -> Any:
    """Read an object field.

    Args:
        source: Object holding the field.
        key: Field name.
        default: Value of an absent field.

    Raises:
        _Rejected: The value is present and not an object.

    Returns:
        The object, the default when absent.
    """
    value = source.get(key, default)
    if value is not default and type(value) is not dict:
        raise _Rejected
    return value


def _get_list(source: dict[str, Any], key: str) -> list[Any]:
    """Read a list field, an absent one reads as empty.

    Args:
        source: Object holding the field.
        key: Field name.

    Raises:
        _Rejected: The value is present and not a list.

    Returns:
        The list.
    """
    value = source.get(key, [])
    if type(value) is not list:
        raise _Rejected
    return value


def _dump_json_bytes(value: Any) -> bytes | None:
    """Serialize a payload value to compact UTF-8 JSON bytes.

    Args:
        value: Payload value.

    Returns:
        JSON bytes, None for a null value.
    """
    if value is None:
        return None
    return to_json(value)


def _dump_json_text(value: Any) -> str:
    """Serialize a non-null JSONB column value to compact JSON text."""
    if value == {}:
        return "{}"
    if value == []:
        return "[]"
    return to_json(value).decode("utf-8")


def _dump_optional_json_text(value: Any) -> str | None:
    """Serialize an optional JSONB column value to compact JSON text."""
    if value is None:
        return None
    return _dump_json_text(value)


def _parse_session(
    session: Any, context: BulkParseContext, has_nodes: bool
) -> tuple[list[Any], list[tuple[int, PreparedOffload]]]:
    """Build the row of a session object.

    Args:
        session: Decoded session object.
        context: Shared load values.
        has_nodes: Whether the line carries nodes.

    Raises:
        _Rejected: The session is not handled by the direct path.

    Returns:
        Row values in table column order and the payloads to offload.
    """
    if type(session) is not dict or not session.keys() <= _SESSION_KEYS:
        raise _Rejected
    origin = session["origin"]
    if type(origin) is not str or origin not in _ORIGINS:
        raise _Rejected
    status = session.get("status")
    if status is None:
        status = SessionStatus.IN_PROGRESS.value
    elif type(status) is not str or status not in _STATUSES:
        raise _Rejected
    agent_id = session.get("agent_id")
    if agent_id is not None and agent_id != str(context.agent_id):
        raise _Rejected
    agent_version_id = session.get("agent_version_id")
    if agent_version_id is not None and (
        context.agent_version_id is None
        or agent_version_id != str(context.agent_version_id)
    ):
        raise _Rejected
    imported_from = _get_optional_str(session, "imported_from")
    # The slow path rejects nodes of a finished, non-imported session.
    if (
        has_nodes
        and status != SessionStatus.IN_PROGRESS.value
        and origin != SessionOrigin.IMPORTED.value
        and imported_from is None
    ):
        raise _Rejected
    metadata = _get_object(session, "metadata", {})
    offloads: list[tuple[int, PreparedOffload]] = []
    threshold = context.payload_threshold_bytes
    payload_texts: list[str | None] = []
    for index, key in (
        (_SESSION_INPUTS_INDEX, "inputs"),
        (_SESSION_OUTPUTS_INDEX, "outputs"),
    ):
        raw_bytes = _dump_json_bytes(session[key])
        if raw_bytes is None:
            payload_texts.append(None)
        elif threshold == 0 or len(raw_bytes) > threshold:
            offloads.append((index, (raw_bytes, hashlib.sha256(raw_bytes).hexdigest())))
            payload_texts.append(None)
        else:
            payload_texts.append(raw_bytes.decode("utf-8"))
    row = [
        context.now,
        context.now,
        uuid7(),
        context.owner_id,
        context.agent_id,
        None,
        context.agent_version_id,
        context.task_id,
        context.import_id,
        origin,
        status,
        _get_optional_str(session, "name"),
        _get_optional_str(session, "input_text_selector"),
        _get_optional_str(session, "output_text_selector"),
        payload_texts[0],
        None,
        payload_texts[1],
        None,
        _get_optional_str(session, "error"),
        _get_datetime(session, "started_at"),
        _get_datetime(session, "ended_at"),
        _get_optional_str(session, "external_id"),
        _dump_json_text(metadata),
        imported_from,
        _get_optional_str(session, "framework"),
        _get_optional_str(session, "adapter_version"),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        0,
    ]
    return row, offloads


def _apply_rollups(session: list[Any], nodes: list[list[Any]]) -> None:
    """Set the usage and call counts of a session from its node rows.

    Incomplete LLM measurements stay unknown, the way the aggregate over the
    stored nodes treats them.

    Args:
        session: Session row.
        nodes: Node rows of the session.
    """
    if not nodes:
        return
    llm_calls = 0
    tool_calls = 0
    # Cost first, then the token columns, each as total and unknown flag.
    totals: list[Any] = [None] * 6
    unknown = [False] * 6
    for node in nodes:
        node_type = node[_NODE_TYPE_INDEX]
        is_llm = node_type == NodeType.LLM_CALL.value
        if is_llm:
            llm_calls += 1
        elif node_type == NodeType.TOOL_CALL.value:
            tool_calls += 1
        values = (
            node[_NODE_COST_INDEX],
            *node[_NODE_TOKENS_INDEX : _NODE_TOKENS_INDEX + 5],
        )
        for position, value in enumerate(values):
            if value is None:
                if is_llm:
                    unknown[position] = True
            elif totals[position] is None:
                totals[position] = value
            elif position == 0:
                totals[position] = _EXACT_SUM.add(totals[position], value)
            else:
                totals[position] += value
    for position in range(6):
        session[_SESSION_COST_INDEX + position] = (
            None if unknown[position] else totals[position]
        )
    session[_SESSION_LLM_COUNT_INDEX] = llm_calls
    session[_SESSION_TOOL_COUNT_INDEX] = tool_calls


def _parse_node(
    node: Any, session_id: uuid.UUID, context: BulkParseContext
) -> tuple[list[Any], list[tuple[int, PreparedOffload]]]:
    """Build the COPY row of a node object.

    Args:
        node: Decoded node object.
        session_id: Id of the owning session.
        context: Shared load values.

    Raises:
        _Rejected: The node is not handled by the direct path.

    Returns:
        Row values in table column order and the payloads to offload.
    """
    if type(node) is not dict or not node.keys() <= _NODE_KEYS:
        raise _Rejected
    for key in _NODE_REQUIRED:
        if type(node.get(key)) is not str:
            raise _Rejected
    external_id = node["external_id"]
    node_type = node["node_type"]
    status = node["status"]
    if not external_id or node_type not in _NODE_TYPES or status not in _NODE_STATUSES:
        raise _Rejected
    if "inputs" not in node or "outputs" not in node or "attributes" not in node:
        raise _Rejected

    parent_external_id = _get_optional_str(node, "parent_external_id")
    links = _get_list(node, "links")
    for link in links:
        if type(link) is not dict or link.keys() != _LINK_KEYS:
            raise _Rejected
        link_external_id = link["external_id"]
        kind = link["kind"]
        if (
            type(link_external_id) is not str
            or not link_external_id
            or type(kind) is not str
            or not 1 <= len(kind) <= _MAX_LINK_KIND_LENGTH
            or link_external_id == external_id
        ):
            raise _Rejected
    if parent_external_id == external_id:
        raise _Rejected

    reasoning_selectors = _get_list(node, "reasoning_selectors")
    if any(type(selector) is not str for selector in reasoning_selectors):
        raise _Rejected

    tokens = node.get("tokens")
    token_values: list[int | None] = [None] * len(_TOKEN_KEYS)
    if tokens is not None:
        if type(tokens) is not dict or not tokens.keys() <= set(_TOKEN_KEYS):
            raise _Rejected
        for index, key in enumerate(_TOKEN_KEYS):
            token = tokens.get(key)
            if token is not None and type(token) is not int:
                raise _Rejected
            token_values[index] = token

    cost = node.get("cost")
    if cost is not None:
        if type(cost) is not str or not _DECIMAL.match(cost):
            raise _Rejected
        cost = Decimal(cost)

    model_params = _get_object(node, "model_params", None)
    metadata = _get_object(node, "metadata", {})
    tool_name = _get_optional_str(node, "tool_name")
    subagent_id = _get_optional_str(node, "subagent_id")
    if subagent_id is not None and len(subagent_id) > _MAX_SUBAGENT_ID_LENGTH:
        raise _Rejected
    inputs = node["inputs"]
    cache_key = None
    if node_type == NodeType.TOOL_CALL.value and tool_name is not None:
        cache_key = compute_tool_cache_key(tool_name, inputs)

    offloads: list[tuple[int, PreparedOffload]] = []
    threshold = context.payload_threshold_bytes
    payload_texts: list[str | None] = []
    for index, value in (
        (_INPUTS_INDEX, inputs),
        (_OUTPUTS_INDEX, node["outputs"]),
        (_ATTRIBUTES_INDEX, node["attributes"]),
    ):
        raw_bytes = _dump_json_bytes(value)
        if raw_bytes is None:
            payload_texts.append(None)
        elif threshold == 0 or len(raw_bytes) > threshold:
            offloads.append((index, (raw_bytes, hashlib.sha256(raw_bytes).hexdigest())))
            payload_texts.append(None)
        else:
            payload_texts.append(raw_bytes.decode("utf-8"))

    row = [
        context.now,
        context.now,
        uuid7(),
        session_id,
        external_id,
        parent_external_id,
        _dump_json_text(links),
        _get_optional_str(node, "trace_id"),
        node_type,
        node["name"],
        status,
        _get_optional_str(node, "error"),
        _get_datetime(node, "started_at"),
        _get_datetime(node, "ended_at"),
        _get_optional_str(node, "input_text_selector"),
        _get_optional_str(node, "output_text_selector"),
        _get_optional_str(node, "system_prompt_selector"),
        _dump_json_text(reasoning_selectors),
        payload_texts[0],
        None,
        payload_texts[1],
        None,
        _get_optional_str(node, "requested_model"),
        _get_optional_str(node, "model"),
        _get_optional_str(node, "model_provider"),
        *token_values,
        cost,
        _dump_optional_json_text(model_params),
        tool_name,
        cache_key,
        subagent_id,
        payload_texts[2],
        None,
        _dump_json_text(metadata),
    ]
    return row, offloads


def parse_session_line(raw: bytes, context: BulkParseContext) -> ParsedSession | None:
    """Build the rows of a normalized session line without model validation.

    Args:
        raw: Line of a normalized bulk ingest payload.
        context: Shared load values.

    Returns:
        Parsed rows, None when the line needs the validating path.
    """
    # PostgreSQL text/jsonb rejects NUL bytes; send such lines to the
    # validating path so one bad line does not roll back a whole chunk.
    if b"\x00" in raw or b"\\u0000" in raw or b"\\U0000" in raw:
        return None
    try:
        document = from_json(raw, allow_inf_nan=False)
        if (
            type(document) is not dict
            or not document.keys() <= _LINE_KEYS
            or type(document.get("line")) is not int
            or document["line"] < 1
        ):
            return None
        nodes = document["nodes"]
        if type(nodes) is not list:
            return None
        session, session_offloads = _parse_session(
            document["session"], context, bool(nodes)
        )
        parsed = ParsedSession(session=session, session_offloads=session_offloads)
        seen: set[str] = set()
        for node in nodes:
            row, offloads = _parse_node(node, session[SESSION_ID_INDEX], context)
            external_id = row[_NODE_EXTERNAL_ID_INDEX]
            if external_id in seen:
                return None
            seen.add(external_id)
            parsed.nodes.append(row)
            parsed.node_offloads.extend((row, index, text) for index, text in offloads)
        _apply_rollups(session, parsed.nodes)
    except (_Rejected, KeyError, ValueError, TypeError, ArithmeticError):
        return None
    return parsed
