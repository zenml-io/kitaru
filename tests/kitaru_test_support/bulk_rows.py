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
"""Domain objects rebuilt from bulk column rows."""

import json
import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from kitaru.api_models.v1.session import SessionOrigin, SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import NodeLink, NodeStatus, NodeType
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.session import Session
from kitaru.server.domain.session_node import SessionNode

_TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "reasoning_tokens",
)


def _get_payload(text: str | None, blob_id: uuid.UUID | None) -> Payload | None:
    """Build a payload from its JSON text and blob ref columns.

    Args:
        text: Serialized JSON column.
        blob_id: Blob ref column.

    Returns:
        Payload, None when both columns are null.
    """
    if blob_id is not None:
        return Payload.from_ref(blob_id)
    if text is not None:
        return Payload.from_json(json.loads(text))
    return None


def _get_tokens(values: dict[str, Any]) -> TokenUsage | None:
    """Build the token usage of a row.

    Args:
        values: Column values by name.

    Returns:
        Token usage, None when every token column is null.
    """
    tokens = {field: values[field] for field in _TOKEN_FIELDS}
    if all(value is None for value in tokens.values()):
        return None
    return TokenUsage(**tokens)


def session_from_row(columns: Sequence[str], row: Sequence[Any]) -> Session:
    """Build a session from a bulk session row.

    Args:
        columns: Column names.
        row: Column values in column order.

    Returns:
        Session without timestamps.
    """
    values = dict(zip(columns, row, strict=True))
    return Session(
        id=values["id"],
        owner_id=values["owner_id"],
        agent_id=values["agent_id"],
        number=values["number"],
        agent_version_id=values["agent_version_id"],
        task_id=values["task_id"],
        import_id=values["import_id"],
        origin=SessionOrigin(values["origin"]),
        status=SessionStatus(values["status"]),
        name=values["name"],
        input_text_selector=values["input_text_selector"],
        output_text_selector=values["output_text_selector"],
        inputs=_get_payload(values["inputs"], values["inputs_blob_id"]),
        outputs=_get_payload(values["outputs"], values["outputs_blob_id"]),
        error=values["error"],
        started_at=values["started_at"],
        ended_at=values["ended_at"],
        external_id=values["external_id"],
        metadata=json.loads(values["metadata"]),
        imported_from=values["imported_from"],
        framework=values["framework"],
        adapter_version=values["adapter_version"],
        cost=values["cost"],
        tokens=_get_tokens(values),
        llm_call_count=values["llm_call_count"],
        tool_call_count=values["tool_call_count"],
    )


def node_from_row(columns: Sequence[str], row: Sequence[Any]) -> SessionNode:
    """Build a session node from a bulk node row.

    Args:
        columns: Column names.
        row: Column values in column order.

    Returns:
        Session node without timestamps.
    """
    values = dict(zip(columns, row, strict=True))
    model_params = values["model_params"]
    return SessionNode(
        id=values["id"],
        session_id=values["session_id"],
        external_id=values["external_id"],
        parent_external_id=values["parent_external_id"],
        links=[NodeLink.model_validate(link) for link in json.loads(values["links"])],
        trace_id=values["trace_id"],
        node_type=NodeType(values["node_type"]),
        name=values["name"],
        status=NodeStatus(values["status"]),
        error=values["error"],
        started_at=values["started_at"],
        ended_at=values["ended_at"],
        input_text_selector=values["input_text_selector"],
        output_text_selector=values["output_text_selector"],
        system_prompt_selector=values["system_prompt_selector"],
        reasoning_selectors=json.loads(values["reasoning_selectors"]),
        inputs=_get_payload(values["inputs"], values["inputs_blob_id"]),
        outputs=_get_payload(values["outputs"], values["outputs_blob_id"]),
        requested_model=values["requested_model"],
        model=values["model"],
        model_provider=values["model_provider"],
        tokens=_get_tokens(values),
        cost=values["cost"],
        model_params=None if model_params is None else json.loads(model_params),
        tool_name=values["tool_name"],
        cache_key=values["cache_key"],
        subagent_id=values["subagent_id"],
        attributes=_get_payload(values["attributes"], values["attributes_blob_id"]),
        metadata=json.loads(values["metadata"]),
    )


def parse_start_cursor(payload: str) -> tuple[datetime | None, uuid.UUID]:
    """Parse a ``started_at|id`` cursor payload."""
    started_at, separator, row_id = payload.rpartition("|")
    if not separator:
        raise ValidationError("Invalid cursor")
    try:
        last_started_at = datetime.fromisoformat(started_at) if started_at else None
        last_id = uuid.UUID(row_id)
    except ValueError as exc:
        raise ValidationError("Invalid cursor") from exc
    if last_started_at is not None and (
        last_started_at.tzinfo is None or last_started_at.utcoffset() is None
    ):
        raise ValidationError("Invalid cursor")
    return last_started_at, last_id


def follows_start_cursor(
    started_at: datetime | None,
    row_id: uuid.UUID,
    last_started_at: datetime | None,
    last_id: uuid.UUID,
    *,
    descending: bool,
) -> bool:
    """Return whether a row follows the cursor under NULLS LAST start ordering."""
    if last_started_at is None:
        if started_at is not None:
            return False
        return row_id < last_id if descending else row_id > last_id
    if started_at is None:
        return True
    if descending:
        return (started_at, row_id) < (last_started_at, last_id)
    return (started_at, row_id) > (last_started_at, last_id)
