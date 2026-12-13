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
"""Session node API models."""

import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from kitaru.api_models.v1.base import (
    JsonValue,
    RequestModel,
    ResponseModel,
)
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionDetailResponse,
    TokenUsage,
)
from kitaru.json_pointer import resolve_json_pointer


class NodeType(StrEnum):
    """Kind of work a session node records."""

    LLM_CALL = "llm_call"
    TOOL_CALL = "tool_call"
    SUBAGENT_CALL = "subagent_call"
    SPAN = "span"


class NodeStatus(StrEnum):
    """Session node status."""

    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"


class NodeLink(RequestModel):
    """Node link."""

    external_id: str = Field(
        min_length=1, description="External id of the linked node."
    )
    kind: str = Field(
        min_length=1, max_length=64, description="Relation the link states."
    )


class SessionNodeCreateRequest(RequestModel):
    """Session node create request."""

    external_id: str = Field(
        min_length=1, description="Id from the source system, the wire identity."
    )
    parent_external_id: str | None = Field(
        default=None, description="External id of the parent node."
    )
    links: list[NodeLink] = Field(
        default_factory=list, description="Links to other nodes of the session."
    )
    trace_id: str | None = Field(default=None, description="Distributed trace id.")
    node_type: NodeType = Field(description="Kind of work the node records.")
    name: str = Field(description="Node name.")
    status: NodeStatus = Field(description="Node status.")
    error: str | None = Field(default=None, description="Error from a failed node.")
    started_at: AwareDatetime | None = Field(
        default=None, description="Time the node started."
    )
    ended_at: AwareDatetime | None = Field(
        default=None, description="Time the node ended."
    )
    input_text_selector: str | None = Field(
        default=None,
        description="RFC 6901 JSON Pointer selecting display text from node inputs.",
    )
    output_text_selector: str | None = Field(
        default=None,
        description="RFC 6901 JSON Pointer selecting display text from node outputs.",
    )
    system_prompt_selector: str | None = Field(
        default=None,
        description=(
            "RFC 6901 JSON Pointer selecting the system prompt from node inputs."
        ),
    )
    reasoning_selectors: list[str] = Field(
        default_factory=list,
        description=(
            "RFC 6901 JSON Pointers selecting visible reasoning from node outputs."
        ),
    )
    inputs: Any = Field(description="Node inputs.")
    outputs: Any = Field(description="Node outputs.")
    requested_model: str | None = Field(
        default=None, description="Model requested by the call."
    )
    model: str | None = Field(default=None, description="Model that served the call.")
    model_provider: str | None = Field(default=None, description="Model provider.")
    tokens: TokenUsage | None = Field(default=None, description="Token usage.")
    cost: Decimal | None = Field(default=None, description="Cost of the call.")
    model_params: dict[str, JsonValue] | None = Field(
        default=None, description="Parameters passed to the model."
    )
    tool_name: str | None = Field(default=None, description="Tool called.")
    subagent_id: str | None = Field(default=None, description="Subagent invoked.")
    attributes: Any = Field(description="Arbitrary span attributes.")
    metadata: dict[str, JsonValue] = Field(
        default_factory=dict, description="Arbitrary metadata."
    )


class SessionNodeListParams(FilterableListParams):
    """Session node list params."""

    sort: Literal["position:asc"] = Field(  # ty: ignore[incompatible-mutable-override]
        default="position:asc",
        description="Nodes are ordered by start time, then insertion.",
    )
    include_payloads: bool = Field(
        default=False,
        description="Include inputs, outputs, and attributes.",
    )


class SessionNodeBatchRequest(RequestModel):
    """Session node batch request."""

    nodes: list[SessionNodeCreateRequest] = Field(
        max_length=500,
        description="Nodes to upsert, in any order.",
    )

    @model_validator(mode="after")
    def _check_external_ids(self) -> Self:
        """Require unique node external ids and no self-reference.

        A parent external id the batch does not carry is left to the server,
        which links it once the parent lands.

        Raises:
            ValueError: A node names itself as a parent or a link, or a node
                external id repeats within the batch.

        Returns:
            The validated batch.
        """
        seen: set[str] = set()
        for node in self.nodes:
            references = [
                node.parent_external_id,
                *(link.external_id for link in node.links),
            ]
            if node.external_id in references:
                raise ValueError("a node cannot reference itself")
            if node.external_id in seen:
                raise ValueError("node external ids must be unique within a batch")
            seen.add(node.external_id)
        return self


class SessionIngestRequest(SessionNodeBatchRequest):
    """Session creation with all initial nodes in one transaction."""

    session: SessionCreateRequest = Field(description="Session to create.")
    nodes: list[SessionNodeCreateRequest] = Field(
        description="Complete initial nodes, in any order.",
    )


class SessionIngestBatchRequest(RequestModel):
    """Session ingest batch request."""

    sessions: list[SessionIngestRequest] = Field(
        min_length=1,
        max_length=100,
        description="Sessions with their complete initial nodes.",
    )


class SessionIngestBlobItem(SessionIngestRequest):
    """Session ingest request line of a normalized import blob."""

    line: int = Field(ge=1, description="Line of the source file of the session.")


class SessionIngestBlobRequest(RequestModel):
    """Session ingest blob request."""

    blob_id: uuid.UUID = Field(
        description="Blob of newline-delimited session ingest blob items."
    )


class SessionIngestOutcome(StrEnum):
    """Outcome of one session in an ingest batch."""

    CREATED = "created"
    DUPLICATE = "duplicate"
    FAILED = "failed"


class SessionIngestResult(ResponseModel):
    """Session ingest result."""

    outcome: SessionIngestOutcome = Field(description="Outcome of the session.")
    session_id: uuid.UUID | None = Field(
        default=None, description="Id of the created session."
    )
    error: str | None = Field(default=None, description="Error of a failed session.")


class SessionIngestBatchResponse(ResponseModel):
    """Session ingest batch response."""

    results: list[SessionIngestResult] = Field(description="Results in request order.")


class SessionNodeResponse(ResponseModel):
    """Session node response."""

    id: uuid.UUID = Field(description="Node id.")
    session_id: uuid.UUID = Field(description="Session this node belongs to.")
    external_id: str = Field(description="Id from the source system.")
    parent_external_id: str | None = Field(
        default=None, description="External id of the parent node."
    )
    links: list[NodeLink] = Field(description="Links to other nodes of the session.")
    trace_id: str | None = Field(default=None, description="Distributed trace id.")
    node_type: NodeType = Field(description="Kind of work the node records.")
    name: str = Field(description="Node name.")
    status: NodeStatus = Field(description="Node status.")
    error: str | None = Field(default=None, description="Error from a failed node.")
    started_at: datetime | None = Field(
        default=None, description="Time the node started."
    )
    ended_at: datetime | None = Field(default=None, description="Time the node ended.")
    input_text_selector: str | None = Field(
        default=None,
        description="RFC 6901 JSON Pointer selecting display text from node inputs.",
    )
    output_text_selector: str | None = Field(
        default=None,
        description="RFC 6901 JSON Pointer selecting display text from node outputs.",
    )
    system_prompt_selector: str | None = Field(
        default=None,
        description=(
            "RFC 6901 JSON Pointer selecting the system prompt from node inputs."
        ),
    )
    reasoning_selectors: list[str] = Field(
        default_factory=list,
        description=(
            "RFC 6901 JSON Pointers selecting visible reasoning from node outputs."
        ),
    )
    inputs: Any = Field(
        default=None, description="Node inputs, null unless include_payloads."
    )
    outputs: Any = Field(
        default=None, description="Node outputs, null unless include_payloads."
    )
    requested_model: str | None = Field(
        default=None, description="Model requested by the call."
    )
    model: str | None = Field(default=None, description="Model that served the call.")
    model_provider: str | None = Field(default=None, description="Model provider.")
    tokens: TokenUsage | None = Field(default=None, description="Token usage.")
    cost: Decimal | None = Field(default=None, description="Cost of the call.")
    model_params: dict[str, JsonValue] | None = Field(
        default=None, description="Parameters passed to the model."
    )
    tool_name: str | None = Field(default=None, description="Tool called.")
    subagent_id: str | None = Field(default=None, description="Subagent invoked.")
    cache_key: str | None = Field(
        default=None, description="Cache key for a replayed tool call."
    )
    attributes: Any = Field(
        default=None,
        description="Arbitrary span attributes, null unless include_payloads.",
    )
    metadata: dict[str, JsonValue] = Field(description="Arbitrary metadata.")

    @property
    def reasoning(self) -> str | None:
        """Stitch the visible reasoning the selectors pick out of the outputs.

        Returns:
            Selected reasoning joined by newlines, None when nothing resolves
            to a string.
        """
        if self.outputs is None:
            return None
        parts: list[str] = []
        for selector in self.reasoning_selectors:
            found, value = resolve_json_pointer(self.outputs, selector)
            if found and isinstance(value, str):
                parts.append(value)
        return "\n".join(parts) if parts else None


class SessionWithNodesResponse(ResponseModel):
    """Session with nodes response."""

    session: SessionDetailResponse = Field(description="Session.")
    nodes: list[SessionNodeResponse] = Field(
        description="Every node of the session, ordered by position ascending."
    )
