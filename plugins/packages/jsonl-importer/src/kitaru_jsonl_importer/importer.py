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
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Kitaru session JSONL importer plugin."""

import json
from collections.abc import Iterator
from typing import Any

from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession, SessionImportError


class InvalidImport(ValueError):
    """Raised when a Kitaru JSONL payload cannot be parsed."""


def _resolve_indexed_nodes(nodes: Any) -> list[dict[str, Any]]:
    """Map the flat indexed node representation onto external ids.

    Args:
        nodes: Raw node records of one session.

    Raises:
        ValueError: A node lacks an index or nests children, an index repeats,
            or a parent index names no node.

    Returns:
        Node records carrying external ids and parent external ids.
    """
    if not isinstance(nodes, list) or not all(isinstance(node, dict) for node in nodes):
        raise ValueError("nodes must be a list of objects")
    if any(node.get("index") is None or node.get("children") for node in nodes):
        raise ValueError("nodes must use the flat indexed representation")
    external_ids: dict[Any, Any] = {}
    for node in nodes:
        index = node["index"]
        if index in external_ids:
            raise ValueError(f"node index {index} repeats within the session")
        external_id = node.get("external_id")
        external_ids[index] = f"node-{index}" if external_id is None else external_id
    resolved = []
    for node in nodes:
        parent_index = node.get("parent_index")
        if parent_index is not None and parent_index not in external_ids:
            raise ValueError(f"parent_index {parent_index} names no node")
        fields = {
            key: value
            for key, value in node.items()
            if key not in ("index", "parent_index")
        }
        fields["external_id"] = external_ids[node["index"]]
        fields["parent_external_id"] = (
            external_ids[parent_index] if parent_index is not None else None
        )
        resolved.append(fields)
    return resolved


def parse(
    content: bytes, params: dict[str, Any]
) -> Iterator[ImportedSession | ImportFailure]:
    """Parse one Kitaru session per JSONL record.

    Args:
        content: UTF-8 JSONL containing Kitaru session objects.
        params: Import parameters, unused by this importer.

    Raises:
        InvalidImport: The upload is empty or not UTF-8.

    Yields:
        Valid sessions and isolated line failures.
    """
    _ = params
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidImport("Kitaru JSONL import must be UTF-8") from exc
    if not text.strip():
        raise InvalidImport("Kitaru JSONL import contains no records")

    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        external_id = None
        try:
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError("record must be a JSON object")
            raw_external_id = value.get("external_id")
            external_id = str(raw_external_id) if raw_external_id is not None else None
            if "nodes" in value:
                value = {**value, "nodes": _resolve_indexed_nodes(value["nodes"])}
            session = ImportedSession.model_validate(value)
            seen_external_ids: set[str] = set()
            for node in session.nodes:
                if not node.external_id:
                    raise ValueError("node external_id must be non-empty")
                if node.parent_external_id == node.external_id or any(
                    link.external_id == node.external_id for link in node.links
                ):
                    raise ValueError("a node cannot reference itself")
                if node.external_id in seen_external_ids:
                    raise SessionImportError(
                        f"Imported node external id '{node.external_id}' is not "
                        "unique within the session"
                    )
                seen_external_ids.add(node.external_id)
                if node.cost is not None and (
                    not node.cost.is_finite() or node.cost < 0
                ):
                    raise ValueError("node cost must be finite and nonnegative")
                if node.tokens is not None and any(
                    count is not None and count < 0
                    for count in node.tokens.model_dump().values()
                ):
                    raise ValueError("node token counts must be nonnegative")
            session.model_dump_json()
            yield session
        except (
            SessionImportError,
            ValueError,
            RecursionError,
            PydanticSerializationError,
        ) as exc:
            yield ImportFailure(
                line=line_number,
                external_id=(
                    external_id.encode("utf-8", errors="backslashreplace").decode(
                        "utf-8"
                    )
                    if external_id is not None
                    else None
                ),
                error=f"Invalid Kitaru session: {exc}".encode(
                    "utf-8", errors="backslashreplace"
                ).decode("utf-8"),
            )
