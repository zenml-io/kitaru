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
"""Shared JSONL, node-flattening, and ATIF v2.0 helpers for importer tests."""

import json
from typing import Any

from kitaru.task.importer import ImportedNode


def jsonl(*records: dict[str, Any]) -> bytes:
    """Encode records as JSONL."""
    return b"\n".join(json.dumps(record).encode() for record in records)


def flatten(nodes: list[ImportedNode]) -> list[ImportedNode]:
    """Flatten imported nodes depth-first for assertions."""
    return [node for root in nodes for node in (root, *flatten(root.children))]


def atif_ndjson(
    records: list[dict[str, Any]], *, sep: str = "\n", ensure_ascii: bool = False
) -> bytes:
    """Encode ATIF v2.0 records as delimited NDJSON."""
    return (
        sep.join(json.dumps(rec, ensure_ascii=ensure_ascii) for rec in records) + sep
    ).encode("utf-8")


def atif_meta(
    *,
    schema_version: str = "ATIF-v2.0",
    document_type: str = "trajectories",
    create_time: str | None = "2026-10-30T18:00:07Z",
    **extra: Any,
) -> dict[str, Any]:
    """Build one ATIF v2.0 meta record."""
    meta: dict[str, Any] = {
        "schema_version": schema_version,
        "document_type": document_type,
    }
    if create_time is not None:
        meta["create_time"] = create_time
    meta.update(extra)
    return {"type": "meta", "meta": meta}


def atif_traj(tid: str, **fields: Any) -> dict[str, Any]:
    """Build one ATIF v2.0 trajectory record."""
    return {
        "type": "trajectory",
        "trajectory_id": tid,
        "trajectory": {"agent": {"name": "agent"}, **fields},
    }


def atif_step(
    tid: str, step_id: int, source: str = "agent", **fields: Any
) -> dict[str, Any]:
    """Build one ATIF v2.0 step record."""
    return {
        "type": "step",
        "trajectory_id": tid,
        "step": {"step_id": step_id, "source": source, **fields},
    }
