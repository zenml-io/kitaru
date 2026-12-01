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
"""Field extraction helpers for LangSmith v1 and v2 run payloads."""

from typing import Any

DEFAULT_JOIN_PATHS = (
    "extra.metadata.thread_id",
    "extra.metadata.session_id",
    "extra.metadata.conversation_id",
    "metadata.thread_id",
    "metadata.session_id",
    "metadata.conversation_id",
    "thread_id",
)

METADATA_KEYS = {
    "assistant_id",
    "conversation_id",
    "environment",
    "graph_id",
    "langgraph_checkpoint_ns",
    "langgraph_node",
    "revision_id",
    "session_id",
    "thread_id",
    "user_id",
}


def get_parent_run_id(record: dict[str, Any]) -> str | None:
    """Return the direct parent run identifier from v1 or v2 run payloads."""
    parent = record.get("parent_run_id")
    if parent not in (None, ""):
        return str(parent)
    parents = record.get("parent_run_ids")
    if isinstance(parents, list):
        for candidate in reversed(parents):
            if candidate not in (None, ""):
                return str(candidate)
    return None


def select_run_metadata(
    record: dict[str, Any], metadata: dict[str, Any]
) -> dict[str, Any]:
    """Select bounded provider metadata fields from a run record and its metadata."""
    selected: dict[str, Any] = {}
    for key in METADATA_KEYS:
        if metadata.get(key) not in (None, ""):
            selected[f"langsmith.{key}"] = metadata[key]
    if "langsmith.thread_id" not in selected and record.get("thread_id") not in (
        None,
        "",
    ):
        selected["langsmith.thread_id"] = record["thread_id"]
    if record.get("reference_example_id") not in (None, ""):
        selected["langsmith.reference_example_id"] = record["reference_example_id"]
    return selected
