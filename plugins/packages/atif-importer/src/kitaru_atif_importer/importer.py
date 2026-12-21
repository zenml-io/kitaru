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
"""Import archived ATIF v2.0 NDJSON and ATIF v1.0-v1.8 JSON documents."""

import hashlib
import json
from collections.abc import Iterator
from typing import Any

from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession, SessionImportError

from ._common import (
    format_external_id,
    get_list,
    get_object,
    get_string,
    make_import_failure,
    sanitize_error,
    validate_session_export,
)
from ._v1 import build_v1_session
from ._v2 import EVENTS_STREAM_UNSUPPORTED_ERROR, parse_v2_ndjson, parse_v2_records

__all__ = ["parse"]

_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
ARCHIVES_UNSUPPORTED_ERROR = (
    "Portable ATIF archives (.atif.tar.zst / zstd) are not supported directly; "
    "extract the archive and import the consolidated .atif.jsonl file inside."
)


def _detect_first_line(text: str) -> tuple[str | None, dict[str, Any] | None]:
    """Inspect line 1 (LF-delimited) per ATIF v2.0 detection; reuse single-line JSON."""
    first_line, sep, rest = text.partition("\n")
    first_line = first_line.removesuffix("\r")
    if not first_line.strip():
        return None, None
    try:
        first = json.loads(first_line)
    except (ValueError, TypeError, RecursionError):
        return None, None
    if not isinstance(first, dict):
        return None, None
    first_type = first.get("type")
    if first_type == "meta":
        return "v2_meta", None
    if first_type == "event":
        return "v2_event", None
    if not sep or not rest.strip():
        return "single_json", first
    return None, None


def _parse_batch_entry(
    record: Any, line: int, namespace: str | None
) -> Iterator[ImportedSession | ImportFailure]:
    """Parse one entry from a ``trajectories`` batch envelope (v1 or v2)."""
    external_id = None
    try:
        # Reject NaN/Infinity and invalid UTF-8 surrogates even inside opaque extras.
        json.dumps(record, allow_nan=False, ensure_ascii=False).encode("utf-8")
        value = get_object(record, "record")
        source_id = None
        harbor = None
        if "records" in value:
            unknown = value.keys() - {"records", "source_id", "harbor_result"}
            if unknown:
                raise ValueError("trajectory envelope contains unsupported fields")
            if value.get("source_id") is not None:
                source_id = get_string(value["source_id"], "source_id")
            if value.get("harbor_result") is not None:
                harbor = get_object(value["harbor_result"], "harbor_result")
            raw_records = get_list(value["records"], "records")
            numbered = [(idx, item) for idx, item in enumerate(raw_records, 1)]
            yield from parse_v2_records(
                numbered,
                namespace=namespace,
                source_id=source_id,
                harbor=harbor,
                batch_line=line,
            )
            return
        if "trajectory" in value:
            unknown = value.keys() - {"trajectory", "source_id", "harbor_result"}
            if unknown:
                raise ValueError("trajectory envelope contains unsupported fields")
            if value.get("source_id") is not None:
                source_id = get_string(value["source_id"], "source_id")
                external_id = format_external_id(source_id, namespace)
            if value.get("harbor_result") is not None:
                harbor = get_object(value["harbor_result"], "harbor_result")
            value = value["trajectory"]
        if (
            external_id is None
            and isinstance(value, dict)
            and isinstance(value.get("trajectory_id"), str)
            and value["trajectory_id"].strip()
        ):
            external_id = format_external_id(value["trajectory_id"], namespace)
        session = build_v1_session(
            value,
            source_id=source_id,
            harbor=harbor,
            namespace=namespace,
        )
        external_id = session.external_id
        validate_session_export(session)
        yield session
    except (
        ValueError,
        TypeError,
        OverflowError,
        RecursionError,
        UnicodeError,
        SessionImportError,
        PydanticSerializationError,
    ) as exc:
        yield make_import_failure(
            line,
            sanitize_error("Invalid ATIF trajectory", exc),
            external_id=external_id,
        )


def parse(
    payload: bytes, params: dict[str, Any]
) -> Iterator[ImportedSession | ImportFailure]:
    """Parse ATIF v2.0 NDJSON, ATIF v1.0-v1.8 JSON, or a ``trajectories`` batch.

    Args:
        payload: UTF-8 ATIF v2.0 consolidated NDJSON (``.atif.jsonl``), a single
            ATIF v1.0-v1.8 JSON document, or a ``{"trajectories": [...]}`` batch
            envelope. Batch entries may be ATIF v1 documents, objects with
            ``trajectory`` / optional ``harbor_result`` / optional ``source_id``,
            or ATIF v2 envelopes with ``records`` (list of ``AtifRecord`` objects).
        params: Optional ``namespace`` string used to scope source identities.

    Yields:
        One session per imported trajectory, or an isolated failure for each
        invalid record.
    """
    try:
        get_object(params, "params")
        if params.keys() - {"namespace"}:
            raise ValueError("only the namespace parameter is supported")
        namespace = params.get("namespace")
        if "namespace" in params:
            namespace = get_string(namespace, "namespace")
        if payload.startswith(_ZSTD_MAGIC):
            yield make_import_failure(1, ARCHIVES_UNSUPPORTED_ERROR)
            return
        text = payload.decode("utf-8").removeprefix("\ufeff")
        if not text.strip():
            raise ValueError("payload cannot be empty")
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        yield make_import_failure(1, sanitize_error("Invalid ATIF payload", exc))
        return

    kind, predecoded = _detect_first_line(text)
    if kind == "v2_meta":
        yield from parse_v2_ndjson(text, namespace=namespace)
        return
    if kind == "v2_event":
        yield make_import_failure(1, EVENTS_STREAM_UNSUPPORTED_ERROR)
        return

    try:
        decoded = predecoded if kind == "single_json" else json.loads(text)
        top = get_object(decoded, "payload")
        if "trajectories" in top:
            if top.keys() - {"trajectories"}:
                raise ValueError("batch envelope contains unsupported fields")
            records = get_list(top["trajectories"], "trajectories")
            if not records:
                raise ValueError("trajectories cannot be empty")
        else:
            records = [top]
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        yield make_import_failure(1, sanitize_error("Invalid ATIF payload", exc))
        return

    if len(records) == 1:
        yield from _parse_batch_entry(records[0], 1, namespace)
        return

    # Deduplicate identical batch sessions and reject conflicting duplicates so
    # repeated external IDs never overwrite nodes of an earlier session.
    ordered: list[tuple[str, Any]] = []
    sessions_by_id: dict[str, tuple[int, ImportedSession, bytes]] = {}
    conflicting_ids: dict[str, int] = {}
    for line, record in enumerate(records, 1):
        for item in _parse_batch_entry(record, line, namespace):
            if isinstance(item, ImportFailure):
                ordered.append(("failure", item))
                continue
            ext_id = item.external_id
            digest = hashlib.sha256(item.model_dump_json().encode("utf-8")).digest()
            if ext_id in conflicting_ids:
                continue
            existing = sessions_by_id.get(ext_id)
            if existing is None:
                sessions_by_id[ext_id] = (line, item, digest)
                ordered.append(("session", ext_id))
            elif existing[2] != digest:
                first_line = existing[0]
                del sessions_by_id[ext_id]
                conflicting_ids[ext_id] = first_line

    emitted_conflicts: set[str] = set()
    for kind_tag, payload_item in ordered:
        if kind_tag == "failure":
            yield payload_item
        elif payload_item in conflicting_ids:
            if payload_item not in emitted_conflicts:
                emitted_conflicts.add(payload_item)
                yield make_import_failure(
                    conflicting_ids[payload_item],
                    f"Invalid ATIF trajectory: conflicting duplicate external_id "
                    f"'{payload_item}'",
                    external_id=payload_item,
                )
        elif payload_item in sessions_by_id:
            yield sessions_by_id[payload_item][1]
