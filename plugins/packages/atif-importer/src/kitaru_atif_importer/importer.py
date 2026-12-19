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

import json
from collections.abc import Iterator
from typing import Any

from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession, SessionImportError

from ._common import (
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


def _detect_first_line_kind(text: str) -> str | None:
    """Inspect only line 1 (LF-delimited) per ATIF v2.0 format detection rules."""
    first_line = text.partition("\n")[0].removesuffix("\r")
    if not first_line.strip():
        return None
    try:
        first = json.loads(first_line)
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(first, dict):
        return None
    first_type = first.get("type")
    if first_type == "meta":
        return "v2_meta"
    if first_type == "event":
        return "v2_event"
    return None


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
            if value.get("harbor_result") is not None:
                harbor = get_object(value["harbor_result"], "harbor_result")
            value = value["trajectory"]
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
        text = payload.decode("utf-8").removeprefix("\ufeff")
        if not text.strip():
            raise ValueError("payload cannot be empty")
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        yield make_import_failure(1, sanitize_error("Invalid ATIF payload", exc))
        return

    kind = _detect_first_line_kind(text)
    if kind == "v2_meta":
        yield from parse_v2_ndjson(text, namespace=namespace)
        return
    if kind == "v2_event":
        yield make_import_failure(1, EVENTS_STREAM_UNSUPPORTED_ERROR)
        return

    try:
        decoded = json.loads(text)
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

    for line, record in enumerate(records, 1):
        yield from _parse_batch_entry(record, line, namespace)
