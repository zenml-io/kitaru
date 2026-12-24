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
"""Stream parser and lineage validator for consolidated ATIF v2.0 NDJSON documents."""

from collections.abc import Iterator
from typing import Any

from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession, SessionImportError

from ._common import (
    MAX_DEPTH,
    format_v2_external_id,
    get_object,
    get_string,
    get_timestamp,
    load_json_strict,
    make_import_failure,
    parse_nonneg_int,
    sanitize_error,
    split_ndjson_lines,
    validate_session_export,
)
from ._v2_nodes import V2TrajectoryBuffer, build_v2_session
from ._v2_validation import (
    V2_SCHEMA_RE,
    validate_extensions,
    validate_session_payload,
    validate_step,
    validate_trajectory_payload,
)

_KNOWN_RECORD_TYPES = frozenset(
    {"meta", "event", "session", "trajectory", "step", "extension"}
)

EVENTS_STREAM_UNSUPPORTED_ERROR = (
    "ATIF v2.0 runtime event streams (document_type 'events' / .atif-e.jsonl) are "
    "not supported directly; consolidate to a 'trajectories' (.atif.jsonl) document "
    "first (for example with `atif consolidate`)."
)


def _reject_subagent_cycles(buffers: dict[str, V2TrajectoryBuffer]) -> None:
    """Deterministically taint trajectories in subagent cycles or excessive depth."""
    valid_ids = {tid for tid, buf in buffers.items() if buf.error is None}
    # 0 = unvisited, 1 = on current DFS stack, 2 = finished (acyclic)
    state: dict[str, int] = {}

    for start_id in sorted(valid_ids):
        if state.get(start_id, 0) != 0:
            continue
        buf = buffers[start_id]
        if buf.trajectory.get("parent_reason") != "subagent":
            state[start_id] = 2
            continue
        trail: list[str] = []
        trail_pos: dict[str, int] = {}
        cursor: str | None = start_id
        while (
            cursor is not None
            and cursor in valid_ids
            and buffers[cursor].trajectory.get("parent_reason") == "subagent"
        ):
            cur_state = state.get(cursor, 0)
            if cur_state == 2:
                break
            if cur_state == 1:
                cycle_start = trail_pos[cursor]
                for member in trail[cycle_start:]:
                    buffers[member].error = (
                        buffers[member].line,
                        "subagent trajectory lineage contains a cycle",
                    )
                    valid_ids.discard(member)
                break
            state[cursor] = 1
            trail_pos[cursor] = len(trail)
            trail.append(cursor)
            cursor = buffers[cursor].trajectory.get("parent_trajectory_id")
        for node_id in trail:
            state[node_id] = 2


def _propagate_invalid_subagent_parents(
    buffers: dict[str, V2TrajectoryBuffer],
) -> None:
    """Taint in-file subagents whose in-file parent is invalid or exceeds depth."""
    # Memoize depth to root non-subagent or external parent; -1 means invalid parent.
    depths: dict[str, int] = {}

    for start_id in sorted(buffers):
        if start_id in depths:
            continue
        trail: list[str] = []
        cursor: str | None = start_id
        base_depth = 0
        invalid_parent = False
        while cursor is not None:
            if cursor in depths:
                base_depth = depths[cursor]
                invalid_parent = base_depth < 0
                break
            buf = buffers[cursor]
            if buf.error is not None:
                depths[cursor] = -1
                invalid_parent = True
                break
            if buf.trajectory.get("parent_reason") != "subagent":
                depths[cursor] = 0
                base_depth = 0
                break
            parent_id = buf.trajectory.get("parent_trajectory_id")
            if parent_id is None or parent_id not in buffers:
                # Standalone subagent whose parent is external to this file.
                depths[cursor] = 0
                base_depth = 0
                break
            trail.append(cursor)
            cursor = parent_id

        current_depth = base_depth
        for node_id in reversed(trail):
            buf = buffers[node_id]
            parent_id = buf.trajectory.get("parent_trajectory_id")
            if invalid_parent:
                buf.error = (buf.line, f"parent trajectory '{parent_id}' is invalid")
                depths[node_id] = -1
                continue
            current_depth += 1
            if current_depth > MAX_DEPTH:
                buf.error = (
                    buf.line,
                    f"subagent trajectory nesting exceeds {MAX_DEPTH} levels",
                )
                depths[node_id] = -1
                invalid_parent = True
                continue
            depths[node_id] = current_depth


def _validate_trajectory_steps_and_lineage(
    buffers: dict[str, V2TrajectoryBuffer],
) -> None:
    """Validate step contiguity, step_count, first_step_id, and Delta Mode chains."""
    local_ranges: dict[str, tuple[int, int] | None] = {}
    for buf in buffers.values():
        if buf.error is not None:
            continue
        trajectory = buf.trajectory
        declared_count = (
            parse_nonneg_int(
                trajectory["step_count"], "trajectory.step_count", allow_string=True
            )
            if trajectory.get("step_count") is not None
            else None
        )
        if declared_count is not None and len(buf.steps) != declared_count:
            buf.error = (
                buf.line,
                f"trajectory.step_count ({declared_count}) does not match "
                f"serialized step count ({len(buf.steps)})",
            )
            continue
        declared_first = (
            parse_nonneg_int(
                trajectory["first_step_id"],
                "trajectory.first_step_id",
                allow_string=True,
                minimum=1,
            )
            if trajectory.get("first_step_id") is not None
            else None
        )
        if not buf.steps:
            if declared_first is not None:
                buf.error = (
                    buf.line,
                    "trajectory.first_step_id must be omitted when step_count is 0",
                )
                continue
            local_ranges[buf.trajectory_id] = None
            continue

        step_ids = [
            parse_nonneg_int(step["step_id"], "step.step_id", allow_string=True)
            for _, step in buf.steps
        ]
        first_id = step_ids[0]
        if declared_first is not None and first_id != declared_first:
            buf.error = (
                buf.steps[0][0],
                f"first step_id ({first_id}) does not match "
                f"trajectory.first_step_id ({declared_first})",
            )
            continue
        contiguous_ok = True
        for idx in range(1, len(step_ids)):
            if step_ids[idx] != step_ids[idx - 1] + 1:
                buf.error = (
                    buf.steps[idx][0],
                    "step_id values must be strictly contiguous and ascending",
                )
                contiguous_ok = False
                break
        if not contiguous_ok:
            continue
        if trajectory.get("parent_steps_excluded") is not True and first_id != 1:
            buf.error = (
                buf.steps[0][0],
                "non-delta trajectory steps must start at step_id 1",
            )
            continue
        local_ranges[buf.trajectory_id] = (first_id, step_ids[-1])

    covered_max: dict[str, int] = {}

    def resolve_covered(traj_id: str, stack: set[str]) -> int:
        if traj_id in covered_max:
            return covered_max[traj_id]
        buf = buffers[traj_id]
        if buf.error is not None:
            raise ValueError(f"parent trajectory '{traj_id}' is invalid")
        if traj_id in stack:
            raise ValueError("trajectory parent chain contains a cycle")
        if len(stack) > MAX_DEPTH:
            raise ValueError(f"trajectory lineage depth exceeds {MAX_DEPTH}")
        stack.add(traj_id)
        try:
            step_range = local_ranges[traj_id]
            if buf.trajectory.get("parent_steps_excluded") is True:
                parent_id = buf.trajectory.get("parent_trajectory_id")
                if not parent_id or parent_id not in buffers:
                    raise ValueError(
                        "parent_steps_excluded requires an earlier in-file "
                        "parent_trajectory_id"
                    )
                if buffers[parent_id].order >= buf.order:
                    raise ValueError(
                        "parent_steps_excluded requires parent_trajectory_id "
                        "to precede the child trajectory"
                    )
                parent_max = resolve_covered(parent_id, stack)
                parent_step_raw = buf.trajectory.get("parent_step_id")
                parent_step = (
                    parse_nonneg_int(
                        parent_step_raw,
                        "trajectory.parent_step_id",
                        allow_string=True,
                        minimum=1,
                    )
                    if parent_step_raw is not None
                    else None
                )
                if parent_step is not None and parent_step > parent_max:
                    raise ValueError(
                        f"parent_step_id ({parent_step}) exceeds parent "
                        f"trajectory step range ({parent_max})"
                    )
                if step_range is not None:
                    first_id, last_id = step_range
                    inherited_limit = (
                        parent_step if parent_step is not None else parent_max
                    )
                    if first_id - 1 > inherited_limit:
                        raise ValueError(
                            f"delta trajectory starts at step_id {first_id}, "
                            f"which exceeds inherited parent steps "
                            f"(1..{inherited_limit})"
                        )
                    result = last_id
                else:
                    # Spec prefix-splice rule: 1 .. (parent_step_id ?? 0) when empty.
                    result = parent_step if parent_step is not None else 0
            else:
                result = step_range[1] if step_range is not None else 0
            covered_max[traj_id] = result
            return result
        finally:
            stack.remove(traj_id)

    for traj_id, buf in buffers.items():
        if buf.error is not None:
            continue
        try:
            resolve_covered(traj_id, set())
        except ValueError as exc:
            buf.error = (buf.line, str(exc))


def _propagate_invalid_subagents_to_parents(
    buffers: dict[str, V2TrajectoryBuffer],
) -> None:
    """Taint valid in-file parents when an attached in-file subagent is invalid.

    An in-file subagent shares its parent's persistence unit: importing the
    parent without a failed child would permanently strand an incomplete session
    under the parent's external ID.
    """
    for start_id in sorted(buffers):
        buf = buffers[start_id]
        if buf.error is None or buf.trajectory.get("parent_reason") != "subagent":
            continue
        child_id = start_id
        parent_id = buf.trajectory.get("parent_trajectory_id")
        visited: set[str] = {start_id}
        while (
            parent_id is not None and parent_id in buffers and parent_id not in visited
        ):
            visited.add(parent_id)
            parent_buf = buffers[parent_id]
            if parent_buf.error is not None:
                break
            parent_buf.error = (
                parent_buf.line,
                f"in-file subagent trajectory '{child_id}' is invalid",
            )
            if parent_buf.trajectory.get("parent_reason") != "subagent":
                break
            child_id = parent_id
            parent_id = parent_buf.trajectory.get("parent_trajectory_id")


def _finalize_lineage(buffers: dict[str, V2TrajectoryBuffer]) -> None:
    """Resolve subagent cycles, step/Delta validation, and parent/child taints."""
    _reject_subagent_cycles(buffers)
    while True:
        before = sum(1 for buf in buffers.values() if buf.error is not None)
        _validate_trajectory_steps_and_lineage(buffers)
        _propagate_invalid_subagent_parents(buffers)
        _propagate_invalid_subagents_to_parents(buffers)
        after = sum(1 for buf in buffers.values() if buf.error is not None)
        if after == before:
            break


def _partition_subagents(
    buffers: dict[str, V2TrajectoryBuffer],
) -> tuple[list[V2TrajectoryBuffer], dict[str, list[V2TrajectoryBuffer]]]:
    """Separate top-level trajectories from in-file subagent children."""
    valid_ids = {tid for tid, buf in buffers.items() if buf.error is None}
    children_by_parent: dict[str, list[V2TrajectoryBuffer]] = {}
    attached_ids: set[str] = set()
    for buf in buffers.values():
        if buf.trajectory_id not in valid_ids:
            continue
        if buf.trajectory.get("parent_reason") == "subagent":
            parent_id = buf.trajectory.get("parent_trajectory_id")
            if parent_id is not None and parent_id in valid_ids:
                children_by_parent.setdefault(parent_id, []).append(buf)
                attached_ids.add(buf.trajectory_id)

    top_level = [
        buf
        for buf in buffers.values()
        if buf.trajectory_id in valid_ids and buf.trajectory_id not in attached_ids
    ]
    return top_level, children_by_parent


def parse_v2_records(
    records: list[tuple[int, Any]],
    *,
    namespace: str | None = None,
    source_id: str | None = None,
    harbor: dict[str, Any] | None = None,
    batch_line: int | None = None,
) -> Iterator[ImportedSession | ImportFailure]:
    """Validate and normalize a sequence of (line_number, AtifRecord) pairs."""

    def failure_line(inner_line: int) -> int:
        return batch_line if batch_line is not None else inner_line

    def annotate_error(inner_line: int, message: str) -> str:
        if batch_line is not None:
            return f"{message} (record line {inner_line})"
        return message

    def failure_ext_id(traj_id: str | None) -> str | None:
        if traj_id is None:
            return None
        return format_v2_external_id(traj_id, source_id=source_id, namespace=namespace)

    if not records:
        yield make_import_failure(
            failure_line(1), "Invalid ATIF v2.0 document: empty document"
        )
        return

    first_line, first_raw = records[0]
    try:
        header = get_object(first_raw, "line 1 record")
        if header.get("type") == "event":
            yield make_import_failure(
                failure_line(first_line), EVENTS_STREAM_UNSUPPORTED_ERROR
            )
            return
        if header.get("type") != "meta":
            raise ValueError("line 1 must be a meta record")
        meta = get_object(header.get("meta"), "meta")
        schema_version = get_string(meta.get("schema_version"), "meta.schema_version")
        if not V2_SCHEMA_RE.fullmatch(schema_version):
            raise ValueError(
                f"meta.schema_version must match ATIF-v2.<minor>, got "
                f"'{schema_version}'"
            )
        doc_type = get_string(meta.get("document_type"), "meta.document_type")
        if doc_type == "events":
            yield make_import_failure(
                failure_line(first_line), EVENTS_STREAM_UNSUPPORTED_ERROR
            )
            return
        if doc_type != "trajectories":
            raise ValueError("meta.document_type must be 'trajectories' or 'events'")
        if meta.get("create_time") is not None:
            get_timestamp(meta["create_time"], require_aware=True)
        validate_extensions(meta.get("extensions"), "meta.extensions")
    except (ValueError, TypeError, OverflowError) as exc:
        yield make_import_failure(
            failure_line(first_line),
            annotate_error(first_line, sanitize_error("Invalid ATIF v2.0 header", exc)),
        )
        return

    sessions: dict[str, dict[str, Any]] = {}
    session_extensions: dict[str, list[dict[str, Any]]] = {}
    trajectory_extensions: dict[str, list[dict[str, Any]]] = {}
    document_extensions: list[dict[str, Any]] = []
    seen_session_ids_in_trajectories: set[str] = set()
    premature_steps: dict[str, tuple[int, int]] = {}
    buffers: dict[str, V2TrajectoryBuffer] = {}
    orphan_failures: list[ImportFailure] = []
    trajectory_order = 0

    for line_no, raw_record in records[1:]:
        try:
            record = get_object(raw_record, "record")
            rec_type = get_string(record.get("type"), "record.type")
        except (ValueError, TypeError, OverflowError) as exc:
            orphan_failures.append(
                make_import_failure(
                    failure_line(line_no),
                    annotate_error(
                        line_no, sanitize_error("Invalid ATIF v2.0 record", exc)
                    ),
                )
            )
            continue

        if rec_type not in _KNOWN_RECORD_TYPES:
            # Universal Reader Requirement #4: skip unknown record types.
            continue
        if rec_type == "meta":
            yield make_import_failure(
                failure_line(line_no),
                annotate_error(
                    line_no,
                    "Invalid ATIF v2.0 document: duplicate meta record after line 1",
                ),
            )
            return
        if rec_type == "event":
            yield make_import_failure(
                failure_line(line_no),
                annotate_error(
                    line_no,
                    "Invalid ATIF v2.0 document: event records are not allowed in "
                    "'trajectories' documents",
                ),
            )
            return

        if rec_type == "session":
            try:
                session_id = get_string(record.get("session_id"), "session_id")
                if session_id in sessions:
                    raise ValueError(f"duplicate session record for '{session_id}'")
                if session_id in seen_session_ids_in_trajectories:
                    raise ValueError(
                        f"session record for '{session_id}' must precede "
                        "its trajectories"
                    )
                sessions[session_id] = validate_session_payload(record.get("session"))
            except (ValueError, TypeError, OverflowError) as exc:
                orphan_failures.append(
                    make_import_failure(
                        failure_line(line_no),
                        annotate_error(
                            line_no,
                            sanitize_error("Invalid ATIF v2.0 session record", exc),
                        ),
                    )
                )
            continue

        if rec_type == "extension":
            try:
                ext = get_object(record.get("extension"), "extension")
                get_string(ext.get("namespace"), "extension.namespace")
                get_object(ext.get("data"), "extension.data")
                ext_traj_id = record.get("trajectory_id")
                ext_sess_id = record.get("session_id")
                if ext_traj_id is not None:
                    ext_traj_id = get_string(ext_traj_id, "extension.trajectory_id")
                    trajectory_extensions.setdefault(ext_traj_id, []).append(ext)
                elif ext_sess_id is not None:
                    ext_sess_id = get_string(ext_sess_id, "extension.session_id")
                    session_extensions.setdefault(ext_sess_id, []).append(ext)
                else:
                    document_extensions.append(ext)
            except (ValueError, TypeError, OverflowError) as exc:
                orphan_failures.append(
                    make_import_failure(
                        failure_line(line_no),
                        annotate_error(
                            line_no,
                            sanitize_error("Invalid ATIF v2.0 extension record", exc),
                        ),
                    )
                )
            continue

        if rec_type == "trajectory":
            traj_id_raw = record.get("trajectory_id")
            if not isinstance(traj_id_raw, str) or not traj_id_raw.strip():
                orphan_failures.append(
                    make_import_failure(
                        failure_line(line_no),
                        annotate_error(
                            line_no,
                            "Invalid ATIF v2.0 trajectory: trajectory_id must be "
                            "a nonempty string",
                        ),
                    )
                )
                continue
            traj_id = traj_id_raw
            if traj_id in buffers:
                if buffers[traj_id].error is None:
                    buffers[traj_id].error = (
                        line_no,
                        f"duplicate trajectory record for '{traj_id}'",
                    )
                continue
            sess_id_raw = record.get("session_id")
            raw_traj = record.get("trajectory")
            raw_parent_ref = (
                {
                    key: raw_traj[key]
                    for key in ("parent_trajectory_id", "parent_reason")
                    if key in raw_traj
                }
                if isinstance(raw_traj, dict)
                else {}
            )
            try:
                if traj_id in premature_steps:
                    first_step_line, count = premature_steps.pop(traj_id)
                    if count == 1:
                        raise ValueError(
                            f"step record on line {first_step_line} "
                            f"preceded trajectory '{traj_id}'"
                        )
                    raise ValueError(
                        f"{count} step records starting on line {first_step_line} "
                        f"preceded trajectory '{traj_id}'"
                    )
                sess_id = (
                    get_string(sess_id_raw, "session_id")
                    if sess_id_raw is not None
                    else None
                )
                if sess_id is not None:
                    seen_session_ids_in_trajectories.add(sess_id)
                trajectory = validate_trajectory_payload(raw_traj)
                if trajectory.get("parent_trajectory_id") == traj_id:
                    raise ValueError(
                        "trajectory parent_trajectory_id cannot reference itself"
                    )
                buffers[traj_id] = V2TrajectoryBuffer(
                    trajectory_id=traj_id,
                    line=line_no,
                    session_id=sess_id,
                    trajectory=trajectory,
                    order=trajectory_order,
                )
                trajectory_order += 1
            except (ValueError, TypeError, OverflowError) as exc:
                # Retain parent_trajectory_id / parent_reason on tainted buffers
                # so an invalid in-file subagent still taints its enclosing parent.
                tainted_traj: dict[str, Any] = {}
                if (
                    isinstance(raw_parent_ref.get("parent_trajectory_id"), str)
                    and raw_parent_ref["parent_trajectory_id"].strip()
                    and raw_parent_ref.get("parent_reason") == "subagent"
                ):
                    tainted_traj = {
                        "parent_trajectory_id": raw_parent_ref["parent_trajectory_id"],
                        "parent_reason": "subagent",
                    }
                buffers[traj_id] = V2TrajectoryBuffer(
                    trajectory_id=traj_id,
                    line=line_no,
                    session_id=sess_id_raw if isinstance(sess_id_raw, str) else None,
                    trajectory=tainted_traj,
                    order=trajectory_order,
                    error=(line_no, str(exc)),
                )
                trajectory_order += 1
            continue

        if rec_type == "step":
            traj_id_raw = record.get("trajectory_id")
            if not isinstance(traj_id_raw, str) or not traj_id_raw.strip():
                orphan_failures.append(
                    make_import_failure(
                        failure_line(line_no),
                        annotate_error(
                            line_no,
                            "Invalid ATIF v2.0 step: trajectory_id must be "
                            "a nonempty string",
                        ),
                    )
                )
                continue
            buf = buffers.get(traj_id_raw)
            if buf is None:
                if traj_id_raw in premature_steps:
                    first_step_line, count = premature_steps[traj_id_raw]
                    premature_steps[traj_id_raw] = (first_step_line, count + 1)
                else:
                    premature_steps[traj_id_raw] = (line_no, 1)
                continue
            if buf.error is not None:
                continue
            try:
                step_sess_raw = record.get("session_id")
                if step_sess_raw is not None:
                    step_sess = get_string(step_sess_raw, "step.session_id")
                    if step_sess != buf.session_id:
                        raise ValueError(
                            "step session_id must match parent trajectory session_id"
                        )
                step = validate_step(record.get("step"), buf.seen_action_ids)
                buf.steps.append((line_no, step))
            except (ValueError, TypeError, OverflowError) as exc:
                buf.error = (line_no, str(exc))

    for orphan_traj_id, (first_step_line, count) in premature_steps.items():
        if count == 1:
            msg = (
                f"Invalid ATIF v2.0 step: trajectory '{orphan_traj_id}' "
                "must appear before its steps"
            )
        else:
            msg = (
                f"Invalid ATIF v2.0 step: {count} step records starting on line "
                f"{first_step_line} reference undeclared trajectory '{orphan_traj_id}'"
            )
        orphan_failures.append(
            make_import_failure(
                failure_line(first_step_line),
                annotate_error(first_step_line, msg),
                external_id=failure_ext_id(orphan_traj_id),
            )
        )

    for ext_traj_id, exts in trajectory_extensions.items():
        if ext_traj_id in buffers:
            buffers[ext_traj_id].extensions.extend(exts)
        else:
            document_extensions.extend(
                {"trajectory_id": ext_traj_id, **ext} for ext in exts
            )

    _finalize_lineage(buffers)
    top_level, children_by_parent = _partition_subagents(buffers)

    yield from orphan_failures

    emitted = 0
    top_level_ids = {buf.trajectory_id for buf in top_level}
    for buf in buffers.values():
        if buf.error is not None:
            err_line, err_msg = buf.error
            yield make_import_failure(
                failure_line(err_line),
                annotate_error(
                    err_line,
                    sanitize_error("Invalid ATIF v2.0 trajectory", ValueError(err_msg)),
                ),
                external_id=failure_ext_id(buf.trajectory_id),
            )
            emitted += 1
            continue
        if buf.trajectory_id not in top_level_ids:
            continue
        external_id: str | None = None
        try:
            session = build_v2_session(
                buf,
                meta=meta,
                sessions=sessions,
                session_extensions=session_extensions,
                document_extensions=document_extensions,
                children_by_parent=children_by_parent,
                source_id=source_id,
                harbor=harbor,
                namespace=namespace,
            )
            external_id = session.external_id
            validate_session_export(session)
            yield session
            emitted += 1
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
                failure_line(buf.line),
                annotate_error(
                    buf.line, sanitize_error("Invalid ATIF v2.0 trajectory", exc)
                ),
                external_id=external_id or failure_ext_id(buf.trajectory_id),
            )
            emitted += 1

    if emitted == 0 and not orphan_failures:
        yield make_import_failure(
            failure_line(first_line),
            "Invalid ATIF v2.0 document: document contains no trajectories",
        )


def parse_v2_ndjson(
    text: str, *, namespace: str | None = None
) -> Iterator[ImportedSession | ImportFailure]:
    """Decode and parse a standalone ATIF v2.0 NDJSON text payload."""
    raw_lines = split_ndjson_lines(text)
    records: list[tuple[int, Any]] = []
    for line_no, raw_line in enumerate(raw_lines, 1):
        if not raw_line.strip():
            yield make_import_failure(
                line_no, "Invalid ATIF v2.0 NDJSON: empty line in stream"
            )
            return
        try:
            parsed = load_json_strict(raw_line)
        except (ValueError, TypeError, RecursionError, OverflowError) as exc:
            prefix = (
                "Invalid ATIF v2.0 header"
                if line_no == 1
                else "Invalid ATIF v2.0 JSON line"
            )
            yield make_import_failure(line_no, sanitize_error(prefix, exc))
            return
        records.append((line_no, parsed))

    yield from parse_v2_records(records, namespace=namespace)
