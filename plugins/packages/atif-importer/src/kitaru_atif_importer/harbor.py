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
"""Collect local Harbor trajectories and selected trial results for import."""

import argparse
import errno
import json
import os
import stat
import sys
from pathlib import Path
from typing import Any, NoReturn

from ._common import get_list, load_json_strict, split_ndjson_lines

MAX_BYTES = 90 * 1024 * 1024
MAX_RECORDS = 10_000
_RESULT_FIELDS = (
    "id",
    "task_name",
    "trial_name",
    "task_checksum",
    "source",
    "agent_info",
    "verifier_result",
    "exception_info",
    "started_at",
    "finished_at",
    "agent_execution",
)


def _raise_walk_error(exc: OSError) -> NoReturn:
    """Abort collection when any Harbor directory cannot be scanned."""
    raise ValueError(f"Cannot scan Harbor directory: {exc}") from exc


def _select_agent_trajectory_files(parent: Path, files: list[str]) -> list[Path]:
    """Select ATIF v2.0 (.atif.jsonl) or v1.x (trajectory.json) in an agent dir."""
    v2_files = sorted(name for name in files if name.endswith(".atif.jsonl"))
    if v2_files:
        return [parent / name for name in v2_files]
    if "trajectory.json" in files:
        return [parent / "trajectory.json"]
    event_files = sorted(name for name in files if name.endswith(".atif-e.jsonl"))
    if event_files:
        raise ValueError(
            f"Unconsolidated ATIF v2.0 event stream found in {parent}: "
            f"{', '.join(event_files)}; consolidate to .atif.jsonl first "
            "(for example with `atif consolidate`)"
        )
    archive_files = sorted(name for name in files if name.endswith(".atif.tar.zst"))
    if archive_files:
        raise ValueError(
            f"Portable ATIF archive found in {parent}: "
            f"{', '.join(archive_files)}; extract the consolidated .atif.jsonl "
            "file first"
        )
    return []


def collect_trajectories(
    directory: Path, *, max_bytes: int = MAX_BYTES
) -> dict[str, Any]:
    """Collect a job or trial directory without following external references.

    Supports both ATIF v2.0 consolidated files (``agent/*.atif.jsonl``) and
    legacy ATIF v1.x files (``agent/trajectory.json``). When both exist in the
    same ``agent/`` directory, the v2.0 ``.atif.jsonl`` files are preferred so
    trials are not bundled twice. Directories containing only unconsolidated
    ``.atif-e.jsonl`` event streams fail with a consolidation error.

    Configurations and agent-result metadata are excluded from Harbor results
    because they can contain credentials. Trajectory content is preserved
    unchanged. Each multi-step trajectory retains its step outcome and
    enclosing trial ID.

    Args:
        directory: Local Harbor job, trial, or collection of jobs.
        max_bytes: Maximum combined source-file and serialized-bundle bytes.

    Returns:
        An envelope accepted by the ATIF parser.

    Raises:
        ValueError: No trajectories, unreadable directories, unconsolidated
            event streams, invalid files, non-regular files, symlinks, or
            excessive size/record count.
    """
    root = directory.resolve()
    if not root.is_dir():
        raise ValueError("Harbor input must be a directory")
    paths: list[Path] = []
    for parent, directories, files in os.walk(
        root, followlinks=False, onerror=_raise_walk_error
    ):
        directories[:] = sorted(
            name for name in directories if not (Path(parent) / name).is_symlink()
        )
        parent_path = Path(parent)
        if parent_path.name == "agent":
            selected = _select_agent_trajectory_files(parent_path, files)
            paths.extend(selected)
            if len(paths) > MAX_RECORDS:
                raise ValueError(f"Harbor record limit exceeded ({MAX_RECORDS})")
    if not paths:
        raise ValueError("No agent/*.atif.jsonl or agent/trajectory.json files found")

    remaining = max_bytes
    open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    if hasattr(os, "O_NONBLOCK"):
        open_flags |= os.O_NONBLOCK

    def read_bytes_bounded(path: Path) -> bytes:
        nonlocal remaining
        if path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ValueError(f"Refusing symlink or external file: {path.name}")
        try:
            fd = os.open(path, open_flags)
        except OSError as exc:
            if exc.errno in {errno.ELOOP, errno.EMLINK}:
                raise ValueError(
                    f"Refusing symlink or external file: {path.name}"
                ) from exc
            raise ValueError(f"Cannot read {path.name}: {exc}") from exc
        try:
            mode = os.fstat(fd).st_mode
            if not stat.S_ISREG(mode):
                raise ValueError(f"Refusing non-regular file: {path.name}")
            stream = os.fdopen(fd, "rb")
            fd = -1
            with stream:
                content = stream.read(remaining + 1)
        finally:
            if fd >= 0:
                os.close(fd)
        remaining -= len(content)
        if remaining < 0:
            raise ValueError(f"Harbor source size limit exceeded ({max_bytes} bytes)")
        return content

    def read_object(path: Path) -> dict[str, Any]:
        content = read_bytes_bounded(path)
        try:
            value = load_json_strict(content.decode("utf-8"))
        except (ValueError, UnicodeDecodeError, RecursionError) as exc:
            raise ValueError(f"Invalid JSON in {path.relative_to(root)}") from exc
        if not isinstance(value, dict):
            raise ValueError(f"Expected JSON object in {path.relative_to(root)}")
        return value

    def read_ndjson_objects(path: Path) -> list[dict[str, Any]]:
        content = read_bytes_bounded(path)
        try:
            text = content.decode("utf-8").removeprefix("\ufeff")
        except UnicodeDecodeError as exc:
            raise ValueError(f"Invalid UTF-8 in {path.relative_to(root)}") from exc
        raw_lines = split_ndjson_lines(text)
        if not raw_lines:
            raise ValueError(f"Empty NDJSON in {path.relative_to(root)}")
        objects: list[dict[str, Any]] = []
        for line_no, raw_line in enumerate(raw_lines, 1):
            if not raw_line.strip():
                raise ValueError(
                    f"Empty NDJSON line {line_no} in {path.relative_to(root)}"
                )
            try:
                value = load_json_strict(raw_line)
            except (ValueError, RecursionError) as exc:
                raise ValueError(
                    f"Invalid JSON on line {line_no} in {path.relative_to(root)}"
                ) from exc
            if not isinstance(value, dict):
                raise ValueError(
                    f"Expected JSON object on line {line_no} in "
                    f"{path.relative_to(root)}"
                )
            objects.append(value)
        return objects

    records: list[dict[str, Any]] = []
    results: dict[Path, dict[str, Any]] = {}
    total_trajectories = 0
    serialized_bytes = len(b'{"trajectories":[]}')
    for path in sorted(paths):
        is_v2_ndjson = path.name.endswith(".atif.jsonl")
        if is_v2_ndjson:
            ndjson_records = read_ndjson_objects(path)
            traj_count = sum(
                1 for item in ndjson_records if item.get("type") == "trajectory"
            )
            total_trajectories += max(1, traj_count)
            payload_data: dict[str, Any] = {"records": ndjson_records}
        else:
            total_trajectories += 1
            payload_data = {"trajectory": read_object(path)}
        if total_trajectories > MAX_RECORDS:
            raise ValueError(f"Harbor record limit exceeded ({MAX_RECORDS})")

        trial = path.parent.parent
        step_name: str | None = None
        if trial.parent.name == "steps" and trial.parent.parent.is_relative_to(root):
            step_name = trial.name
            trial = trial.parent.parent
        raw_result: dict[str, Any] = {}
        if trial.is_relative_to(root):
            result_path = trial / "result.json"
            if result_path not in results:
                results[result_path] = (
                    read_object(result_path) if result_path.exists() else {}
                )
            raw_result = results[result_path]
        result = {key: raw_result[key] for key in _RESULT_FIELDS if key in raw_result}
        if step_name is not None:
            raw_step_results = raw_result.get("step_results")
            step_results = (
                get_list(raw_step_results, "result.step_results")
                if raw_step_results is not None
                else []
            )
            matches = [
                step
                for step in step_results
                if isinstance(step, dict) and step.get("step_name") == step_name
            ]
            if len(matches) > 1:
                raise ValueError(f"Duplicate Harbor step result: {step_name}")
            result["step_name"] = step_name
            # Trial-level failure/timing must not be attributed to every step.
            for key in ("exception_info", "verifier_result", "agent_execution"):
                result.pop(key, None)
                if matches and key in matches[0]:
                    result[key] = matches[0][key]
            result.pop("started_at", None)
            result.pop("finished_at", None)
        trial_id = raw_result.get("id")
        source_id = (
            f"{trial_id}/{path.relative_to(trial).as_posix()}"
            if isinstance(trial_id, str) and trial_id and trial.is_relative_to(root)
            else path.relative_to(root).as_posix()
        )
        entry = {
            **payload_data,
            "harbor_result": result,
            "source_id": source_id,
        }
        entry_bytes = len(
            json.dumps(entry, ensure_ascii=True, allow_nan=False).encode("ascii")
        )
        serialized_bytes += entry_bytes + (1 if records else 0)
        if serialized_bytes > max_bytes:
            raise ValueError(
                "Serialized bundle exceeds size limit; select fewer trials"
            )
        records.append(entry)
    return {"trajectories": records}


def main(argv: list[str] | None = None) -> int:
    """Write a Harbor import envelope to a new local file."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        envelope = collect_trajectories(args.directory)
        content = json.dumps(envelope, ensure_ascii=True, allow_nan=False).encode()
        if len(content) > MAX_BYTES:
            raise ValueError(
                "Serialized bundle exceeds size limit; select fewer trials"
            )
        # Exclusive creation protects previous bundles from accidental replacement.
        descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(content)
        except OSError:
            # Remove only a file created by this attempt so a retry can succeed.
            args.output.unlink(missing_ok=True)
            raise
    except (OSError, ValueError) as exc:
        print(f"Cannot prepare Harbor import: {exc}", file=sys.stderr)
        return 1
    print(f"Prepared {len(envelope['trajectories'])} trajectories in {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
