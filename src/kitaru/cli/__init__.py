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
"""Lazy entry point for the optional Kitaru command-line interface."""

import json
import os
import re
import sys
from collections.abc import Sequence
from pathlib import Path

_EXTRA_MODULES = {"cyclopts", "rich", "yaml", "packaging"}
_EXTRA_HINT = "Install the Kitaru CLI with `pip install 'kitaru[cli]'`."
_FAST_PATH_UNSAFE_TEXT = re.compile(r"(?i)bearer\s+|KITKEY_|ZENPROKEY_|[\x00-\x1f\x7f]")


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI without importing optional dependencies eagerly.

    Args:
        argv: Arguments to parse. Defaults to ``sys.argv[1:]``.

    Returns:
        Process exit code.
    """
    tokens = list(sys.argv[1:] if argv is None else argv)
    fast_exit = _try_fast_path(tokens)
    if fast_exit is not None:
        return fast_exit
    try:
        from kitaru.cli.app import main as run
    except ModuleNotFoundError as error:
        if error.name not in _EXTRA_MODULES:
            raise
        print(_EXTRA_HINT, file=sys.stderr)
        return 2
    return run(tokens)


def _try_fast_path(tokens: Sequence[str]) -> int | None:
    """Handle lightweight offline commands without importing the full CLI."""
    if tokens == ["--version"]:
        try:
            sys.stdout.write(f"{_get_package_version()}\n")
            sys.stdout.flush()
        except BrokenPipeError:
            return 0
        return 0
    parsed = _parse_fast_command(tokens)
    if parsed is None:
        return None
    command, output_mode, machine = parsed
    is_tty = sys.stdout.isatty()
    resolved_mode = (
        ("text" if is_tty else "json") if output_mode == "auto" else output_mode
    )
    if resolved_mode == "text" and is_tty and not machine:
        return None
    if command == "version":
        package_version = _get_package_version()
        if resolved_mode == "json":
            return _write_fast_json("version", {"version": package_version})
        return _write_fast_text(f"version: {package_version}\n")
    config_path = _get_config_path()
    path_text = str(config_path)
    if _FAST_PATH_UNSAFE_TEXT.search(path_text) is not None or not path_text.isascii():
        return None
    exists = config_path.exists()
    if resolved_mode == "json":
        return _write_fast_json("config.path", {"path": path_text, "exists": exists})
    exists_text = "true" if exists else "false"
    return _write_fast_text(f"path: {path_text}\nexists: {exists_text}\n")


def _parse_fast_command(
    tokens: Sequence[str],
) -> tuple[str, str, bool] | None:
    """Match ``version`` or ``config path`` with at most one output and machine flag."""
    if "KITARU_MACHINE_MODE" in os.environ or "KITARU_NON_INTERACTIVE" in os.environ:
        return None
    output_mode: str | None = None
    machine: bool | None = None
    positionals: list[str] = []
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token in {"--output", "-o"}:
            if output_mode is not None or index + 1 >= len(tokens):
                return None
            value = tokens[index + 1]
            if value not in {"auto", "text", "json"}:
                return None
            output_mode = value
            index += 2
            continue
        if token.startswith(("--output=", "-o=")):
            if output_mode is not None:
                return None
            value = token.partition("=")[2]
            if value not in {"auto", "text", "json"}:
                return None
            output_mode = value
            index += 1
            continue
        if token in {"--machine", "--no-machine"}:
            if machine is not None:
                return None
            machine = token == "--machine"
            index += 1
            continue
        if token.startswith("-"):
            return None
        positionals.append(token)
        index += 1
    resolved_output = "auto" if output_mode is None else output_mode
    resolved_machine = False if machine is None else machine
    if positionals == ["version"]:
        return ("version", resolved_output, resolved_machine)
    if positionals == ["config", "path"]:
        return ("config.path", resolved_output, resolved_machine)
    return None


def _get_package_version() -> str:
    """Return the installed Kitaru distribution version."""
    from importlib.metadata import PackageNotFoundError
    from importlib.metadata import version as get_distribution_version

    try:
        return get_distribution_version("kitaru")
    except PackageNotFoundError:
        return "unknown"


def _get_config_path() -> Path:
    """Return the global CLI config path using only the standard library."""
    override = os.environ.get("KITARU_CONFIG_DIR")
    if override:
        directory = Path(override)
    else:
        base = os.environ.get("XDG_CONFIG_HOME")
        root = Path(base) if base else Path.home() / ".config"
        directory = root / "kitaru"
    return directory / "config.json"


def _write_fast_json(command: str, item: dict[str, object]) -> int:
    """Write one compact version-1 CLI JSON envelope to stdout."""
    payload = {
        "schema_version": "1",
        "command": command,
        "ok": True,
        "warnings": [],
        "links": {},
        "next_actions": [],
        "item": item,
    }
    try:
        sys.stdout.write(json.dumps(payload, separators=(",", ":")))
        sys.stdout.write("\n")
        sys.stdout.flush()
    except BrokenPipeError:
        return 0
    return 0


def _write_fast_text(text: str) -> int:
    """Write plain text output to stdout."""
    try:
        sys.stdout.write(text)
        sys.stdout.flush()
    except BrokenPipeError:
        return 0
    return 0
