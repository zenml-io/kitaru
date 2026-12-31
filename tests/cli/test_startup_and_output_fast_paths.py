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
"""Tests for CLI startup fast paths and terminal rendering optimizations."""

import builtins
import io
import unicodedata
from pathlib import Path
from typing import Any

import pytest
from tests.cli.output_rendering import render_text

import kitaru.cli
from kitaru.cli import app as app_module
from kitaru.cli.output import CommandResult, _escape_terminal_controls


class _TTYStringIO(io.StringIO):
    """In-memory stream that presents itself as an interactive terminal."""

    def isatty(self) -> bool:
        """Report terminal output so auto mode selects human text."""
        return True


def test_escape_terminal_controls_matches_unicode_category_reference() -> None:
    """Optimized control escaping matches per-character Unicode category escaping."""
    samples = [
        "".join(chr(code) for code in range(128)),
        "plain ASCII\twith\nnewlines",
        "session 001 · Returns ticket · completed → done… 🚀",
        "bidi \u202e hidden \u200b next-line \u0085 csi \u009b \x1b[31mred\x1b[0m \x7f",
        "tag \U000e0001 end",
    ]
    for sample in samples:
        expected = "".join(
            ch
            if ch in {"\n", "\t"} or not unicodedata.category(ch).startswith("C")
            else f"\\u{ord(ch):04x}"
            for ch in sample
        )
        assert _escape_terminal_controls(sample) == expected


def test_rich_prerendered_text_escapes_controls_redacts_and_keeps_footer() -> None:
    """Pre-rendered TTY text writes directly while preserving redaction and escaping."""
    lines = [
        "session 001 · Returns ticket · completed",
        "    out: Bearer top-secret-token \x1b[31minjected\x1b[0m [bold]literal[/bold]",
        *(f"[{index}] llm_call chat · completed" for index in range(200)),
    ]
    stdout, stderr = render_text(
        "session.read",
        CommandResult(
            text="\n".join(lines),
            next_actions=["kitaru session read ID --full"],
        ),
        rich=True,
        strip_ansi=False,
    )
    assert stderr == ""
    assert "top-secret-token" not in stdout
    assert "Bearer ***" in stdout
    assert "\x1b[31m" not in stdout
    assert "\\u001b[31minjected\\u001b[0m" in stdout
    assert "[bold]literal[/bold]" in stdout
    assert "[199] llm_call chat · completed" in stdout
    assert "Next:" in stdout
    assert "kitaru session read ID --full" in stdout


def test_rich_detail_renders_multiline_json_literally() -> None:
    """Multiline detail JSON cells preserve every line and literal markup."""
    stdout, _ = render_text(
        "session.get",
        CommandResult(
            item={
                "id": "019f0000-1111-7222-8333-444444444444",
                "status": "completed",
                "inputs": {
                    "messages": [
                        {"role": "user", "content": "[bold]keep literal[/bold]"},
                        {"role": "assistant", "content": "line 1\nline 2"},
                    ]
                },
            }
        ),
        rich=True,
    )
    assert "[bold]keep literal[/bold]" in stdout
    assert '"role": "assistant"' in stdout


@pytest.mark.parametrize(
    "argv",
    [
        ["--version"],
        ["version"],
        ["version", "--output", "json"],
        ["version", "--output=text"],
        ["config", "path"],
        ["config", "path", "--output", "json"],
        ["config", "path", "--output", "text"],
    ],
)
def test_lazy_entry_point_fast_paths_match_full_cli_without_importing_app(
    argv: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fast-path commands skip kitaru.cli.app and emit identical output."""
    monkeypatch.setenv("KITARU_CONFIG_DIR", str(tmp_path / "cfg"))
    monkeypatch.delenv("KITARU_MACHINE_MODE", raising=False)

    assert app_module.main(argv) == 0
    expected = capsys.readouterr()

    real_import = builtins.__import__

    def forbid_app_import(
        name: str,
        globals: Any = None,
        locals: Any = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> Any:
        if name == "kitaru.cli.app":
            raise AssertionError("fast path imported kitaru.cli.app")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", forbid_app_import)
    assert kitaru.cli.main(argv) == 0
    actual = capsys.readouterr()

    assert actual.out == expected.out
    assert actual.err == expected.err


@pytest.mark.parametrize(
    "argv",
    [
        ["version", "--output", "jsonl"],
        ["version", "-o", "text", "--output", "json"],
        ["version", "--machine", "--machine"],
        ["version", "--machine", "--no-machine"],
        ["version", "--request-timeout", "nan"],
        ["config", "path", "--extra"],
    ],
)
def test_lazy_entry_point_falls_through_for_non_fast_path_flags(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Unsupported, repeated, or conflicting flags fall through to Cyclopts."""
    assert kitaru.cli.main(argv) == 2
    assert capsys.readouterr().err


@pytest.mark.parametrize(
    ("env_name", "env_value", "argv"),
    [
        ("KITARU_NON_INTERACTIVE", "bogus", ["version"]),
        ("KITARU_MACHINE_MODE", "", ["config", "path"]),
    ],
)
def test_lazy_entry_point_falls_through_for_invalid_or_empty_env_vars(
    env_name: str,
    env_value: str,
    argv: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Presence of boolean CLI env vars falls through so Cyclopts validates them."""
    monkeypatch.setenv(env_name, env_value)
    assert kitaru.cli.main(argv) == 2
    assert capsys.readouterr().err


@pytest.mark.parametrize("use_xdg", [True, False])
def test_config_path_fast_path_matches_full_cli_xdg_and_home_defaults(
    use_xdg: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Config path fast path matches full CLI under XDG_CONFIG_HOME and home default."""
    monkeypatch.delenv("KITARU_CONFIG_DIR", raising=False)
    monkeypatch.delenv("KITARU_MACHINE_MODE", raising=False)
    monkeypatch.delenv("KITARU_NON_INTERACTIVE", raising=False)
    if use_xdg:
        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    else:
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        monkeypatch.setenv("HOME", str(tmp_path / "home"))

    argv = ["config", "path", "--output", "json"]
    assert app_module.main(argv) == 0
    expected = capsys.readouterr()

    assert kitaru.cli.main(argv) == 0
    actual = capsys.readouterr()
    assert actual.out == expected.out
    assert actual.err == expected.err


def test_lazy_entry_point_falls_through_for_tty_rich_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Interactive rich TTY mode falls through so table formatting stays identical."""
    called: list[list[str]] = []

    def fake_app_main(argv: Any = None) -> int:
        called.append(list(argv))
        return 0

    monkeypatch.setattr(app_module, "main", fake_app_main)
    monkeypatch.setattr(kitaru.cli.sys, "stdout", _TTYStringIO())
    monkeypatch.delenv("KITARU_MACHINE_MODE", raising=False)

    assert kitaru.cli.main(["version"]) == 0
    assert called == [["version"]]


def test_lazy_entry_point_falls_through_when_config_path_contains_secret_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Config paths with secret markers fall through to full redaction."""
    monkeypatch.setenv("KITARU_CONFIG_DIR", str(tmp_path / "KITKEY_secret"))
    monkeypatch.delenv("KITARU_MACHINE_MODE", raising=False)

    assert kitaru.cli.main(["config", "path", "--output", "json"]) == 0
    captured = capsys.readouterr()
    assert "KITKEY_secret" not in captured.out
    assert "KITKEY_***" in captured.out
