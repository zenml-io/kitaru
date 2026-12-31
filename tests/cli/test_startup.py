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
"""Cold CLI dispatch, before any command decorators have run."""

import json
import subprocess
import sys

import pytest

import kitaru.cli


def test_missing_lazy_cli_extra_reports_install_hint(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "yaml", None)
    assert kitaru.cli.main(["agent", "register", "--help"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "kitaru[cli]" in captured.err


@pytest.mark.parametrize(
    ("args", "code", "command", "family"),
    [
        (["--server", "agent", "version"], 0, "version", None),
        (["schema"], 0, "schema", None),
        (["--machine", "schema", "job", "get"], 0, "schema", "worker"),
        (["--server=session", "agent", "get"], 2, "agent.get", "agent"),
        (
            ["--request-timeout=0", "experiment", "run", "get"],
            2,
            "experiment.run.get",
            "experiment",
        ),
    ],
)
def test_fresh_cli_loads_only_the_requested_commands(args, code, command, family):
    script = """
import json
import sys
from kitaru.cli import main

code = main(sys.argv[1:])
print(json.dumps(sorted(sys.modules)))
sys.exit(code)
"""
    result = subprocess.run(
        [sys.executable, "-c", script, "-o", "json", *args],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == code, result.stderr
    stdout, _, modules = result.stdout.rstrip().rpartition("\n")
    payload = json.loads(result.stderr if code else stdout)
    assert payload["command"] == command
    if args == ["schema"]:
        assert {"agent", "job", "version"} <= {
            item["name"] for item in payload["items"]
        }
    elif command == "schema":
        assert [item["command"] for item in payload["items"]] == ["job.get"]
    if code:
        assert payload["error"]["kind"] == "invalid_arguments"
    loaded = set(json.loads(modules))
    families = {
        name
        for name in loaded
        if name.startswith("kitaru.cli.") and name.endswith("_commands")
    }
    expected = {"kitaru.cli.root_commands"}
    if family:
        expected.add(f"kitaru.cli.{family}_commands")
    assert families == expected
    assert not any(name.startswith("kitaru.client.resources.") for name in loaded)
    if command == "version":
        assert "kitaru.client.api_client" not in loaded
        assert "httpx" not in loaded
        assert "yaml" not in loaded
