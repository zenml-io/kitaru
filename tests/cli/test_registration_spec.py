#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Evaluator spec resolution in the evaluator register command."""

import json
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from tests.cli.test_registration import EVALUATOR_SCRIPT, SPEC_RESULT, StubClient

from kitaru.api_models.v1.evaluator_spec import DeclaredEvaluatorSpec
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.cli.registration import validate_script_source


def _run_evaluator_register(
    monkeypatch: pytest.MonkeyPatch, client: StubClient, *args: str
) -> int:
    @asynccontextmanager
    async def fake_open_client():
        yield client

    monkeypatch.setattr(invocation_context, "open_asset_client", fake_open_client)
    return app_module.main(["evaluator", "register", "demo", *args, "--output", "json"])


def test_cli_evaluator_register_reads_the_script_spec_literal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A top-level SPEC literal becomes the version's spec without running code."""
    client = StubClient()
    script = tmp_path / "evaluator.py"
    script.write_text(EVALUATOR_SCRIPT + "raise SystemExit('never imported')\n")

    exit_code = _run_evaluator_register(
        monkeypatch, client, "--script", str(script), "--entrypoint", "evaluate"
    )

    assert exit_code == 0, capsys.readouterr().err
    _, request = client.evaluators.version_requests[0]
    assert request.spec == DeclaredEvaluatorSpec.model_validate(
        {"results": [SPEC_RESULT]}
    )


def test_cli_evaluator_register_prefers_the_spec_file(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """--spec overrides the script literal and accepts YAML."""
    client = StubClient()
    script = tmp_path / "evaluator.py"
    script.write_text(EVALUATOR_SCRIPT)
    spec_file = tmp_path / "spec.yaml"
    spec_file.write_text(
        "results:\n"
        "  - name: tone\n"
        "    types: [categorical]\n"
        "    labels: [polite, rude]\n"
        "    verdict: always\n"
        "    method: model\n"
        "    provider: openai\n"
        "    description: Tone of the reply.\n"
    )

    exit_code = _run_evaluator_register(
        monkeypatch,
        client,
        "--script",
        str(script),
        "--entrypoint",
        "evaluate",
        "--spec",
        str(spec_file),
    )

    assert exit_code == 0, capsys.readouterr().err
    _, request = client.evaluators.version_requests[0]
    [result] = request.spec.results
    assert (result.name, result.labels, result.provider) == (
        "tone",
        ["polite", "rude"],
        "openai",
    )


@pytest.mark.parametrize(
    ("script_text", "message"),
    [
        ("def evaluate(sessions, **params):\n    return []\n", "SPEC = {...}"),
        ("SPEC = build()\ndef evaluate(s):\n    return []\n", "literal mapping"),
        ("SPEC = ['a']\ndef evaluate(s):\n    return []\n", "must be a mapping"),
        (
            "SPEC = {'results': [{'name': 'a', 'types': ['float']}]}\n"
            "def evaluate(s):\n    return []\n",
            "Invalid evaluator spec",
        ),
        (
            "SPEC = {'results': []}\ndef evaluate(s):\n    return []\n",
            "at least 1 item",
        ),
        (
            "SPEC = {'results': [{'name': 'a', 'types': ['float'], "
            "'verdict': 'never', 'method': 'code'}]}\n"
            "def evaluate(s):\n    return []\n",
            "description",
        ),
        (
            "SPEC = {'results': [{'name': 'a', 'types': ['float'], "
            "'verdict': 'never', 'description': 'A score.'}]}\n"
            "def evaluate(s):\n    return []\n",
            "method",
        ),
    ],
)
def test_cli_evaluator_register_rejects_a_missing_or_invalid_spec_before_upload(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    script_text: str,
    message: str,
) -> None:
    """A spec problem is reported locally, before any blob or parent is created."""
    client = StubClient()
    script = tmp_path / "evaluator.py"
    script.write_text(script_text)

    exit_code = _run_evaluator_register(
        monkeypatch, client, "--script", str(script), "--entrypoint", "evaluate"
    )

    assert exit_code != 0
    payload = json.loads(capsys.readouterr().err)
    assert payload["error"]["kind"] == "invalid_arguments"
    assert message in payload["error"]["message"]
    assert client.blobs.uploads == []
    assert client.evaluators.created_requests == []


def test_cli_evaluator_register_spec_file_overrides_a_non_literal_script_spec(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A computed SPEC in the script does not block an explicit --spec file."""
    client = StubClient()
    script = tmp_path / "evaluator.py"
    script.write_text("SPEC = build_spec()\ndef evaluate(s):\n    return []\n")
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps({"results": [SPEC_RESULT]}))

    exit_code = _run_evaluator_register(
        monkeypatch,
        client,
        "--script",
        str(script),
        "--entrypoint",
        "evaluate",
        "--spec",
        str(spec_file),
    )

    assert exit_code == 0, capsys.readouterr().err
    _, request = client.evaluators.version_requests[0]
    assert request.spec == DeclaredEvaluatorSpec.model_validate(
        {"results": [SPEC_RESULT]}
    )


def test_script_source_validation_ignores_a_non_literal_spec(tmp_path: Path) -> None:
    """Importer, analyzer, and agent scripts may define any SPEC they like."""
    script = tmp_path / "importer.py"
    script.write_text("SPEC = build_spec()\ndef parse(s):\n    return []\n")

    source = validate_script_source(script, "parse")

    assert source.entrypoint == "parse"
