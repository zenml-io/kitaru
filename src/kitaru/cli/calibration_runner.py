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
"""Child process that runs a local evaluator over stored sessions."""

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from kitaru.cli.plugin_test_runner import BoundedText
from kitaru.task.evaluator import EvaluationError, SessionView, call_evaluator
from kitaru.task.plugins import load_plugin_entrypoint


async def _score_sessions(
    evaluator: Any, views: list[SessionView], params: dict[str, Any]
) -> dict[str, Any]:
    """Score each session, keeping a per-session error instead of stopping.

    Args:
        evaluator: Evaluator callable.
        views: Sessions to score.
        params: Parameters passed to the evaluator.

    Returns:
        Results or an error message per session id.
    """
    scored: dict[str, Any] = {}
    for view in views:
        try:
            results = await call_evaluator("local", evaluator, view, params)
        except EvaluationError as error:
            scored[str(view.session.id)] = {"error": str(error)}
            continue
        scored[str(view.session.id)] = {
            "results": [result.model_dump(mode="json") for result in results]
        }
    return scored


def main(argv: Sequence[str] | None = None) -> int:
    """Load an evaluator and score every session in a sessions file.

    Args:
        argv: Command-line arguments, None reads ``sys.argv``.

    Returns:
        Process exit code.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("entrypoint")
    parser.add_argument("--sessions", type=Path, required=True)
    parser.add_argument("--params", default="{}")
    parser.add_argument("--result", type=Path, required=True)
    args = parser.parse_args(argv)

    views = [
        SessionView.model_validate(item)
        for item in json.loads(args.sessions.read_text(encoding="utf-8"))
    ]
    plugin_stdout = BoundedText()
    plugin_stderr = BoundedText()
    with (
        contextlib.redirect_stdout(plugin_stdout),
        contextlib.redirect_stderr(plugin_stderr),
    ):
        evaluator = load_plugin_entrypoint(args.path, args.entrypoint, "Evaluator")
        scored = asyncio.run(_score_sessions(evaluator, views, json.loads(args.params)))
    result = {
        "sessions": scored,
        "stdout": plugin_stdout.get_value(),
        "stderr": plugin_stderr.get_value(),
    }
    args.result.write_text(json.dumps(result, separators=(",", ":")), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
