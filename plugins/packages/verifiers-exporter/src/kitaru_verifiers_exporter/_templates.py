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
"""Python templates emitted in a Verifiers export."""

import json

_PYTHON_RUNTIME_IMAGE = "python:3.12-slim"
_SCORING_TIMEOUT_OVERHEAD_SECONDS = 30
SCORING_TIMEOUT_SECONDS = 300
_MAX_EVALUATOR_OUTPUT_BYTES = 64 * 1024


def _quote_toml(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def render_init_module() -> str:
    return '''"""Generated Kitaru Taskset and bundled Harness plugin."""

from .plugin import KitaruHarness, KitaruTaskset

__all__ = ["KitaruHarness", "KitaruTaskset"]
'''


def render_plugin_module() -> str:
    return '''"""Native Verifiers Taskset, Task, and bundled Harness."""

import json
import os
from pathlib import Path, PurePosixPath
from typing import Any

import verifiers.v1 as vf

from .scoring import evaluate

_PACKAGE_ROOT = Path(__file__).resolve().parent
_RUNTIME_ROOT = PurePosixPath("/workspace/kitaru-agent")
_RUNTIME = json.loads((_PACKAGE_ROOT / "runtime.json").read_text())
_SCORING_REQUIREMENTS = tuple(
    json.loads((_PACKAGE_ROOT / "scoring" / "requirements.json").read_text())
)


def _missing(names: tuple[str, ...], values: dict[str, str] | None = None) -> list[str]:
    available = os.environ if values is None else values
    return sorted(name for name in names if not available.get(name))


class KitaruData(vf.TaskData):
    inputs: Any
    kitaru_session_id: str
    kitaru_content_digest: str


def _trace_for_scoring(trace: vf.Trace) -> dict[str, Any]:
    """Return the successful snapshot seen before Rollout.close finalizes ok."""
    payload = trace.model_dump(mode="json")
    if (
        payload.get("is_completed") is True
        and payload.get("ok") is False
        and payload.get("errors") == []
    ):
        payload["ok"] = True
    return payload


class KitaruTask(vf.Task[KitaruData]):
    NEEDS_CONTAINER = True

    @vf.reward(weight=1.0)
    async def kitaru_reward(self, trace: vf.Trace) -> float:
        reward, metrics = evaluate(_trace_for_scoring(trace), self.data)
        trace.record_metrics(metrics)
        return reward


class KitaruTaskset(vf.Taskset[KitaruTask, vf.TasksetConfig]):
    def load(self) -> list[KitaruTask]:
        missing = _missing(_SCORING_REQUIREMENTS)
        if missing:
            raise RuntimeError(
                "Missing required scoring environment names: "
                + ", ".join(missing)
            )
        tasks = []
        for line in (_PACKAGE_ROOT / "tasks.jsonl").read_text().splitlines():
            tasks.append(
                KitaruTask(
                    KitaruData.model_validate(json.loads(line)), self.config.task
                )
            )
        return tasks


class KitaruHarness(vf.Harness[vf.HarnessConfig]):
    APPENDS_SYSTEM_PROMPT = True
    SUPPORTS_MCP = True
    NEEDS_CONTAINER = True

    def __init__(self, config: vf.HarnessConfig) -> None:
        super().__init__(config)
        missing = _missing(
            tuple(_RUNTIME["required_environment_names"]), config.resolved_env
        )
        if missing:
            raise RuntimeError(
                "Missing required bundled Harness environment names: "
                + ", ".join(missing)
            )

    async def setup(self, runtime: vf.Runtime) -> None:
        source = _PACKAGE_ROOT / "agent_source"
        for path in sorted(item for item in source.rglob("*") if item.is_file()):
            target = (_RUNTIME_ROOT / path.relative_to(source).as_posix()).as_posix()
            await runtime.write(target, path.read_bytes())
        result = await runtime.run(
            ["python", "-m", "pip", "install", "uv==" + _RUNTIME["uv_version"]],
            {},
        )
        if result.exit_code != 0:
            raise RuntimeError("Could not install the pinned uv runtime")
        for argv in _RUNTIME["setup_argv"]:
            result = await runtime.run(argv, {})
            if result.exit_code != 0:
                raise RuntimeError(
                    "Agent dependency setup failed: "
                    + (result.stderr or result.stdout)[-2000:]
                )
        executable_paths = [
            (_RUNTIME_ROOT / path).as_posix()
            for path in _RUNTIME["executable_paths"]
        ]
        if executable_paths:
            result = await runtime.run(["chmod", "+x", *executable_paths], {})
            if result.exit_code != 0:
                raise RuntimeError("Could not restore executable agent source modes")

    async def launch(
        self,
        ctx: vf.ModelContext,
        trace: vf.Trace,
        runtime: vf.Runtime,
        endpoint: str,
        secret: str,
        mcp_urls: dict[str, str],
        data: vf.TaskData,
    ) -> vf.ProgramResult:
        if not isinstance(data, KitaruData):
            raise TypeError("KitaruHarness requires KitaruData")
        env = {
            **_RUNTIME["environment"],
            **self.config.resolved_env,
            "KITARU_EXTERNAL_EVALUATION": "1",
            "KITARU_TASK_INPUTS": json.dumps(
                data.inputs, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ),
            "KITARU_MCP_URLS": json.dumps(
                mcp_urls, sort_keys=True, separators=(",", ":")
            ),
            "OPENAI_BASE_URL": endpoint,
            "OPENAI_API_KEY": secret,
            "OPENAI_MODEL": ctx.model,
        }
        existing_path = env.get("PATH", "/usr/local/bin:/usr/bin:/bin")
        env["PATH"] = (_RUNTIME_ROOT / ".venv" / "bin").as_posix() + ":" + existing_path
        return await runtime.run_program(
            [
                "/usr/bin/env",
                "-C",
                (_RUNTIME_ROOT / _RUNTIME["working_directory"]).as_posix(),
                *_RUNTIME["command_argv"],
            ],
            env,
        )
'''


def render_scoring_module(module_name: str) -> str:
    return f'''"""Host-private Kitaru scoring adapter."""

import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from .bridge._sanitize import EphemeralSanitizer
from .bridge.evaluators import run_evaluator_process

_PACKAGE_ROOT = Path(__file__).resolve().parent
_SCORING_ROOT = _PACKAGE_ROOT / "scoring"
_MAX_RESULT_BYTES = 1024 * 1024
_TIMEOUT_SECONDS = {SCORING_TIMEOUT_SECONDS}
_MAX_OUTPUT_BYTES = {_MAX_EVALUATOR_OUTPUT_BYTES}


def _write_json(path: Path, value: Any) -> None:
    serialized = json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    path.write_text(serialized + "\\n")


def evaluate(trace: dict[str, Any], data: Any) -> tuple[float, dict[str, float]]:
    session_id = data.kitaru_session_id
    task_path = _SCORING_ROOT / "tasks" / (session_id + ".json")
    task = json.loads(task_path.read_text())
    if task["content_digest"] != data.kitaru_content_digest:
        raise RuntimeError("Kitaru task provenance does not match private scoring data")
    required_names = tuple(task["bridge_task"]["required_environment_names"])
    missing = sorted(name for name in required_names if not os.environ.get(name))
    if missing:
        raise RuntimeError(
            "Missing required scoring environment names: " + ", ".join(missing)
        )
    minimal_env = {{
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        **{{name: os.environ[name] for name in required_names}},
    }}
    secrets = [minimal_env[name] for name in required_names]
    sanitizer = EphemeralSanitizer.for_runtime(secrets)
    with tempfile.TemporaryDirectory(prefix="kitaru-verifiers-score-") as temporary:
        workdir = Path(temporary)
        private_task = workdir / "task.json"
        trace_path = workdir / "trace.json"
        _write_json(private_task, task["bridge_task"])
        _write_json(trace_path, trace)
        process = run_evaluator_process(
            [
                sys.executable,
                "-m",
                "{module_name}.bridge.runtime",
                str(private_task),
                str(trace_path),
                str(_SCORING_ROOT / "evaluators.json"),
            ],
            cwd=workdir,
            env=minimal_env,
            timeout_seconds=_TIMEOUT_SECONDS,
            max_output_bytes=_MAX_OUTPUT_BYTES,
        )
        result_path = workdir / "result.json"
        if not result_path.is_file() or result_path.stat().st_size > _MAX_RESULT_BYTES:
            raise RuntimeError("Evaluator did not produce a bounded result")
        result = json.loads(result_path.read_bytes())
    if process.return_code != 0 or result.get("ok") is not True:
        message = result.get("message")
        if not isinstance(message, str):
            captured = process.stderr or process.stdout
            message = str(sanitizer.sanitize(captured)) if captured else "no detail"
        raise RuntimeError("Evaluator failed: " + message[:65536])
    reward = result.get("reward")
    metrics = result.get("metrics")
    if isinstance(reward, bool) or not isinstance(reward, (int, float)):
        raise RuntimeError("Evaluator reward is not numeric")
    if not isinstance(metrics, dict) or any(
        isinstance(value, bool) or not isinstance(value, (int, float))
        for value in metrics.values()
    ):
        raise RuntimeError("Evaluator metrics are not numeric")
    return float(reward), {{name: float(value) for name, value in metrics.items()}}
'''


def render_eval_toml(
    plugin_id: str,
    bundled_requirements: tuple[str, ...],
    *,
    agent_timeout_seconds: float,
) -> str:
    lines = [
        "[env.taskset]",
        f"id = {_quote_toml(plugin_id)}",
        "",
        "[env.agent.harness]",
        f"id = {_quote_toml(plugin_id)}",
    ]
    if bundled_requirements:
        rendered = ", ".join(_quote_toml(name) for name in bundled_requirements)
        lines.append(f"forward_env = [{rendered}]")
    lines.extend(
        [
            "",
            "[env.agent.runtime]",
            'type = "docker"',
            f"image = {_quote_toml(_PYTHON_RUNTIME_IMAGE)}",
            "",
            "[env.agent.timeout]",
            f"rollout = {agent_timeout_seconds:g}",
            "scoring = "
            f"{SCORING_TIMEOUT_SECONDS + _SCORING_TIMEOUT_OVERHEAD_SECONDS:g}",
        ]
    )
    return "\n".join(lines) + "\n"


def render_prime_rl_toml(
    plugin_id: str,
    bundled_requirements: tuple[str, ...],
    *,
    agent_timeout_seconds: float,
) -> str:
    lines = [
        "[[orchestrator.train.source]]",
        'name = "kitaru-export"',
        "ratio = 1",
        "",
        "[orchestrator.train.source.env.taskset]",
        f"id = {_quote_toml(plugin_id)}",
        "",
        "[orchestrator.train.source.env.agent.harness]",
        f"id = {_quote_toml(plugin_id)}",
    ]
    if bundled_requirements:
        rendered = ", ".join(_quote_toml(name) for name in bundled_requirements)
        lines.append(f"forward_env = [{rendered}]")
    lines.extend(
        [
            "",
            "[orchestrator.train.source.env.agent.runtime]",
            'type = "docker"',
            f"image = {_quote_toml(_PYTHON_RUNTIME_IMAGE)}",
            "",
            "[orchestrator.train.source.env.agent.timeout]",
            f"rollout = {agent_timeout_seconds:g}",
            "scoring = "
            f"{SCORING_TIMEOUT_SECONDS + _SCORING_TIMEOUT_OVERHEAD_SECONDS:g}",
        ]
    )
    return "\n".join(lines) + "\n"
