"""Verify Verifiers and PrimeRL artifacts in isolated target environments."""

import asyncio
import importlib.metadata
import importlib.util
import json
import os
import socket
import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path
from typing import Any

VERIFIERS_VERSION = "0.3.0"
PRIME_RL_VERSION = "0.8.0"
_PRIVATE_SENTINELS = (
    "HISTORICAL_ANSWER",
    "HISTORICAL_EVALUATOR_RESULT",
    "HISTORICAL_REASONING",
    "HISTORICAL_TOOL_RESULT",
)


class SmokeFailure(RuntimeError):
    """Report one failed exact-target assertion."""


def assert_distribution_source(name: str, expected: str) -> None:
    distributions = [
        distribution
        for distribution in importlib.metadata.distributions()
        if (distribution.metadata["Name"] or "").lower().replace("_", "-") == name
    ]
    if len(distributions) != 1:
        raise SmokeFailure(f"expected one installed {name} distribution")
    direct_url = distributions[0].read_text("direct_url.json")
    if direct_url is None or expected not in direct_url:
        raise SmokeFailure(f"{name} was not installed from {expected}")


def assert_exporters_absent() -> None:
    """Require target consumer environments to omit generator plugins."""
    for distribution, module in (
        ("kitaru-harbor-exporter", "kitaru_harbor_exporter"),
        ("kitaru-verifiers-exporter", "kitaru_verifiers_exporter"),
    ):
        try:
            importlib.metadata.version(distribution)
        except importlib.metadata.PackageNotFoundError:
            pass
        else:
            raise SmokeFailure(f"target environment contains {distribution}")
        if importlib.util.find_spec(module) is not None:
            raise SmokeFailure(f"target environment can import {module}")


def write_override_package(root: Path) -> None:
    module = root / "kitaru_smoke_harness"
    module.mkdir(parents=True)
    (root / "pyproject.toml").write_text(
        textwrap.dedent(
            """
            [project]
            name = "kitaru-smoke-harness"
            version = "0.1.0"
            requires-python = ">=3.12,<3.14"
            dependencies = ["verifiers==0.3.0"]

            [build-system]
            requires = ["hatchling"]
            build-backend = "hatchling.build"

            [tool.hatch.build.targets.wheel]
            packages = ["kitaru_smoke_harness"]
            """
        ).lstrip()
    )
    (module / "__init__.py").write_text(
        textwrap.dedent(
            """
            import verifiers.v1 as vf


            class SmokeHarness(vf.Harness[vf.HarnessConfig]):
                NEEDS_CONTAINER = True

                async def launch(
                    self, ctx, trace, runtime, endpoint, secret, mcp_urls, data
                ):
                    return vf.ProgramResult(exit_code=0, stdout="", stderr="")


            __all__ = ["SmokeHarness"]
            """
        ).lstrip()
    )


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _openai_stub_source(port: int) -> str:
    return textwrap.dedent(
        f"""
        import json
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                request = json.loads(self.rfile.read(length))
                if self.path.endswith("/responses"):
                    arguments = json.dumps({{
                        "action": "refund",
                        "amount": 98,
                        "reason": "Defective item",
                        "customer_reply": "Dana, your refund was issued.",
                    }})
                    payload = {{
                        "id": "resp-kitaru-smoke",
                        "object": "response",
                        "created_at": 1,
                        "status": "completed",
                        "error": None,
                        "incomplete_details": None,
                        "instructions": None,
                        "max_output_tokens": None,
                        "model": request["model"],
                        "output": [{{
                            "id": "fc-kitaru-smoke",
                            "call_id": "call-kitaru-smoke",
                            "type": "function_call",
                            "name": "final_result",
                            "arguments": arguments,
                            "status": "completed",
                        }}],
                        "parallel_tool_calls": True,
                        "previous_response_id": None,
                        "reasoning": {{"effort": None, "summary": None}},
                        "store": False,
                        "temperature": 1.0,
                        "text": {{"format": {{"type": "text"}}}},
                        "tool_choice": "auto",
                        "tools": [],
                        "top_p": 1.0,
                        "truncation": "disabled",
                        "usage": {{
                            "input_tokens": 4,
                            "output_tokens": 5,
                            "total_tokens": 9,
                            "input_tokens_details": {{"cached_tokens": 0}},
                            "output_tokens_details": {{"reasoning_tokens": 0}},
                        }},
                        "metadata": {{}},
                    }}
                else:
                    payload = {{
                        "id": "chatcmpl-kitaru-smoke",
                        "object": "chat.completion",
                        "created": 1,
                        "model": request["model"],
                        "choices": [{{
                            "index": 0,
                            "message": {{
                                "role": "assistant", "content": "The answer is 42."
                            }},
                            "finish_reason": "stop",
                        }}],
                        "usage": {{
                            "prompt_tokens": 4,
                            "completion_tokens": 5,
                            "total_tokens": 9,
                        }},
                    }}
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                return

        ThreadingHTTPServer(("127.0.0.1", {port}), Handler).serve_forever()
        """
    ).lstrip()


def _install_prime_env_import_stubs() -> None:
    import logging
    import types

    algo = types.ModuleType("prime_rl.orchestrator.algo")
    algo.__dict__["Algorithm"] = object
    algo.__dict__["build_algorithm"] = lambda *args, **kwargs: None
    sampler = types.ModuleType("prime_rl.orchestrator.sampler")
    sampler.__dict__["Sampler"] = object
    transport = types.ModuleType("prime_rl.transport")

    class TrainingSample:
        pass

    transport.__dict__["TrainingSample"] = TrainingSample
    logger = types.ModuleType("prime_rl.utils.logger")
    logger.__dict__["get_logger"] = lambda: logging.getLogger("prime-rl-smoke")
    sys.modules[algo.__name__] = algo
    sys.modules[sampler.__name__] = sampler
    sys.modules[transport.__name__] = transport
    sys.modules[logger.__name__] = logger


async def _prime_handshake(source: Any, port: int, *, model_name: str = "stub") -> None:
    import multiprocessing

    import verifiers.v1 as vf
    from verifiers.v1.serve import EnvServer

    _install_prime_env_import_stubs()
    from prime_rl.orchestrator.envs import Env as PrimeEnv

    address = f"tcp://127.0.0.1:{_free_port()}"
    process = multiprocessing.Process(
        target=EnvServer.run_server,
        kwargs={"address": address, "config": source.env, "max_concurrent": 1},
    )
    process.start()
    environment = PrimeEnv(source, address)
    try:
        await environment.start()
        if environment.tasks is None:
            raise SmokeFailure("PrimeRL did not load the generated Taskset")
        task = next(environment.tasks)
        client = vf.EvalClientConfig(
            base_url=f"http://127.0.0.1:{port}/v1", api_key_var="PRIME_API_KEY"
        )
        rollouts = await environment.run(
            client,
            model_name=model_name,
            cache_salt=None,
            task_data=task.data.model_dump(mode="json"),
        )
        if len(rollouts) != 1 or rollouts[0].reward != 1.0:
            details = [
                {
                    "errors": rollout.errors,
                    "ok": rollout.ok,
                    "rewards": rollout.rewards,
                }
                for rollout in rollouts
            ]
            raise SmokeFailure(
                f"PrimeRL environment handshake did not return reward 1: {details!r}"
            )
    finally:
        if environment._env_client is not None:
            await environment._env_client.close()
        process.terminate()
        process.join(30)
        if process.is_alive():
            process.kill()
            process.join()


def verify_verifiers(
    first: Path,
    second: Path,
    candidate_wheel: Path,
    runtime: bool,
    template: Path | None = None,
) -> None:
    from prime_rl.configs.orchestrator import OrchestratorConfig
    from pydantic import ValidationError
    from verifiers.v1.cli.resume import task_key
    from verifiers.v1.utils.loaders import (
        default_harness_id,
        load_harness,
        load_taskset,
        resolve_env_config,
    )

    if importlib.metadata.version("verifiers") != VERIFIERS_VERSION:
        raise SmokeFailure("wrong Verifiers version installed")
    if importlib.metadata.version("prime-rl") != PRIME_RL_VERSION:
        raise SmokeFailure("wrong PrimeRL version installed")
    assert_exporters_absent()
    assert_distribution_source("kitaru", candidate_wheel.name)
    assert_distribution_source("prime-rl", f"v{PRIME_RL_VERSION}.tar.gz")
    assert_distribution_source("prime-rl-configs", f"v{PRIME_RL_VERSION}.tar.gz")

    manifests = [
        json.loads((root / "kitaru-export.json").read_text())
        for root in (first, second)
    ]
    provenances = [manifest["provenance"] for manifest in manifests]
    if provenances[0]["benchmark_digest"] != provenances[1]["benchmark_digest"]:
        raise SmokeFailure("same benchmark produced different benchmark digests")
    if provenances[0]["artifact_digest"] == provenances[1]["artifact_digest"]:
        raise SmokeFailure("different agents produced the same artifact identity")

    task_bytes: list[bytes] = []
    task_keys: list[list[str]] = []
    for root, provenance in zip((first, second), provenances, strict=True):
        module = root / provenance["module_name"]
        public = (module / "tasks.jsonl").read_bytes()
        task_bytes.append(public)
        for sentinel in _PRIVATE_SENTINELS:
            if sentinel.encode() in public:
                raise SmokeFailure("private scoring evidence leaked into TaskData")
        config_data = tomllib.loads((root / "eval.toml").read_text())["env"]
        config = resolve_env_config(config_data)
        taskset = load_taskset(config.taskset)
        harness = load_harness(config.agent.harness)
        tasks = list(taskset.load())
        if len(tasks) != 2 or type(harness).__name__ != "KitaruHarness":
            raise SmokeFailure("explicit default composition did not load")
        task_keys.append(
            [task_key(task.data.model_dump(mode="json")) for task in tasks]
        )
        if default_harness_id(provenance["plugin_id"]) != provenance["plugin_id"]:
            raise SmokeFailure("omitted-Harness discovery did not select the bundle")

        omitted = json.loads(json.dumps(config_data))
        del omitted["agent"]["harness"]
        discovered = resolve_env_config(omitted)
        discovered_harness = discovered.agent_harnesses()["agent"]
        if discovered_harness.id != provenance["plugin_id"]:
            raise SmokeFailure(
                "official config parser did not discover bundled Harness"
            )

        override = json.loads(json.dumps(config_data))
        override["agent"]["harness"] = {"id": "kitaru_smoke_harness"}
        overridden = resolve_env_config(override)
        if type(load_harness(overridden.agent.harness)).__name__ != "SmokeHarness":
            raise SmokeFailure("native Harness override did not resolve")
        unknown = json.loads(json.dumps(config_data))
        unknown["agent"]["harness"] = {"id": "kitaru_missing_harness"}
        try:
            resolve_env_config(unknown)
        except (ModuleNotFoundError, ValidationError):
            pass
        else:
            raise SmokeFailure("unknown Harness silently fell back")

        training = tomllib.loads((root / "prime-rl.toml").read_text())
        prime = OrchestratorConfig.model_validate(training["orchestrator"])
        source = prime.train.source[0]
        if source.env.taskset.id != provenance["plugin_id"]:
            raise SmokeFailure("PrimeRL config selected the wrong Taskset")
        if source.env.agent.runtime.type != "docker":
            raise SmokeFailure("PrimeRL config did not preserve Docker runtime")

    if task_bytes[0] != task_bytes[1] or task_keys[0] != task_keys[1]:
        raise SmokeFailure(
            "benchmark TaskData or official task keys changed with agent"
        )

    installed_files: list[set[str]] = []
    for provenance in provenances:
        distribution = importlib.metadata.distribution(provenance["distribution_name"])
        installed_files.append(
            {
                str(path)
                for path in distribution.files or []
                if ".dist-info/" not in str(path)
            }
        )
    if installed_files[0] & installed_files[1]:
        raise SmokeFailure("side-by-side Verifiers artifacts overlap installed files")

    template_source = None
    if template is not None:
        template_manifest = json.loads((template / "kitaru-export.json").read_text())
        template_module = template / template_manifest["provenance"]["module_name"]
        template_runtime = json.loads((template_module / "runtime.json").read_text())
        if template_runtime["command_argv"] != [
            "python",
            "-m",
            "returns_agent.agent",
        ]:
            raise SmokeFailure("template export changed its canonical entrypoint")
        template_project = (template_module / "agent_source/pyproject.toml").read_text()
        if candidate_wheel.name not in template_project:
            raise SmokeFailure("template export does not pin the candidate wheel")
        template_config_data = tomllib.loads((template / "eval.toml").read_text())[
            "env"
        ]
        template_config = resolve_env_config(template_config_data)
        template_tasks = list(load_taskset(template_config.taskset).load())
        if (
            len(template_tasks) != 1
            or type(load_harness(template_config.agent.harness)).__name__
            != "KitaruHarness"
        ):
            raise SmokeFailure("template Taskset and Harness did not load")
        template_training = tomllib.loads((template / "prime-rl.toml").read_text())
        template_source = OrchestratorConfig.model_validate(
            template_training["orchestrator"]
        ).train.source[0]

    if not runtime:
        return
    port = _free_port()
    stub = subprocess.Popen(
        [sys.executable, "-c", _openai_stub_source(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    os.environ["PRIME_API_KEY"] = "provider-free-smoke"
    try:
        training = tomllib.loads((first / "prime-rl.toml").read_text())
        source = OrchestratorConfig.model_validate(
            training["orchestrator"]
        ).train.source[0]
        asyncio.run(_prime_handshake(source, port))
        if template_source is not None:
            asyncio.run(
                _prime_handshake(template_source, port, model_name="openai:stub")
            )
    finally:
        stub.terminate()
        try:
            stub.wait(10)
        except subprocess.TimeoutExpired:
            stub.kill()
            stub.wait()
