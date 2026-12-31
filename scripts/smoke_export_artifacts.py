"""Verify generated exporters against their exact target releases."""

import argparse
import hashlib
import importlib.metadata
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import tomllib
import uuid
import zipfile
from dataclasses import replace
from datetime import UTC, datetime
from email.parser import BytesParser
from pathlib import Path
from typing import Any

if __package__:
    from scripts._smoke_export_verifiers import (
        PRIME_RL_VERSION,
        VERIFIERS_VERSION,
        SmokeFailure,
        assert_distribution_source,
        assert_exporters_absent,
        verify_verifiers,
        write_override_package,
    )
else:
    from _smoke_export_verifiers import (
        PRIME_RL_VERSION,
        VERIFIERS_VERSION,
        SmokeFailure,
        assert_distribution_source,
        assert_exporters_absent,
        verify_verifiers,
        write_override_package,
    )

HARBOR_VERSION = "0.20.0"
KITARU_TEMPLATE_COMMIT = "2e5606198d560a9d412e89de8f4629952d439602"
PRIME_RL_ARCHIVE = (
    "https://github.com/PrimeIntellect-ai/prime-rl/archive/refs/tags/"
    f"v{PRIME_RL_VERSION}.tar.gz"
)
_TIMEOUT_SECONDS = 600
_SCRUBBED_ENVIRONMENT_VARIABLES = {
    "CONDA_DEFAULT_ENV",
    "CONDA_PREFIX",
    "PIPENV_ACTIVE",
    "POETRY_ACTIVE",
    "PYTHONHOME",
    "PYTHONPATH",
    "UV_ACTIVE",
    "UV_PROJECT_ENVIRONMENT",
    "VIRTUAL_ENV",
    "VIRTUAL_ENV_PROMPT",
}


def _run(
    command: list[str | Path],
    *,
    cwd: Path,
    environment: dict[str, str],
    timeout: int = _TIMEOUT_SECONDS,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [str(part) for part in command],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )
    if result.returncode != 0:
        output = (result.stderr or result.stdout).strip()
        raise SmokeFailure(
            f"command failed ({result.returncode}): {' '.join(map(str, command))}"
            + (f"\n{output[-8000:]}" if output else "")
        )
    return result


def _isolated_environment(root: Path) -> dict[str, str]:
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("KITARU_")
        and name not in _SCRUBBED_ENVIRONMENT_VARIABLES
    }
    directories = {
        "HOME": root / "home",
        "XDG_CACHE_HOME": root / "xdg/cache",
        "XDG_CONFIG_HOME": root / "xdg/config",
        "XDG_DATA_HOME": root / "xdg/data",
        "XDG_STATE_HOME": root / "xdg/state",
    }
    for name, directory in directories.items():
        directory.mkdir(parents=True, exist_ok=True)
        environment[name] = str(directory)
    return environment


def _python(venv: Path) -> Path:
    return venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def _console(venv: Path, name: str) -> Path:
    suffix = ".exe" if os.name == "nt" else ""
    return venv / ("Scripts" if os.name == "nt" else "bin") / f"{name}{suffix}"


def _create_environment(
    uv: str, root: Path, requirements: list[str | Path]
) -> tuple[Path, dict[str, str]]:
    environment = _isolated_environment(root)
    venv = root / "venv"
    _run(
        [uv, "venv", "--python", "3.12", venv],
        cwd=root,
        environment=environment,
    )
    python = _python(venv)
    _run(
        [uv, "pip", "install", "--python", python, *requirements],
        cwd=root,
        environment=environment,
    )
    return python, environment


def _wheel_metadata(wheel: Path) -> Any:
    with zipfile.ZipFile(wheel) as archive:
        names = [name for name in archive.namelist() if name.endswith("/METADATA")]
        if len(names) != 1:
            raise SmokeFailure("candidate wheel must contain exactly one METADATA file")
        return BytesParser().parsebytes(archive.read(names[0]))


def _assert_core_metadata(repository: Path, wheel: Path) -> None:
    targets = {"harbor", "prime-rl", "verifiers"}
    metadata = _wheel_metadata(wheel)
    requirements = metadata.get_all("Requires-Dist", [])
    normalized = {
        requirement.split(";", 1)[0]
        .split("[", 1)[0]
        .split(" ", 1)[0]
        .strip()
        .lower()
        .replace("_", "-")
        for requirement in requirements
    }
    overlap = targets & normalized
    if overlap:
        raise SmokeFailure(f"core wheel depends on target packages: {sorted(overlap)}")

    project = tomllib.loads((repository / "pyproject.toml").read_text())["project"]
    optional_dependencies = [
        requirement
        for requirements in project.get("optional-dependencies", {}).values()
        for requirement in requirements
    ]
    root_dependencies = "\n".join(
        [*project.get("dependencies", []), *optional_dependencies]
    ).lower()
    if any(target in root_dependencies for target in targets):
        raise SmokeFailure("root Kitaru metadata contains target dependencies")


def _verify_installed_exporters(expected: set[str]) -> None:
    """Verify installed discovery and exact missing-plugin behavior."""
    from kitaru.exports.models import ExportError
    from kitaru.exports.plugin import resolve_exporter

    for format_name, distribution in (
        ("harbor", "kitaru-harbor-exporter"),
        ("verifiers-v1", "kitaru-verifiers-exporter"),
    ):
        if format_name in expected:
            loaded = resolve_exporter(format_name)  # type: ignore[arg-type]
            if loaded.metadata.distribution_name != distribution:
                raise SmokeFailure(f"{format_name} resolved the wrong distribution")
            continue
        try:
            resolve_exporter(format_name)  # type: ignore[arg-type]
        except ExportError as error:
            if (
                error.code != "exporter_not_installed"
                or distribution not in error.message
            ):
                raise SmokeFailure(
                    f"{format_name} did not return its exact missing-package error"
                ) from error
        else:
            raise SmokeFailure(f"{format_name} unexpectedly resolved")


def _fixture_agent_source() -> str:
    return textwrap.dedent(
        '''
        """Provider-free exact-target smoke agent."""

        import json
        import os
        import urllib.request
        from pathlib import Path


        def main() -> None:
            inputs = json.loads(os.environ["KITARU_TASK_INPUTS"])
            trace_path = os.environ.get("KITARU_TRACE_PATH")
            if trace_path:
                trace = {
                    "schema_version": "ATIF-v1.7",
                    "agent": {"name": "kitaru-smoke", "version": "1"},
                    "steps": [
                        {"step_id": 1, "source": "user", "message": inputs["question"]},
                        {
                            "step_id": 2,
                            "source": "agent",
                            "message": "The answer is 42.",
                        },
                    ],
                }
                Path(trace_path).write_text(json.dumps(trace))
                return

            request = urllib.request.Request(
                os.environ["OPENAI_BASE_URL"].rstrip("/") + "/chat/completions",
                data=json.dumps(
                    {
                        "model": os.environ["OPENAI_MODEL"],
                        "messages": [{"role": "user", "content": inputs["question"]}],
                    }
                ).encode(),
                headers={
                    "Authorization": "Bearer " + os.environ["OPENAI_API_KEY"],
                    "Content-Type": "application/json",
                },
            )
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read())
            print(payload["choices"][0]["message"]["content"])


        if __name__ == "__main__":
            main()
        '''
    ).lstrip()


def _fixture_evaluator_source() -> bytes:
    return (
        textwrap.dedent(
            """
        from kitaru.api_models.v1.evaluation import EvaluationResult


        def evaluate(session):
            output = str(session.session.outputs).strip()
            return EvaluationResult(
                name="correctness", score=1.0 if output.endswith("42.") else 0.0
            )
        """
        )
        .lstrip()
        .encode()
    )


def _template_evaluator_source() -> bytes:
    return (
        textwrap.dedent(
            """
        import json

        from kitaru.api_models.v1.evaluation import EvaluationResult


        def evaluate(session):
            try:
                value = session.session.outputs
                output = value if isinstance(value, dict) else json.loads(str(value))
            except (TypeError, ValueError):
                output = {}
            valid = output.get("action") in {
                "refund", "replacement", "escalate", "reject"
            }
            return EvaluationResult(
                name="valid_resolution", score=1.0 if valid else 0.0
            )
        """
        )
        .lstrip()
        .encode()
    )


def _copy_template_source(source: Path, destination: Path) -> None:
    source = source.resolve()
    archive = destination.parent / "kitaru-template.tar"
    _run(
        [
            "git",
            "-C",
            source,
            "archive",
            "--format=tar",
            "--output",
            archive,
            KITARU_TEMPLATE_COMMIT,
        ],
        cwd=source,
        environment=os.environ.copy(),
    )
    destination.mkdir()
    with tarfile.open(archive) as template:
        template.extractall(destination, filter="data")


def _generate_artifacts(
    root: Path,
    *,
    candidate_wheel: Path | None = None,
    harbor_exporter_wheel: Path | None = None,
    verifiers_exporter_wheel: Path | None = None,
    template_source: Path | None = None,
) -> None:
    from kitaru.api_models.v1.agent_version import AgentVersionResponse, RunSpec
    from kitaru.api_models.v1.cohort_version import CohortVersionResponse
    from kitaru.api_models.v1.evaluator import EvaluatorVersionResponse
    from kitaru.api_models.v1.experiment import ExperimentResponse
    from kitaru.api_models.v1.plugin import ScriptPluginSource
    from kitaru.api_models.v1.session import (
        SessionDetailResponse,
        SessionOrigin,
        SessionStatus,
    )
    from kitaru.api_models.v1.session_node import SessionWithNodesResponse
    from kitaru.exports._dependencies import classify_dependencies
    from kitaru.exports.models import (
        MaterializedEvaluator,
        ResolvedExport,
        RewardSelector,
    )
    from kitaru.exports.plugin import (
        ExporterContext,
        ExporterOptions,
        resolve_exporter,
    )
    from kitaru.exports.source import inventory_source

    now = datetime(2026, 1, 1, tzinfo=UTC)
    evaluator_script = _fixture_evaluator_source()

    if candidate_wheel is not None:
        assert_distribution_source("kitaru", candidate_wheel.name)
    if harbor_exporter_wheel is not None:
        assert_distribution_source("kitaru-harbor-exporter", harbor_exporter_wheel.name)
    if verifiers_exporter_wheel is not None:
        assert_distribution_source(
            "kitaru-verifiers-exporter", verifiers_exporter_wheel.name
        )

    def resolved(source_root: Path, agent_version: int) -> Any:
        source_root.mkdir(parents=True)
        (source_root / "agent.py").write_text(_fixture_agent_source())
        (source_root / "pyproject.toml").write_text(
            '[project]\nname = "kitaru-export-smoke-agent"\nversion = "1.0.0"\n'
        )
        source = inventory_source(source_root)
        sessions = tuple(
            SessionWithNodesResponse(
                session=SessionDetailResponse(
                    id=uuid.UUID(int=1000 + index),
                    owner_id=uuid.UUID(int=2),
                    agent_id=uuid.UUID(int=3),
                    agent_version_id=uuid.UUID(int=99),
                    number=index + 1,
                    origin=SessionOrigin.RECORDED,
                    status=SessionStatus.COMPLETED,
                    inputs={"question": f"What is six times seven? Case {index}."},
                    outputs={"answer": "HISTORICAL_ANSWER"},
                    metadata={
                        "reasoning": "HISTORICAL_REASONING",
                        "tool_result": "HISTORICAL_TOOL_RESULT",
                        "evaluator_result": "HISTORICAL_EVALUATOR_RESULT",
                    },
                    llm_call_count=0,
                    tool_call_count=0,
                    created=now,
                    updated=now,
                ),
                nodes=[],
            )
            for index in range(2)
        )
        evaluator = MaterializedEvaluator(
            name="quality",
            version=EvaluatorVersionResponse.model_construct(
                id=uuid.UUID(int=20),
                evaluator_id=uuid.UUID(int=21),
                version=1,
                display_version="1",
                source=ScriptPluginSource(
                    blob_id=uuid.UUID(int=22), entrypoint="evaluate"
                ),
                created=now,
                updated=now,
            ),
            params={},
            script=evaluator_script,
            source_sha256=hashlib.sha256(evaluator_script).hexdigest(),
        )
        return ResolvedExport(
            experiment=ExperimentResponse.model_construct(
                id=uuid.UUID(int=1), name="Export smoke"
            ),
            cohort_version=CohortVersionResponse.model_construct(id=uuid.UUID(int=2)),
            agent_version=AgentVersionResponse.model_construct(
                id=uuid.UUID(int=agent_version),
                run_spec=RunSpec(
                    command="python agent.py",
                    env={},
                    timeout_seconds=90,
                ),
            ),
            sessions=sessions,
            evaluators=(evaluator,),
            reward=RewardSelector.parse("quality:correctness:score"),
            source=source,
            command_argv=("python", "agent.py"),
            dependency_plan=classify_dependencies(source),
        )

    first = resolved(root / "source-first", 30)
    second = resolved(root / "source-second", 31)
    harbor = resolve_exporter("harbor")
    harbor_context = ExporterContext(
        exporter=harbor.provenance, cancellation_checkpoint=lambda: None
    )
    harbor_options = ExporterOptions(
        trace_format="atif", trace_path="/workspace/trajectory.json"
    )
    harbor.implementation.preflight(
        first, options=harbor_options, context=harbor_context
    )
    harbor.implementation.render(
        first,
        root / "harbor",
        options=harbor_options,
        context=harbor_context,
    )
    verifiers = resolve_exporter("verifiers-v1")
    verifiers_context = ExporterContext(
        exporter=verifiers.provenance, cancellation_checkpoint=lambda: None
    )
    verifiers_options = ExporterOptions()
    for resolved_export, destination in (
        (first, root / "verifiers-first"),
        (second, root / "verifiers-second"),
    ):
        verifiers.implementation.preflight(
            resolved_export,
            options=verifiers_options,
            context=verifiers_context,
        )
        verifiers.implementation.render(
            resolved_export,
            destination,
            options=verifiers_options,
            context=verifiers_context,
        )
    if template_source is not None:
        if candidate_wheel is None:
            raise SmokeFailure("template generation requires the candidate wheel")
        template_root = root / "source-template"
        _copy_template_source(template_source, template_root)
        (template_root / "uv.lock").unlink()
        wheel_directory = template_root / "candidate-wheels"
        wheel_directory.mkdir()
        shutil.copy2(candidate_wheel, wheel_directory / candidate_wheel.name)
        project_path = template_root / "pyproject.toml"
        project = project_path.read_text()
        if '"kitaru[cli,mcp,server,worker]>=0.22.0",' not in project:
            raise SmokeFailure("pinned template Kitaru requirement changed")
        project_path.write_text(
            project
            + "\n[tool.uv.sources]\n"
            + f'kitaru = {{ path = "candidate-wheels/{candidate_wheel.name}" }}\n'
        )
        template_evaluator_script = _template_evaluator_source()
        template_session = first.sessions[0].model_copy(
            update={
                "session": first.sessions[0].session.model_copy(
                    update={
                        "id": uuid.UUID(int=2000),
                        "inputs": {
                            "ticket_id": "ticket-001",
                            "customer_name": "Dana",
                            "email": "dana@example.test",
                            "subject": "Hole in my Merino Runners",
                            "body": (
                                "Order #48213 arrived with a hole in the left shoe. "
                                "Please refund it."
                            ),
                        },
                        "number": 1,
                    }
                )
            }
        )
        template = replace(
            first,
            agent_version=first.agent_version.model_copy(
                update={
                    "id": uuid.UUID(int=32),
                    "run_spec": RunSpec(
                        command="python -m returns_agent.agent",
                        env={},
                        timeout_seconds=90,
                    ),
                }
            ),
            sessions=(template_session,),
            evaluators=(
                replace(
                    first.evaluators[0],
                    script=template_evaluator_script,
                    source_sha256=hashlib.sha256(template_evaluator_script).hexdigest(),
                ),
            ),
            reward=RewardSelector.parse("quality:valid_resolution:score"),
            source=inventory_source(template_root),
            command_argv=("python", "-m", "returns_agent.agent"),
            dependency_plan=classify_dependencies(inventory_source(template_root)),
        )
        verifiers.implementation.preflight(
            template, options=verifiers_options, context=verifiers_context
        )
        verifiers.implementation.render(
            template,
            root / "verifiers-template",
            options=verifiers_options,
            context=verifiers_context,
        )


def _verify_harbor(root: Path, candidate_wheel: Path, runtime: bool) -> None:
    from harbor.models.dataset.manifest import DatasetManifest
    from harbor.models.job.result import JobResult
    from harbor.models.task.config import TaskConfig
    from harbor.models.task.task import Task
    from harbor.models.trial.result import TrialResult
    from harbor.publisher.packager import Packager

    if importlib.metadata.version("harbor") != HARBOR_VERSION:
        raise SmokeFailure("wrong Harbor version installed")
    assert_exporters_absent()
    assert_distribution_source("kitaru", candidate_wheel.name)
    manifest = DatasetManifest.from_toml_file(root / "dataset/dataset.toml")
    task_directories = sorted((root / "dataset").glob("task-*"))
    if len(manifest.tasks) != 2 or len(task_directories) != 2:
        raise SmokeFailure("Harbor dataset does not contain two tasks")
    for reference, task_dir in zip(manifest.tasks, task_directories, strict=True):
        task_config = TaskConfig.model_validate_toml(
            (task_dir / "task.toml").read_text()
        )
        digest, _ = Packager.compute_content_hash(task_dir)
        if task_config.schema_version != "1.3":
            raise SmokeFailure("Harbor task did not parse as schema 1.3")
        if reference.digest != f"sha256:{digest}":
            raise SmokeFailure("Harbor official digest differs from manifest")
        if not Task.is_valid_dir(task_dir):
            raise SmokeFailure("Harbor runner rejects a generated task directory")
    if not runtime:
        return

    runtime_data = json.loads((root / "agent_image/agent-runtime.json").read_text())
    image = TaskConfig.model_validate_toml(
        (task_directories[0] / "task.toml").read_text()
    ).environment.docker_image
    if not image:
        raise SmokeFailure("Harbor task has no Docker image")
    wheel_dir = root / "agent_image/candidate-wheels"
    wheel_dir.mkdir()
    shutil.copy2(candidate_wheel, wheel_dir / candidate_wheel.name)
    bridge_requirements = root / "agent_image/bridge-requirements.txt"
    bridge_lines = bridge_requirements.read_text().splitlines()
    bridge_requirements.write_text(
        "\n".join(line for line in bridge_lines if not line.startswith("kitaru=="))
    )
    dockerfile = root / "agent_image/Dockerfile"
    source = dockerfile.read_text()
    install_start = source.find(
        "COPY bridge-requirements.txt evaluator-requirements.txt /opt/kitaru-export/"
    )
    if install_start < 0:
        raise SmokeFailure("could not find the Harbor dependency install block")
    source = (
        source[:install_start]
        + "COPY candidate-wheels/ /opt/kitaru-candidate/\n"
        + f"RUN uv pip install --system /opt/kitaru-candidate/{candidate_wheel.name}\n"
        + source[install_start:]
    )
    dockerfile.write_text(source)
    environment = os.environ.copy()
    _run(
        ["docker", "build", "-t", image, "agent_image"],
        cwd=root,
        environment=environment,
    )
    _run(
        [
            "docker",
            "run",
            "--rm",
            image,
            "python",
            "-c",
            (
                "import importlib.metadata as m; "
                f"assert m.version('kitaru') == "
                f"{importlib.metadata.version('kitaru')!r}; "
                f"assert {candidate_wheel.name!r} in "
                "m.distribution('kitaru').read_text('direct_url.json')"
            ),
        ],
        cwd=root,
        environment=environment,
    )
    jobs = root / "runtime-results"
    run_environment = environment | {"PYTHONPATH": str(root)}
    harbor = Path(sys.executable).parent / (
        "harbor.exe" if os.name == "nt" else "harbor"
    )
    _run(
        [
            harbor,
            "run",
            "-p",
            "dataset",
            "--agent",
            "agent.kitaru_agent:KitaruAgent",
            "-l",
            "1",
            "-n",
            "1",
            "-q",
            "-y",
            "-o",
            jobs,
        ],
        cwd=root,
        environment=run_environment,
    )
    result_files = list(jobs.glob("*/result.json"))
    if len(result_files) != 1:
        raise SmokeFailure("Harbor runtime did not produce one official job result")
    job_result = JobResult.model_validate_json(result_files[0].read_text())
    trial_files = [
        path
        for path in jobs.rglob("result.json")
        if len(path.relative_to(jobs).parts) > 2
    ]
    if len(trial_files) != 1:
        raise SmokeFailure("Harbor runtime did not complete exactly one trial")
    trial_result = TrialResult.model_validate_json(trial_files[0].read_text())
    if trial_result.exception_info is not None:
        raise SmokeFailure(
            "Harbor trial failed: "
            f"{trial_result.exception_info.exception_type}: "
            f"{trial_result.exception_info.exception_message}"
        )
    if trial_result.verifier_result is None or trial_result.verifier_result.rewards != {
        "reward": 1.0
    }:
        raise SmokeFailure("Harbor runtime did not produce the expected reward")
    if (
        job_result.stats.n_completed_trials != 1
        or job_result.stats.n_errored_trials != 0
    ):
        raise SmokeFailure("Harbor aggregate result did not record one clean trial")
    if runtime_data["trace_format"] != "atif":
        raise SmokeFailure("Harbor runtime did not execute the ATIF fixture")


def _build_wheel(
    uv: str, source: Path, output: Path, environment: dict[str, str]
) -> Path:
    output.mkdir(parents=True, exist_ok=True)
    _run(
        [uv, "build", "--wheel", "--out-dir", output, source],
        cwd=source,
        environment=environment,
    )
    wheels = list(output.glob("*.whl"))
    if len(wheels) != 1:
        raise SmokeFailure(f"expected one wheel under {output}")
    return wheels[0]


def _main(runtime: bool, template_source: Path | None) -> None:
    if sys.version_info[:2] != (3, 12):
        raise SmokeFailure("export artifact smoke must run on Python 3.12")
    repository = Path(__file__).resolve().parents[1]
    uv = shutil.which("uv")
    if uv is None:
        raise SmokeFailure("uv is required")
    temporary_root = Path(tempfile.gettempdir()).resolve()
    with tempfile.TemporaryDirectory(
        prefix="kitaru-export-smoke-", dir=temporary_root
    ) as temporary:
        root = Path(temporary)
        build_environment = _isolated_environment(root / "build-home")
        candidate = _build_wheel(
            uv, repository, root / "candidate-wheel", build_environment
        )
        harbor_exporter = _build_wheel(
            uv,
            repository / "plugins/packages/harbor-exporter",
            root / "harbor-exporter-wheel",
            build_environment,
        )
        verifiers_exporter = _build_wheel(
            uv,
            repository / "plugins/packages/verifiers-exporter",
            root / "verifiers-exporter-wheel",
            build_environment,
        )
        _assert_core_metadata(repository, candidate)

        core_python, core_environment = _create_environment(
            uv, root / "core-only", [candidate]
        )
        _run(
            [core_python, __file__, "--verify-installed-exporters"],
            cwd=repository,
            environment=core_environment,
        )
        for format_name, exporter_wheel in (
            ("harbor", harbor_exporter),
            ("verifiers-v1", verifiers_exporter),
        ):
            one_python, one_environment = _create_environment(
                uv, root / f"one-{format_name}", [candidate, exporter_wheel]
            )
            _run(
                [
                    one_python,
                    __file__,
                    "--verify-installed-exporters",
                    "--installed-exporter",
                    format_name,
                ],
                cwd=repository,
                environment=one_environment,
            )

        generator_python, generator_environment = _create_environment(
            uv,
            root / "generator",
            [candidate, harbor_exporter, verifiers_exporter],
        )
        artifacts = root / "artifacts"
        _run(
            [
                generator_python,
                __file__,
                "--generate",
                artifacts,
                "--candidate-wheel",
                candidate,
                "--harbor-exporter-wheel",
                harbor_exporter,
                "--verifiers-exporter-wheel",
                verifiers_exporter,
                *(
                    ["--template-source", template_source]
                    if template_source is not None
                    else []
                ),
            ],
            cwd=repository,
            environment=generator_environment,
        )

        harbor_python, harbor_environment = _create_environment(
            uv,
            root / "harbor-target",
            [candidate, f"harbor=={HARBOR_VERSION}"],
        )
        local_compose = Path.home() / ".docker/cli-plugins/docker-compose"
        if runtime and local_compose.is_file():
            isolated_plugins = Path(harbor_environment["HOME"]) / ".docker/cli-plugins"
            isolated_plugins.mkdir(parents=True)
            shutil.copy2(local_compose, isolated_plugins / "docker-compose")
        _run(
            [
                harbor_python,
                __file__,
                "--verify-harbor",
                artifacts / "harbor",
                "--candidate-wheel",
                candidate,
                *(["--runtime"] if runtime else []),
            ],
            cwd=repository,
            environment=harbor_environment,
        )

        target_python, target_environment = _create_environment(
            uv,
            root / "verifiers-target",
            [candidate, f"verifiers=={VERIFIERS_VERSION}"],
        )
        _run(
            [
                uv,
                "pip",
                "install",
                "--python",
                target_python,
                "--no-deps",
                "prime-rl-configs @ "
                f"{PRIME_RL_ARCHIVE}#subdirectory=packages/prime-rl-configs",
                f"prime-rl @ {PRIME_RL_ARCHIVE}",
            ],
            cwd=repository,
            environment=target_environment,
        )
        generated_wheels = root / "generated-wheels"
        first_wheel = _build_wheel(
            uv,
            artifacts / "verifiers-first",
            generated_wheels / "first",
            target_environment,
        )
        second_wheel = _build_wheel(
            uv,
            artifacts / "verifiers-second",
            generated_wheels / "second",
            target_environment,
        )
        template_wheel = (
            _build_wheel(
                uv,
                artifacts / "verifiers-template",
                generated_wheels / "template",
                target_environment,
            )
            if template_source is not None
            else None
        )
        override_source = root / "override-source"
        write_override_package(override_source)
        override_wheel = _build_wheel(
            uv, override_source, generated_wheels / "override", target_environment
        )
        _run(
            [
                uv,
                "pip",
                "install",
                "--python",
                target_python,
                "--no-deps",
                first_wheel,
                second_wheel,
                *([template_wheel] if template_wheel is not None else []),
                override_wheel,
            ],
            cwd=repository,
            environment=target_environment,
        )
        _run(
            [
                target_python,
                __file__,
                "--verify-verifiers",
                artifacts / "verifiers-first",
                artifacts / "verifiers-second",
                "--candidate-wheel",
                candidate,
                *(
                    ["--template-artifact", artifacts / "verifiers-template"]
                    if template_source is not None
                    else []
                ),
                *(["--runtime"] if runtime else []),
            ],
            cwd=repository,
            environment=target_environment,
        )
    level = "runtime" if runtime else "model-only"
    print(
        f"Exact-target export smoke passed ({level}): Harbor {HARBOR_VERSION}, "
        f"Verifiers {VERIFIERS_VERSION}, PrimeRL {PRIME_RL_VERSION}."
    )


def main() -> int:
    """Run the requested exact-target smoke stage."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-only", action="store_true")
    parser.add_argument("--runtime", action="store_true")
    parser.add_argument("--generate", type=Path)
    parser.add_argument("--verify-harbor", type=Path)
    parser.add_argument("--verify-verifiers", nargs=2, type=Path)
    parser.add_argument("--verify-installed-exporters", action="store_true")
    parser.add_argument(
        "--installed-exporter",
        action="append",
        default=[],
        choices=("harbor", "verifiers-v1"),
    )
    parser.add_argument("--candidate-wheel", type=Path)
    parser.add_argument("--harbor-exporter-wheel", type=Path)
    parser.add_argument("--verifiers-exporter-wheel", type=Path)
    parser.add_argument("--template-artifact", type=Path)
    parser.add_argument("--template-source", type=Path)
    arguments = parser.parse_args()
    if arguments.generate is not None:
        _generate_artifacts(
            arguments.generate,
            candidate_wheel=arguments.candidate_wheel,
            harbor_exporter_wheel=arguments.harbor_exporter_wheel,
            verifiers_exporter_wheel=arguments.verifiers_exporter_wheel,
            template_source=arguments.template_source,
        )
        return 0
    if arguments.verify_installed_exporters:
        _verify_installed_exporters(set(arguments.installed_exporter))
        return 0
    if arguments.verify_harbor is not None:
        if arguments.candidate_wheel is None:
            parser.error("--candidate-wheel is required")
        _verify_harbor(
            arguments.verify_harbor, arguments.candidate_wheel, arguments.runtime
        )
        return 0
    if arguments.verify_verifiers is not None:
        if arguments.candidate_wheel is None:
            parser.error("--candidate-wheel is required")
        verify_verifiers(
            arguments.verify_verifiers[0],
            arguments.verify_verifiers[1],
            arguments.candidate_wheel,
            arguments.runtime,
            arguments.template_artifact,
        )
        return 0
    if arguments.model_only and arguments.runtime:
        parser.error("choose either --model-only or --runtime")
    _main(
        runtime=not arguments.model_only,
        template_source=arguments.template_source,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
