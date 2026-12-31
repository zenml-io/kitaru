import os
import subprocess
import tomllib
from pathlib import Path

from packaging.requirements import Requirement
from scripts.release_units import default_requirements, load_inventory

ROOT = Path(__file__).parents[2]


def test_evaluator_only_requires_the_worker_core() -> None:
    """The release image installs the built-in wheel without dependencies."""
    manifest = ROOT / "plugins/packages/evaluator/pyproject.toml"
    [dependency] = tomllib.loads(manifest.read_text())["project"]["dependencies"]
    requirement = Requirement(dependency)
    assert requirement.name == "kitaru"
    assert not requirement.extras


def test_release_worker_installs_the_exact_catalog_evaluator(tmp_path: Path) -> None:
    """The worker adds the pinned wheel without re-resolving locked dependencies."""
    dockerfile = (ROOT / "docker/release-worker.Dockerfile").read_text()
    assert "plugins/packages/evaluator/pyproject.toml ./evaluator/" in dockerfile
    assert "evaluator_version=$(uv version --short --project evaluator)" in dockerfile
    assert (
        'sh ./install-release-wheel.sh kitaru-evaluator "$evaluator_version"'
        in dockerfile
    )

    requirement = default_requirements(load_inventory())["kitaru-evaluator"]
    package, version = requirement.split("==")
    uv = tmp_path / "uv"
    uv.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    uv.chmod(0o755)
    result = subprocess.run(
        ["sh", str(ROOT / "docker/install-release-wheel.sh"), package, version],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "KITARU_VERSION": "0.1.0",
        },
        capture_output=True,
        check=True,
        timeout=5,
        text=True,
    )
    args = result.stdout.splitlines()
    assert args[:2] == ["pip", "install"]
    assert "--no-deps" in args
    assert "--only-binary=:all:" in args
    assert args[args.index("--exclude-newer-package") + 1] == "kitaru-evaluator=0 days"
    assert args[args.index("--refresh-package") + 1] == package
    assert args[-1] == requirement
