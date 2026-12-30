"""Shared subprocess and environment helpers for artifact smoke scripts."""

import os
import subprocess
from pathlib import Path

SUBPROCESS_TIMEOUT_SECONDS = 300
SCRUBBED_ENVIRONMENT_VARIABLES = frozenset(
    {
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
)


class SmokeFailure(RuntimeError):
    """Report one failed artifact smoke assertion."""


def isolated_environment(root: Path) -> dict[str, str]:
    """Create process state that cannot inherit the workspace environment."""
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("KITARU_") and name not in SCRUBBED_ENVIRONMENT_VARIABLES
    }
    directories = {
        "HOME": root / "home",
        "XDG_CACHE_HOME": root / "xdg" / "cache",
        "XDG_CONFIG_HOME": root / "xdg" / "config",
        "XDG_DATA_HOME": root / "xdg" / "data",
        "XDG_STATE_HOME": root / "xdg" / "state",
    }
    if os.name == "nt":
        directories.update(
            {
                "APPDATA": root / "windows" / "roaming",
                "LOCALAPPDATA": root / "windows" / "local",
                "USERPROFILE": root / "home",
            }
        )
    for name, directory in directories.items():
        directory.mkdir(parents=True, exist_ok=True)
        environment[name] = str(directory)
    assert SCRUBBED_ENVIRONMENT_VARIABLES.isdisjoint(environment)
    return environment


def run_command(
    command: list[str | Path], *, environment: dict[str, str], cwd: Path
) -> subprocess.CompletedProcess[str]:
    """Run one bounded subprocess."""
    parts = [str(part) for part in command]
    try:
        return subprocess.run(
            parts,
            cwd=cwd,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=SUBPROCESS_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as error:
        raise SmokeFailure(
            f"Command timed out after {SUBPROCESS_TIMEOUT_SECONDS} seconds: "
            f"{' '.join(parts)}"
        ) from error


def format_output(result: subprocess.CompletedProcess[str]) -> str:
    """Format non-empty stderr or stdout for an error suffix."""
    output = result.stderr.strip() or result.stdout.strip()
    return f": {output}" if output else ""


def expect_success(
    label: str, result: subprocess.CompletedProcess[str]
) -> subprocess.CompletedProcess[str]:
    """Require a successful subprocess result."""
    if result.returncode != 0:
        raise SmokeFailure(
            f"{label}: expected exit 0, got {result.returncode}{format_output(result)}"
        )
    return result


def environment_python(environment_path: Path) -> Path:
    """Return the Python executable path for a virtual environment."""
    if os.name == "nt":
        return environment_path / "Scripts" / "python.exe"
    return environment_path / "bin" / "python"
