# Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Validate the offline MCP documentation index sources or a built wheel."""

import argparse
import importlib.util
import zipfile
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]


def _load_docs_index_module() -> ModuleType:
    """Load the stdlib-only index builder without importing the full package."""
    module_path = ROOT / "src/kitaru/mcp/docs_index.py"
    spec = importlib.util.spec_from_file_location("_kitaru_mcp_docs_index", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load MCP docs index builder from {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _check_wheel(wheel: Path, wheel_entry: str, expected: bytes) -> str | None:
    """Return an error if a built wheel lacks a single matching docs index."""
    if not wheel.is_file():
        return f"Wheel not found: {wheel}"
    with zipfile.ZipFile(wheel) as archive:
        matches = [name for name in archive.namelist() if name == wheel_entry]
        if not matches:
            return f"Missing {wheel_entry} in wheel: {wheel}"
        if len(matches) != 1:
            return (
                f"Expected 1 {wheel_entry} entry in wheel {wheel}, found {len(matches)}"
            )
        actual = archive.read(wheel_entry)
    if actual != expected:
        return f"Packaged MCP docs index in {wheel} does not match current docs sources"
    return None


def main(argv: list[str] | None = None) -> None:
    """Validate the GitBook sources or verify a built wheel's packaged index."""
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check",
        action="store_true",
        help="validate that the GitBook sources and URL map build cleanly (default)",
    )
    mode.add_argument(
        "--check-wheel",
        type=Path,
        metavar="WHEEL",
        help="verify that a built wheel bundles the current MCP docs index",
    )
    arguments = parser.parse_args(argv)
    module = _load_docs_index_module()
    expected = module.build_index(ROOT)
    if arguments.check_wheel is not None:
        error = _check_wheel(
            arguments.check_wheel, module.PACKAGED_INDEX_WHEEL_PATH, expected
        )
        if error is not None:
            parser.error(error)


if __name__ == "__main__":
    main()
