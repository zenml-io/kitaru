# Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Hatchling build hook that generates the packaged MCP documentation index."""

import importlib.util
import tempfile
from pathlib import Path
from types import ModuleType
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


def _load_docs_index_module(root: Path) -> ModuleType:
    """Load the stdlib-only index builder without importing the full package."""
    module_path = root / "src/kitaru/mcp/docs_index.py"
    spec = importlib.util.spec_from_file_location("_kitaru_mcp_docs_index", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load MCP docs index builder from {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class DocsIndexBuildHook(BuildHookInterface):
    """Bundle a freshly built MCP docs index into built wheels."""

    PLUGIN_NAME = "custom"
    _tempdir: tempfile.TemporaryDirectory[str] | None = None

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        """Generate the index into a temp file and force-include it in wheels."""
        if self.target_name != "wheel" or version == "editable":
            return
        root = Path(self.root)
        module = _load_docs_index_module(root)
        if not module.has_docs_sources(root):
            self.app.display_warning(
                "Skipping MCP docs index generation: GitBook sources not found."
            )
            return
        self._tempdir = tempfile.TemporaryDirectory(prefix="kitaru-mcp-docs-")
        output = Path(self._tempdir.name) / "docs_index.json"
        output.write_bytes(module.build_index(root))
        build_data["force_include"][str(output)] = module.PACKAGED_INDEX_WHEEL_PATH

    def finalize(
        self, version: str, build_data: dict[str, Any], artifact_path: str
    ) -> None:
        """Remove the temporary directory created during initialize."""
        if self._tempdir is not None:
            self._tempdir.cleanup()
            self._tempdir = None
