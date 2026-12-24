#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Read registration metadata from a plugin script without executing it."""

import ast
import inspect
from pathlib import Path
from typing import Any

from kitaru.cli.output import CLIError


def extract_script_spec(tree: ast.Module, path: Path) -> dict[str, Any] | None:
    """Read a top-level SPEC literal from a script without executing it.

    Args:
        tree: Parsed script.
        path: Script path, for messages.

    Raises:
        CLIError: SPEC is not a literal mapping.

    Returns:
        The SPEC mapping, None when the script defines none.
    """
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names = [node.target.id]
        else:
            continue
        if "SPEC" not in names or node.value is None:
            continue
        try:
            value = ast.literal_eval(node.value)
        except (ValueError, SyntaxError) as error:
            raise CLIError(
                "invalid_arguments",
                f"SPEC in {str(path)!r} must be a literal mapping: {error}",
            ) from error
        if not isinstance(value, dict):
            raise CLIError(
                "invalid_arguments", f"SPEC in {str(path)!r} must be a mapping."
            )
        return value
    return None


def extract_script_description(tree: ast.Module) -> str | None:
    """Extract a static DESCRIPTION string or module docstring from an AST."""
    description_attr: str | None = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            if any(
                isinstance(target, ast.Name) and target.id == "DESCRIPTION"
                for target in node.targets
            ):
                description_attr = _extract_string_constant(node.value)
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "DESCRIPTION"
            and node.value is not None
        ):
            description_attr = _extract_string_constant(node.value)
    if description_attr is not None:
        return description_attr
    docstring = ast.get_docstring(tree, clean=True)
    if docstring is None:
        return None
    cleaned = docstring.strip()
    return cleaned or None


def _extract_string_constant(node: ast.expr) -> str | None:
    """Return a cleaned nonblank string when an AST node is a string literal."""
    if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
        return None
    cleaned = inspect.cleandoc(node.value).strip()
    return cleaned or None


def get_top_level_names(tree: ast.Module) -> set[str]:
    """Return names bound by top-level statements without executing them."""
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
    return names
