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
"""Lazy entry point for the optional Kitaru command-line interface."""

import sys
from collections.abc import Sequence
from importlib.util import find_spec

_EXTRA_MODULES = {"cyclopts", "rich", "yaml", "packaging"}
_EXTRA_HINT = "Install the Kitaru CLI with `pip install 'kitaru[cli]'`."


def package_version() -> str:
    """Return the installed Kitaru distribution version.

    Returns:
        Installed version or ``unknown`` in an unpackaged source tree.
    """
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("kitaru")
    except PackageNotFoundError:
        return "unknown"


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI without importing optional dependencies eagerly.

    Args:
        argv: Arguments to parse. Defaults to ``sys.argv[1:]``.

    Returns:
        Process exit code.
    """
    # A missing extra can otherwise surface as a command import error in Cyclopts.
    if all(find_spec(name) is not None for name in _EXTRA_MODULES):
        try:
            from kitaru.cli.app import main as run
        except ModuleNotFoundError as error:
            if error.name not in _EXTRA_MODULES:
                raise
        else:
            return run(argv)
    print(_EXTRA_HINT, file=sys.stderr)
    return 2
