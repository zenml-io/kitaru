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
"""Compatibility of stored built-in plugin versions with this server."""

import logging

from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from kitaru.server.domain.names import RESERVED_NAMESPACE, get_namespace
from kitaru.server.domain.plugin import (
    IncompatiblePluginVersion,
    PackagePluginSource,
    Plugin,
    PluginVersion,
)

logger = logging.getLogger(__name__)

# Only confirmed crashes belong here. These first releases declare a dependency
# on Kitaru 0.27.0 or later, but their older versions write or summarize
# sessions and are not confirmed to crash, so they stay runnable until reviewed:
# kitaru-jsonl-importer 0.2.0; kitaru-braintrust-importer, kitaru-langfuse-importer,
# kitaru-langsmith-importer, kitaru-logfire-importer, and kitaru-phoenix-importer
# 0.4.0; kitaru-mlflow-importer 0.2.0 (0.1.0's changelog does not name 0.27);
# kitaru-post-import-insights 0.3.0 (0.6.0 requires Kitaru 0.28.0).
BUILTIN_MIN_VERSIONS: dict[str, Version] = {
    "kitaru-evaluator": Version("0.2.0"),
}


def check_plugin_version_runnable(
    plugin: Plugin, plugin_version: PluginVersion
) -> None:
    """Reject a built-in package version this server cannot run.

    User-owned plugins, script sources, distributions outside the compatibility
    table, and requirements that are not an exact ``==`` pin are left runnable.
    An unreadable requirement is logged and left runnable, because the stored
    version is immutable.

    Args:
        plugin: Plugin that owns the version.
        plugin_version: Version selected to run.

    Raises:
        IncompatiblePluginVersion: The version pins a known built-in
            distribution below the minimum this server can run.
    """
    if plugin.owner_id is not None:
        return
    if get_namespace(plugin.name) != RESERVED_NAMESPACE:
        return
    source = plugin_version.source
    if not isinstance(source, PackagePluginSource):
        return
    pinned = _exact_pin(source.requirement)
    if pinned is None:
        return
    distribution, package_version = pinned
    minimum = BUILTIN_MIN_VERSIONS.get(canonicalize_name(distribution))
    if minimum is None or Version(package_version) >= minimum:
        return
    raise IncompatiblePluginVersion(
        plugin.name,
        plugin_version.version,
        canonicalize_name(distribution),
        package_version,
        plugin.latest_version,
    )


def _exact_pin(requirement: str) -> tuple[str, str] | None:
    """Return a distribution and its exact pin, or None when it is not one.

    Args:
        requirement: Package requirement string.

    Returns:
        Distribution name and pinned version text, or None when the
        requirement does not parse or is not one ``==`` pin.
    """
    try:
        parsed = Requirement(requirement)
    except InvalidRequirement:
        logger.debug(
            "Leaving plugin requirement %r runnable; it did not parse.", requirement
        )
        return None
    specifiers = list(parsed.specifier)
    if (
        len(specifiers) != 1
        or specifiers[0].operator != "=="
        or "*" in specifiers[0].version
    ):
        logger.debug(
            "Leaving plugin requirement %r runnable; it is not an exact pin.",
            requirement,
        )
        return None
    try:
        Version(specifiers[0].version)
    except InvalidVersion:
        logger.debug(
            "Leaving plugin requirement %r runnable; its version did not parse.",
            requirement,
        )
        return None
    return parsed.name, specifiers[0].version
