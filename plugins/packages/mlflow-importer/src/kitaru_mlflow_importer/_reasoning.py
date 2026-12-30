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
"""Reasoning selector extraction for MLflow trace payloads."""

from collections.abc import Callable
from typing import Any, Protocol


class _SelectorMatch(Protocol):
    """Minimal protocol for a text selector match."""

    @property
    def selector(self) -> str:
        """Return the RFC 6901 JSON Pointer of the matched text."""
        ...


def collect_reasoning_selectors(
    value: Any,
    *,
    child_selector: Callable[[str, str | int], str],
    content_match: Callable[[Any, str, int], _SelectorMatch | None],
) -> list[str]:
    """Return deduplicated JSON Pointers selecting visible reasoning text.

    Args:
        value: Decoded provider payload to traverse.
        child_selector: Builds a child JSON Pointer from a parent pointer and
            object key or list index.
        content_match: Extracts a text match from a scalar, dict, or list value.

    Returns:
        JSON Pointers in encounter order without duplicates.
    """
    found: list[str] = []

    def _add(selector: str) -> None:
        if selector not in found:
            found.append(selector)

    def _collect(
        item: Any, selector: str = "", depth: int = 0, *, in_reasoning: bool = False
    ) -> None:
        if depth > 12:
            return
        if isinstance(item, list):
            for index, child in enumerate(item):
                _collect(
                    child,
                    child_selector(selector, index),
                    depth + 1,
                    in_reasoning=in_reasoning,
                )
            return
        if not isinstance(item, dict):
            if in_reasoning and (match := content_match(item, selector, depth)):
                _add(match.selector)
            return
        kind = str(item.get("type") or "").lower().replace("_", "-")
        if kind in {"reasoning", "thinking"}:
            for key in ("thinking", "text", "content", "summary"):
                if key in item and (
                    match := content_match(
                        item[key], child_selector(selector, key), depth + 1
                    )
                ):
                    _add(match.selector)
                    break
            return
        for key, child in item.items():
            _collect(
                child,
                child_selector(selector, key),
                depth + 1,
                in_reasoning=key in {"reasoning", "reasoning_content"},
            )
        if in_reasoning and (match := content_match(item, selector, depth)):
            _add(match.selector)

    _collect(value)
    return found
