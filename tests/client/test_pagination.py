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
"""Tests for adaptive SDK cursor pagination and lazy client exports."""

import subprocess
import sys

import pytest
from pydantic import Field

import kitaru.client
from kitaru.api_models.v1.base import CursorParams, Page, ResponseModel
from kitaru.client.resources.pagination import iterate_pages


class _NumberedItem(ResponseModel):
    index: int


class _CappedCursorParams(CursorParams):
    size: int = Field(default=20, ge=1, le=100)


async def test_iterate_pages_ramps_page_size_when_size_is_unset() -> None:
    """Default pagination keeps page 1 small then ramps up to 200 and 1000."""
    total_items = 2500
    all_items = [_NumberedItem(index=index) for index in range(total_items)]
    observed_requests: list[tuple[int, dict[str, object]]] = []

    async def load_page(params: CursorParams) -> Page[_NumberedItem]:
        dumped = params.model_dump(mode="json", exclude_unset=True)
        observed_requests.append((params.size, dumped))
        offset = int(params.cursor) if params.cursor else 0
        chunk = all_items[offset : offset + params.size]
        next_offset = offset + len(chunk)
        next_cursor = str(next_offset) if next_offset < total_items else None
        return Page(items=chunk, next_cursor=next_cursor)

    collected = [item.index async for item in iterate_pages(CursorParams(), load_page)]

    assert collected == list(range(total_items))
    assert [size for size, _ in observed_requests] == [20, 200, 1000, 1000, 1000]
    assert "size" not in observed_requests[0][1]
    assert observed_requests[1][1]["size"] == 200
    assert observed_requests[2][1]["size"] == 1000


@pytest.mark.parametrize("explicit_size", [2, 20, 50])
async def test_iterate_pages_respects_explicit_size(explicit_size: int) -> None:
    """An explicit page size stays fixed on every page."""
    total_items = explicit_size * 3 + 1
    all_items = [_NumberedItem(index=index) for index in range(total_items)]
    observed_sizes: list[int] = []

    async def load_page(params: CursorParams) -> Page[_NumberedItem]:
        observed_sizes.append(params.size)
        offset = int(params.cursor) if params.cursor else 0
        chunk = all_items[offset : offset + params.size]
        next_offset = offset + len(chunk)
        next_cursor = str(next_offset) if next_offset < total_items else None
        return Page(items=chunk, next_cursor=next_cursor)

    collected = [
        item.index
        async for item in iterate_pages(CursorParams(size=explicit_size), load_page)
    ]

    assert collected == list(range(total_items))
    assert observed_sizes == [
        explicit_size,
        explicit_size,
        explicit_size,
        explicit_size,
    ]


async def test_iterate_pages_early_break_only_fetches_default_first_page() -> None:
    """Early-exit callers pay only one default-sized request."""
    observed_sizes: list[int] = []

    async def load_page(params: CursorParams) -> Page[_NumberedItem]:
        observed_sizes.append(params.size)
        return Page(
            items=[_NumberedItem(index=index) for index in range(params.size)],
            next_cursor="next",
        )

    taken: list[int] = []
    async for item in iterate_pages(CursorParams(), load_page):
        taken.append(item.index)
        if len(taken) == 3:
            break

    assert taken == [0, 1, 2]
    assert observed_sizes == [20]


def test_kitaru_client_package_exports_are_lazy() -> None:
    """Importing kitaru.client does not eagerly import httpx or api_client."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, kitaru.client; "
                "assert 'kitaru.client.api_client' not in sys.modules; "
                "assert 'httpx' not in sys.modules; "
                "assert set(kitaru.client.__all__) <= set(dir(kitaru.client))"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_kitaru_client_resolves_every_all_export_and_rejects_unknown() -> None:
    """Every name in __all__ resolves via PEP 562 and unknown names raise."""
    for name in kitaru.client.__all__:
        assert getattr(kitaru.client, name) is not None
    assert kitaru.client.exceptions is not None
    assert kitaru.client.config is not None
    with pytest.raises(AttributeError):
        kitaru.client.__getattr__("NotARealClientExport")


async def test_iterate_pages_respects_subclass_max_size_and_adaptive_false() -> None:
    """Adaptive ramp caps at subclass le bound and stays flat when disabled."""
    all_items = [_NumberedItem(index=index) for index in range(250)]
    capped_sizes: list[int] = []

    async def load_capped(params: _CappedCursorParams) -> Page[_NumberedItem]:
        capped_sizes.append(params.size)
        offset = int(params.cursor) if params.cursor else 0
        chunk = all_items[offset : offset + params.size]
        next_offset = offset + len(chunk)
        next_cursor = str(next_offset) if next_offset < len(all_items) else None
        return Page(items=chunk, next_cursor=next_cursor)

    collected = [
        item.index async for item in iterate_pages(_CappedCursorParams(), load_capped)
    ]
    assert collected == list(range(250))
    assert capped_sizes == [20, 100, 100, 100]

    fixed_items = all_items[:50]
    fixed_sizes: list[int] = []

    async def load_fixed(params: CursorParams) -> Page[_NumberedItem]:
        fixed_sizes.append(params.size)
        offset = int(params.cursor) if params.cursor else 0
        chunk = fixed_items[offset : offset + params.size]
        next_offset = offset + len(chunk)
        next_cursor = str(next_offset) if next_offset < len(fixed_items) else None
        return Page(items=chunk, next_cursor=next_cursor)

    fixed_collected = [
        item.index
        async for item in iterate_pages(CursorParams(), load_fixed, adaptive=False)
    ]
    assert fixed_collected == list(range(50))
    assert fixed_sizes == [20, 20, 20]
