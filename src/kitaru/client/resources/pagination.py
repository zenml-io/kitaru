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
"""Shared SDK cursor pagination."""

from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TypeVar

from kitaru.api_models.v1.base import CursorParams, Page, ResponseModel

ItemT = TypeVar("ItemT", bound=ResponseModel)
ParamsT = TypeVar("ParamsT", bound=CursorParams)

_ADAPTIVE_PAGE_SIZES: tuple[int, ...] = (200, 1000)


def _get_max_page_size(params: CursorParams) -> int | None:
    """Return the model's declared ``le`` bound on ``size``, when present."""
    field = type(params).model_fields.get("size")
    if field is None:
        return None
    for constraint in field.metadata:
        limit = getattr(constraint, "le", None)
        if isinstance(limit, int):
            return limit
    return None


async def iterate_pages(
    params: ParamsT,
    load_page: Callable[[ParamsT], Awaitable[Page[ItemT]]],
    *,
    adaptive: bool = True,
) -> AsyncIterator[ItemT]:
    """Yield every item while following opaque page cursors.

    When ``adaptive`` is true and ``size`` was not explicitly set on
    ``params``, the first page keeps the default size so early-exit callers
    avoid over-fetching, and subsequent pages ramp up to reduce HTTP round
    trips within the model's declared maximum page size.
    """
    adaptive_size = adaptive and "size" not in params.model_fields_set
    max_page_size = _get_max_page_size(params) if adaptive_size else None
    ramp_index = 0
    while True:
        page = await load_page(params)
        for item in page.items:
            yield item
        if page.next_cursor is None:
            return
        update: dict[str, object] = {"cursor": page.next_cursor}
        if adaptive_size:
            ramped_size = _ADAPTIVE_PAGE_SIZES[
                min(ramp_index, len(_ADAPTIVE_PAGE_SIZES) - 1)
            ]
            if max_page_size is not None:
                ramped_size = min(ramped_size, max_page_size)
            update["size"] = max(ramped_size, params.size)
            ramp_index += 1
        params = params.model_copy(update=update)
