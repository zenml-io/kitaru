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


async def iterate_pages(
    params: ParamsT,
    load_page: Callable[[ParamsT], Awaitable[Page[ItemT]]],
) -> AsyncIterator[ItemT]:
    """Yield every item while following opaque page cursors.

    When ``size`` was not explicitly set on ``params``, the first page keeps the
    default size so early-exit callers avoid over-fetching, and subsequent pages
    ramp up to reduce HTTP round trips.
    """
    adaptive_size = "size" not in params.model_fields_set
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
            update["size"] = max(ramped_size, params.size)
            ramp_index += 1
        params = params.model_copy(update=update)
