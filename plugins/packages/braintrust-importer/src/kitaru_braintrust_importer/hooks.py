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
"""Braintrust importer methods that need the optional API dependencies."""

from collections.abc import AsyncIterator
from contextlib import aclosing
from typing import Any

__all__ = ["ApiHooks"]


class ApiHooks:
    """Provider API reads, importing the API layer only when called."""

    async def fetch(self, query: dict[str, Any]) -> AsyncIterator[bytes]:
        """Fetch parser payloads from the Braintrust API."""
        from .api import fetch

        async with aclosing(fetch(query)) as payloads:
            async for payload in payloads:
                yield payload

    async def estimate(self, query: Any, budget: Any) -> Any:
        """Sample root span metadata with the optional API dependencies."""
        from .preflight import estimate

        return await estimate(query, budget)
