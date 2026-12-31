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
"""Shared fetch-payload drain helper for provider API fetch tests."""

from collections.abc import AsyncIterator

from kitaru.api_models.v1.imports import ImportFailure


async def collect_payloads(
    payloads: AsyncIterator[bytes] | AsyncIterator[bytes | ImportFailure],
) -> list[bytes]:
    """Collect all payloads yielded by a fetch call, which must not fail."""
    collected: list[bytes] = []
    async for payload in payloads:
        assert isinstance(payload, bytes), payload
        collected.append(payload)
    return collected
