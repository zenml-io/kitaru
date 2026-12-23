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
"""ElevenLabs reads for the shared import preflight engine."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import httpx

from kitaru.api_models.v1.import_preflight import (
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PlanLimit,
    ProviderError,
    RecordPage,
    WindowCounts,
)
from kitaru.task.preflight_engine import run_preflight

from . import api

__all__ = ["ElevenLabsPreflightAdapter", "estimate"]

_TIMEOUT_SECONDS = 5.0
_IMPORTED_STATUSES = ("done", "failed")
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check conversation read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.
    """
    parsed = api.ElevenLabsImportQuery.model_validate(query.model_dump())
    adapter = ElevenLabsPreflightAdapter(parsed)
    try:
        return await run_preflight(adapter, parsed, budget)
    finally:
        await adapter.aclose()


def _to_record(row: Any) -> ListedRecord | None:
    """Describe one listed conversation the import would read, if any."""
    if not isinstance(row, dict) or row.get("status") not in _IMPORTED_STATUSES:
        return None
    identifier = row.get("conversation_id")
    if not isinstance(identifier, str) or not identifier:
        return None
    return ListedRecord(trace_id=identifier)


class ElevenLabsPreflightAdapter:
    """ElevenLabs conversation reads for the preflight engine.

    A conversation is both the trace and the session, so every listed record
    is a whole trace that names no separate session.
    """

    provider = "ElevenLabs"
    requests_per_trace = 1.0
    # Imports read each conversation's details with a request of its own.
    traces_per_read = 1

    def __init__(self, query: api.ElevenLabsImportQuery) -> None:
        """Bind the adapter to a validated selection.

        Args:
            query: Selection whose agent filter and page size the listings
                use.
        """
        self.page_size = query.page_size
        self._agent_id = query.agent_id
        self._client: httpx.AsyncClient | None = None

    def _get_client(self) -> httpx.AsyncClient:
        """Return the fail-fast client, creating it on first use."""
        if self._client is None:
            self._client = api.create_client(api.get_api_key(), _TIMEOUT_SECONDS)
        return self._client

    async def aclose(self) -> None:
        """Close the HTTP client if a read opened one."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of finished conversations that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        params = api.get_listing_params(since, until, self.page_size, self._agent_id)
        # The documented default is newest first; asking for it keeps the
        # engine's projection valid if the default ever changes.
        params["sort_direction"] = "desc"
        page = await api.get_json(self._get_client(), params=params)
        rows = page.get("conversations")
        records = [
            record
            for record in map(_to_record, rows if isinstance(rows, list) else [])
            if record is not None
        ]
        return RecordPage(records=records)

    async def list_trace(self, trace_id: str) -> RecordPage:
        """Describe one conversation from its details.

        ElevenLabs has no per-conversation listing, so this reads the
        details an import reads and lists the conversation as one record.

        Args:
            trace_id: ElevenLabs conversation ID.

        Returns:
            The page, empty when the conversation does not exist.
        """
        try:
            await api.get_json(self._get_client(), f"{api.BASE_URL}/{trace_id}")
        except api.ElevenLabsRequestError as exc:
            if exc.status_code == 404:
                return RecordPage(records=[])
            raise
        return RecordPage(records=[ListedRecord(trace_id=trace_id)])

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Report no counts, since ElevenLabs has no count API.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            None.
        """
        return None

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe an ElevenLabs API, network, or credential error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        if isinstance(exc, api.MissingAPIKeyError):
            return ProviderError(status=CredentialStatus.INVALID_CREDENTIALS)
        if isinstance(exc, api.ElevenLabsRequestError):
            return ProviderError(
                status=_STATUSES.get(exc.status_code, CredentialStatus.ERROR),
                retry_after=api.get_retry_after(exc),
            )
        if isinstance(exc, api.ElevenLabsUnreachableError | httpx.TransportError):
            return ProviderError(status=CredentialStatus.UNREACHABLE)
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return no plan limits, since ElevenLabs publishes no request rate.

        Returns:
            Nothing.
        """
        return ()
