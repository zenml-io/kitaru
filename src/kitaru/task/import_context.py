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
"""Context an import run exposes to the importer it loads."""

import uuid
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from kitaru.api_models.v1.session import (
    MAX_EXTERNAL_ID_LOOKUP,
    SessionExternalIdLookupRequest,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError

__all__ = [
    "ExternalIdLookup",
    "ImportContext",
    "get_import_context",
    "lookup_imported_external_ids",
    "provide_import_context",
]

ExternalIdLookup = Callable[[Sequence[str]], Awaitable[set[str]]]


@dataclass(frozen=True)
class ImportContext:
    """Import parameters and a lookup of sessions earlier imports stored.

    Attributes:
        params: Parameters passed to the importer.
        find_existing: Returns which of the given session external ids the
            import's agent already stores from the import's source. A fetcher
            can skip reading provider data for those sessions, and the run
            counts them as skipped.
    """

    params: Mapping[str, Any]
    find_existing: ExternalIdLookup


_import_context: ContextVar[ImportContext | None] = ContextVar(
    "kitaru_import_context", default=None
)


def get_import_context() -> ImportContext | None:
    """Return the context of the import running in the current context.

    Returns:
        Import context, None outside an import run.
    """
    return _import_context.get()


@contextmanager
def provide_import_context(context: ImportContext) -> Generator[None, None, None]:
    """Expose an import context to code running inside the block.

    Args:
        context: Context to expose.

    Yields:
        Nothing.
    """
    token = _import_context.set(context)
    try:
        yield
    finally:
        _import_context.reset(token)


async def lookup_imported_external_ids(
    client: KitaruAPIClient,
    agent_id: uuid.UUID,
    imported_from: str | None,
    external_ids: Sequence[str],
) -> set[str]:
    """Find which external ids an agent already stores from a source.

    Args:
        client: API client.
        agent_id: Agent whose sessions are searched.
        imported_from: Source system the sessions came from, None when the
            import names none.
        external_ids: External ids to look up.

    Returns:
        External ids found before the first failed request, so a failure
        only costs reading data that ingestion would skip as a duplicate.
    """
    found: set[str] = set()
    if imported_from is None:
        return found
    unique = list(dict.fromkeys(external_ids))
    for start in range(0, len(unique), MAX_EXTERNAL_ID_LOOKUP):
        request = SessionExternalIdLookupRequest(
            agent_id=agent_id,
            imported_from=imported_from,
            external_ids=unique[start : start + MAX_EXTERNAL_ID_LOOKUP],
        )
        try:
            found.update(await client.sessions.lookup_external_ids(request))
        except APIError:
            # An older server without the route answers 404 or 405, and any
            # failure here only costs reading data ingestion would skip.
            return found
    return found
