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
"""Import API models."""

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, ConfigDict, Field, model_validator

from kitaru.api_models.v1.base import (
    DiscriminatedRequestModel,
    JsonValue,
    OwnedResponseModel,
    PlainStr,
    RequestModel,
    ResponseModel,
)
from kitaru.api_models.v1.filter import FilterableListParams
from kitaru.api_models.v1.plugin import AnalyzerConfig, EvaluatorConfig

MAX_IMPORT_FAILURES = 20
DEFAULT_FETCH_CONCURRENCY = 4


class BlobImportSource(DiscriminatedRequestModel):
    """Blob import source."""

    type: Literal["blob"] = Field(default="blob")
    blob_id: uuid.UUID = Field(description="Blob holding the payload to parse.")


class ImportQuery(RequestModel):
    """Import query."""

    model_config = ConfigDict(extra="allow")

    trace_ids: list[str] | None = Field(
        default=None,
        description="Exact trace ids to fetch, instead of a time window.",
    )
    since: AwareDatetime | None = Field(
        default=None, description="Start of the time window to fetch."
    )
    until: AwareDatetime | None = Field(
        default=None, description="End of the time window to fetch."
    )
    concurrency: int = Field(
        default=DEFAULT_FETCH_CONCURRENCY,
        ge=1,
        description="Fetches the importer runs at once.",
    )

    @model_validator(mode="after")
    def _check_window(self) -> Self:
        """Require since without trace ids and reject an inverted window.

        Raises:
            ValueError: Neither trace_ids nor since is set, or until is
                before since.

        Returns:
            The validated query.
        """
        if self.trace_ids is None and self.since is None:
            raise ValueError("since is required when trace_ids is absent")
        if (
            self.since is not None
            and self.until is not None
            and (self.until < self.since)
        ):
            raise ValueError("until must not be before since")
        return self

    def get_window(self) -> tuple[datetime, datetime]:
        """Return the time window, with until defaulting to now.

        Returns:
            Window bounds.
        """
        assert self.since is not None
        return self.since, self.until or datetime.now(UTC)


class ApiImportSource(DiscriminatedRequestModel):
    """API import source."""

    type: Literal["api"] = Field(default="api")
    query: ImportQuery = Field(
        description="Importer-defined selection of what to fetch."
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Connection supplying provider credentials, an omitted value "
            "resolves to the provider's default."
        ),
    )


ImportSource = Annotated[
    BlobImportSource | ApiImportSource, Field(discriminator="type")
]


class ImportCreateRequest(RequestModel):
    """Import create request."""

    importer: PlainStr = Field(description="Importer name.")
    agent_id: uuid.UUID = Field(
        description="Agent imported sessions are created under."
    )
    agent_version_id: uuid.UUID | None = Field(
        default=None,
        description="Agent version recorded on the imported sessions.",
    )
    version: int | None = Field(
        default=None,
        description="Importer version, an omitted value resolves to latest.",
    )
    source: ImportSource | None = Field(
        default=None, description="Where the payload comes from."
    )
    payload_blob_id: uuid.UUID | None = Field(
        default=None,
        deprecated="Use source instead.",
        description="Blob holding the payload to parse.",
    )
    params: dict[str, JsonValue] = Field(
        default_factory=dict, description="Parameters passed to the importer."
    )
    evaluators: list[EvaluatorConfig] = Field(
        default_factory=list,
        description="Evaluators run against every imported session.",
    )
    analyzers: list[AnalyzerConfig] = Field(
        default_factory=list,
        description="Analyzers selected to run across the imported sessions.",
    )
    max_sessions: int | None = Field(
        default=None,
        ge=1,
        description="Maximum number of sessions created by the import.",
    )

    @model_validator(mode="after")
    def _source_xor_payload_blob_id(self) -> Self:
        """Require exactly one of source and payload_blob_id.

        Raises:
            ValueError: Both or neither field was set.

        Returns:
            The validated request.
        """
        legacy = (
            "payload_blob_id" in self.model_fields_set
            and self.payload_blob_id is not None
        )
        if self.source is not None and legacy:
            raise ValueError("source and payload_blob_id are mutually exclusive")
        if self.source is None and not legacy:
            raise ValueError("source is required")
        return self

    def get_source(self) -> ImportSource:
        """Return the import source, mapping the deprecated blob id to it.

        Returns:
            Import source.
        """
        if self.source is not None:
            return self.source
        blob_id = self.payload_blob_id
        assert blob_id is not None
        return BlobImportSource(blob_id=blob_id)


class ImportAnalyzeRequest(RequestModel):
    """Import analyze request."""

    analyzers: list[AnalyzerConfig] = Field(
        min_length=1,
        description="Analyzers run across the import's sessions.",
    )


class ImportListParams(FilterableListParams):
    """Import list params."""


class ImportFailure(ResponseModel):
    """Import failure."""

    line: int = Field(description="Line the failure occurred at.")
    external_id: str | None = Field(
        default=None, description="External id of the failed item."
    )
    error: str = Field(description="Failure reason.")


class ImportPhase(StrEnum):
    """Import phase."""

    DISCOVERING = "discovering"
    FETCHING = "fetching"
    INGESTING = "ingesting"
    RATE_LIMITED = "rate_limited"
    COMPLETED = "completed"


class ImportStats(ResponseModel):
    """Import stats."""

    created: int = Field(description="Sessions created.")
    skipped: int = Field(description="Sessions skipped as duplicates.")
    failed: int = Field(description="Items that failed to import.")
    failures: list[ImportFailure] = Field(
        default_factory=list,
        max_length=MAX_IMPORT_FAILURES,
        description="Sample of failures.",
    )
    limit_reached: bool = Field(
        default=False,
        description="Whether the import stopped at its session limit.",
    )
    oldest_session_at: AwareDatetime | None = Field(
        default=None,
        description="Earliest start time of the sessions created, null when "
        "none created carries one.",
    )
    newest_session_at: AwareDatetime | None = Field(
        default=None,
        description="Latest start time of the sessions created, null when "
        "none created carries one.",
    )
    phase: ImportPhase | None = Field(
        default=None,
        description=(
            "Phase a running import is in, completed once it finished, and "
            "null when the import failed or ran before phases were reported."
        ),
    )
    rate_limited_until: AwareDatetime | None = Field(
        default=None,
        description=(
            "When the provider rate limit the import is waiting out ends, "
            "set while the phase is rate_limited."
        ),
    )
    incomplete_reason: str | None = Field(
        default=None,
        description=(
            "Why the import stopped before reading everything its source "
            "selected, null when it read the whole source."
        ),
    )
    fatal_error: str | None = Field(
        default=None, description="Error that aborted the import."
    )


class ImportResponse(OwnedResponseModel):
    """Import response."""

    id: uuid.UUID = Field(description="Import id.")
    job_id: uuid.UUID | None = Field(
        default=None, description="Job running the import."
    )
    agent_id: uuid.UUID = Field(
        description="Agent imported sessions are created under."
    )
    agent_version_id: uuid.UUID | None = Field(
        default=None,
        description="Agent version recorded on the imported sessions.",
    )
    importer_version_id: uuid.UUID | None = Field(
        default=None, description="Importer version run."
    )
    connection_id: uuid.UUID | None = Field(
        default=None, description="Connection resolved for the import."
    )
    source: ImportSource = Field(description="Where the payload comes from.")
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the importer."
    )
    evaluators: list[EvaluatorConfig] = Field(
        description="Evaluators run against every imported session."
    )
    analyzers: list[AnalyzerConfig] = Field(
        description="Analyzers run against every imported session."
    )
    max_sessions: int | None = Field(
        default=None,
        description="Maximum number of sessions created by the import.",
    )
    stats: ImportStats | None = Field(
        default=None,
        description=(
            "Stats of the import, updated while it runs and final once it finished."
        ),
    )
    error: str | None = Field(default=None, description="Error from a failed import.")
