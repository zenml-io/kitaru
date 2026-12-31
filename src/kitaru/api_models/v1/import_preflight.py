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
"""Import preflight API models."""

import uuid
from enum import StrEnum
from typing import Annotated

from pydantic import AwareDatetime, Field

from kitaru.api_models.v1.base import (
    JsonValue,
    PlainStr,
    RequestModel,
    ResponseModel,
    TimestampedResponseModel,
)
from kitaru.api_models.v1.imports import ApiImportSource

MAX_PREFLIGHT_WINDOWS = 10

WindowSeconds = Annotated[int, Field(ge=1)]


class ImportPreflightStatus(StrEnum):
    """Import preflight status."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class ImportPreflightFailureReason(StrEnum):
    """Machine-readable reason a preflight failed."""

    NO_WORKER = "no_worker"


class CredentialStatus(StrEnum):
    """Outcome of a provider credential check."""

    OK = "ok"
    INVALID_CREDENTIALS = "invalid_credentials"
    FORBIDDEN = "forbidden"
    UNREACHABLE = "unreachable"
    RATE_LIMITED = "rate_limited"
    ERROR = "error"
    UNKNOWN = "unknown"


class CountStatus(StrEnum):
    """Outcome of asking the provider to count the checked range."""

    COUNTED = "counted"
    RATE_LIMITED = "rate_limited"
    FAILED = "failed"
    UNSUPPORTED = "unsupported"


class ImportPreflightBudget(RequestModel):
    """Limits a suggested import window must stay within."""

    session_cap: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Sessions an import keeps, the newest first. An omitted value "
            "takes the session cap of the default insights analyzer; an "
            "explicit null estimates an import of every session."
        ),
    )
    max_seconds: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Seconds an import task may run. When the estimate is longer, the "
            "suggestion picks a window that fits. The server sets it from its "
            "importer task timeout."
        ),
    )


class ImportPreflightCreateRequest(RequestModel):
    """Import preflight create request."""

    importer: PlainStr = Field(description="Importer name.")
    version: int | None = Field(
        default=None,
        description="Importer version, an omitted value resolves to latest.",
    )
    agent_id: uuid.UUID | None = Field(
        default=None, description="Agent a later import would create sessions under."
    )
    source: ApiImportSource = Field(description="Provider selection to check.")
    params: dict[str, JsonValue] = Field(
        default_factory=dict, description="Parameters passed to the importer."
    )
    budget: ImportPreflightBudget = Field(
        default_factory=ImportPreflightBudget,
        description="Limits of a suggested window.",
    )
    windows: list[WindowSeconds] = Field(
        default_factory=list,
        max_length=MAX_PREFLIGHT_WINDOWS,
        description=(
            "Look-back windows in seconds, each ending now, to estimate "
            "separately. When set, the check covers the longest window instead "
            "of the selection's start."
        ),
    )


class CredentialCheck(ResponseModel):
    """Provider credential check."""

    status: CredentialStatus = Field(description="Check outcome.")
    message: str | None = Field(default=None, description="Provider or network detail.")


class ImportPreflightSuggestion(ResponseModel):
    """Suggested import selection whose import fits the time limit."""

    since: AwareDatetime | None = Field(
        default=None, description="Suggested window start."
    )
    until: AwareDatetime | None = Field(
        default=None, description="Suggested window end."
    )
    sessions: int = Field(
        ge=1, description="Estimated sessions the suggested window holds."
    )
    reason: str = Field(description="Why the suggestion was made.")


class WindowEstimate(ResponseModel):
    """Estimated sessions and import duration of one look-back window."""

    seconds: int = Field(ge=1, description="Look-back of the window in seconds.")
    since: AwareDatetime = Field(description="Window start.")
    sessions: int | None = Field(
        default=None,
        ge=0,
        description="Estimated sessions in the window, unset when the provider "
        "did not count.",
    )
    imported_sessions: int | None = Field(
        default=None,
        ge=0,
        description="Estimated sessions an import of the window keeps, the "
        "newest up to the session cap. Unset without counts.",
    )
    imported_since: AwareDatetime | None = Field(
        default=None,
        description="Estimated start of the kept sessions, the window start "
        "when it holds no more than the session cap. Placed with the "
        "provider's counted time buckets, unset when it has none.",
    )
    traces: int | None = Field(
        default=None,
        ge=0,
        description="Traces the provider counted, unset when it did not count.",
    )
    duration_seconds: float | None = Field(
        default=None,
        ge=0,
        description="Estimated seconds to import the kept sessions, listing the "
        "window, reading their traces, and storing them. Unset without counts.",
    )
    plan_durations: dict[str, float] | None = Field(
        default=None,
        description="Estimated seconds to import the kept sessions under each "
        "plan of a provider whose plans set its request limit, keyed by plan, "
        "such as the LANGFUSE_PLAN values of Langfuse Cloud. Unset for other "
        "providers and without counts.",
    )
    suggested: bool = Field(
        description="Whether this is the largest non-empty window whose import "
        "of the kept sessions fits the import task time limit."
    )


class ImportPreflightResult(ResponseModel):
    """Import preflight result."""

    supported: bool = Field(
        description="Whether the importer implements a preflight check."
    )
    access_check: CredentialCheck = Field(description="Credential check.")
    count_status: CountStatus | None = Field(
        default=None,
        description="Whether the provider counted the windows. Unset for checks "
        "of listed trace ids and when access failed.",
    )
    windows: list[WindowEstimate] = Field(
        default_factory=list,
        description="Estimates of the requested look-back windows, in request "
        "order, or of the selection's own range when none were requested. At "
        "most one is suggested, none when no non-empty window fits.",
    )
    suggestion: ImportPreflightSuggestion | None = Field(
        default=None,
        description="Newest-first window whose import fits the import task "
        "time limit, set only when importing the checked range's kept "
        "sessions does not. Unset without counts.",
    )
    max_seconds: int | None = Field(
        default=None,
        description="Seconds an import task may run, None when unknown.",
    )
    session_cap: int | None = Field(
        default=None,
        description="Sessions an import keeps, the newest first, as the "
        "estimate applied it. None when unbounded.",
    )
    analyzer_session_cap: int | None = Field(
        default=None,
        description="Sessions the default insights analyzer reads, the newest "
        "first. None when it reads every session or the cap is unknown.",
    )
    rate_limited_until: AwareDatetime | None = Field(
        default=None,
        description="When the provider allows requests again, set when it "
        "rate-limited the check. Retry the preflight after this time.",
    )


class ImportPreflightResponse(TimestampedResponseModel):
    """Import preflight response."""

    id: uuid.UUID = Field(description="Import preflight id.")
    job_id: uuid.UUID = Field(description="Job running the preflight.")
    status: ImportPreflightStatus = Field(description="Preflight status.")
    importer_version_id: uuid.UUID = Field(description="Importer version checked.")
    connection_id: uuid.UUID | None = Field(
        default=None, description="Connection resolved for the preflight."
    )
    agent_id: uuid.UUID | None = Field(
        default=None, description="Agent a later import would create sessions under."
    )
    source: ApiImportSource = Field(description="Provider selection checked.")
    params: dict[str, JsonValue] = Field(
        description="Parameters passed to the importer."
    )
    budget: ImportPreflightBudget = Field(description="Limits of a suggested window.")
    windows: list[int] = Field(
        default_factory=list, description="Look-back windows in seconds."
    )
    result: ImportPreflightResult | None = Field(
        default=None, description="Result of a completed preflight."
    )
    error: str | None = Field(
        default=None, description="Error from a failed preflight."
    )
    failure_reason: ImportPreflightFailureReason | None = Field(
        default=None,
        description="Machine-readable reason of a failed preflight, when known.",
    )
