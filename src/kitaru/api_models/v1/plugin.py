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
"""Plugin source API models, shared by evaluators and importers."""

import uuid
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import Field

from kitaru.api_models.v1.base import (
    DiscriminatedRequestModel,
    JsonValue,
    PlainStr,
    RequestModel,
)


class PluginVersionState(StrEnum):
    """Lifecycle state of a plugin version.

    Registered versions start ``accepted``. Only an evaluator draft passes
    through the other states: ``writing`` while its author fills it in,
    ``draft`` once it is ready to run and still editable, ``tested`` once a
    calibration run locked it, then ``accepted`` or ``rejected``. A draft
    discarded before it ever ran becomes ``discarded``, which never runs and
    can never be accepted.
    """

    WRITING = "writing"
    DRAFT = "draft"
    TESTED = "tested"
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    DISCARDED = "discarded"


class ScriptPluginSource(DiscriminatedRequestModel):
    """Script plugin source."""

    type: Literal["script"] = Field(default="script")
    blob_id: uuid.UUID = Field(description="Blob holding the script.")
    entrypoint: str = Field(description="Attribute in the file.")


class PackagePluginSource(DiscriminatedRequestModel):
    """Package plugin source."""

    type: Literal["package"] = Field(default="package")
    requirement: str = Field(description="Pinned PEP 508 requirement.")
    entrypoint: str = Field(description="Module and attribute, as module:attribute.")


PluginSource = Annotated[
    ScriptPluginSource | PackagePluginSource, Field(discriminator="type")
]


class EvaluatorConfig(RequestModel):
    """Evaluator config."""

    evaluator: PlainStr = Field(description="Evaluator name.")
    version: int | None = Field(
        default=None,
        description=(
            "Evaluator version, an omitted value resolves to the current version."
        ),
    )
    params: dict[str, JsonValue] = Field(
        default_factory=dict, description="Parameters passed to the evaluator."
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Credential connection, an omitted value resolves to the provider's "
            "default."
        ),
    )


class AnalyzerConfig(RequestModel):
    """Analyzer config."""

    analyzer: PlainStr = Field(description="Analyzer name.")
    min_sessions: int | None = Field(
        default=None,
        ge=1,
        description="Session minimum (built-in insights: 5; others: 1).",
    )
    version: int | None = Field(
        default=None,
        description="Analyzer version; defaults to latest.",
    )
    params: dict[str, JsonValue] = Field(
        default_factory=dict, description="Plugin arguments."
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description="Credential connection; defaults to the provider's default.",
    )
