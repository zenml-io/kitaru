#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Strict registry-read tool inputs."""

import uuid
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.calibration_auto_run import (
    DEFAULT_MAX_ROUNDS,
    MAX_ROUNDS_LIMIT,
)
from kitaru.api_models.v1.filter import Filter
from kitaru.mcp.models.common import MCPModel, PageOptions
from kitaru.mcp.references import ParentKind

VersionedKind = Literal["agent", "cohort", "importer", "evaluator", "analyzer"]


class RegistryListRequest(PageOptions):
    """List one page of registry parents, tags, or workers."""

    operation: Literal["list"]
    kind: ParentKind | Literal["tag", "worker"]
    filter: Filter | None = None


class RegistryGetRequest(MCPModel):
    """Get a registry parent by UUID or exact case-sensitive name."""

    operation: Literal["get"]
    kind: ParentKind
    reference: str = Field(min_length=1)


class RegistryListVersionsRequest(PageOptions):
    """List one bounded page of versions for an exact parent reference."""

    operation: Literal["list_versions"]
    kind: VersionedKind
    parent_reference: str = Field(min_length=1)
    filter: Filter | None = None

    @model_validator(mode="after")
    def _validate_filter_support(self) -> Self:
        """Reject filters for plugin version endpoints that do not support them."""
        if (
            self.kind in {"importer", "evaluator", "analyzer"}
            and self.filter is not None
        ):
            raise ValueError("filter is supported only for agent and cohort versions")
        return self


class RegistryGetWorkerRequest(MCPModel):
    """Get one worker by its exact UUID."""

    operation: Literal["get_worker"]
    worker_id: uuid.UUID


class RegistryGetVersionRequest(MCPModel):
    """Get one exact asset or plugin version."""

    operation: Literal["get_version"]
    kind: VersionedKind
    version_id: uuid.UUID | None = None
    parent_reference: str | None = None
    version: int | None = Field(default=None, ge=1)


class RegistryGetCalibrationRequest(MCPModel):
    """One set's calibration."""

    operation: Literal["get_calibration"]
    evaluator_reference: str = Field(min_length=1)
    version: int = Field(ge=1)
    split: Literal["train", "validation"] = Field(
        description=(
            "Set to read. The test set is held out, so its rows and summaries "
            "are not readable here."
        )
    )
    compare_to: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Second version to compare alongside; omitted means the newest "
            "earlier version that scored an expected result."
        ),
    )


class RegistryListExpectationsRequest(PageOptions):
    """One page of an evaluator's expected results in one set."""

    operation: Literal["list_expectations"]
    evaluator_reference: str = Field(min_length=1)
    split: Literal["train", "validation"] = Field(
        description=(
            "Set to list. The test set is held out, so its expected results are "
            "not readable here."
        )
    )
    status: Literal["proposed", "confirmed"] | None = None
    name: str | None = Field(default=None, min_length=1)


class RegistryListCalibrationRunsRequest(PageOptions):
    """One page of an evaluator's calibration runs, newest first."""

    operation: Literal["list_calibration_runs"]
    evaluator_reference: str = Field(min_length=1)
    version: int | None = Field(default=None, ge=1)
    split: Literal["train", "validation", "test"] | None = None


class RegistryGetCalibrationRunRequest(MCPModel):
    """One calibration run's results against the labels it copied."""

    operation: Literal["get_calibration_run"]
    evaluator_reference: str = Field(min_length=1)
    run_id: uuid.UUID
    name: str | None = Field(default=None, min_length=1)


class RegistryListRootCausesRequest(PageOptions):
    """One page of the root causes an evaluator's disagreements are grouped by."""

    operation: Literal["list_root_causes"]
    evaluator_reference: str = Field(min_length=1)


class RegistryGetVersionChangesRequest(MCPModel):
    """An evaluator version's one-line change per root cause."""

    operation: Literal["get_version_changes"]
    evaluator_reference: str = Field(min_length=1)
    version: int = Field(ge=1)


class RegistryGetAutoCalibrationRequest(MCPModel):
    """Read an auto-calibration, or check whether one may start.

    get_auto_calibration: rounds, best version, round in progress, and status;
    auto_run_id omitted reads the newest. preflight_auto_calibration: start
    checks and estimated session scorings from version (default current).
    """

    operation: Literal["get_auto_calibration", "preflight_auto_calibration"]
    evaluator_reference: str = Field(min_length=1)
    auto_run_id: uuid.UUID | None = None
    version: int | None = Field(default=None, ge=1)
    max_rounds: int = Field(default=DEFAULT_MAX_ROUNDS, ge=1, le=MAX_ROUNDS_LIMIT)


RegistryReadRequest = Annotated[
    RegistryListRequest
    | RegistryGetRequest
    | RegistryListVersionsRequest
    | RegistryGetWorkerRequest
    | RegistryGetVersionRequest
    | RegistryGetCalibrationRequest
    | RegistryListExpectationsRequest
    | RegistryListCalibrationRunsRequest
    | RegistryGetCalibrationRunRequest
    | RegistryListRootCausesRequest
    | RegistryGetVersionChangesRequest
    | RegistryGetAutoCalibrationRequest,
    Field(discriminator="operation"),
]
