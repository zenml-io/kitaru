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
"""Insight entity and errors."""

import uuid
from datetime import datetime
from typing import Annotated, Any

from pydantic import AfterValidator, Field

from kitaru.api_models.v1.insight import (
    InsightAction,
    InsightCoverage,
    InsightFinding,
    InsightHighlight,
    InsightStatus,
    SuggestedQuestion,
    check_findings_and_highlight,
)
from kitaru.server.domain.base import DomainModel, NotFoundError, ValidationError
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.names import MAX_NAME_LENGTH, Name


class InsightNotFound(NotFoundError):
    """Raised when an insight lookup does not resolve."""

    def __init__(self, insight_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            insight_id: Id of the missing insight.
        """
        super().__init__(f"Insight {insight_id} was not found")


def validate_title(value: str) -> str:
    """Validate an insight title.

    Args:
        value: Title to validate.

    Raises:
        ValidationError: ``value`` is empty or exceeds the maximum length.

    Returns:
        Validated title.
    """
    if not value:
        raise ValidationError("Insight title must not be empty")
    if len(value) > MAX_NAME_LENGTH:
        raise ValidationError(f"Insight title exceeds {MAX_NAME_LENGTH} characters")
    return value


def validate_findings_and_highlight(
    findings: list[InsightFinding],
    highlight: InsightHighlight | None,
) -> None:
    """Require non-empty findings with unique IDs and a valid highlight pointer.

    Args:
        findings: Report findings.
        highlight: Optional grid highlight pointer.

    Raises:
        ValidationError: Findings are empty, duplicate an ID, or do not satisfy
            the highlight pointer.
    """
    if not findings:
        raise ValidationError("Insight must include at least one finding")
    try:
        check_findings_and_highlight(findings, highlight)
    except ValueError as error:
        raise ValidationError(str(error)) from None


Title = Annotated[str, AfterValidator(validate_title)]


class Insight(DomainModel):
    """Structured insight report."""

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    agent_id: uuid.UUID
    analyzer_version_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    import_id: uuid.UUID | None = None
    experiment_run_id: uuid.UUID | None = None
    invocation_id: uuid.UUID | None = None
    source_provider: str | None = None
    name: Name
    title: Title
    summary: str | None = None
    status: InsightStatus = "new"
    coverage: InsightCoverage | None = None
    highlight: InsightHighlight | None = None
    next_step: InsightAction | None = None
    findings: list[InsightFinding] = Field(min_length=1)
    suggested_questions: list[SuggestedQuestion] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    analyzer_params: dict[str, Any] | None = None
    params_hash: str | None = None
    created: datetime | None = None
    updated: datetime | None = None

    def update_name(self, name: str) -> None:
        """Set a new insight name.

        Args:
            name: New name.
        """
        self.name = name

    def update_title(self, title: str) -> None:
        """Set a new insight title.

        Args:
            title: New title.
        """
        self.title = title

    def update_summary(self, summary: str | None) -> None:
        """Set a new insight summary.

        Args:
            summary: New summary, or None to clear it.
        """
        self.summary = summary

    def update_status(self, status: InsightStatus) -> None:
        """Set a new insight review status.

        Args:
            status: New review status.
        """
        self.status = status

    def update_source_provider(self, source_provider: str | None) -> None:
        """Set a new trace source label.

        Args:
            source_provider: New source provider label, or None to clear it.
        """
        self.source_provider = source_provider

    def update_coverage(self, coverage: InsightCoverage | None) -> None:
        """Set new session coverage accounting.

        Args:
            coverage: New coverage accounting, or None to clear it.
        """
        self.coverage = coverage

    def update_next_step(self, next_step: InsightAction | None) -> None:
        """Set a new top-level recommended next step.

        Args:
            next_step: New next-step action, or None to clear it.
        """
        self.next_step = next_step

    def update_findings_and_highlight(
        self,
        findings: list[InsightFinding],
        highlight: InsightHighlight | None,
    ) -> None:
        """Set findings and highlight together after validating consistency.

        Args:
            findings: New ordered findings.
            highlight: New highlight pointer, or None to clear it.
        """
        validate_findings_and_highlight(findings, highlight)
        self.findings = findings
        self.highlight = highlight

    def update_suggested_questions(
        self, suggested_questions: list[SuggestedQuestion]
    ) -> None:
        """Set new report-level suggested questions.

        Args:
            suggested_questions: New suggested questions.
        """
        self.suggested_questions = suggested_questions

    def update_metadata(self, metadata: dict[str, Any]) -> None:
        """Set new opaque producer metadata.

        Args:
            metadata: New metadata mapping.
        """
        self.metadata = metadata
