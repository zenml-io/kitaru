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
"""Insight use cases."""

import uuid

from kitaru.analytics.events import AnalyticsEvent
from kitaru.server.application.interfaces.agent_repository import AgentRepository
from kitaru.server.application.interfaces.experiment_repository import (
    ExperimentRepository,
)
from kitaru.server.application.interfaces.experiment_run_repository import (
    ExperimentRunRepository,
)
from kitaru.server.application.interfaces.insight_repository import InsightRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.insight import (
    InsightCreate,
    InsightFilter,
    InsightUpdate,
)
from kitaru.server.application.services.analytics_events import (
    build_insight_created_properties,
)
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.insight import Insight


class InsightService:
    """Insight use cases."""

    def __init__(
        self,
        repository: InsightRepository,
        agent_repository: AgentRepository,
        experiment_run_repository: ExperimentRunRepository,
        experiment_repository: ExperimentRepository,
        analytics: ServerAnalytics | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Insight repository.
            agent_repository: Agent repository, to validate the insights'
                agent exists.
            experiment_run_repository: Experiment run repository, to validate
                an optional experiment run link.
            experiment_repository: Experiment repository, to verify a linked
                experiment run belongs to the insights' agent.
            analytics: Analytics tracker, None skips tracking.
        """
        self._repository = repository
        self._agents = agent_repository
        self._experiment_runs = experiment_run_repository
        self._experiments = experiment_repository
        self._analytics = analytics

    async def create_insights(
        self, command: InsightCreate, actor: AuthContext
    ) -> list[Insight]:
        """Create a batch of structured insight reports for one agent.

        Args:
            command: Agent, optional experiment run, and insights to create,
                in input order.
            actor: Caller context.

        Raises:
            AgentNotFound: No agent has the command's agent id.
            ExperimentRunNotFound: No experiment run has the command's
                experiment run id.
            ValidationError: The linked experiment run belongs to another
                agent.

        Returns:
            Created insights in input order.
        """
        await self._agents.get(command.agent_id)
        if command.experiment_run_id is not None:
            run = await self._experiment_runs.get(command.experiment_run_id)
            experiment = await self._experiments.get(run.experiment_id)
            if experiment.agent_id != command.agent_id:
                raise ValidationError(
                    f"Experiment run {run.id} does not belong to agent "
                    f"{command.agent_id}"
                )
        insights = [
            Insight(
                owner_id=actor.account.id,
                agent_id=command.agent_id,
                experiment_run_id=command.experiment_run_id,
                source_provider=item.source_provider,
                name=item.name,
                title=item.title,
                summary=item.summary,
                coverage=item.coverage,
                highlight=item.highlight,
                next_step=item.next_step,
                findings=item.findings,
                suggested_questions=item.suggested_questions,
                metadata=item.metadata,
            )
            for item in command.insights
        ]
        insights = await self._repository.create_many(insights)
        if self._analytics is not None:
            for insight in insights:
                self._analytics.track(
                    actor.account.id,
                    AnalyticsEvent.INSIGHT_CREATED,
                    build_insight_created_properties(insight),
                )
        return insights

    async def get_insight(self, insight_id: uuid.UUID, actor: AuthContext) -> Insight:
        """Get an insight by id.

        Args:
            insight_id: Id of the insight.
            actor: Caller context.

        Raises:
            InsightNotFound: No insight has this id.

        Returns:
            Stored insight.
        """
        _ = actor
        return await self._repository.get(insight_id)

    async def list_insights(
        self, insight_filter: InsightFilter, actor: AuthContext
    ) -> tuple[list[Insight], str | None]:
        """List insights matching a filter.

        Args:
            insight_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching insights and the next cursor.
        """
        _ = actor
        return await self._repository.query(insight_filter)

    async def update_insight(
        self, insight_id: uuid.UUID, command: InsightUpdate, actor: AuthContext
    ) -> Insight:
        """Partially or fully update an insight's report content or review status.

        Args:
            insight_id: Id of the insight.
            command: Fields to change, built from the request's set fields.
            actor: Caller context.

        Raises:
            InsightNotFound: No insight has this id.
            ValidationError: The command clears a required field or leaves an
                invalid findings/highlight combination.

        Returns:
            Updated insight.
        """
        _ = actor
        insight = await self._repository.get(insight_id, exclusive=True)
        fields = command.model_fields_set
        if "name" in fields:
            if command.name is None:
                raise ValidationError("Insight name cannot be cleared")
            insight.update_name(command.name)
        if "title" in fields:
            if command.title is None:
                raise ValidationError("Insight title cannot be cleared")
            insight.update_title(command.title)
        if "summary" in fields:
            insight.update_summary(command.summary)
        if "status" in fields:
            if command.status is None:
                raise ValidationError("Insight status cannot be cleared")
            insight.update_status(command.status)
        if "source_provider" in fields:
            insight.update_source_provider(command.source_provider)
        if "coverage" in fields:
            insight.update_coverage(command.coverage)
        if "next_step" in fields:
            insight.update_next_step(command.next_step)
        if "findings" in fields or "highlight" in fields:
            findings = insight.findings
            if "findings" in fields:
                if command.findings is None:
                    raise ValidationError("Insight findings cannot be cleared")
                findings = command.findings
            highlight = (
                command.highlight if "highlight" in fields else insight.highlight
            )
            try:
                insight.update_findings_and_highlight(findings, highlight)
            except ValidationError as error:
                if (
                    "highlight" not in fields
                    and highlight is not None
                    and str(error).startswith("Highlight ")
                ):
                    raise ValidationError(
                        f"Stored {error} Pass highlight (or null) alongside findings."
                    ) from None
                raise
        if "suggested_questions" in fields:
            if command.suggested_questions is None:
                raise ValidationError("Insight suggested_questions cannot be cleared")
            insight.update_suggested_questions(command.suggested_questions)
        if "metadata" in fields:
            if command.metadata is None:
                raise ValidationError("Insight metadata cannot be cleared")
            insight.update_metadata(command.metadata)
        return await self._repository.update(insight)

    async def delete_insight(self, insight_id: uuid.UUID, actor: AuthContext) -> None:
        """Delete an insight.

        Args:
            insight_id: Id of the insight.
            actor: Caller context.

        Raises:
            InsightNotFound: No insight has this id.
        """
        _ = actor
        await self._repository.delete(insight_id)
