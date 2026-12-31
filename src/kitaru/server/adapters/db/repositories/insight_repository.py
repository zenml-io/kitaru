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
"""SQL insight repository."""

import json
import uuid
from collections.abc import Mapping

from sqlalchemy import select
from sqlalchemy.orm.attributes import flag_modified

from kitaru.server.adapters.db.filtering import (
    FilterBinding,
    build_scope_condition_binding,
    compile_filter_expression,
)
from kitaru.server.adapters.db.orm.experiment_run import ExperimentRunORM
from kitaru.server.adapters.db.orm.insight import (
    INSIGHT_AGENT_ID_FOREIGN_KEY,
    INSIGHT_ANALYZER_VERSION_ID_FOREIGN_KEY,
    INSIGHT_EXPERIMENT_RUN_ID_FOREIGN_KEY,
    INSIGHT_IMPORT_ID_FOREIGN_KEY,
    INSIGHT_TASK_ID_FOREIGN_KEY,
    InsightORM,
)
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.application.models.insight import InsightFilter
from kitaru.server.domain.agent import AgentNotFound
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.experiment_run import ExperimentRunNotFound
from kitaru.server.domain.imports import ImportNotFound
from kitaru.server.domain.insight import Insight, InsightNotFound
from kitaru.server.domain.plugin import PluginVersionIdNotFound
from kitaru.server.domain.task import TaskNotFound

INSIGHT_FILTER_BINDINGS: Mapping[str, FilterBinding] = {
    "id": InsightORM.id,
    "agent_id": InsightORM.agent_id,
    "import_id": InsightORM.import_id,
    "experiment_run_id": InsightORM.experiment_run_id,
    "experiment_id": build_scope_condition_binding(
        local_column=InsightORM.experiment_run_id,
        related_key=ExperimentRunORM.id,
        scope_column=ExperimentRunORM.experiment_id,
    ),
    "task_id": InsightORM.task_id,
    "name": InsightORM.name,
    "title": InsightORM.title,
    "status": InsightORM.status,
    "source_provider": InsightORM.source_provider,
}


def _serialize_jsonb_columns(row: InsightORM) -> dict[str, str]:
    """Serialize each JSONB column so type-only changes compare distinct."""
    return {
        "coverage": json.dumps(row.coverage, sort_keys=True),
        "highlight": json.dumps(row.highlight, sort_keys=True),
        "next_step": json.dumps(row.next_step, sort_keys=True),
        "findings": json.dumps(row.findings, sort_keys=True),
        "suggested_questions": json.dumps(row.suggested_questions, sort_keys=True),
        "metadata_": json.dumps(row.metadata_, sort_keys=True),
    }


class SQLInsightRepository(BaseSQLRepository[InsightORM]):
    """Insight repository backed by the application database."""

    orm_class = InsightORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return InsightNotFound(entity_id)

    async def create_many(self, insights: list[Insight]) -> list[Insight]:
        """Persist a batch of new insights in one transaction.

        Args:
            insights: Insights to store, in input order.

        Raises:
            AgentNotFound: No agent has the insights' agent id.
            PluginVersionIdNotFound: No plugin version has the analyzer
                version id.
            TaskNotFound: No task has the task id.
            ImportNotFound: No import has the import id.

        Returns:
            Stored insights in input order, with timestamps set.
        """
        if not insights:
            return []
        rows = [InsightORM.from_domain(insight) for insight in insights]

        def _analyzer_not_found() -> PluginVersionIdNotFound:
            analyzer_version_id = insights[0].analyzer_version_id
            assert analyzer_version_id is not None
            return PluginVersionIdNotFound(analyzer_version_id)

        def _import_not_found() -> ImportNotFound:
            import_id = insights[0].import_id
            assert import_id is not None
            return ImportNotFound(import_id)

        def _task_not_found() -> TaskNotFound:
            task_id = insights[0].task_id
            assert task_id is not None
            return TaskNotFound(task_id)

        def _experiment_run_not_found() -> ExperimentRunNotFound:
            experiment_run_id = insights[0].experiment_run_id
            assert experiment_run_id is not None
            return ExperimentRunNotFound(experiment_run_id)

        await self._add_all(
            rows,
            {
                INSIGHT_AGENT_ID_FOREIGN_KEY: lambda: AgentNotFound(
                    insights[0].agent_id
                ),
                INSIGHT_TASK_ID_FOREIGN_KEY: _task_not_found,
                INSIGHT_ANALYZER_VERSION_ID_FOREIGN_KEY: _analyzer_not_found,
                INSIGHT_IMPORT_ID_FOREIGN_KEY: _import_not_found,
                INSIGHT_EXPERIMENT_RUN_ID_FOREIGN_KEY: _experiment_run_not_found,
            },
        )
        return [row.to_domain() for row in rows]

    async def get(self, insight_id: uuid.UUID, exclusive: bool = False) -> Insight:
        """Load an insight by id.

        Args:
            insight_id: Id of the insight.
            exclusive: Whether to lock the row for the duration of the
                transaction.

        Raises:
            InsightNotFound: No insight has this id.

        Returns:
            Stored insight.
        """
        row = await self._get_row(insight_id, exclusive=exclusive)
        return row.to_domain()

    async def query(
        self, insight_filter: InsightFilter
    ) -> tuple[list[Insight], str | None]:
        """Query insights matching a filter.

        Args:
            insight_filter: Filter and pagination parameters.

        Returns:
            Page of matching insights and the next cursor.
        """
        statement = select(InsightORM)
        if insight_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(
                    insight_filter.expression, INSIGHT_FILTER_BINDINGS
                )
            )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            insight_filter,
            IdOrder(InsightORM.id, insight_filter.sort),
        )
        return [row.to_domain() for row in rows], next_cursor

    async def update(self, insight: Insight) -> Insight:
        """Persist changes to an existing insight.

        Args:
            insight: Insight with modified fields.

        Raises:
            InsightNotFound: No insight has this id.

        Returns:
            Stored insight with the updated timestamp renewed.
        """
        row = await self._get_row(insight.id)
        before = _serialize_jsonb_columns(row)
        row.apply_domain(insight)
        after = _serialize_jsonb_columns(row)
        # SQLAlchemy compares JSONB values with Python equality, which treats
        # 1 and True as equal; mark only JSONB columns whose JSON changed so
        # type-only changes flush without rewriting untouched columns.
        for column, serialized in after.items():
            if serialized != before[column]:
                flag_modified(row, column)
        await self._flush()
        return row.to_domain()

    async def delete(self, insight_id: uuid.UUID) -> None:
        """Delete an insight by id.

        Args:
            insight_id: Id of the insight.

        Raises:
            InsightNotFound: No insight has this id.
        """
        await self._delete_row(insight_id)
