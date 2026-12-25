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
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Insight import provenance migration tests."""

import json
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.job import JobKind
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import (
    Plugin,
    PluginKind,
)

IMPORT_PROVENANCE_REVISION = "018_insight_import_provenance"
PREVIOUS_REVISION = "017_connection"


async def test_upgrade_backfills_imports_and_downgrade_preserves_insights() -> None:
    """Backfill valid import references without assigning manual or orphaned rows."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.upgrade(PREVIOUS_REVISION)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        async with factory() as session:
            owner = await SQLAccountRepository(session).create(Account(name="owner"))
            agent = await SQLAgentRepository(session).create(
                Agent(owner_id=owner.id, name="assistant")
            )
            # Seed the plugin and version without newer ORM columns such as
            # current_version and spec, which were added after this migration.
            plugin = Plugin(owner_id=owner.id, kind=PluginKind.ANALYZER, name="trends")
            await session.execute(
                text(
                    "INSERT INTO plugin (id, owner_id, kind, name, metadata, "
                    "latest_version, created, updated) VALUES (:id, :owner_id, "
                    "'analyzer', 'trends', '{}', 1, now(), now())"
                ),
                {"id": plugin.id, "owner_id": owner.id},
            )
            version_id = uuid.uuid4()
            await session.execute(
                text(
                    "INSERT INTO plugin_version (id, plugin_id, version, type, "
                    "requirement, entrypoint, created, updated) VALUES "
                    "(:id, :plugin_id, 1, 'package', 'kitaru-analyzer==1.0.0', "
                    "'pkg:analyze', now(), now())"
                ),
                {"id": version_id, "plugin_id": plugin.id},
            )
            import_id = uuid.uuid4()
            # Seed the historical schema without newer ORM columns such as
            # max_sessions, which was added after this migration.
            await session.execute(
                text(
                    "INSERT INTO import (id, owner_id, agent_id, fetch_query, "
                    "params, evaluators, analyzers, created, updated) VALUES "
                    "(:id, :owner_id, :agent_id, '{}'::jsonb, '{}'::jsonb, "
                    "'[]'::jsonb, '[]'::jsonb, now(), now())"
                ),
                {"id": import_id, "owner_id": owner.id, "agent_id": agent.id},
            )
            job = await SQLJobRepository(session).create(
                Job(owner_id=owner.id, kind=JobKind.IMPORT)
            )
            # Seed tasks the same way, since the task row later gained
            # session_ids.
            task_ids = [uuid.uuid4(), uuid.uuid4()]
            for task_id, task_import_id in zip(
                task_ids, [import_id, uuid.uuid4()], strict=True
            ):
                await session.execute(
                    text(
                        "INSERT INTO task (id, kind, job_id, plugin_version_id, "
                        "import_id, agent_id, status, attempt, on_failure, labels, "
                        "env, inputs, created, updated) VALUES "
                        "(:id, 'analyzer', :job_id, :version_id, :import_id, "
                        ":agent_id, 'pending', 0, 'abort', '{}'::jsonb, "
                        "'{}'::jsonb, '{}'::jsonb, now(), now())"
                    ),
                    {
                        "id": task_id,
                        "job_id": job.id,
                        "version_id": version_id,
                        "import_id": task_import_id,
                        "agent_id": agent.id,
                    },
                )
            insight_ids = [uuid.uuid4() for _ in range(3)]
            # Insert the previous schema, which has no insight.import_id column.
            for insight_id, task_id in zip(insight_ids, [*task_ids, None], strict=True):
                await session.execute(
                    text(
                        "INSERT INTO insight (id, owner_id, agent_id, "
                        "analyzer_version_id, task_id, name, title, type, data, "
                        "metadata, created, updated) VALUES "
                        "(:id, :owner_id, :agent_id, :version_id, :task_id, "
                        "'summary', 'Summary', 'text', CAST(:data AS jsonb), "
                        "'{}'::jsonb, now(), now())"
                    ),
                    {
                        "id": insight_id,
                        "owner_id": owner.id,
                        "agent_id": agent.id,
                        "version_id": version_id if task_id else None,
                        "task_id": task_id,
                        "data": json.dumps({"type": "text", "content": "Finding"}),
                    },
                )
            await session.commit()

        await alembic.upgrade(IMPORT_PROVENANCE_REVISION)
        async with factory() as session:
            # Read the historical schema directly, since later migrations
            # replaced the insight columns selected by InsightORM.
            rows = {
                row.id: row.import_id
                for row in (
                    await session.execute(text("SELECT id, import_id FROM insight"))
                ).all()
            }
            assert rows[insight_ids[0]] == import_id
            assert rows[insight_ids[1]] is None
            assert rows[insight_ids[2]] is None
            plugins = SQLPluginRepository(session)
            await plugins.delete(plugin.id)
            await session.commit()

        await alembic.downgrade(PREVIOUS_REVISION)

        assert await alembic.current_revisions() == [PREVIOUS_REVISION]
        async with engine.connect() as connection:
            analyzer_version_id = await connection.scalar(
                text("SELECT analyzer_version_id FROM insight WHERE id = :insight_id"),
                {"insight_id": insight_ids[0]},
            )
            count = await connection.scalar(text("SELECT count(*) FROM insight"))
        assert analyzer_version_id is None
        assert count == 3
    finally:
        await engine.dispose()
        await drop_test_database(settings)
