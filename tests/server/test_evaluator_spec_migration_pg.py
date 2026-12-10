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
"""PostgreSQL backfill and downgrade tests for migration 030."""

import json
import uuid
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent

SPEC_REVISION = "030_evaluator_spec"
PREVIOUS_REVISION = "029_structured_insight_reports"


async def _insert_version(session: AsyncSession, kind: str) -> uuid.UUID:
    plugin_id = uuid.uuid4()
    version_id = uuid.uuid4()
    await session.execute(
        text(
            "INSERT INTO plugin (id, kind, name, metadata, latest_version, created, "
            "updated) VALUES (:id, :kind, :name, '{}', 1, now(), now())"
        ),
        {"id": plugin_id, "kind": kind, "name": f"{kind}-{plugin_id}"},
    )
    await session.execute(
        text(
            "INSERT INTO plugin_version (id, plugin_id, version, type, requirement, "
            "entrypoint, "
            "created, updated) VALUES (:id, :plugin_id, 1, 'package', 'pkg==1.0', "
            "'m:f', now(), "
            "now())"
        ),
        {"id": version_id, "plugin_id": plugin_id},
    )
    return version_id


async def _insert_evaluation(session: AsyncSession, **row: Any) -> None:
    values = {
        "numerical_value": None,
        "string_value": None,
        "passed": None,
        **row,
    }
    await session.execute(
        text(
            "INSERT INTO evaluation (id, owner_id, evaluator_version_id, session_id, "
            "name, data_type, numerical_value, string_value, passed, created, updated) "
            "VALUES (gen_random_uuid(), :owner_id, :version_id, :session_id, :name, "
            ":data_type, :numerical_value, :string_value, :passed, now(), now())"
        ),
        values,
    )


async def test_upgrade_infers_specs_from_stored_results_and_downgrade_drops_them() -> (
    None
):
    """Infer one spec per evaluator version, leave other kinds without one."""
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
            session_id = uuid.uuid4()
            await session.execute(
                text(
                    "INSERT INTO session (id, owner_id, agent_id, number, origin, "
                    "status, metadata, llm_call_count, tool_call_count, created, "
                    "updated) VALUES (:id, :owner_id, :agent_id, 1, 'recorded', "
                    "'completed', '{}', 0, 0, now(), now())"
                ),
                {"id": session_id, "owner_id": owner.id, "agent_id": agent.id},
            )
            used = await _insert_version(session, "evaluator")
            unused = await _insert_version(session, "evaluator")
            importer = await _insert_version(session, "importer")
            common = {
                "owner_id": owner.id,
                "version_id": used,
                "session_id": session_id,
            }
            await _insert_evaluation(
                session, **common, name="score", data_type="float", numerical_value=0.5
            )
            await _insert_evaluation(
                session,
                **common,
                name="score",
                data_type="float",
                numerical_value=1.0,
                passed=True,
            )
            await _insert_evaluation(
                session,
                **common,
                name="verdict",
                data_type="bool",
                numerical_value=1.0,
                passed=False,
            )
            for label in ("high", "low"):
                await _insert_evaluation(
                    session,
                    **common,
                    name="band",
                    data_type="categorical",
                    numerical_value=0.9,
                    string_value=label,
                )
            await _insert_evaluation(
                session, **common, name="cost", data_type="float", numerical_value=2.0
            )
            await _insert_evaluation(
                session,
                **common,
                name="cost",
                data_type="str",
                string_value="unavailable",
            )
            crowded = await _insert_version(session, "evaluator")
            for index in range(501):
                await _insert_evaluation(
                    session,
                    owner_id=owner.id,
                    version_id=crowded,
                    session_id=session_id,
                    name=f"rule.{index}",
                    data_type="float",
                    numerical_value=1.0,
                )
            await session.commit()

        await alembic.upgrade(SPEC_REVISION)
        async with engine.connect() as connection:
            rows = {
                row.id: (row.spec, row.spec_origin)
                for row in (
                    await connection.execute(
                        text("SELECT id, spec, spec_origin FROM plugin_version")
                    )
                ).all()
            }
        assert rows[importer] == (None, None)
        # More names than a spec may hold: no spec rather than one that
        # fails to load.
        assert rows[crowded] == (None, None)
        assert rows[unused][1] == "inferred"
        assert EvaluatorSpec.model_validate(rows[unused][0]).results == []
        spec_document, origin = rows[used]
        assert origin == "inferred"
        spec = EvaluatorSpec.model_validate(spec_document)
        by_name = {result.name: result for result in spec.results}
        assert set(by_name) == {"band", "cost", "score", "verdict"}
        assert by_name["score"].types == ["float"]
        assert by_name["score"].verdict == "sometimes"
        assert by_name["verdict"].verdict == "always"
        assert by_name["band"].verdict == "never"
        assert by_name["band"].labels == ["high", "low"]
        assert by_name["cost"].types == ["float", "str"]
        assert by_name["cost"].labels is None
        assert all(result.method is None for result in spec.results)
        assert all(not result.required for result in spec.results)
        assert json.loads(json.dumps(spec_document))["spec_version"] == 1

        await alembic.downgrade(PREVIOUS_REVISION)
        async with engine.connect() as connection:
            columns = (
                await connection.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_name = 'plugin_version'"
                    )
                )
            ).scalars()
            assert not {"spec", "spec_origin"} & set(columns)
    finally:
        await engine.dispose()
        await drop_test_database(settings)
