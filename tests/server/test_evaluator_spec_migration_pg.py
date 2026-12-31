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
"""PostgreSQL backfill and downgrade tests for migration 032."""

import json
import uuid
from typing import Any

import pytest
from sqlalchemy import Connection, event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.evaluator import EvaluatorVersionResponse
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.rest.mapping.plugins import plugin_version_to_response
from kitaru.server.api.bootstrap import (
    DEFAULT_PLUGIN_DEFINITIONS,
    register_default_plugins,
)
from kitaru.server.api.default_evaluator_specs import DEFAULT_EVALUATOR_SPECS
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.names import RESERVED_NAMESPACE

SPEC_REVISION = "032_evaluator_calibration"
PREVIOUS_REVISION = "031_server_workspace_identity"
TOOL_POLICY = f"{RESERVED_NAMESPACE}/tool-policy"


async def _insert_version(
    session: AsyncSession,
    kind: str,
    *,
    name: str | None = None,
    requirement: str = "pkg==1.0",
    entrypoint: str = "m:f",
    spec: dict[str, Any] | None = None,
) -> uuid.UUID:
    plugin_id = uuid.uuid4()
    version_id = uuid.uuid4()
    await session.execute(
        text(
            "INSERT INTO plugin (id, kind, name, metadata, latest_version, created, "
            "updated) VALUES (:id, :kind, :name, '{}', 1, now(), now())"
        ),
        {"id": plugin_id, "kind": kind, "name": name or f"{kind}-{plugin_id}"},
    )
    columns = "id, plugin_id, version, type, requirement, entrypoint"
    values = ":id, :plugin_id, 1, 'package', :requirement, :entrypoint"
    parameters: dict[str, Any] = {
        "id": version_id,
        "plugin_id": plugin_id,
        "requirement": requirement,
        "entrypoint": entrypoint,
    }
    if spec is not None:
        columns += ", spec, spec_origin"
        values += ", CAST(:spec AS jsonb), 'declared'"
        parameters["spec"] = json.dumps(spec)
    await session.execute(
        text(
            f"INSERT INTO plugin_version ({columns}, created, updated) "
            f"VALUES ({values}, now(), now())"
        ),
        parameters,
    )
    return version_id


async def _insert_recorded_session(
    session: AsyncSession,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Store an owner and one completed session that evaluations can point at."""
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
    return owner.id, session_id


async def _insert_crowded_evaluations(
    session: AsyncSession,
    owner_id: uuid.UUID,
    version_id: uuid.UUID,
    session_id: uuid.UUID,
) -> None:
    """Store more distinct result names than a spec may hold."""
    await session.execute(
        text(
            "INSERT INTO evaluation (id, owner_id, evaluator_version_id, session_id, "
            "name, data_type, numerical_value, passed, created, updated) "
            "SELECT gen_random_uuid(), :owner_id, :version_id, :session_id, "
            "'rule.' || index, CASE WHEN index = 0 THEN 'bool' ELSE 'float' END, "
            "1.0, CASE WHEN index = 0 THEN true END, now(), now() "
            "FROM generate_series(0, 500) AS index"
        ),
        {"owner_id": owner_id, "version_id": version_id, "session_id": session_id},
    )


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
            owner_id, session_id = await _insert_recorded_session(session)
            used = await _insert_version(session, "evaluator")
            unused = await _insert_version(session, "evaluator")
            importer = await _insert_version(session, "importer")
            common = {
                "owner_id": owner_id,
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
            await _insert_evaluation(
                session,
                **common,
                name="tone",
                data_type="categorical",
                numerical_value=0.5,
                string_value="\x1b[31mred",
            )
            # A deleted version's results stay behind without a version row.
            await _insert_evaluation(
                session,
                **{**common, "version_id": uuid.uuid4()},
                name="orphan",
                data_type="str",
                string_value="left behind",
            )
            crowded = await _insert_version(session, "evaluator")
            await _insert_crowded_evaluations(session, owner_id, crowded, session_id)
            tool_policy = next(
                definition
                for definition in DEFAULT_PLUGIN_DEFINITIONS
                if definition.name == TOOL_POLICY
            )
            crowded_default = await _insert_version(
                session,
                "evaluator",
                name=tool_policy.name,
                requirement=tool_policy.requirement,
                entrypoint=tool_policy.entrypoint,
            )
            await _insert_crowded_evaluations(
                session, owner_id, crowded_default, session_id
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
        assert rows[crowded][1] == "inferred"
        (catch_all,) = EvaluatorSpec.model_validate(rows[crowded][0]).results
        assert catch_all.name_pattern == "{name}"
        assert catch_all.types == ["bool", "float"]
        assert catch_all.verdict == "sometimes"
        assert rows[unused][1] == "inferred"
        assert EvaluatorSpec.model_validate(rows[unused][0]).results == []
        spec_document, origin = rows[used]
        assert origin == "inferred"
        spec = EvaluatorSpec.model_validate(spec_document)
        by_name = {result.name: result for result in spec.results}
        assert set(by_name) == {"band", "cost", "score", "tone", "verdict"}
        assert by_name["score"].types == ["float"]
        assert by_name["score"].verdict == "sometimes"
        assert by_name["verdict"].verdict == "always"
        assert by_name["band"].verdict == "never"
        assert by_name["band"].labels == ["high", "low"]
        assert by_name["cost"].types == ["float", "str"]
        assert by_name["cost"].labels is None
        # A stored label that is not a plain string leaves the label set open.
        assert by_name["tone"].labels is None
        assert all(result.method is None for result in spec.results)
        assert all(not result.required for result in spec.results)
        assert json.loads(json.dumps(spec_document))["spec_version"] == 1

        # The ORM maps columns that later revisions add.
        await alembic.upgrade()
        async with factory() as session:
            repository = SQLPluginRepository(session)
            for version_id in (used, unused, crowded, crowded_default):
                version = await repository.get_version_by_id(version_id)
                response = plugin_version_to_response(version, EvaluatorVersionResponse)
                assert response.spec_origin is EvaluatorSpecOrigin.INFERRED
            await register_default_plugins(repository)
            await session.commit()
        async with factory() as session:
            synced = await SQLPluginRepository(session).get_version_by_id(
                crowded_default
            )
        assert synced.spec_origin is EvaluatorSpecOrigin.DECLARED
        assert synced.spec == DEFAULT_EVALUATOR_SPECS[TOOL_POLICY]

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


async def test_upgrade_backfills_a_version_registered_during_the_result_scan() -> None:
    """Skip a version missing from the version scan and backfill an empty spec."""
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
            owner_id, session_id = await _insert_recorded_session(session)
            await session.commit()

        late_plugin = uuid.uuid4()
        late = uuid.uuid4()
        inserted = False

        # Stand in for a running server that registers a version and stores a
        # result between the migration's version scan and its result scan.
        def _register_late_version(
            connection: Connection,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> None:
            nonlocal inserted
            if inserted or "GROUP BY evaluator_version_id, name" not in statement:
                return
            inserted = True
            cursor.execute(
                "INSERT INTO plugin (id, kind, name, metadata, latest_version, "
                f"created, updated) VALUES ('{late_plugin}', 'evaluator', 'late', "
                "'{}', 1, now(), now())"
            )
            cursor.execute(
                "INSERT INTO plugin_version (id, plugin_id, version, type, "
                "requirement, entrypoint, created, updated) VALUES "
                f"('{late}', '{late_plugin}', 1, 'package', 'pkg==1.0', 'm:f', "
                "now(), now())"
            )
            cursor.execute(
                "INSERT INTO evaluation (id, owner_id, evaluator_version_id, "
                "session_id, name, data_type, numerical_value, created, updated) "
                f"VALUES (gen_random_uuid(), '{owner_id}', '{late}', "
                f"'{session_id}', 'score', 'float', 1.0, now(), now())"
            )

        event.listen(
            engine.sync_engine, "before_cursor_execute", _register_late_version
        )
        try:
            await alembic.upgrade(SPEC_REVISION)
        finally:
            event.remove(
                engine.sync_engine, "before_cursor_execute", _register_late_version
            )
        assert inserted

        # Read with SQL rather than the ORM, which maps columns that later
        # migrations add and this revision doesn't have yet.
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text("SELECT spec, spec_origin FROM plugin_version WHERE id = :id"),
                    {"id": late},
                )
            ).one()
        assert EvaluatorSpec.model_validate(row.spec) == EvaluatorSpec(results=[])
        assert row.spec_origin == EvaluatorSpecOrigin.INFERRED.value
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_upgrade_defaults_the_spec_of_spec_less_evaluator_inserts() -> None:
    """Give spec-less evaluator inserts the empty inferred spec until downgrade."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.upgrade(SPEC_REVISION)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        declared_spec = {
            "spec_version": 1,
            "params_schema": None,
            "results": [{"name": "score", "types": ["float"]}],
        }
        # Stand in for a pre-032 server that inserts without the spec columns.
        async with factory() as session:
            evaluator = await _insert_version(session, "evaluator")
            analyzer = await _insert_version(session, "analyzer")
            importer = await _insert_version(session, "importer")
            declared = await _insert_version(session, "evaluator", spec=declared_spec)
            await session.commit()
        async with engine.connect() as connection:
            rows = {
                row.id: (row.spec, row.spec_origin)
                for row in (
                    await connection.execute(
                        text("SELECT id, spec, spec_origin FROM plugin_version")
                    )
                ).all()
            }
        assert rows[evaluator] == (
            {"spec_version": 1, "params_schema": None, "results": []},
            "inferred",
        )
        assert rows[analyzer] == (None, None)
        assert rows[importer] == (None, None)
        assert rows[declared] == (declared_spec, "declared")

        await alembic.downgrade(PREVIOUS_REVISION)
        async with engine.connect() as connection:
            leftovers = (
                await connection.execute(
                    text(
                        "SELECT tgname FROM pg_trigger "
                        "WHERE tgname = 'plugin_version_default_evaluator_spec' "
                        "UNION ALL SELECT proname FROM pg_proc "
                        "WHERE proname = 'plugin_version_default_evaluator_spec'"
                    )
                )
            ).all()
        assert leftovers == []
    finally:
        await engine.dispose()
        await drop_test_database(settings)
