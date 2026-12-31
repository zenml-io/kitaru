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
"""Session limits analyzers declare and the preflight session cap."""

import uuid

import pytest

from kitaru.api_models.v1.analyzer import DEFAULT_INSIGHTS_ANALYZER, AnalyzerResponse
from kitaru.api_models.v1.import_preflight import (
    ImportPreflightBudget,
    ImportPreflightCreateRequest,
)
from kitaru.server.adapters.rest.mapping.import_preflights import (
    import_preflight_create_to_command,
)
from kitaru.server.adapters.rest.mapping.plugins import plugin_to_response
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.import_preflight_service import (
    ImportPreflightService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import (
    AnalyzerConfig,
    PluginKind,
    ScriptPluginSource,
    get_analyzer_session_limits,
)
from kitaru.server.domain.task import ImportPreflightTask, ImportPreflightTaskDetails
from kitaru_test_support import (
    JobAndTaskServices,
    build_job_and_task_services,
    create_blob,
    create_job,
    create_plugin,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job and task services."""
    return build_job_and_task_services()


@pytest.mark.parametrize(
    ("name", "minimum", "maximum"),
    [
        ("kitaru/post-import-insights", 5, 1000),
        (DEFAULT_INSIGHTS_ANALYZER, 5, 1000),
        ("kitaru/openai-session-findings", 1, None),
        ("clustering", 1, None),
    ],
)
def test_analyzers_declare_their_session_limits(
    name: str, minimum: int, maximum: int | None
) -> None:
    limits = get_analyzer_session_limits(name)
    assert (limits.min_sessions, limits.max_sessions) == (minimum, maximum)
    config = AnalyzerConfig(analyzer=name, version=1, analyzer_version_id=uuid.uuid4())
    assert config.get_min_sessions() == minimum


async def test_analyzer_responses_carry_the_session_limits(
    services: JobAndTaskServices,
) -> None:
    plugin = await create_plugin(
        services.plugins,
        ACTOR.account.id,
        PluginKind.ANALYZER,
        name=DEFAULT_INSIGHTS_ANALYZER,
    )
    response = plugin_to_response(plugin, AnalyzerResponse)
    assert (response.min_sessions, response.max_sessions) == (5, 1000)


async def _get_preflight_budget(
    services: JobAndTaskServices, budget: ImportPreflightBudget
) -> ImportPreflightBudget:
    plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.IMPORTER, provider="acme"
    )
    code = await create_blob(services.blobs, ACTOR.account.id, content=b"code")
    version = await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=code.id, entrypoint="importer"),
        display_version=None,
    )
    job = await create_job(services.jobs, ACTOR.account.id)
    [task] = await services.tasks.create_many(
        [
            ImportPreflightTask(
                job_id=job.id,
                plugin_version_id=version.id,
                query={"since": "2026-12-01T00:00:00Z"},
                budget=budget,
            )
        ]
    )
    spec = await services.task_service.get_spec(task.id, actor=ACTOR)
    assert isinstance(spec.details, ImportPreflightTaskDetails)
    assert spec.details.analyzer_session_cap == 1000
    return spec.details.budget


async def test_preflight_spec_keeps_an_uncapped_budget(
    services: JobAndTaskServices,
) -> None:
    budget = await _get_preflight_budget(
        services, ImportPreflightBudget(session_cap=None)
    )
    assert budget.session_cap is None
    assert budget.max_seconds == services.task_service._policy.importer_timeout_seconds


async def test_preflight_spec_keeps_a_requested_session_cap(
    services: JobAndTaskServices,
) -> None:
    budget = await _get_preflight_budget(
        services, ImportPreflightBudget(session_cap=50)
    )
    assert budget.session_cap == 50


@pytest.mark.parametrize(
    ("budget", "stored"),
    [({}, 1000), ({"session_cap": None}, None), ({"session_cap": 50}, 50)],
)
async def test_preflight_fills_only_an_omitted_session_cap(
    services: JobAndTaskServices,
    budget: dict[str, int | None],
    stored: int | None,
) -> None:
    plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.IMPORTER, name="acme"
    )
    code = await create_blob(services.blobs, ACTOR.account.id, content=b"code")
    await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=code.id, entrypoint="importer"),
        display_version=None,
    )
    request = ImportPreflightCreateRequest.model_validate(
        {
            "importer": "acme",
            "source": {"type": "api", "query": {"trace_ids": ["trace1"]}},
            "budget": budget,
        }
    )
    service = ImportPreflightService(
        services.jobs,
        services.tasks,
        services.agents,
        services.plugins,
        services.connections,
        services.transitions,
        60,
    )
    task = await service.create_preflight(
        import_preflight_create_to_command(request), ACTOR
    )
    assert task.budget.session_cap == stored
