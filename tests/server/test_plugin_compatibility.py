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
"""Tests for built-in plugin version compatibility."""

import logging
import uuid

import pytest

from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.imports import ImportCreate
from kitaru.server.application.models.job import EvaluationBatchCreate
from kitaru.server.application.models.plugin import EvaluatorConfigInput
from kitaru.server.application.services.plugin_resolution import resolve_plugin_version
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent_version import RunSpec
from kitaru.server.domain.plugin import (
    IncompatiblePluginVersion,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
    ScriptPluginSource,
)
from kitaru.server.domain.plugin_compatibility import check_plugin_version_runnable
from kitaru_test_support import (
    JobAndTaskServices,
    build_job_and_task_services,
    build_worker_actor,
    create_agent,
    create_agent_task,
    create_agent_version,
    create_blob,
    create_evaluation_task,
    create_job,
    create_plugin,
    create_session,
    create_worker,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))
_ENTRYPOINT = "kitaru_evaluator.deterministic:tool_policy"


def _plugin(
    *,
    owner_id: uuid.UUID | None = None,
    name: str = "kitaru/tool-policy",
    kind: PluginKind = PluginKind.EVALUATOR,
    latest_version: int = 4,
) -> Plugin:
    """Build an in-memory plugin.

    Args:
        owner_id: Owning account, None for a built-in.
        name: Plugin name.
        kind: Plugin kind.
        latest_version: Latest stored version number.

    Returns:
        Plugin that has not been stored.
    """
    return Plugin(
        owner_id=owner_id,
        kind=kind,
        name=name,
        latest_version=latest_version,
    )


def _version(
    plugin: Plugin,
    requirement: str,
    *,
    version: int = 1,
    entrypoint: str = _ENTRYPOINT,
) -> PluginVersion:
    """Build a package plugin version.

    Args:
        plugin: Plugin the version belongs to.
        requirement: Pinned requirement.
        version: Version number.
        entrypoint: Package entrypoint.

    Returns:
        Plugin version that has not been stored.
    """
    return PluginVersion(
        plugin_id=plugin.id,
        version=version,
        source=PackagePluginSource(requirement=requirement, entrypoint=entrypoint),
    )


def _unchecked_version(plugin: Plugin, requirement: str) -> PluginVersion:
    """Build a version whose requirement skips package-pin validation.

    Args:
        plugin: Plugin the version belongs to.
        requirement: Requirement text, including values the model rejects.

    Returns:
        Plugin version carrying that requirement.
    """
    return PluginVersion.model_construct(
        id=uuid.uuid4(),
        plugin_id=plugin.id,
        version=1,
        display_version=None,
        source=PackagePluginSource.model_construct(
            type="package",
            requirement=requirement,
            entrypoint=_ENTRYPOINT,
        ),
        created=None,
        updated=None,
    )


@pytest.mark.parametrize(
    "requirement",
    [
        "kitaru-evaluator==0.1.3",
        "Kitaru_Evaluator==0.1.3",
        "kitaru-jsonl-importer==0.1.2",
        "kitaru-braintrust-importer==0.3.0",
        "kitaru-langfuse-importer==0.3.0",
        "kitaru-langsmith-importer==0.3.0",
        "kitaru-post-import-insights==0.5.0",
        "kitaru-post-import-insights[openai]==0.5.0",
    ],
)
def test_old_exact_pin_is_blocked(requirement: str) -> None:
    """Block a built-in pin below the confirmed minimum."""
    plugin = _plugin()
    with pytest.raises(IncompatiblePluginVersion):
        check_plugin_version_runnable(plugin, _version(plugin, requirement))


@pytest.mark.parametrize(
    "requirement",
    [
        "kitaru-evaluator==0.2.0",
        "kitaru-evaluator==0.3.1",
        "kitaru-jsonl-importer==0.2.0",
        "kitaru-braintrust-importer==0.4.0",
        "kitaru-langfuse-importer==0.4.0",
        "kitaru-langsmith-importer==0.4.0",
        "kitaru-post-import-insights==0.6.0",
        "kitaru-post-import-insights[openai]==0.6.0",
    ],
)
def test_minimum_and_newer_pins_are_allowed(requirement: str) -> None:
    """Allow the minimum pin and a newer pin."""
    plugin = _plugin()
    check_plugin_version_runnable(plugin, _version(plugin, requirement))


def test_user_owned_plugin_is_not_blocked() -> None:
    """Leave a user-owned plugin runnable even on an old built-in pin."""
    plugin = _plugin(owner_id=uuid.uuid4())
    check_plugin_version_runnable(plugin, _version(plugin, "kitaru-evaluator==0.1.3"))


def test_script_source_is_not_blocked() -> None:
    """Leave a script source runnable."""
    plugin = _plugin()
    version = PluginVersion(
        plugin_id=plugin.id,
        version=1,
        source=ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="score"),
    )
    check_plugin_version_runnable(plugin, version)


def test_invalid_requirement_is_not_blocked(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Leave a requirement that does not parse runnable."""
    caplog.set_level(logging.DEBUG, logger="kitaru.server.domain.plugin_compatibility")
    plugin = _plugin()
    check_plugin_version_runnable(plugin, _unchecked_version(plugin, "???"))
    assert "did not parse" in caplog.text


def test_non_exact_pin_is_not_blocked(caplog: pytest.LogCaptureFixture) -> None:
    """Leave a requirement that is not one == pin runnable."""
    caplog.set_level(logging.DEBUG, logger="kitaru.server.domain.plugin_compatibility")
    plugin = _plugin()
    check_plugin_version_runnable(
        plugin, _unchecked_version(plugin, "kitaru-evaluator>=0.1.0")
    )
    assert "not an exact pin" in caplog.text


def test_package_outside_the_table_is_not_blocked() -> None:
    """Leave a built-in distribution with no confirmed minimum runnable."""
    plugin = _plugin(name="kitaru/logfire", kind=PluginKind.IMPORTER)
    check_plugin_version_runnable(
        plugin,
        _version(
            plugin,
            "kitaru-logfire-importer==0.1.0",
            entrypoint="kitaru_logfire_importer.importer:importer",
        ),
    )


def test_message_names_the_plugin_pin_and_latest() -> None:
    """Name the plugin, the pin, and the current latest version."""
    plugin = _plugin(latest_version=4)
    with pytest.raises(IncompatiblePluginVersion) as raised:
        check_plugin_version_runnable(
            plugin, _version(plugin, "kitaru-evaluator==0.1.2")
        )
    assert str(raised.value) == (
        "kitaru/tool-policy@1 uses kitaru-evaluator 0.1.2, which is "
        "incompatible with this server. "
        "Use kitaru/tool-policy@latest (currently @4)."
    )


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job, task, and import services."""
    return build_job_and_task_services()


async def _builtin_versions(
    services: JobAndTaskServices,
    kind: PluginKind,
    name: str,
    entrypoint: str,
    *,
    old_requirement: str = "kitaru-evaluator==0.1.2",
    current_requirement: str = "kitaru-evaluator==0.3.1",
) -> tuple[Plugin, PluginVersion, PluginVersion]:
    """Store a built-in with an old pin at version 1 and a current pin at 2.

    Args:
        services: Fake-backed services.
        kind: Plugin kind.
        name: Built-in plugin name.
        entrypoint: Package entrypoint shared by both versions.
        old_requirement: Exact pin stored as version 1.
        current_requirement: Exact pin stored as version 2, the latest.

    Returns:
        Reloaded plugin, the old version, and the current version.
    """
    plugin = await create_plugin(services.plugins, None, kind, name=name)
    old = await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement=old_requirement, entrypoint=entrypoint),
        display_version=old_requirement.split("==", 1)[1],
    )
    current = await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement=current_requirement, entrypoint=entrypoint),
        display_version=current_requirement.split("==", 1)[1],
    )
    return await services.plugins.get(plugin.id), old, current


async def _completed_session(services: JobAndTaskServices) -> uuid.UUID:
    """Store one finished session.

    Args:
        services: Fake-backed services.

    Returns:
        Id of the session.
    """
    agent = await create_agent(services.agents, ACTOR.account.id)
    session = await create_session(
        services.sessions,
        ACTOR.account.id,
        agent_id=agent.id,
        status=SessionStatus.COMPLETED,
    )
    return session.id


async def test_resolve_plugin_version_returns_an_incompatible_version(
    services: JobAndTaskServices,
) -> None:
    """Keep an old built-in version readable. Resolution itself does not block it."""
    plugin, old, _current = await _builtin_versions(
        services, PluginKind.EVALUATOR, "kitaru/tool-policy", _ENTRYPOINT
    )
    resolved = await resolve_plugin_version(plugin, 1, services.plugins)
    assert resolved.id == old.id


async def test_evaluation_request_rejects_an_old_version_and_accepts_latest(
    services: JobAndTaskServices,
) -> None:
    """Reject version 1 of a built-in evaluator and accept latest."""
    await _builtin_versions(
        services, PluginKind.EVALUATOR, "kitaru/tool-policy", _ENTRYPOINT
    )
    session_id = await _completed_session(services)
    with pytest.raises(IncompatiblePluginVersion, match="kitaru/tool-policy@1"):
        await services.job_service.create_evaluations(
            EvaluationBatchCreate(
                input_session_ids=[session_id],
                evaluators=[
                    EvaluatorConfigInput(evaluator="kitaru/tool-policy", version=1)
                ],
            ),
            actor=ACTOR,
        )
    omitted = await services.job_service.create_evaluations(
        EvaluationBatchCreate(
            input_session_ids=[session_id],
            evaluators=[EvaluatorConfigInput(evaluator="kitaru/tool-policy")],
        ),
        actor=ACTOR,
    )
    pinned = await services.job_service.create_evaluations(
        EvaluationBatchCreate(
            input_session_ids=[session_id],
            evaluators=[
                EvaluatorConfigInput(evaluator="kitaru/tool-policy", version=2)
            ],
        ),
        actor=ACTOR,
    )
    assert omitted.id != pinned.id


async def _import_command(
    services: JobAndTaskServices,
    importer: str,
    *,
    version: int | None = None,
    evaluators: list[EvaluatorConfigInput] | None = None,
) -> ImportCreate:
    """Build a file import command.

    Args:
        services: Fake-backed services.
        importer: Importer name.
        version: Importer version, None resolves to latest.
        evaluators: Evaluator configs attached to the import.

    Returns:
        Import create command.
    """
    payload = await create_blob(services.blobs, ACTOR.account.id, content=b"rows")
    agent = await create_agent(
        services.agents, ACTOR.account.id, name=f"agent-{uuid.uuid4().hex[:8]}"
    )
    return ImportCreate(
        importer=importer,
        version=version,
        agent_id=agent.id,
        payload_blob_id=payload.id,
        evaluators=evaluators or [],
    )


async def test_import_request_rejects_an_old_version_and_accepts_latest(
    services: JobAndTaskServices,
) -> None:
    """Reject version 1 of a built-in importer and accept latest."""
    plugin, _old, current = await _builtin_versions(
        services,
        PluginKind.IMPORTER,
        "kitaru/kitaru-jsonl",
        "kitaru_jsonl_importer.importer:parse",
        old_requirement="kitaru-jsonl-importer==0.1.2",
        current_requirement="kitaru-jsonl-importer==0.2.0",
    )
    with pytest.raises(IncompatiblePluginVersion, match="kitaru/kitaru-jsonl@1"):
        await services.import_service.create_import(
            await _import_command(services, plugin.name, version=1), actor=ACTOR
        )
    omitted = await services.import_service.create_import(
        await _import_command(services, plugin.name), actor=ACTOR
    )
    pinned = await services.import_service.create_import(
        await _import_command(services, plugin.name, version=current.version),
        actor=ACTOR,
    )
    assert omitted.importer_version_id == current.id
    assert pinned.importer_version_id == current.id


async def test_import_rejects_an_attached_old_evaluator(
    services: JobAndTaskServices,
) -> None:
    """Reject an import that names an incompatible built-in evaluator version."""
    importer = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.IMPORTER, name="csv"
    )
    await services.plugins.create_version(
        importer.id,
        ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="run"),
        display_version=None,
    )
    await _builtin_versions(
        services, PluginKind.EVALUATOR, "kitaru/tool-policy", _ENTRYPOINT
    )
    command = await _import_command(
        services,
        "csv",
        evaluators=[EvaluatorConfigInput(evaluator="kitaru/tool-policy", version=1)],
    )
    with pytest.raises(IncompatiblePluginVersion, match="kitaru/tool-policy@1"):
        await services.import_service.create_import(command, actor=ACTOR)


async def test_get_spec_raises_for_an_incompatible_version(
    services: JobAndTaskServices,
) -> None:
    """Surface the incompatibility when a spec is read, without changing the task."""
    _plugin_row, old, _current = await _builtin_versions(
        services, PluginKind.EVALUATOR, "kitaru/tool-policy", _ENTRYPOINT
    )
    job = await create_job(services.jobs, ACTOR.account.id)
    task = await create_evaluation_task(
        services.tasks, job.id, plugin_version_id=old.id
    )
    with pytest.raises(IncompatiblePluginVersion, match="@latest"):
        await services.task_service.get_spec(task.id, actor=ACTOR)
    stored = await services.tasks.get(task.id)
    assert stored.status is TaskStatus.PENDING


async def test_claim_fails_an_incompatible_task_and_returns_the_rest(
    services: JobAndTaskServices,
) -> None:
    """Fail a queued built-in pin and still return the other claimed task."""
    _plugin_row, old, _current = await _builtin_versions(
        services, PluginKind.EVALUATOR, "kitaru/tool-policy", _ENTRYPOINT
    )
    bad_job = await create_job(services.jobs, ACTOR.account.id)
    bad = await create_evaluation_task(
        services.tasks, bad_job.id, plugin_version_id=old.id
    )
    good_job = await create_job(services.jobs, ACTOR.account.id)
    agent = await create_agent(services.agents, ACTOR.account.id, name="runner")
    agent_version = await create_agent_version(
        services.agent_versions,
        agent_id=agent.id,
        owner_id=ACTOR.account.id,
        run_spec=RunSpec(command="run.sh", timeout_seconds=60),
    )
    good = await create_agent_task(
        services.tasks, good_job.id, agent_version_id=agent_version.id
    )
    worker = await create_worker(services.workers, ACTOR.account.id)

    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    assert [item.task.id for item in claimed] == [good.id]
    assert claimed[0].task.status is TaskStatus.CLAIMED
    stored = await services.tasks.get(bad.id)
    assert stored.status is TaskStatus.FAILED
    assert stored.error is not None
    assert "kitaru/tool-policy@1" in stored.error
    assert "kitaru-evaluator 0.1.2" in stored.error
    assert "kitaru/tool-policy@latest" in stored.error
    assert "(currently @2)" in stored.error
