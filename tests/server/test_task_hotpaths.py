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
"""Unit regression tests for task claim batching and job advancement hot paths."""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from functools import partial

import pytest
from pydantic import SecretStr

from kitaru.api_models.v1.job import JobStatus
from kitaru.api_models.v1.task import TaskOnFailure, TaskStatus
from kitaru.server.adapters.db.encryption import DecryptionError
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import AgentNotFound
from kitaru.server.domain.agent_version import AgentVersionNotFound, RunSpec
from kitaru.server.domain.plugin import (
    IncompatiblePluginVersion,
    PackagePluginSource,
    PluginKind,
    ScriptPluginSource,
)
from kitaru.server.domain.secret import Secret, SecretNotFound
from kitaru.server.domain.task import Task
from kitaru_test_support import (
    FakeReplayRepository,
    JobAndTaskServices,
    build_job_and_task_services,
    build_worker_actor,
    create_agent,
    create_agent_task,
    create_agent_version,
    create_analysis_task,
    create_blob,
    create_connection,
    create_evaluation_task,
    create_import,
    create_import_task,
    create_job,
    create_plugin,
    create_replay,
    create_secret,
    create_session,
    create_worker,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.fixture
def services() -> JobAndTaskServices:
    """Provide fake-backed job and task services."""
    return build_job_and_task_services()


async def test_advance_job_skips_list_by_job_on_intermediate_completions(
    services: JobAndTaskServices,
) -> None:
    """Intermediate completions check has_non_terminal instead of loading all tasks."""
    job = await create_job(services.jobs, ACTOR.account.id, status=JobStatus.RUNNING)
    tasks = [await create_agent_task(services.tasks, job.id) for _ in range(4)]
    now = datetime.now(UTC)
    worker = await create_worker(services.workers, ACTOR.account.id)
    for task in tasks:
        task.claim(worker.id, now)
        task.start(now)
        await services.tasks.update(task)

    list_calls = 0
    original_list_by_job = services.tasks.list_by_job

    async def recording_list_by_job(job_id: uuid.UUID) -> list[Task]:
        nonlocal list_calls
        list_calls += 1
        return await original_list_by_job(job_id)

    services.tasks.list_by_job = recording_list_by_job  # type: ignore[method-assign]

    for task in tasks[:-1]:
        await services.task_service._transitions.apply_status(
            task, partial(Task.complete, result=None, now=now)
        )
    assert list_calls == 0
    assert (await services.jobs.get(job.id)).status is JobStatus.RUNNING

    await services.task_service._transitions.apply_status(
        tasks[-1], partial(Task.complete, result=None, now=now)
    )
    assert list_calls == 1
    assert (await services.jobs.get(job.id)).status is JobStatus.COMPLETED


async def test_advance_job_abort_on_failure_stamps_cancel_without_listing_siblings(
    services: JobAndTaskServices,
) -> None:
    """An aborting failure stamps cancel_requested_at without loading siblings."""
    job = await create_job(services.jobs, ACTOR.account.id, status=JobStatus.RUNNING)
    first = await create_agent_task(
        services.tasks, job.id, on_failure=TaskOnFailure.ABORT
    )
    second = await create_agent_task(
        services.tasks, job.id, on_failure=TaskOnFailure.ABORT
    )
    now = datetime.now(UTC)
    worker = await create_worker(services.workers, ACTOR.account.id)
    for task in (first, second):
        task.claim(worker.id, now)
        task.start(now)
        await services.tasks.update(task)

    list_calls = 0
    original_list_by_job = services.tasks.list_by_job

    async def recording_list_by_job(job_id: uuid.UUID) -> list[Task]:
        nonlocal list_calls
        list_calls += 1
        return await original_list_by_job(job_id)

    services.tasks.list_by_job = recording_list_by_job  # type: ignore[method-assign]

    await services.task_service._transitions.apply_status(
        first, partial(Task.fail, error="boom", result=None, now=now)
    )
    mid_job = await services.jobs.get(job.id)
    assert list_calls == 0
    assert mid_job.status is JobStatus.RUNNING
    assert mid_job.cancel_requested_at is not None

    await services.task_service._transitions.apply_status(
        second, partial(Task.cancel, now=now)
    )
    final_job = await services.jobs.get(job.id)
    assert list_calls == 1
    assert final_job.status is JobStatus.FAILED
    assert final_job.error == "boom"


async def test_advance_job_continue_on_failure_does_not_stamp_cancel(
    services: JobAndTaskServices,
) -> None:
    """A continue-on-failure task skips cancel stamping and settles failed."""
    job = await create_job(services.jobs, ACTOR.account.id, status=JobStatus.RUNNING)
    first = await create_agent_task(
        services.tasks, job.id, on_failure=TaskOnFailure.CONTINUE
    )
    second = await create_agent_task(
        services.tasks, job.id, on_failure=TaskOnFailure.CONTINUE
    )
    now = datetime.now(UTC)
    worker = await create_worker(services.workers, ACTOR.account.id)
    for task in (first, second):
        task.claim(worker.id, now)
        task.start(now)
        await services.tasks.update(task)

    await services.task_service._transitions.apply_status(
        first, partial(Task.fail, error="soft-fail", result=None, now=now)
    )
    mid_job = await services.jobs.get(job.id)
    assert mid_job.status is JobStatus.RUNNING
    assert mid_job.cancel_requested_at is None

    await services.task_service._transitions.apply_status(
        second, partial(Task.complete, result=None, now=now)
    )
    final_job = await services.jobs.get(job.id)
    assert final_job.status is JobStatus.FAILED
    assert final_job.error == "soft-fail"


async def test_build_specs_matches_build_spec_across_all_task_kinds_and_errors(
    services: JobAndTaskServices,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batched build_specs matches build_spec and isolates per-task errors."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    secret = await create_secret(
        services.secrets,
        ACTOR.account.id,
        name="agent-secret",
        values={"API_KEY": SecretStr("top-secret")},
    )
    version = await create_agent_version(
        services.agent_versions,
        agent.id,
        ACTOR.account.id,
        run_spec=RunSpec(command="python run.py", secret_ids=[secret.id]),
    )
    baseline = await create_session(services.sessions, ACTOR.account.id, agent.id)
    result_session = await create_session(services.sessions, ACTOR.account.id, agent.id)

    code_blob = await create_blob(services.blobs, ACTOR.account.id, content=b"code")
    payload_blob = await create_blob(services.blobs, ACTOR.account.id, content=b"data")
    conn_secret = await create_secret(
        services.secrets,
        ACTOR.account.id,
        name="conn-secret",
        internal=True,
        values={"PROVIDER_KEY": SecretStr("pk")},
    )
    connection = await create_connection(
        services.connections,
        ACTOR.account.id,
        conn_secret.id,
        name="provider-conn",
        env={"BASE_URL": "https://example.test"},
    )

    eval_plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.EVALUATOR, name="eval-a"
    )
    eval_version = await services.plugins.create_version(
        eval_plugin.id,
        ScriptPluginSource(blob_id=code_blob.id, entrypoint="score"),
        display_version=None,
    )
    bad_plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.EVALUATOR, name="eval-bad"
    )
    bad_version = await services.plugins.create_version(
        bad_plugin.id,
        PackagePluginSource(entrypoint="pkg:fn", requirement="pkg==1.0.0"),
        display_version=None,
    )
    import_plugin = await create_plugin(
        services.plugins,
        ACTOR.account.id,
        PluginKind.IMPORTER,
        name="imp-a",
        provider="acme",
    )
    import_version = await services.plugins.create_version(
        import_plugin.id,
        ScriptPluginSource(blob_id=code_blob.id, entrypoint="imp"),
        display_version=None,
    )
    analysis_plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.ANALYZER, name="ana-a"
    )
    analysis_version = await services.plugins.create_version(
        analysis_plugin.id,
        ScriptPluginSource(blob_id=code_blob.id, entrypoint="analyze"),
        display_version=None,
    )

    agent_job = await create_job(services.jobs, ACTOR.account.id)
    replays = services.task_service._replays
    assert isinstance(replays, FakeReplayRepository)
    replay = await create_replay(
        replays,
        ACTOR.account.id,
        agent_job.id,
        uuid.uuid4(),
        baseline.id,
    )
    replay.result_session_id = result_session.id
    await replays.update(replay)

    eval_job = await create_job(services.jobs, ACTOR.account.id)
    imp_job = await create_job(services.jobs, ACTOR.account.id)
    ana_job = await create_job(services.jobs, ACTOR.account.id)
    missing_job = await create_job(services.jobs, ACTOR.account.id)
    incompat_job = await create_job(services.jobs, ACTOR.account.id)

    import_ = await create_import(
        services.imports,
        ACTOR.account.id,
        agent.id,
        job_id=imp_job.id,
        importer_version_id=import_version.id,
        connection_id=connection.id,
        payload_blob_id=payload_blob.id,
    )

    agent_task = await create_agent_task(
        services.tasks, agent_job.id, agent_version_id=version.id, inputs={"q": "hi"}
    )
    eval_task = await create_evaluation_task(
        services.tasks,
        eval_job.id,
        plugin_version_id=eval_version.id,
        input_session_id=result_session.id,
        connection_id=connection.id,
    )
    import_task = await create_import_task(
        services.tasks, imp_job.id, import_id=import_.id
    )
    analysis_task = await create_analysis_task(
        services.tasks,
        ana_job.id,
        plugin_version_id=analysis_version.id,
        agent_id=agent.id,
        connection_id=connection.id,
    )
    missing_task = await create_agent_task(
        services.tasks, missing_job.id, agent_version_id=uuid.uuid4()
    )
    incompat_task = await create_evaluation_task(
        services.tasks,
        incompat_job.id,
        plugin_version_id=bad_version.id,
        input_session_id=baseline.id,
    )

    from kitaru.server.application.services import task_spec as task_spec_module

    def fake_compat_check(plugin: object, plugin_version: object) -> None:
        _ = plugin
        if getattr(plugin_version, "id", None) == bad_version.id:
            raise IncompatiblePluginVersion("eval-bad", 1, "kitaru-test", "1.0.0", 2)

    monkeypatch.setattr(
        task_spec_module, "check_plugin_version_runnable", fake_compat_check
    )

    valid_tasks: list[Task] = [agent_task, eval_task, import_task, analysis_task]
    expected_specs = {
        task.id: await services.task_service._spec_builder.build_spec(task)
        for task in valid_tasks
    }

    worker = await create_worker(services.workers, ACTOR.account.id)
    claimed = await services.task_service.claim_tasks(
        20, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    assert [item.task.id for item in claimed] == [task.id for task in valid_tasks]
    for item in claimed:
        assert item.spec == expected_specs[item.task.id]

    assert (await services.tasks.get(missing_task.id)).status is TaskStatus.CANCELED
    assert (await services.jobs.get(missing_job.id)).status is JobStatus.CANCELED
    failed_incompat = await services.tasks.get(incompat_task.id)
    assert failed_incompat.status is TaskStatus.FAILED
    assert failed_incompat.error is not None
    assert "eval-bad" in failed_incompat.error


async def test_build_specs_checks_plugin_compatibility_before_decrypting_secrets(
    services: JobAndTaskServices,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An incompatible plugin with an unreadable secret fails only its own task."""
    agent = await create_agent(services.agents, ACTOR.account.id)
    session = await create_session(services.sessions, ACTOR.account.id, agent.id)
    code_blob = await create_blob(services.blobs, ACTOR.account.id, content=b"code")

    good_secret = await create_secret(
        services.secrets,
        ACTOR.account.id,
        name="good-secret",
        internal=True,
        values={"API_KEY": SecretStr("good-key")},
    )
    unreadable_secret = await create_secret(
        services.secrets,
        ACTOR.account.id,
        name="unreadable-secret",
        internal=True,
        values={"API_KEY": SecretStr("corrupted")},
    )
    good_conn = await create_connection(
        services.connections,
        ACTOR.account.id,
        good_secret.id,
        name="good-conn",
        env={"BASE_URL": "https://good.test"},
    )
    bad_conn = await create_connection(
        services.connections,
        ACTOR.account.id,
        unreadable_secret.id,
        name="bad-conn",
        env={"BASE_URL": "https://bad.test"},
    )

    good_plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.EVALUATOR, name="eval-good"
    )
    good_version = await services.plugins.create_version(
        good_plugin.id,
        ScriptPluginSource(blob_id=code_blob.id, entrypoint="score"),
        display_version=None,
    )
    bad_plugin = await create_plugin(
        services.plugins, ACTOR.account.id, PluginKind.EVALUATOR, name="eval-incompat"
    )
    bad_version = await services.plugins.create_version(
        bad_plugin.id,
        PackagePluginSource(entrypoint="pkg:fn", requirement="pkg==1.0.0"),
        display_version=None,
    )

    bad_job = await create_job(services.jobs, ACTOR.account.id)
    good_job = await create_job(services.jobs, ACTOR.account.id)
    bad_task = await create_evaluation_task(
        services.tasks,
        bad_job.id,
        plugin_version_id=bad_version.id,
        input_session_id=session.id,
        connection_id=bad_conn.id,
    )
    good_task = await create_evaluation_task(
        services.tasks,
        good_job.id,
        plugin_version_id=good_version.id,
        input_session_id=session.id,
        connection_id=good_conn.id,
    )

    from kitaru.server.application.services import task_spec as task_spec_module

    def reject_bad(plugin: object, plugin_version: object) -> None:
        _ = plugin
        if getattr(plugin_version, "id", None) == bad_version.id:
            raise IncompatiblePluginVersion("eval-incompat", 1, "kitaru-test", "1.0", 2)

    monkeypatch.setattr(task_spec_module, "check_plugin_version_runnable", reject_bad)

    original_get_many = services.secrets.get_many
    requested_secret_ids: list[list[uuid.UUID]] = []

    async def failing_get_many(
        secret_ids: Sequence[uuid.UUID],
    ) -> dict[uuid.UUID, Secret]:
        requested_secret_ids.append(list(secret_ids))
        if unreadable_secret.id in secret_ids:
            raise DecryptionError("wrong encryption key")
        return await original_get_many(secret_ids)

    monkeypatch.setattr(services.secrets, "get_many", failing_get_many)

    worker = await create_worker(services.workers, ACTOR.account.id)
    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )

    assert [item.task.id for item in claimed] == [good_task.id]
    assert claimed[0].spec.secret_env == {"API_KEY": "good-key"}
    assert requested_secret_ids == [[good_secret.id]]
    failed = await services.tasks.get(bad_task.id)
    assert failed.status is TaskStatus.FAILED
    assert failed.error is not None and "eval-incompat" in failed.error
    assert (await services.jobs.get(bad_job.id)).status is JobStatus.FAILED


async def test_build_specs_parity_for_deleted_agent_and_missing_secret(
    services: JobAndTaskServices,
) -> None:
    """Deleted agents and missing secrets cancel only their tasks in a mixed batch."""
    live_agent = await create_agent(services.agents, ACTOR.account.id, name="live")
    deleted_agent = await create_agent(
        services.agents, ACTOR.account.id, name="deleted"
    )
    good_secret = await create_secret(
        services.secrets,
        ACTOR.account.id,
        name="present-secret",
        values={"TOKEN": SecretStr("ok")},
    )
    live_version = await create_agent_version(
        services.agent_versions,
        live_agent.id,
        ACTOR.account.id,
        run_spec=RunSpec(command="run.sh", secret_ids=[good_secret.id]),
    )
    deleted_agent_version = await create_agent_version(
        services.agent_versions,
        deleted_agent.id,
        ACTOR.account.id,
        run_spec=RunSpec(command="run.sh"),
    )
    missing_secret_id = uuid.uuid4()
    missing_secret_version = await create_agent_version(
        services.agent_versions,
        live_agent.id,
        ACTOR.account.id,
        run_spec=RunSpec(command="run.sh", secret_ids=[missing_secret_id]),
    )
    await services.agents.mark_deleted(deleted_agent.id)

    deleted_job = await create_job(services.jobs, ACTOR.account.id)
    missing_secret_job = await create_job(services.jobs, ACTOR.account.id)
    live_job = await create_job(services.jobs, ACTOR.account.id)

    deleted_task = await create_agent_task(
        services.tasks, deleted_job.id, agent_version_id=deleted_agent_version.id
    )
    missing_secret_task = await create_agent_task(
        services.tasks,
        missing_secret_job.id,
        agent_version_id=missing_secret_version.id,
    )
    live_task = await create_agent_task(
        services.tasks, live_job.id, agent_version_id=live_version.id
    )

    with pytest.raises(AgentNotFound):
        await services.task_service._spec_builder.build_spec(deleted_task)
    with pytest.raises(SecretNotFound):
        await services.task_service._spec_builder.build_spec(missing_secret_task)

    outcomes = await services.task_service._spec_builder.build_specs(
        [deleted_task, missing_secret_task, live_task]
    )
    assert isinstance(outcomes[deleted_task.id], AgentVersionNotFound)
    assert isinstance(outcomes[missing_secret_task.id], SecretNotFound)
    assert outcomes[
        live_task.id
    ] == await services.task_service._spec_builder.build_spec(live_task)

    worker = await create_worker(services.workers, ACTOR.account.id)
    claimed = await services.task_service.claim_tasks(
        10, actor=build_worker_actor(ACTOR.account, worker.id)
    )
    assert [item.task.id for item in claimed] == [live_task.id]
    assert (await services.tasks.get(deleted_task.id)).status is TaskStatus.CANCELED
    assert (await services.jobs.get(deleted_job.id)).status is JobStatus.CANCELED
    assert (
        await services.tasks.get(missing_secret_task.id)
    ).status is TaskStatus.CANCELED
    assert (await services.jobs.get(missing_secret_job.id)).status is JobStatus.CANCELED
