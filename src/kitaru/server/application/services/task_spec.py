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
"""Task execution spec building."""

import uuid
from collections.abc import Sequence
from typing import NamedTuple

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.api_models.v1.task import TaskKind
from kitaru.server.application.interfaces.agent_version_repository import (
    AgentVersionRepository,
)
from kitaru.server.application.interfaces.blob_repository import BlobRepository
from kitaru.server.application.interfaces.connection_repository import (
    ConnectionRepository,
)
from kitaru.server.application.interfaces.import_repository import ImportRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.interfaces.secret_repository import SecretRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.task import TaskPolicy
from kitaru.server.application.services.agent_version_resolution import (
    resolve_runnable_agent_version,
)
from kitaru.server.domain.agent_version import (
    AgentVersion,
    AgentVersionNotFound,
    AgentVersionWithoutRunSpec,
)
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.blob import Blob, BlobNotFound
from kitaru.server.domain.connection import Connection, ConnectionNotFound
from kitaru.server.domain.imports import (
    Import,
    ImportNotFound,
    ImportWithoutImporterVersion,
)
from kitaru.server.domain.plugin import (
    IncompatiblePluginVersion,
    Plugin,
    PluginNotFound,
    PluginVersion,
    PluginVersionIdNotFound,
    ScriptPluginSource,
)
from kitaru.server.domain.plugin_compatibility import check_plugin_version_runnable
from kitaru.server.domain.replay import Replay
from kitaru.server.domain.secret import Secret, SecretNotFound
from kitaru.server.domain.session import Session, SessionNotFound
from kitaru.server.domain.task import (
    AgentTask,
    AgentTaskDetails,
    AnalysisTask,
    AnalysisTaskDetails,
    ApiImportSourceSpec,
    BlobImportSourceSpec,
    EvaluationBaselineContext,
    EvaluationTask,
    EvaluationTaskDetails,
    ImportSourceSpec,
    ImportTask,
    ImportTaskDetails,
    PackagePluginSpec,
    PluginSpec,
    ScriptPluginSpec,
    Task,
    TaskRunSpec,
    TaskSpec,
)


class _SpecResources(NamedTuple):
    """Prefetched records used to assemble specs for a batch of tasks."""

    agent_versions: dict[uuid.UUID, AgentVersion]
    imports: dict[uuid.UUID, Import]
    plugin_versions: dict[uuid.UUID, PluginVersion]
    plugins: dict[uuid.UUID, Plugin]
    connections: dict[uuid.UUID, Connection]
    secrets: dict[uuid.UUID, Secret]
    blobs: dict[uuid.UUID, Blob]
    replays_by_job_id: dict[uuid.UUID, Replay]
    replays_by_result_session_id: dict[uuid.UUID, Replay]
    baseline_sessions: dict[uuid.UUID, Session]


class TaskSpecBuilder:
    """Task execution spec builder."""

    def __init__(
        self,
        agent_version_repository: AgentVersionRepository,
        plugin_repository: PluginRepository,
        blob_repository: BlobRepository,
        secret_repository: SecretRepository,
        replay_repository: ReplayRepository,
        import_repository: ImportRepository,
        connection_repository: ConnectionRepository,
        session_repository: SessionRepository,
        policy: TaskPolicy,
    ) -> None:
        """Initialize the builder.

        Args:
            agent_version_repository: Agent version repository.
            plugin_repository: Plugin repository.
            blob_repository: Blob repository.
            secret_repository: Secret repository.
            replay_repository: Replay repository.
            import_repository: Import repository.
            connection_repository: Connection repository.
            session_repository: Session repository, for replay baseline metadata.
            policy: Task execution policy.
        """
        self._agent_versions = agent_version_repository
        self._plugins = plugin_repository
        self._blobs = blob_repository
        self._secrets = secret_repository
        self._replays = replay_repository
        self._imports = import_repository
        self._connections = connection_repository
        self._sessions = session_repository
        self._policy = policy

    async def build_spec(self, task: Task) -> TaskSpec:
        """Build the execution spec of a task, dispatching on its kind.

        Args:
            task: Task to build the spec for.

        Raises:
            ValueError: The task is not one of the known kinds.
            IncompatiblePluginVersion: An evaluation, import, or analysis task
                names a built-in plugin version this server cannot run.

        Returns:
            Execution spec.
        """
        if isinstance(task, AgentTask):
            return await self._build_single_agent_spec(task)
        resources = await self._prefetch_spec_resources([task])
        return self._build_spec_from_resources(task, resources)

    async def build_specs(
        self, tasks: Sequence[Task]
    ) -> dict[uuid.UUID, TaskSpec | NotFoundError | IncompatiblePluginVersion]:
        """Build execution specs for a batch of tasks with prefetched inputs.

        Tasks whose referenced inputs no longer exist or whose plugin version
        is incompatible with this server map to that error rather than aborting
        the rest of the batch.

        Args:
            tasks: Tasks to build specs for.

        Returns:
            Execution spec or per-task error keyed by task id.
        """
        if not tasks:
            return {}
        resources = await self._prefetch_spec_resources(tasks)
        outcomes: dict[
            uuid.UUID, TaskSpec | NotFoundError | IncompatiblePluginVersion
        ] = {}
        for task in tasks:
            try:
                outcomes[task.id] = self._build_spec_from_resources(task, resources)
            except (NotFoundError, IncompatiblePluginVersion) as exc:
                outcomes[task.id] = exc
        return outcomes

    async def _prefetch_spec_resources(self, tasks: Sequence[Task]) -> _SpecResources:
        """Bulk-load every record needed to assemble specs for a batch of tasks.

        Plugin existence and version compatibility are checked before fetching
        connections, secrets, or blobs for plugin-backed tasks so an
        incompatible or missing plugin never triggers decryption of its
        connection secret.

        Args:
            tasks: Tasks whose referenced records should be loaded.

        Returns:
            Prefetched records keyed by their lookup ids.
        """
        agent_version_ids: set[uuid.UUID] = set()
        agent_job_ids: set[uuid.UUID] = set()
        import_ids: set[uuid.UUID] = set()
        plugin_version_ids: set[uuid.UUID] = set()

        for task in tasks:
            if isinstance(task, AgentTask):
                agent_version_ids.add(task.agent_version_id)
                agent_job_ids.add(task.job_id)
            elif isinstance(task, EvaluationTask):
                plugin_version_ids.add(task.plugin_version_id)
            elif isinstance(task, ImportTask):
                import_ids.add(task.import_id)
            elif isinstance(task, AnalysisTask):
                plugin_version_ids.add(task.plugin_version_id)

        agent_versions = (
            await self._agent_versions.get_many_runnable(sorted(agent_version_ids))
            if agent_version_ids
            else {}
        )
        imports = await self._imports.get_many(sorted(import_ids)) if import_ids else {}
        replays_by_job_id = (
            await self._replays.get_many_by_job_ids(sorted(agent_job_ids))
            if agent_job_ids
            else {}
        )

        for import_ in imports.values():
            if import_.importer_version_id is not None:
                plugin_version_ids.add(import_.importer_version_id)

        plugin_versions = (
            await self._plugins.get_many_versions_by_ids(sorted(plugin_version_ids))
            if plugin_version_ids
            else {}
        )
        plugin_ids = {version.plugin_id for version in plugin_versions.values()}
        plugins = await self._plugins.get_many(sorted(plugin_ids)) if plugin_ids else {}

        runnable_plugin_version_ids: set[uuid.UUID] = set()
        for plugin_version_id, plugin_version in plugin_versions.items():
            plugin = plugins.get(plugin_version.plugin_id)
            if plugin is None:
                continue
            try:
                check_plugin_version_runnable(plugin, plugin_version)
            except IncompatiblePluginVersion:
                continue
            runnable_plugin_version_ids.add(plugin_version_id)

        connection_ids: set[uuid.UUID] = set()
        eval_input_session_ids: set[uuid.UUID] = set()
        blob_ids: set[uuid.UUID] = set()
        for plugin_version_id in runnable_plugin_version_ids:
            source = plugin_versions[plugin_version_id].source
            if isinstance(source, ScriptPluginSource):
                blob_ids.add(source.blob_id)

        for task in tasks:
            if isinstance(task, EvaluationTask):
                if task.plugin_version_id not in runnable_plugin_version_ids:
                    continue
                eval_input_session_ids.add(task.input_session_id)
                if task.connection_id is not None:
                    connection_ids.add(task.connection_id)
            elif isinstance(task, ImportTask):
                import_ = imports.get(task.import_id)
                if (
                    import_ is None
                    or import_.importer_version_id not in runnable_plugin_version_ids
                ):
                    continue
                if import_.connection_id is not None:
                    connection_ids.add(import_.connection_id)
                if import_.payload_blob_id is not None:
                    blob_ids.add(import_.payload_blob_id)
            elif isinstance(task, AnalysisTask):
                if task.plugin_version_id not in runnable_plugin_version_ids:
                    continue
                if task.connection_id is not None:
                    connection_ids.add(task.connection_id)

        connections = (
            await self._connections.get_many(sorted(connection_ids))
            if connection_ids
            else {}
        )
        replays_by_result_session_id = (
            await self._replays.get_many_by_result_session_ids(
                sorted(eval_input_session_ids)
            )
            if eval_input_session_ids
            else {}
        )
        baseline_session_ids = {
            replay.baseline_session_id
            for replay in replays_by_result_session_id.values()
        }
        baseline_sessions = (
            await self._sessions.get_many(
                sorted(baseline_session_ids), include_payloads=False
            )
            if baseline_session_ids
            else {}
        )

        secret_ids: set[uuid.UUID] = {
            secret_id
            for agent_version in agent_versions.values()
            if agent_version.run_spec is not None
            for secret_id in agent_version.run_spec.secret_ids
        }
        secret_ids.update(connection.secret_id for connection in connections.values())

        secrets = await self._secrets.get_many(sorted(secret_ids)) if secret_ids else {}
        blobs = await self._blobs.get_many(sorted(blob_ids)) if blob_ids else {}

        return _SpecResources(
            agent_versions=agent_versions,
            imports=imports,
            plugin_versions=plugin_versions,
            plugins=plugins,
            connections=connections,
            secrets=secrets,
            blobs=blobs,
            replays_by_job_id=replays_by_job_id,
            replays_by_result_session_id=replays_by_result_session_id,
            baseline_sessions=baseline_sessions,
        )

    def _build_spec_from_resources(
        self, task: Task, resources: _SpecResources
    ) -> TaskSpec:
        """Assemble a task's execution spec from prefetched resources.

        Args:
            task: Task to build the spec for.
            resources: Prefetched records for the batch.

        Raises:
            ValueError: The task is not one of the known kinds.

        Returns:
            Execution spec.
        """
        if isinstance(task, AgentTask):
            return self._build_agent_spec(task, resources)
        if isinstance(task, EvaluationTask):
            return self._build_evaluation_spec(task, resources)
        if isinstance(task, ImportTask):
            return self._build_import_spec(task, resources)
        if isinstance(task, AnalysisTask):
            return self._build_analysis_spec(task, resources)
        raise ValueError(f"Task {task.id} has no spec builder")

    def _build_agent_spec(self, task: AgentTask, resources: _SpecResources) -> TaskSpec:
        """Assemble an agent task's execution spec from prefetched resources.

        Args:
            task: Agent task.
            resources: Prefetched records for the batch.

        Raises:
            AgentVersionNotFound: The version is missing or its agent is deleted.
            AgentVersionWithoutRunSpec: The version carries no run spec.
            SecretNotFound: The run spec names an unknown secret.

        Returns:
            Execution spec.
        """
        agent_version = resources.agent_versions.get(task.agent_version_id)
        if agent_version is None:
            raise AgentVersionNotFound(task.agent_version_id)
        run_spec = agent_version.run_spec
        if run_spec is None:
            raise AgentVersionWithoutRunSpec(task.agent_version_id)
        secret_env: dict[str, str] = {}
        for secret_id in run_spec.secret_ids:
            secret = resources.secrets.get(secret_id)
            if secret is None:
                raise SecretNotFound(secret_id)
            for key, value in secret.values.items():
                secret_env[key] = value.get_secret_value()
        replay = resources.replays_by_job_id.get(task.job_id)
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.AGENT,
            timeout_seconds=run_spec.timeout_seconds,
            run_spec=TaskRunSpec(
                command=run_spec.command,
                working_dir=run_spec.working_dir,
                env=run_spec.env,
            ),
            env=task.env,
            secret_env=secret_env,
            hooks=run_spec.hooks,
            details=AgentTaskDetails(
                inputs=task.inputs,
                replay_id=replay.id if replay is not None else None,
            ),
        )

    def _build_evaluation_spec(
        self, task: EvaluationTask, resources: _SpecResources
    ) -> TaskSpec:
        """Assemble an evaluation task's execution spec from prefetched resources.

        Args:
            task: Evaluation task.
            resources: Prefetched records for the batch.

        Raises:
            PluginVersionIdNotFound: The task names an unknown plugin version.
            PluginNotFound: The plugin version's plugin is missing.
            IncompatiblePluginVersion: The evaluator version cannot run on
                this server.
            SecretNotFound: The connection names an unknown secret.
            SessionNotFound: The replay's baseline session is missing.
            BlobNotFound: The script plugin names an unknown blob.

        Returns:
            Execution spec.
        """
        plugin_version = resources.plugin_versions.get(task.plugin_version_id)
        if plugin_version is None:
            raise PluginVersionIdNotFound(task.plugin_version_id)
        plugin = resources.plugins.get(plugin_version.plugin_id)
        if plugin is None:
            raise PluginNotFound(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        try:
            env, secret_env, unset_env = self._resolve_connection_env(
                plugin, task.connection_id, task.env, resources
            )
        except ConnectionNotFound:
            env, secret_env, unset_env = task.env, {}, []
        baseline_context = None
        replay = resources.replays_by_result_session_id.get(task.input_session_id)
        if replay is not None:
            baseline = resources.baseline_sessions.get(replay.baseline_session_id)
            if baseline is None:
                raise SessionNotFound(replay.baseline_session_id)
            baseline_context = EvaluationBaselineContext(
                session_id=baseline.id, metadata=baseline.metadata
            )
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.EVALUATOR,
            timeout_seconds=self._policy.evaluator_timeout_seconds,
            env=env,
            secret_env=secret_env,
            unset_env=unset_env,
            details=EvaluationTaskDetails(
                evaluator_name=plugin.name,
                params=task.params,
                plugin=self._build_plugin_spec(plugin_version, resources),
                input_session_id=task.input_session_id,
                baseline=baseline_context,
            ),
        )

    def _build_import_spec(
        self, task: ImportTask, resources: _SpecResources
    ) -> TaskSpec:
        """Assemble an import task's execution spec from prefetched resources.

        Args:
            task: Import task.
            resources: Prefetched records for the batch.

        Raises:
            ImportNotFound: The task names an unknown import.
            ImportWithoutImporterVersion: The import's importer version was
                deleted.
            PluginVersionIdNotFound: The import names an unknown plugin
                version.
            PluginNotFound: The plugin version's plugin is missing.
            IncompatiblePluginVersion: The importer version cannot run on
                this server.
            ConnectionNotFound: The import names an unknown connection.
            SecretNotFound: The connection names an unknown secret.
            BlobNotFound: The script plugin or payload names an unknown blob.

        Returns:
            Execution spec.
        """
        import_ = resources.imports.get(task.import_id)
        if import_ is None:
            raise ImportNotFound(task.import_id)
        if import_.importer_version_id is None:
            raise ImportWithoutImporterVersion(import_.id)
        plugin_version = resources.plugin_versions.get(import_.importer_version_id)
        if plugin_version is None:
            raise PluginVersionIdNotFound(import_.importer_version_id)
        plugin = resources.plugins.get(plugin_version.plugin_id)
        if plugin is None:
            raise PluginNotFound(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        source = self._build_import_source_spec(import_, resources)
        env, secret_env, unset_env = self._resolve_connection_env(
            plugin, import_.connection_id, task.env, resources
        )
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.IMPORTER,
            timeout_seconds=self._policy.importer_timeout_seconds,
            env=env,
            secret_env=secret_env,
            unset_env=unset_env,
            details=ImportTaskDetails(
                plugin=self._build_plugin_spec(plugin_version, resources),
                source=source,
                provider=plugin.provider,
                agent_id=import_.agent_id,
                params=import_.params,
                max_sessions=import_.max_sessions,
            ),
        )

    def _build_analysis_spec(
        self, task: AnalysisTask, resources: _SpecResources
    ) -> TaskSpec:
        """Assemble an analysis task's execution spec from prefetched resources.

        Args:
            task: Analysis task.
            resources: Prefetched records for the batch.

        Raises:
            PluginVersionIdNotFound: The task names an unknown plugin version.
            PluginNotFound: The plugin version's plugin is missing.
            IncompatiblePluginVersion: The analyzer version cannot run on
                this server.
            SecretNotFound: The connection names an unknown secret.
            BlobNotFound: The script plugin names an unknown blob.

        Returns:
            Execution spec.
        """
        plugin_version = resources.plugin_versions.get(task.plugin_version_id)
        if plugin_version is None:
            raise PluginVersionIdNotFound(task.plugin_version_id)
        plugin = resources.plugins.get(plugin_version.plugin_id)
        if plugin is None:
            raise PluginNotFound(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        try:
            env, secret_env, unset_env = self._resolve_connection_env(
                plugin, task.connection_id, task.env, resources
            )
        except ConnectionNotFound:
            env, secret_env, unset_env = task.env, {}, []
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.ANALYZER,
            timeout_seconds=self._policy.analyzer_timeout_seconds,
            env=env,
            secret_env=secret_env,
            unset_env=unset_env,
            details=AnalysisTaskDetails(
                analyzer_name=plugin.name,
                params=task.params,
                plugin=self._build_plugin_spec(plugin_version, resources),
                agent_id=task.agent_id,
                import_id=task.import_id,
                session_group_id=task.session_group_id,
            ),
        )

    def _resolve_connection_env(
        self,
        plugin: Plugin,
        connection_id: uuid.UUID | None,
        task_env: dict[str, str],
        resources: _SpecResources,
    ) -> tuple[dict[str, str], dict[str, str], list[str]]:
        """Build the connection environment from prefetched connections and secrets.

        Args:
            plugin: Plugin the task runs, whose schema names the connection keys.
            connection_id: Connection to look up.
            task_env: Task environment values.
            resources: Prefetched records for the batch.

        Raises:
            ConnectionNotFound: No connection has the named id.
            SecretNotFound: The connection names an unknown secret.

        Returns:
            Non-secret and secret environment values, and schema keys omitted
            by the connection.
        """
        if connection_id is None:
            return task_env, {}, []
        connection = resources.connections.get(connection_id)
        if connection is None:
            raise ConnectionNotFound(connection_id)
        secret = resources.secrets.get(connection.secret_id)
        if secret is None:
            raise SecretNotFound(connection.secret_id)
        secret_env = {
            key: value.get_secret_value() for key, value in secret.values.items()
        }
        # Remove the schema keys the connection leaves out from the worker's
        # environment, so a credential the worker holds never runs with a
        # connection's values, such as a base URL pointing somewhere else.
        unset_env = sorted(
            plugin.get_connection_keys() - connection.env.keys() - secret_env.keys()
        )
        return {**connection.env, **task_env}, secret_env, unset_env

    def _build_plugin_spec(
        self, plugin_version: PluginVersion, resources: _SpecResources
    ) -> PluginSpec:
        """Convert a plugin version's source into its spec using prefetched blobs.

        Args:
            plugin_version: Plugin version holding the code source.
            resources: Prefetched records for the batch.

        Raises:
            BlobNotFound: The script source names an unknown blob.

        Returns:
            Plugin spec the task process loads its code from.
        """
        source = plugin_version.source
        if isinstance(source, ScriptPluginSource):
            blob = resources.blobs.get(source.blob_id)
            if blob is None:
                raise BlobNotFound(source.blob_id)
            return ScriptPluginSpec(
                entrypoint=source.entrypoint, blob_id=blob.id, sha256=blob.sha256
            )
        return PackagePluginSpec(
            entrypoint=source.entrypoint, requirement=source.requirement
        )

    def _build_import_source_spec(
        self, import_: Import, resources: _SpecResources
    ) -> ImportSourceSpec:
        """Convert an import's source into its spec using prefetched blobs.

        Args:
            import_: Import.
            resources: Prefetched records for the batch.

        Raises:
            BlobNotFound: The payload names an unknown blob.

        Returns:
            Blob or API source spec the task process reads its payload from.
        """
        if import_.payload_blob_id is not None:
            payload = resources.blobs.get(import_.payload_blob_id)
            if payload is None:
                raise BlobNotFound(import_.payload_blob_id)
            return BlobImportSourceSpec(blob_id=payload.id, sha256=payload.sha256)
        assert import_.fetch_query is not None
        return ApiImportSourceSpec(
            query=ImportQuery.model_validate(import_.fetch_query)
        )

    async def _build_single_agent_spec(self, task: AgentTask) -> TaskSpec:
        """Build the execution spec of one agent task, preserving agent errors.

        Args:
            task: Agent task.

        Raises:
            AgentVersionNotFound: The task names an unknown agent version.
            AgentNotFound: The agent version's agent is deleted.
            AgentVersionWithoutRunSpec: The agent version carries no run spec.
            SecretNotFound: The run spec names an unknown secret.

        Returns:
            Execution spec.
        """
        agent_version = await resolve_runnable_agent_version(
            task.agent_version_id, self._agent_versions
        )
        run_spec = agent_version.run_spec
        assert run_spec is not None
        secrets = (
            await self._secrets.get_many(sorted(set(run_spec.secret_ids)))
            if run_spec.secret_ids
            else {}
        )
        replay = await self._replays.get_by_job_id(task.job_id)
        resources = _SpecResources(
            agent_versions={agent_version.id: agent_version},
            imports={},
            plugin_versions={},
            plugins={},
            connections={},
            secrets=secrets,
            blobs={},
            replays_by_job_id={task.job_id: replay} if replay is not None else {},
            replays_by_result_session_id={},
            baseline_sessions={},
        )
        return self._build_agent_spec(task, resources)
