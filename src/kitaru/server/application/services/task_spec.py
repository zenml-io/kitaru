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
from kitaru.server.domain.connection import ConnectionNotFound
from kitaru.server.domain.imports import Import, ImportWithoutImporterVersion
from kitaru.server.domain.plugin import (
    DEFAULT_INSIGHTS_ANALYZER,
    Plugin,
    PluginVersion,
    ScriptPluginSource,
    get_analyzer_session_limits,
)
from kitaru.server.domain.plugin_compatibility import check_plugin_version_runnable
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
    ImportPreflightTask,
    ImportPreflightTaskDetails,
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
            return await self._agent_spec(task)
        if isinstance(task, EvaluationTask):
            return await self._evaluation_spec(task)
        if isinstance(task, ImportTask):
            return await self._import_spec(task)
        if isinstance(task, AnalysisTask):
            return await self._analysis_spec(task)
        if isinstance(task, ImportPreflightTask):
            return await self._import_preflight_spec(task)
        raise ValueError(f"Task {task.id} has no spec builder")

    async def _agent_spec(self, task: AgentTask) -> TaskSpec:
        """Build the execution spec of an agent task.

        Args:
            task: Agent task.

        Raises:
            AgentVersionNotFound: The task names an unknown agent version.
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
        secret_env: dict[str, str] = {}
        for secret_id in run_spec.secret_ids:
            secret = await self._secrets.get(secret_id)
            for key, value in secret.values.items():
                secret_env[key] = value.get_secret_value()
        replay = await self._replays.get_by_job_id(task.job_id)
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

    async def _evaluation_spec(self, task: EvaluationTask) -> TaskSpec:
        """Build the execution spec of an evaluator task.

        Args:
            task: Evaluation task.

        Raises:
            PluginVersionIdNotFound: The task names an unknown plugin version.
            IncompatiblePluginVersion: The evaluator version cannot run on
                this server.
            BlobNotFound: The script plugin names an unknown blob.

        Returns:
            Execution spec.
        """
        plugin_version = await self._plugins.get_version_by_id(task.plugin_version_id)
        plugin = await self._plugins.get(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        try:
            env, secret_env, unset_env = await self._get_connection_env(
                plugin, task.connection_id, task.env
            )
        except ConnectionNotFound:
            env, secret_env, unset_env = task.env, {}, []
        baseline_context = None
        replay = await self._replays.get_by_result_session_id(task.input_session_id)
        if replay is not None:
            baseline = await self._sessions.get(
                replay.baseline_session_id, include_payloads=False
            )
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
                plugin=await self._plugin_spec(plugin_version),
                input_session_id=task.input_session_id,
                baseline=baseline_context,
            ),
        )

    async def _import_spec(self, task: ImportTask) -> TaskSpec:
        """Build the execution spec of an importer task.

        Args:
            task: Import task.

        Raises:
            ImportNotFound: The task names an unknown import.
            ImportWithoutImporterVersion: The import's importer version was
                deleted.
            PluginVersionIdNotFound: The import names an unknown plugin
                version.
            IncompatiblePluginVersion: The importer version cannot run on
                this server.
            ConnectionNotFound: The import names an unknown connection.
            SecretNotFound: The connection names an unknown secret.
            BlobNotFound: The script plugin or the payload names an unknown
                blob.

        Returns:
            Execution spec.
        """
        import_ = await self._imports.get(task.import_id)
        if import_.importer_version_id is None:
            raise ImportWithoutImporterVersion(import_.id)
        plugin_version = await self._plugins.get_version_by_id(
            import_.importer_version_id
        )
        plugin = await self._plugins.get(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        source = await self._import_source_spec(import_, plugin_version)
        env, secret_env, unset_env = await self._get_connection_env(
            plugin, import_.connection_id, task.env
        )
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.IMPORTER,
            timeout_seconds=self._policy.importer_timeout_seconds,
            env=env,
            secret_env=secret_env,
            unset_env=unset_env,
            details=ImportTaskDetails(
                plugin=await self._plugin_spec(plugin_version),
                source=source,
                provider=plugin.provider,
                agent_id=import_.agent_id,
                params=import_.params,
                max_sessions=import_.max_sessions,
            ),
        )

    async def _import_preflight_spec(self, task: ImportPreflightTask) -> TaskSpec:
        """Build the execution spec of an import preflight task.

        Args:
            task: Import preflight task.

        Raises:
            PluginVersionIdNotFound: The task names an unknown plugin version.
            IncompatiblePluginVersion: The importer version cannot run on
                this server.
            ConnectionNotFound: The task names an unknown connection.
            SecretNotFound: The connection names an unknown secret.
            BlobNotFound: The script plugin names an unknown blob.

        Returns:
            Execution spec.
        """
        plugin_version = await self._plugins.get_version_by_id(task.plugin_version_id)
        plugin = await self._plugins.get(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        env, secret_env, unset_env = await self._get_connection_env(
            plugin, task.connection_id, task.env
        )
        return TaskSpec(
            task_id=task.id,
            kind=TaskKind.IMPORT_PREFLIGHT,
            timeout_seconds=self._policy.import_preflight_timeout_seconds,
            env=env,
            secret_env=secret_env,
            unset_env=unset_env,
            details=ImportPreflightTaskDetails(
                plugin=await self._plugin_spec(plugin_version),
                provider=plugin.provider,
                query=ImportQuery.model_validate(task.query),
                params=task.params,
                budget=task.budget.model_copy(
                    update={"max_seconds": self._policy.importer_timeout_seconds}
                ),
                windows=task.windows,
                analyzer_session_cap=get_analyzer_session_limits(
                    DEFAULT_INSIGHTS_ANALYZER
                ).max_sessions,
            ),
        )

    async def _import_source_spec(
        self, import_: Import, plugin_version: PluginVersion
    ) -> ImportSourceSpec:
        """Convert an import's source into its spec form.

        Args:
            import_: Import.
            plugin_version: Importer version the import runs.

        Raises:
            BlobNotFound: The payload names an unknown blob.

        Returns:
            Blob or API source spec the task process reads its payload from.
        """
        if import_.payload_blob_id is not None:
            payload = await self._blobs.get(import_.payload_blob_id)
            return BlobImportSourceSpec(blob_id=payload.id, sha256=payload.sha256)
        assert import_.fetch_query is not None
        return ApiImportSourceSpec(
            query=ImportQuery.model_validate(import_.fetch_query)
        )

    async def _analysis_spec(self, task: AnalysisTask) -> TaskSpec:
        """Build the execution spec of an analyzer task.

        Args:
            task: Analysis task.

        Raises:
            PluginVersionIdNotFound: The task names an unknown plugin version.
            IncompatiblePluginVersion: The analyzer version cannot run on
                this server.
            BlobNotFound: The script plugin names an unknown blob.

        Returns:
            Execution spec.
        """
        plugin_version = await self._plugins.get_version_by_id(task.plugin_version_id)
        plugin = await self._plugins.get(plugin_version.plugin_id)
        check_plugin_version_runnable(plugin, plugin_version)
        try:
            env, secret_env, unset_env = await self._get_connection_env(
                plugin, task.connection_id, task.env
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
                plugin=await self._plugin_spec(plugin_version),
                agent_id=task.agent_id,
                import_id=task.import_id,
                session_group_id=task.session_group_id,
            ),
        )

    async def _get_connection_env(
        self,
        plugin: Plugin,
        connection_id: uuid.UUID | None,
        task_env: dict[str, str],
    ) -> tuple[dict[str, str], dict[str, str], list[str]]:
        """Load the environment carried by a connection.

        Args:
            plugin: Plugin the task runs, whose schema names the connection keys.
            connection_id: Connection to load.
            task_env: Task environment values.

        Raises:
            ConnectionNotFound: No connection has the named id.
            SecretNotFound: The connection names an unknown secret.

        Returns:
            Non-secret and secret environment values, and the schema keys
            the connection leaves out, removed from the worker's environment.
        """
        if connection_id is None:
            return task_env, {}, []
        connection = await self._connections.get(connection_id)
        secret = await self._secrets.get(connection.secret_id)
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

    async def _plugin_spec(self, plugin_version: PluginVersion) -> PluginSpec:
        """Convert a plugin version's code source into its spec form.

        Args:
            plugin_version: Plugin version holding the code source.

        Raises:
            BlobNotFound: The script source names an unknown blob.

        Returns:
            Plugin spec the task process loads its code from.
        """
        source = plugin_version.source
        if isinstance(source, ScriptPluginSource):
            blob = await self._blobs.get(source.blob_id)
            return ScriptPluginSpec(
                entrypoint=source.entrypoint, blob_id=blob.id, sha256=blob.sha256
            )
        return PackagePluginSpec(
            entrypoint=source.entrypoint, requirement=source.requirement
        )
