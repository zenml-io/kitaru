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
"""Replay use cases."""

import uuid
from collections.abc import Sequence

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.replay_config import HistoryScope
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.server.application.interfaces.agent_version_repository import (
    AgentVersionRepository,
)
from kitaru.server.application.interfaces.connection_repository import (
    ConnectionRepository,
)
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
)
from kitaru.server.application.interfaces.experiment_repository import (
    ExperimentRepository,
)
from kitaru.server.application.interfaces.experiment_run_repository import (
    ExperimentRunRepository,
)
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.interfaces.session_node_repository import (
    SessionNodeRepository,
)
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext, TaskPrincipal
from kitaru.server.application.models.replay import (
    ReplayCreate,
    ReplayFilter,
    ReplayWithDetails,
    ToolLookupResult,
)
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.agent_version_resolution import (
    resolve_runnable_agent_version,
)
from kitaru.server.application.services.evaluator_resolution import validate_evaluators
from kitaru.server.application.services.replay_pipeline import (
    create_replay_pipelines,
    validate_replay_baselines,
)
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.replay import (
    Replay,
    ReplayAccessDenied,
    ReplayInUse,
    ReplayNotFound,
)
from kitaru.server.domain.replay_config import (
    HistoryConfig,
    ReplayConfig,
    default_tool_policy,
)
from kitaru.server.domain.session_node import SessionNode


class ReplayService:
    """Replay use cases."""

    def __init__(
        self,
        repository: ReplayRepository,
        experiment_repository: ExperimentRepository,
        experiment_run_repository: ExperimentRunRepository,
        job_repository: JobRepository,
        task_repository: TaskRepository,
        evaluation_repository: EvaluationRepository,
        session_repository: SessionRepository,
        session_node_repository: SessionNodeRepository,
        agent_version_repository: AgentVersionRepository,
        plugin_repository: PluginRepository,
        connection_repository: ConnectionRepository,
        payload_store: PayloadStore,
        analytics: ServerAnalytics | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Replay repository.
            experiment_repository: Experiment repository, for replay configs.
            experiment_run_repository: Experiment run repository, for tool
                lookup's cohort-version scope.
            job_repository: Job repository.
            task_repository: Task repository.
            evaluation_repository: Evaluation repository, for the baseline
                adoption lookup.
            session_repository: Session repository.
            session_node_repository: Session node repository, for tool
                lookup.
            agent_version_repository: Agent version repository.
            plugin_repository: Plugin repository, for evaluator resolution.
            connection_repository: Connection repository, for evaluator
                resolution.
            payload_store: Payload store, for the baseline session's inputs
                and the tool lookup's node output.
            analytics: Analytics tracker, None skips tracking.
        """
        self._repository = repository
        self._experiments = experiment_repository
        self._experiment_runs = experiment_run_repository
        self._jobs = job_repository
        self._tasks = task_repository
        self._evaluations = evaluation_repository
        self._sessions = session_repository
        self._session_nodes = session_node_repository
        self._agent_versions = agent_version_repository
        self._plugins = plugin_repository
        self._connections = connection_repository
        self._payload_store = payload_store
        self._analytics = analytics

    async def _bundle(self, replays: list[Replay]) -> list[ReplayWithDetails]:
        """Enrich replays with their config, in bulk.

        Args:
            replays: Replays to enrich.

        Returns:
            Replays paired with their config, in the input order.
        """
        if not replays:
            return []
        configs = await self._experiments.get_many_replay_configs(
            list({replay.replay_config_id for replay in replays})
        )
        # Skip replays whose replay config a concurrent delete removed between
        # the two reads.
        return [
            ReplayWithDetails(replay=replay, config=configs[replay.replay_config_id])
            for replay in replays
            if replay.replay_config_id in configs
        ]

    async def create_replay(
        self, command: ReplayCreate, actor: AuthContext
    ) -> ReplayWithDetails:
        """Create a standalone replay of a recorded or imported session.

        An omitted agent version resolves to the baseline session's recorded
        agent version.

        Args:
            command: Fields for the replay and its config.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has the baseline session id.
            ValidationError: The baseline session carries no agent version
                and none was given, the resolved agent version has no run
                spec, the config uses cohort-version-scoped history, the
                config carries an override or tool policy the agent version's
                runtime capabilities do not declare, or an evaluator config is
                scoped to another agent.
            AgentVersionNotFound: No agent version has the resolved id.
            SessionNotEvaluatable: ``baseline_evaluation_mode`` is not
                ``NONE`` and the baseline session is in progress.
            SessionReplayNotReady: The baseline session's Mastra memory
                recording cannot be replayed.
            PluginNotFound: An evaluator config names an unknown evaluator.
            PluginVersionNotFound: An evaluator config names an unknown
                version.

        Returns:
            Created replay, paired with its config.
        """
        baseline = await self._sessions.get(
            command.baseline_session_id, include_payloads=True
        )
        await validate_replay_baselines([baseline], self._payload_store)
        agent_version_id = command.agent_version_id
        if agent_version_id is None:
            if baseline.agent_version_id is None:
                raise ValidationError(
                    f"Session {baseline.id} carries no agent version, "
                    "agent_version_id must be given"
                )
            agent_version_id = baseline.agent_version_id
        agent_version = await resolve_runnable_agent_version(
            agent_version_id, self._agent_versions
        )
        evaluators = await validate_evaluators(
            command.evaluators,
            self._plugins,
            self._connections,
            baseline.agent_id,
            actor,
        )
        config = ReplayConfig(
            owner_id=actor.account.id,
            override=command.override,
            tool_policy=command.tool_policy or default_tool_policy(),
            evaluators=evaluators,
        )
        config.check_standalone()
        run_spec = agent_version.run_spec
        assert run_spec is not None
        config.check_capabilities(run_spec.runtime_capabilities)
        config = await self._experiments.create_replay_config(config)
        replays = await create_replay_pipelines(
            baselines=[baseline],
            agent_version_id=agent_version.id,
            config=config,
            baseline_evaluation_mode=command.baseline_evaluation_mode,
            experiment_run_id=None,
            actor=actor,
            replay_repository=self._repository,
            job_repository=self._jobs,
            task_repository=self._tasks,
            evaluation_repository=self._evaluations,
            payload_store=self._payload_store,
            # A file blob can be deleted after the early readiness check, and a
            # standalone replay reports that as a refusal instead of storing a
            # failed replay.
            raise_refusals=True,
        )
        if self._analytics is not None:
            self._analytics.track(
                actor.account.id,
                AnalyticsEvent.REPLAY_CREATED,
                analytics_events.build_replay_created_properties(config),
            )
        return (await self._bundle(replays))[0]

    async def get_replay(
        self, replay_id: uuid.UUID, actor: AuthContext
    ) -> ReplayWithDetails:
        """Get a replay by id.

        Args:
            replay_id: Id of the replay.
            actor: Caller context.

        Raises:
            ReplayAccessDenied: The caller's task token names a task outside
                this replay's job.
            ReplayNotFound: No replay has this id.

        Returns:
            Stored replay, paired with its config.
        """
        replay = await self._repository.get(replay_id)
        await self._check_task_access(replay, actor)
        bundled = await self._bundle([replay])
        if not bundled:
            raise ReplayNotFound(replay_id)
        return bundled[0]

    async def list_replays(
        self, replay_filter: ReplayFilter, actor: AuthContext
    ) -> tuple[list[ReplayWithDetails], str | None]:
        """List replays matching a filter.

        Args:
            replay_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching replays, each paired with its config, and the
            next cursor.
        """
        _ = actor
        replays, next_cursor = await self._repository.query(replay_filter)
        return await self._bundle(replays), next_cursor

    async def delete_replay(self, replay_id: uuid.UUID, actor: AuthContext) -> None:
        """Delete a replay.

        Args:
            replay_id: Id of the replay.
            actor: Caller context.

        Raises:
            ReplayNotFound: No replay has this id.
            ReplayInUse: The replay belongs to an experiment run.
        """
        _ = actor
        replay = await self._repository.get(replay_id)
        if replay.experiment_run_id is not None:
            raise ReplayInUse(replay_id)
        await self._repository.delete(replay_id)

    _IGNORE_ARGS_SCAN_BATCH_SIZE = 100
    _MAX_IGNORE_ARGS_SCAN_NODES = 10_000

    async def tool_lookup(
        self,
        replay_id: uuid.UUID,
        tool_name: str,
        cache_key: str,
        occurrence: int | None,
        actor: AuthContext,
        ignored_args: Sequence[str] | None = None,
    ) -> ToolLookupResult | None:
        """Search recorded tool-call history for a cached result.

        The tool's config and history scope come from the replay's config,
        never from the caller, so the policy is interpreted in one place.

        Args:
            replay_id: Id of the replay.
            tool_name: Tool being called.
            cache_key: Call cache key.
            occurrence: Zero-based match position in baseline order, the
                newest match when None.
            actor: Caller context.
            ignored_args: Top-level argument names the caller left out when
                computing ``cache_key``; must match the tool's configured
                ``ignore_args`` when set.

        Raises:
            ReplayAccessDenied: The caller's task token names a task outside
                this replay's job.
            ReplayNotFound: No replay has this id.
            ValidationError: The tool's config is not a history config, an
                occurrence was given for a non-baseline history scope, or
                ``ignored_args`` disagrees with the tool's ``ignore_args``.

        Returns:
            Matching result (possibly rejected), or ``None`` on an absent match.
        """
        replay = await self._repository.get(replay_id)
        await self._check_task_access(replay, actor)
        config = await self._experiments.get_replay_config(replay.replay_config_id)
        tool_config = config.tool_policy.tools.get(
            tool_name, config.tool_policy.default
        )
        if not isinstance(tool_config, HistoryConfig):
            raise ValidationError(f"Tool '{tool_name}' is not configured for history")
        if occurrence is not None and tool_config.scope is not HistoryScope.BASELINE:
            raise ValidationError(
                f"Tool '{tool_name}' history scope '{tool_config.scope}' does "
                "not support occurrence"
            )
        configured_ignored = frozenset(tool_config.ignore_args)
        requested_ignored = frozenset(ignored_args or ())
        if configured_ignored != requested_ignored:
            if configured_ignored and not requested_ignored:
                raise ValidationError(
                    f"Tool '{tool_name}' requires ignoring arguments "
                    f"{sorted(configured_ignored)}, but the lookup omitted "
                    "ignored_args; upgrade the adapter before using ignore_args"
                )
            raise ValidationError(
                f"Tool '{tool_name}' lookup ignored_args "
                f"{sorted(requested_ignored)} does not match configured "
                f"ignore_args {sorted(configured_ignored)}"
            )
        if configured_ignored:
            node = await self._find_baseline_node_ignoring_args(
                replay, tool_name, configured_ignored, cache_key, occurrence
            )
        else:
            node = await self._find_history_node(
                replay, tool_config.scope, cache_key, occurrence
            )
        if node is None:
            return None
        if node.attributes is not None:
            await self._payload_store.resolve([node.attributes])
            attributes = node.attributes.value
            if isinstance(attributes, dict) and (
                attributes.get("inputs_bounded") is True
                or attributes.get("outputs_bounded") is True
            ):
                return ToolLookupResult(
                    result=None,
                    status=node.status,
                    error=None,
                    rejected_candidate=True,
                )
        if node.outputs is not None:
            await self._payload_store.resolve([node.outputs])
        return ToolLookupResult(
            result=node.outputs.value if node.outputs is not None else None,
            status=node.status,
            error=node.error,
        )

    async def _check_task_access(self, replay: Replay, actor: AuthContext) -> None:
        """Require a task principal's task to belong to the replay's job.

        An account principal always passes.

        Args:
            replay: Replay being accessed.
            actor: Caller context.

        Raises:
            ReplayAccessDenied: The caller's task token names a task outside
                this replay's job.
        """
        if not isinstance(actor.principal, TaskPrincipal):
            return
        if actor.principal.job_id != replay.job_id:
            raise ReplayAccessDenied(replay.id)

    async def _find_history_node(
        self,
        replay: Replay,
        scope: HistoryScope,
        cache_key: str,
        occurrence: int | None,
    ) -> SessionNode | None:
        """Search the tool config's history scope for a matching node.

        Args:
            replay: Replay to search history for.
            scope: History scope to search.
            cache_key: Call cache key.
            occurrence: Zero-based match position in baseline order, the
                newest match when None.

        Returns:
            Matching node, or ``None`` on a miss.
        """
        if scope is HistoryScope.BASELINE:
            if occurrence is not None:
                return await self._session_nodes.find_nth_by_cache_key_in_session(
                    replay.baseline_session_id, cache_key, occurrence
                )
            return await self._session_nodes.find_latest_by_cache_key_in_session(
                replay.baseline_session_id, cache_key
            )
        if scope is HistoryScope.AGENT:
            baseline = await self._sessions.get(
                replay.baseline_session_id, include_payloads=False
            )
            return await self._session_nodes.find_latest_by_cache_key_in_agent(
                baseline.agent_id, cache_key
            )
        assert replay.experiment_run_id is not None
        run = await self._experiment_runs.get(replay.experiment_run_id)
        return await self._session_nodes.find_latest_by_cache_key_in_cohort_version(
            run.cohort_version_id, cache_key
        )

    async def _find_baseline_node_ignoring_args(
        self,
        replay: Replay,
        tool_name: str,
        ignore_args: frozenset[str],
        cache_key: str,
        occurrence: int | None,
    ) -> SessionNode | None:
        """Search the baseline for a call matching on all but the ignored arguments.

        Stored cache keys cover every argument, so the baseline's calls of the
        tool are scanned in bounded pages and rehashed without the ignored ones.
        Only the winning node's outputs and attributes are loaded. Selection
        mirrors the cache-key searches: the nth finished match for an
        occurrence, the newest completed match otherwise.

        Args:
            replay: Replay to search history for.
            tool_name: Tool being called.
            ignore_args: Top-level argument names left out of matching.
            cache_key: Call cache key computed without the ignored arguments.
            occurrence: Zero-based match position in baseline order, the
                newest match when None.

        Returns:
            Matching node, or ``None`` on a miss.
        """
        newest_first = occurrence is None
        completed_only = occurrence is None
        target_match = 0 if occurrence is None else occurrence
        matched = 0
        offset = 0
        batch_size = self._IGNORE_ARGS_SCAN_BATCH_SIZE

        while offset < self._MAX_IGNORE_ARGS_SCAN_NODES:
            remaining = self._MAX_IGNORE_ARGS_SCAN_NODES - offset
            page_limit = min(batch_size, remaining)
            candidates = await self._session_nodes.list_finished_tool_calls_in_session(
                replay.baseline_session_id,
                tool_name,
                offset=offset,
                limit=page_limit,
                completed_only=completed_only,
                newest_first=newest_first,
            )
            if not candidates:
                return None
            await self._payload_store.resolve(
                [node.inputs for node in candidates if node.inputs is not None]
            )
            for node in candidates:
                if (
                    node.inputs is not None
                    and compute_tool_cache_key(
                        tool_name, node.inputs.value, ignore_args
                    )
                    == cache_key
                ):
                    if matched == target_match:
                        return await self._session_nodes.get_tool_lookup_node(
                            replay.baseline_session_id, node.id
                        )
                    matched += 1
            if len(candidates) < page_limit:
                return None
            offset += len(candidates)
        return None
