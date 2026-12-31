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
"""Kitaru client."""

import asyncio
import math
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from types import TracebackType
from typing import TypeVar

from pydantic import BaseModel

from kitaru.api_models.v1.agent import (
    AgentCreateRequest,
    AgentResponse,
)
from kitaru.api_models.v1.agent_version import (
    AgentCapabilities,
    AgentVersionCreateRequest,
    AgentVersionResponse,
    RunSpec,
)
from kitaru.api_models.v1.cohort import CohortResponse
from kitaru.api_models.v1.cohort_version import CohortVersionResponse
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.experiment_run import (
    ExperimentRunCreateRequest,
    ExperimentRunResponse,
    ExperimentRunStatus,
)
from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.plugin import EvaluatorConfig
from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayCreateRequest,
    ReplayResponse,
    ReplayStatus,
)
from kitaru.api_models.v1.replay_config import (
    ReplayOverride,
    ToolPolicy,
)
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionListParams,
    SessionResponse,
)
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.client.api_client import KitaruAPIClient, validate_idempotency_key
from kitaru.client.exceptions import AgentRegistrationError
from kitaru.client.polling import iter_poll_intervals
from kitaru.client.references import parse_uuid

TERMINAL_REPLAY_STATUSES = frozenset(
    {ReplayStatus.COMPLETED, ReplayStatus.FAILED, ReplayStatus.CANCELED}
)
TERMINAL_EXPERIMENT_RUN_STATUSES = frozenset(
    {
        ExperimentRunStatus.COMPLETED,
        ExperimentRunStatus.FAILED,
        ExperimentRunStatus.CANCELED,
    }
)


StatusT = TypeVar("StatusT", ReplayResponse, ExperimentRunResponse)


class AgentRegistrationResult(BaseModel):
    """Result of creating an agent and its initial version."""

    agent: AgentResponse
    version: AgentVersionResponse


class KitaruClient:
    """Kitaru client."""

    def __init__(self, api_client: KitaruAPIClient | None = None) -> None:
        """Initialize the client.

        Args:
            api_client: API client used to send requests.
        """
        self._api_client = api_client or KitaruAPIClient()

    @property
    def api(self) -> KitaruAPIClient:
        """API client with one method per endpoint.

        Returns:
            API client with one method per endpoint.
        """
        return self._api_client

    async def close(self) -> None:
        """Close the underlying API client."""
        await self._api_client.close()

    async def __aenter__(self) -> "KitaruClient":
        """Enter the context manager.

        Returns:
            The client.
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and close the client.

        Args:
            exc_type: Exception type.
            exc: Exception instance.
            traceback: Exception traceback.
        """
        await self.close()

    async def get_agent(self, agent: uuid.UUID | str) -> AgentResponse:
        """Get an agent by id or exact name.

        Args:
            agent: Id (UUID or UUID string) or exact name of the agent.

        Raises:
            ValueError: The string reference is blank.
            NotFoundError: No agent matches the id or name.
            AmbiguousReferenceError: More than one agent has the exact name.
            APIError: The request failed.

        Returns:
            Stored agent.
        """
        return await self._api_client.agents.resolve(agent)

    async def get_agent_version(
        self, agent_version: uuid.UUID | str
    ) -> AgentVersionResponse:
        """Get an agent version by id or ``PARENT@VERSION`` reference.

        Args:
            agent_version: Agent version UUID, ``PARENT@N``, or
                ``PARENT@latest``, where ``PARENT`` is an agent id or exact
                name.

        Raises:
            ValueError: The reference is blank or malformed.
            NotFoundError: The agent or version was not found.
            AmbiguousReferenceError: Multiple agents or versions match.
            APIError: The request failed.

        Returns:
            Stored agent version.
        """
        return await self._api_client.agents.resolve_version(agent_version)

    async def get_cohort(self, cohort: uuid.UUID | str) -> CohortResponse:
        """Get a cohort by id or exact name.

        Args:
            cohort: Id (UUID or UUID string) or exact name of the cohort.

        Raises:
            ValueError: The string reference is blank.
            NotFoundError: No cohort matches the id or name.
            AmbiguousReferenceError: More than one cohort has the exact name.
            APIError: The request failed.

        Returns:
            Stored cohort.
        """
        return await self._api_client.cohorts.resolve(cohort)

    async def get_cohort_version(
        self, cohort_version: uuid.UUID | str
    ) -> CohortVersionResponse:
        """Get a cohort version by id or ``PARENT@VERSION`` reference.

        Args:
            cohort_version: Cohort version UUID, ``PARENT@N``, or
                ``PARENT@latest``, where ``PARENT`` is a cohort id or exact
                name.

        Raises:
            ValueError: The reference is blank or malformed.
            NotFoundError: The cohort or version was not found.
            AmbiguousReferenceError: Multiple cohorts or versions match.
            APIError: The request failed.

        Returns:
            Stored cohort version.
        """
        return await self._api_client.cohorts.resolve_version(cohort_version)

    async def register_agent(
        self,
        name: str,
        run_spec: RunSpec,
        *,
        description: str | None = None,
        display_version: str | None = None,
        version_description: str | None = None,
        capabilities: AgentCapabilities | None = None,
        agent_idempotency_key: str | None = None,
        version_idempotency_key: str | None = None,
    ) -> AgentRegistrationResult:
        """Create an agent and its initial version.

        The operation sends separate agent and version requests. If the agent is
        created but the initial version request raises an ordinary exception,
        ``AgentRegistrationError`` records the created agent, exact version
        request, and version idempotency key. Cancellation still propagates,
        with the agent id and version idempotency key attached as an exception
        note. The method does not roll back the agent or start a fresh version
        request with a different idempotency key.

        Args:
            name: New agent name.
            run_spec: Run spec for the initial version.
            description: Agent description.
            display_version: Human-readable designator for the initial version.
            version_description: Initial version description.
            capabilities: Initial version capabilities.
            agent_idempotency_key: Idempotency key for agent creation.
            version_idempotency_key: Idempotency key for version creation.

        Raises:
            ValueError: A request field is invalid or the two idempotency keys
                are equal after normalization.
            APIError: An idempotency key is invalid or agent creation failed.
            AgentRegistrationError: The agent was created but the initial
                version request raised an ordinary exception.

        Returns:
            Created agent and initial version.
        """
        agent_request = AgentCreateRequest(name=name, description=description)
        version_request = AgentVersionCreateRequest(
            display_version=display_version,
            description=version_description,
            run_spec=run_spec,
            capabilities=capabilities,
        )
        # Both keys must be valid and distinct before either write is sent.
        agent_idempotency_key = validate_idempotency_key(
            agent_idempotency_key, "agent_idempotency_key"
        )
        version_idempotency_key = validate_idempotency_key(
            version_idempotency_key, "version_idempotency_key"
        ) or str(uuid.uuid4())
        if agent_idempotency_key == version_idempotency_key:
            raise ValueError(
                "agent_idempotency_key and version_idempotency_key must differ."
            )

        agent = await self._api_client.agents.create(
            agent_request,
            idempotency_key=agent_idempotency_key,
        )
        try:
            version = await self._api_client.agents.create_version(
                agent.id,
                version_request,
                idempotency_key=version_idempotency_key,
            )
        except asyncio.CancelledError as error:
            error.add_note(
                f"Agent {agent.id} was created before registration was canceled. "
                f"The initial-version request used idempotency key "
                f"{version_idempotency_key!r}."
            )
            raise
        except Exception as error:
            raise AgentRegistrationError(
                agent=agent,
                version_request=version_request,
                version_idempotency_key=version_idempotency_key,
                cause=error,
            ) from error
        agent = agent.model_copy(update={"latest_version": version.version})
        return AgentRegistrationResult(agent=agent, version=version)

    async def register_agent_version(
        self,
        agent: uuid.UUID | str,
        run_spec: RunSpec,
        *,
        display_version: str | None = None,
        description: str | None = None,
        capabilities: AgentCapabilities | None = None,
        idempotency_key: str | None = None,
    ) -> AgentVersionResponse:
        """Create the next version of an existing agent.

        Args:
            agent: Id or exact name of the agent.
            run_spec: Run spec for the new version.
            display_version: Human-readable version designator.
            description: Version description.
            capabilities: Version capabilities.
            idempotency_key: Idempotency key for version creation.

        Raises:
            ValueError: A request field is invalid.
            APIError: The idempotency key, agent lookup, or version creation
                failed.

        Returns:
            Created agent version.
        """
        version_request = AgentVersionCreateRequest(
            display_version=display_version,
            description=description,
            run_spec=run_spec,
            capabilities=capabilities,
        )
        agent_id = parse_uuid(agent) or (await self.get_agent(agent)).id
        return await self._api_client.agents.create_version(
            agent_id, version_request, idempotency_key=idempotency_key
        )

    def list_agents(self) -> AsyncIterator[AgentResponse]:
        """Iterate over all agents.

        Returns:
            Async iterator over every agent.
        """
        return self._api_client.agents.iter()

    async def get_session(self, session_id: uuid.UUID) -> SessionDetailResponse:
        """Get a session by id.

        Args:
            session_id: Id of the session.

        Raises:
            APIError: The request failed, including 404 for a missing session.

        Returns:
            Stored session.
        """
        return await self._api_client.sessions.get(session_id)

    async def list_sessions(
        self, agent: uuid.UUID | str | None = None
    ) -> AsyncIterator[SessionResponse]:
        """Iterate over sessions, optionally scoped to one agent.

        Args:
            agent: Id or name of the agent to scope to.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every matching session.
        """
        params = SessionListParams()
        if agent is not None:
            agent_id = (await self.get_agent(agent)).id
            params = SessionListParams(
                filter=FilterCondition(
                    field="agent_id", op=FilterOp.EQ, value=str(agent_id)
                )
            )
        async for session in self._api_client.sessions.iter(params):
            yield session

    def list_session_nodes(
        self, session_id: uuid.UUID
    ) -> AsyncIterator[SessionNodeResponse]:
        """Iterate over the nodes of a session in index order.

        Args:
            session_id: Id of the session.

        Returns:
            Async iterator over every node.
        """
        return self._api_client.sessions.iter_nodes(session_id)

    async def replay(
        self,
        session_id: uuid.UUID,
        evaluators: list[EvaluatorConfig],
        agent_version_id: uuid.UUID | str | None = None,
        override: ReplayOverride | None = None,
        tool_policy: ToolPolicy | None = None,
        baseline_evaluation_mode: BaselineEvaluationMode = (
            BaselineEvaluationMode.IF_MISSING
        ),
        wait: bool = True,
        timeout: float | None = None,
    ) -> ReplayResponse:
        """Replay a session and optionally wait for it to finish.

        Args:
            session_id: Id of the session to replay.
            evaluators: Evaluators run against the result session.
            agent_version_id: Agent version UUID or ``PARENT@VERSION`` /
                ``PARENT@latest`` reference to replay with, or the session's
                recorded version when unset.
            override: Override to apply.
            tool_policy: Tool policy to apply.
            baseline_evaluation_mode: How to score the baseline session.
            wait: Whether to wait for the replay to reach a terminal status.
            timeout: Seconds to wait before giving up.

        Raises:
            ValueError: An agent version reference is blank or malformed, or
                the wait timeout is NaN.
            APIError: The request failed, including 404 for a missing session
                or agent version.
            TimeoutError: The replay did not finish within the timeout.

        Returns:
            Replay, in a terminal status when waited for.
        """
        if wait:
            self._validate_wait_timeout(timeout)
        resolved_agent_version_id: uuid.UUID | None = None
        if agent_version_id is not None:
            resolved_agent_version_id = (
                parse_uuid(agent_version_id)
                or (await self.get_agent_version(agent_version_id)).id
            )
        request = ReplayCreateRequest(
            baseline_session_id=session_id,
            agent_version_id=resolved_agent_version_id,
            override=override,
            tool_policy=tool_policy,
            evaluators=evaluators,
            baseline_evaluation_mode=baseline_evaluation_mode,
        )
        replay = await self._api_client.replays.create(request)
        if wait:
            replay = await self.wait_for_replay(replay.id, timeout=timeout)
        return replay

    async def get_replay(self, replay_id: uuid.UUID) -> ReplayResponse:
        """Get a replay by id.

        Args:
            replay_id: Id of the replay.

        Raises:
            APIError: The request failed, including 404 for a missing replay.

        Returns:
            Stored replay.
        """
        return await self._api_client.replays.get(replay_id)

    async def wait_for_replay(
        self,
        replay_id: uuid.UUID,
        timeout: float | None = None,
        poll_interval: float | None = None,
    ) -> ReplayResponse:
        """Wait for a replay to reach a terminal status.

        Args:
            replay_id: Id of the replay.
            timeout: Seconds to wait before the final status check. Zero
                checks the status once.
            poll_interval: Fixed seconds between checks. By default, the delay
                doubles from 0.25 seconds up to 2 seconds.

        Raises:
            ValueError: The timeout is NaN or the poll interval is negative
                or nonfinite.
            APIError: The request failed.
            TimeoutError: The replay did not finish within the timeout.

        Returns:
            Replay in a terminal status.
        """
        return await self._wait_for_status(
            lambda: self._api_client.replays.get(replay_id),
            lambda replay: replay.status in TERMINAL_REPLAY_STATUSES,
            timeout=timeout,
            poll_interval=poll_interval,
        )

    async def get_experiment(self, experiment: uuid.UUID | str) -> ExperimentResponse:
        """Get an experiment by id or exact name.

        Args:
            experiment: Id (UUID or UUID string) or exact name of the
                experiment.

        Raises:
            ValueError: The string reference is blank.
            NotFoundError: No experiment matches the id or name.
            AmbiguousReferenceError: More than one experiment has the exact
                name.
            APIError: The request failed.

        Returns:
            Stored experiment.
        """
        return await self._api_client.experiments.resolve(experiment)

    def list_experiments(self) -> AsyncIterator[ExperimentResponse]:
        """Iterate over all experiments.

        Returns:
            Async iterator over every experiment.
        """
        return self._api_client.experiments.iter()

    async def run_experiment(
        self,
        experiment: uuid.UUID | str,
        cohort_version_id: uuid.UUID | str,
        agent_version_id: uuid.UUID | str,
        baseline_evaluation_mode: BaselineEvaluationMode = (
            BaselineEvaluationMode.IF_MISSING
        ),
        wait: bool = True,
        timeout: float | None = None,
    ) -> ExperimentRunResponse:
        """Start an experiment run and optionally wait for it to finish.

        Args:
            experiment: Id or exact name of the experiment.
            cohort_version_id: Cohort version UUID or ``PARENT@VERSION`` /
                ``PARENT@latest`` reference whose sessions are replayed.
            agent_version_id: Agent version UUID or ``PARENT@VERSION`` /
                ``PARENT@latest`` reference to replay with.
            baseline_evaluation_mode: How to score each baseline session.
            wait: Whether to wait for the run to reach a terminal status.
            timeout: Seconds to wait before giving up.

        Raises:
            ValueError: A reference is blank or malformed, or the wait
                timeout is NaN.
            APIError: The request failed, including 404 for a missing
                experiment, cohort version, or agent version.
            TimeoutError: The run did not finish within the timeout.

        Returns:
            Experiment run, in a terminal status when waited for.
        """
        if wait:
            self._validate_wait_timeout(timeout)
        experiment_id = (await self.get_experiment(experiment)).id
        resolved_cohort_version_id = (
            parse_uuid(cohort_version_id)
            or (await self.get_cohort_version(cohort_version_id)).id
        )
        resolved_agent_version_id = (
            parse_uuid(agent_version_id)
            or (await self.get_agent_version(agent_version_id)).id
        )
        request = ExperimentRunCreateRequest(
            cohort_version_id=resolved_cohort_version_id,
            agent_version_id=resolved_agent_version_id,
            baseline_evaluation_mode=baseline_evaluation_mode,
        )
        run = await self._api_client.experiments.start_run(experiment_id, request)
        if wait:
            run = await self.wait_for_experiment_run(run.id, timeout=timeout)
        return run

    async def get_experiment_run(self, run_id: uuid.UUID) -> ExperimentRunResponse:
        """Get an experiment run by id.

        Args:
            run_id: Id of the experiment run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Stored experiment run.
        """
        return await self._api_client.experiment_runs.get(run_id)

    async def wait_for_experiment_run(
        self,
        run_id: uuid.UUID,
        timeout: float | None = None,
        poll_interval: float | None = None,
    ) -> ExperimentRunResponse:
        """Wait for an experiment run to reach a terminal status.

        Args:
            run_id: Id of the experiment run.
            timeout: Seconds to wait before the final status check. Zero
                checks the status once.
            poll_interval: Fixed seconds between checks. By default, the delay
                doubles from 0.25 seconds up to 2 seconds.

        Raises:
            ValueError: The timeout is NaN or the poll interval is negative
                or nonfinite.
            APIError: The request failed.
            TimeoutError: The run did not finish within the timeout.

        Returns:
            Experiment run in a terminal status.
        """
        return await self._wait_for_status(
            lambda: self._api_client.experiment_runs.get(run_id),
            lambda run: run.status in TERMINAL_EXPERIMENT_RUN_STATUSES,
            timeout=timeout,
            poll_interval=poll_interval,
        )

    @staticmethod
    def _validate_wait_timeout(timeout: float | None) -> None:
        """Reject a timeout that cannot be compared to a deadline."""
        if timeout is not None and math.isnan(timeout):
            raise ValueError("timeout must not be NaN.")

    async def _wait_for_status(
        self,
        load: Callable[[], Awaitable[StatusT]],
        is_terminal: Callable[[StatusT], bool],
        timeout: float | None,
        poll_interval: float | None,
    ) -> StatusT:
        """Poll a resource until it reaches a terminal status.

        Args:
            load: Loads the current resource state.
            is_terminal: Whether the resource reached a terminal status.
            timeout: Seconds to wait before giving up.
            poll_interval: Fixed seconds between checks. By default, the delay
                doubles from 0.25 seconds up to 2 seconds.

        Raises:
            TimeoutError: The resource did not reach a terminal status within
                the timeout.

        Returns:
            Resource in a terminal status.
        """
        self._validate_wait_timeout(timeout)
        if poll_interval is not None and (
            poll_interval < 0 or not math.isfinite(poll_interval)
        ):
            raise ValueError("poll_interval must be nonnegative and finite.")
        delays = iter_poll_intervals(poll_interval)
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            resource = await load()
            if is_terminal(resource):
                return resource
            delay = next(delays)
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Timed out after {timeout} seconds waiting for {resource.id}"
                    )
                delay = min(delay, remaining)
            await asyncio.sleep(delay)
