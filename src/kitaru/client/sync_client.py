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
"""Synchronous Kitaru client."""

import asyncio
import threading
import uuid
from collections.abc import AsyncIterator, Coroutine, Iterator
from types import TracebackType
from typing import Any, TypeVar

from kitaru.api_models.v1.agent import AgentResponse
from kitaru.api_models.v1.agent_version import (
    AgentCapabilities,
    AgentVersionResponse,
    RunSpec,
)
from kitaru.api_models.v1.cohort import CohortResponse
from kitaru.api_models.v1.cohort_version import CohortVersionResponse
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.experiment_run import ExperimentRunResponse
from kitaru.api_models.v1.plugin import EvaluatorConfig
from kitaru.api_models.v1.replay import BaselineEvaluationMode, ReplayResponse
from kitaru.api_models.v1.replay_config import (
    ReplayOverride,
    ToolPolicy,
)
from kitaru.api_models.v1.session import SessionDetailResponse, SessionResponse
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.client import AgentRegistrationResult, KitaruClient

T = TypeVar("T")


class KitaruSyncClient:
    """Synchronous Kitaru client."""

    def __init__(self, api_client: KitaruAPIClient | None = None) -> None:
        """Initialize the client.

        Args:
            api_client: API client used to send requests.
        """
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self._client = KitaruClient(api_client=api_client)

    @property
    def api(self) -> KitaruAPIClient:
        """API client with one method per endpoint.

        Returns:
            API client with one method per endpoint.
        """
        return self._client.api

    def _run(self, coro: Coroutine[Any, Any, T]) -> T:
        """Run a coroutine on the event loop thread and wait for the result.

        Args:
            coro: Coroutine to run.

        Returns:
            Coroutine result.
        """
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result()

    def _iterate(self, iterator: AsyncIterator[T]) -> Iterator[T]:
        """Drain an async iterator on the event loop thread one item at a time.

        Args:
            iterator: Async iterator to drain.

        Returns:
            Iterator over the same items.
        """

        async def next_item() -> T:
            return await anext(iterator)

        while True:
            try:
                yield self._run(next_item())
            except StopAsyncIteration:
                return

    def close(self) -> None:
        """Close the underlying client and stop the event loop thread."""
        self._run(self._client.close())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()
        self._loop.close()

    def __enter__(self) -> "KitaruSyncClient":
        """Enter the context manager.

        Returns:
            The client.
        """
        return self

    def __exit__(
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
        self.close()

    def get_agent(self, agent: uuid.UUID | str) -> AgentResponse:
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
        return self._run(self._client.get_agent(agent))

    def get_agent_version(self, agent_version: uuid.UUID | str) -> AgentVersionResponse:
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
        return self._run(self._client.get_agent_version(agent_version))

    def get_cohort(self, cohort: uuid.UUID | str) -> CohortResponse:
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
        return self._run(self._client.get_cohort(cohort))

    def get_cohort_version(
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
        return self._run(self._client.get_cohort_version(cohort_version))

    def register_agent(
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
        return self._run(
            self._client.register_agent(
                name,
                run_spec,
                description=description,
                display_version=display_version,
                version_description=version_description,
                capabilities=capabilities,
                agent_idempotency_key=agent_idempotency_key,
                version_idempotency_key=version_idempotency_key,
            )
        )

    def register_agent_version(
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
        return self._run(
            self._client.register_agent_version(
                agent,
                run_spec,
                display_version=display_version,
                description=description,
                capabilities=capabilities,
                idempotency_key=idempotency_key,
            )
        )

    def list_agents(self) -> Iterator[AgentResponse]:
        """Iterate over all agents.

        Returns:
            Iterator over every agent.
        """
        return self._iterate(self._client.list_agents())

    def get_session(self, session_id: uuid.UUID) -> SessionDetailResponse:
        """Get a session by id.

        Args:
            session_id: Id of the session.

        Raises:
            APIError: The request failed, including 404 for a missing session.

        Returns:
            Stored session.
        """
        return self._run(self._client.get_session(session_id))

    def list_sessions(
        self, agent: uuid.UUID | str | None = None
    ) -> Iterator[SessionResponse]:
        """Iterate over sessions, optionally scoped to one agent.

        Args:
            agent: Id or name of the agent to scope to.

        Raises:
            APIError: The request failed.

        Returns:
            Iterator over every matching session.
        """
        return self._iterate(self._client.list_sessions(agent))

    def list_session_nodes(
        self, session_id: uuid.UUID
    ) -> Iterator[SessionNodeResponse]:
        """Iterate over the nodes of a session in index order.

        Args:
            session_id: Id of the session.

        Returns:
            Iterator over every node.
        """
        return self._iterate(self._client.list_session_nodes(session_id))

    def replay(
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
        return self._run(
            self._client.replay(
                session_id,
                evaluators,
                agent_version_id=agent_version_id,
                override=override,
                tool_policy=tool_policy,
                baseline_evaluation_mode=baseline_evaluation_mode,
                wait=wait,
                timeout=timeout,
            )
        )

    def get_replay(self, replay_id: uuid.UUID) -> ReplayResponse:
        """Get a replay by id.

        Args:
            replay_id: Id of the replay.

        Raises:
            APIError: The request failed, including 404 for a missing replay.

        Returns:
            Stored replay.
        """
        return self._run(self._client.get_replay(replay_id))

    def wait_for_replay(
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
        return self._run(
            self._client.wait_for_replay(
                replay_id, timeout=timeout, poll_interval=poll_interval
            )
        )

    def get_experiment(self, experiment: uuid.UUID | str) -> ExperimentResponse:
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
        return self._run(self._client.get_experiment(experiment))

    def list_experiments(self) -> Iterator[ExperimentResponse]:
        """Iterate over all experiments.

        Returns:
            Iterator over every experiment.
        """
        return self._iterate(self._client.list_experiments())

    def run_experiment(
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
        return self._run(
            self._client.run_experiment(
                experiment,
                cohort_version_id,
                agent_version_id,
                baseline_evaluation_mode=baseline_evaluation_mode,
                wait=wait,
                timeout=timeout,
            )
        )

    def get_experiment_run(self, run_id: uuid.UUID) -> ExperimentRunResponse:
        """Get an experiment run by id.

        Args:
            run_id: Id of the experiment run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Stored experiment run.
        """
        return self._run(self._client.get_experiment_run(run_id))

    def wait_for_experiment_run(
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
        return self._run(
            self._client.wait_for_experiment_run(
                run_id, timeout=timeout, poll_interval=poll_interval
            )
        )
