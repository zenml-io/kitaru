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
"""Tests for ignore_args history replay lookup and domain validation."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError as PydanticValidationError

from kitaru.api_models.v1.replay_config import HistoryScope, ToolPolicyOnMiss
from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent_version import RunSpec, RuntimeCapabilities
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.replay_config import HistoryConfig, ReplayConfig, ToolPolicy
from kitaru.server.domain.session import Session
from kitaru.server.domain.session_node import SessionNode
from kitaru_test_support import (
    ReplayServices,
    build_replay_services,
    build_session_node,
    create_agent,
    create_agent_version,
    create_replay,
    create_session,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.fixture
def services() -> ReplayServices:
    """Provide fake-backed replay, experiment, and run services."""
    return build_replay_services()


async def _baseline_session(services: ReplayServices) -> Session:
    agent = await create_agent(services.agents, ACTOR.account.id, name="assistant")
    version = await create_agent_version(
        services.agent_versions,
        agent_id=agent.id,
        owner_id=ACTOR.account.id,
        run_spec=RunSpec(command="run.sh", runtime_capabilities=RuntimeCapabilities()),
    )
    return await create_session(
        services.sessions,
        ACTOR.account.id,
        agent_id=version.agent_id,
        agent_version_id=version.id,
        origin=SessionOrigin.RECORDED,
        status=SessionStatus.COMPLETED,
    )


def _tool_node(
    session_id: uuid.UUID,
    index: int,
    inputs: dict[str, object],
    outputs: object,
    *,
    status: NodeStatus = NodeStatus.COMPLETED,
    error: str | None = None,
    attributes: dict[str, object] | None = None,
) -> SessionNode:
    return build_session_node(
        session_id,
        f"call-{index}",
        node_type=NodeType.TOOL_CALL,
        name="escalate",
        status=status,
        error=error,
        started_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=index),
        tool_name="escalate",
        cache_key=compute_tool_cache_key("escalate", inputs),
        inputs=Payload.from_json(inputs),
        outputs=Payload.from_json(outputs) if outputs is not None else None,
        attributes=Payload.from_json(attributes) if attributes is not None else None,
    )


def _tool_key(inputs: dict[str, object], ignore_args: tuple[str, ...]) -> str:
    key = compute_tool_cache_key("escalate", inputs, ignore_args)
    assert key is not None
    return key


async def _replay_ignoring(
    services: ReplayServices, baseline: Session, ignore_args: tuple[str, ...]
) -> uuid.UUID:
    config = await services.experiments.create_replay_config(
        ReplayConfig(
            owner_id=ACTOR.account.id,
            tool_policy=ToolPolicy(
                default=HistoryConfig(
                    scope=HistoryScope.BASELINE,
                    on_miss=ToolPolicyOnMiss.FAIL,
                    ignore_args=ignore_args,
                )
            ),
            evaluators=[],
        )
    )
    replay = await create_replay(
        services.replays,
        ACTOR.account.id,
        job_id=uuid.uuid4(),
        replay_config_id=config.id,
        baseline_session_id=baseline.id,
    )
    return replay.id


def test_domain_history_config_enforces_baseline_scope_and_deduplicates() -> None:
    """Domain HistoryConfig rejects non-baseline ignore_args and deduplicates."""
    with pytest.raises(PydanticValidationError, match="baseline"):
        HistoryConfig(
            scope=HistoryScope.AGENT,
            on_miss=ToolPolicyOnMiss.FAIL,
            ignore_args=("reason",),
        )
    config = HistoryConfig(
        scope=HistoryScope.BASELINE,
        on_miss=ToolPolicyOnMiss.FAIL,
        ignore_args=("reason", "note", "reason"),
    )
    assert config.ignore_args == ("reason", "note")


async def test_tool_lookup_ignore_args_matches_reworded_call(
    services: ReplayServices,
) -> None:
    """A call differing only in an ignored argument replays its recorded result."""
    baseline = await _baseline_session(services)
    await services.session_nodes.upsert_batch(
        baseline.id,
        [
            _tool_node(
                baseline.id,
                0,
                {"queue": "billing", "reason": "needs policy exception"},
                {"ticket": "T-1"},
            )
        ],
    )
    replay_id = await _replay_ignoring(services, baseline, ("reason",))

    reworded = _tool_key(
        {"queue": "billing", "reason": "different wording"}, ("reason",)
    )
    hit = await services.replay_service.tool_lookup(
        replay_id, "escalate", reworded, None, actor=ACTOR, ignored_args=["reason"]
    )
    assert hit is not None
    assert hit.result == {"ticket": "T-1"}

    changed = _tool_key(
        {"queue": "sales", "reason": "needs policy exception"}, ("reason",)
    )
    assert (
        await services.replay_service.tool_lookup(
            replay_id, "escalate", changed, None, actor=ACTOR, ignored_args=["reason"]
        )
        is None
    )


async def test_tool_lookup_ignore_args_keeps_occurrence_order_and_failed_slots(
    services: ReplayServices,
) -> None:
    """Occurrences walk finished matches in baseline order, including failures."""
    baseline = await _baseline_session(services)
    await services.session_nodes.upsert_batch(
        baseline.id,
        [
            _tool_node(
                baseline.id,
                0,
                {"queue": "billing", "reason": "first"},
                None,
                status=NodeStatus.FAILED,
                error="queue unavailable",
            ),
            _tool_node(
                baseline.id,
                1,
                {"queue": "billing", "reason": "second"},
                {"ticket": "T-2"},
            ),
        ],
    )
    replay_id = await _replay_ignoring(services, baseline, ("reason",))
    key = _tool_key({"queue": "billing", "reason": "anything"}, ("reason",))

    first = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, 0, actor=ACTOR, ignored_args=["reason"]
    )
    second = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, 1, actor=ACTOR, ignored_args=["reason"]
    )
    third = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, 2, actor=ACTOR, ignored_args=["reason"]
    )
    assert first is not None and first.status is NodeStatus.FAILED
    assert first.error == "queue unavailable"
    assert second is not None and second.result == {"ticket": "T-2"}
    assert third is None


async def test_tool_lookup_ignore_args_newest_skips_failed_and_returns_latest(
    services: ReplayServices,
) -> None:
    """Lookup without occurrence returns the newest completed matching call."""
    baseline = await _baseline_session(services)
    await services.session_nodes.upsert_batch(
        baseline.id,
        [
            _tool_node(
                baseline.id, 0, {"queue": "billing", "reason": "a"}, {"ticket": "T-1"}
            ),
            _tool_node(
                baseline.id, 1, {"queue": "billing", "reason": "b"}, {"ticket": "T-2"}
            ),
            _tool_node(
                baseline.id,
                2,
                {"queue": "billing", "reason": "c"},
                None,
                status=NodeStatus.FAILED,
                error="boom",
            ),
        ],
    )
    replay_id = await _replay_ignoring(services, baseline, ("reason",))
    key = _tool_key({"queue": "billing", "reason": "any"}, ("reason",))

    latest = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, None, actor=ACTOR, ignored_args=["reason"]
    )
    assert latest is not None
    assert latest.result == {"ticket": "T-2"}


async def test_tool_lookup_ignore_args_rejects_bounded_inputs_candidate(
    services: ReplayServices,
) -> None:
    """A matched baseline node with inputs_bounded=True returns rejected_candidate."""
    baseline = await _baseline_session(services)
    await services.session_nodes.upsert_batch(
        baseline.id,
        [
            _tool_node(
                baseline.id,
                0,
                {"queue": "billing", "reason": "truncated"},
                {"ticket": "T-1"},
                attributes={"inputs_bounded": True},
            )
        ],
    )
    replay_id = await _replay_ignoring(services, baseline, ("reason",))
    key = _tool_key({"queue": "billing", "reason": "any"}, ("reason",))

    result = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, 0, actor=ACTOR, ignored_args=["reason"]
    )
    assert result is not None
    assert result.rejected_candidate is True
    assert result.result is None


async def test_tool_lookup_rejects_mismatched_or_omitted_ignored_args(
    services: ReplayServices,
) -> None:
    """Server refuses lookup when caller and config disagree on ignored_args."""
    baseline = await _baseline_session(services)
    replay_id = await _replay_ignoring(services, baseline, ("reason",))
    key = _tool_key({"queue": "billing", "reason": "x"}, ("reason",))

    with pytest.raises(ValidationError, match="upgrade the adapter"):
        await services.replay_service.tool_lookup(
            replay_id, "escalate", key, 0, actor=ACTOR, ignored_args=None
        )

    with pytest.raises(ValidationError, match="does not match configured ignore_args"):
        await services.replay_service.tool_lookup(
            replay_id, "escalate", key, 0, actor=ACTOR, ignored_args=["note"]
        )

    plain_replay = await _replay_ignoring(services, baseline, ())
    with pytest.raises(ValidationError, match="does not match configured ignore_args"):
        await services.replay_service.tool_lookup(
            plain_replay, "escalate", key, 0, actor=ACTOR, ignored_args=["reason"]
        )


async def test_tool_lookup_ignore_args_stops_scanning_on_matching_page(
    services: ReplayServices, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Batched scanning stops as soon as the requested occurrence is found."""
    baseline = await _baseline_session(services)
    await services.session_nodes.upsert_batch(
        baseline.id,
        [
            _tool_node(
                baseline.id,
                index,
                {"queue": "billing", "reason": f"reason-{index}"},
                {"ticket": index},
            )
            for index in range(15)
        ],
    )
    replay_id = await _replay_ignoring(services, baseline, ("reason",))
    monkeypatch.setattr(services.replay_service, "_IGNORE_ARGS_SCAN_BATCH_SIZE", 4)

    pages_read: list[tuple[int, int]] = []
    original_list = services.session_nodes.list_finished_tool_calls_in_session

    async def tracked_list(
        session_id: uuid.UUID,
        tool_name: str,
        *,
        offset: int = 0,
        limit: int = 100,
        completed_only: bool = False,
        newest_first: bool = False,
    ) -> list[SessionNode]:
        pages_read.append((offset, limit))
        return await original_list(
            session_id,
            tool_name,
            offset=offset,
            limit=limit,
            completed_only=completed_only,
            newest_first=newest_first,
        )

    monkeypatch.setattr(
        services.session_nodes, "list_finished_tool_calls_in_session", tracked_list
    )

    key = _tool_key({"queue": "billing", "reason": "new"}, ("reason",))
    hit = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, 1, actor=ACTOR, ignored_args=["reason"]
    )
    assert hit is not None
    assert hit.result == {"ticket": 1}
    assert pages_read == [(0, 4)]

    pages_read.clear()
    latest = await services.replay_service.tool_lookup(
        replay_id, "escalate", key, None, actor=ACTOR, ignored_args=["reason"]
    )
    assert latest is not None
    assert latest.result == {"ticket": 14}
    assert pages_read == [(0, 4)]
