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
"""Tests for the replay routes."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_with_task,
    get_replay_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent_version import RunSpec
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.plugin import PluginKind, ScriptPluginSource
from kitaru.server.domain.replay_config import (
    PassthroughConfig,
    ReplayConfig,
    ToolPolicy,
)
from kitaru_test_support import (
    ReplayServices,
    build_replay_services,
    build_session_node,
    create_agent,
    create_agent_version,
    create_blob,
    create_plugin,
    create_replay,
    create_session,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
def services() -> ReplayServices:
    """Provide fake-backed replay, experiment, and run services."""
    return build_replay_services()


@pytest.fixture
async def client(services: ReplayServices) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with fake-backed replay services."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_replay_service] = lambda: services.replay_service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    app.dependency_overrides[authorize_with_task] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def baseline_session_id(services: ReplayServices) -> uuid.UUID:
    """Provide a recorded session with a runnable agent version to replay."""
    agent = await create_agent(services.agents, ACCOUNT.id)
    version = await create_agent_version(
        services.agent_versions,
        agent_id=agent.id,
        owner_id=ACCOUNT.id,
        run_spec=RunSpec(command="run.sh"),
    )
    plugin = await create_plugin(
        services.plugins, ACCOUNT.id, kind=PluginKind.EVALUATOR, name="accuracy"
    )
    blob = await create_blob(services.blobs, ACCOUNT.id, content=b"score")
    await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="score"),
        display_version=None,
    )
    session = await create_session(
        services.sessions,
        ACCOUNT.id,
        agent_id=agent.id,
        agent_version_id=version.id,
        origin=SessionOrigin.RECORDED,
        status=SessionStatus.COMPLETED,
        inputs={"q": "hi"},
    )
    return session.id


async def test_create_replay(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Create a replay and observe HTTP 201."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
        },
    )
    assert response.status_code == 201
    body = response.json()
    assert body["baseline_session_id"] == str(baseline_session_id)
    assert body["status"] == "pending"
    assert body["result_session_id"] is None
    assert body["evaluate_baselines"] is True
    assert body["baseline_evaluation_mode"] == "if_missing"
    assert body["evaluators"][0]["evaluator"] == "accuracy"


async def test_create_replay_evaluate_baselines_true_normalizes_to_if_missing(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """The deprecated bool True normalizes to the if_missing mode."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "evaluate_baselines": True,
        },
    )
    assert response.status_code == 201
    body = response.json()
    assert body["evaluate_baselines"] is True
    assert body["baseline_evaluation_mode"] == "if_missing"


async def test_create_replay_baseline_evaluation_mode_wins_when_bool_unset(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """An explicit mode is honored when the deprecated bool is not set."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "baseline_evaluation_mode": "force",
        },
    )
    assert response.status_code == 201
    body = response.json()
    assert body["evaluate_baselines"] is True
    assert body["baseline_evaluation_mode"] == "force"


async def test_create_replay_rejects_both_evaluate_baselines_and_mode(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Setting both the deprecated bool and the mode observes HTTP 422."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "evaluate_baselines": True,
            "baseline_evaluation_mode": "force",
        },
    )
    assert response.status_code == 422


async def test_create_replay_unknown_baseline_session(
    client: httpx.AsyncClient,
) -> None:
    """Observe HTTP 404 for an unknown baseline session."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(uuid.uuid4()),
            "evaluators": [{"evaluator": "accuracy"}],
        },
    )
    assert response.status_code == 404


async def test_get_replay(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Get a replay by id."""
    created = (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
            },
        )
    ).json()
    response = await client.get(f"/api/v1/replays/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created


async def test_get_replay_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing replay."""
    response = await client.get(f"/api/v1/replays/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_list_replays_filters_by_baseline_session(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """List replays filters by baseline session id."""
    await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
        },
    )
    matching_filter = {
        "field": "baseline_session_id",
        "op": "eq",
        "value": str(baseline_session_id),
    }
    response = await client.get(
        "/api/v1/replays", params={"filter": json.dumps(matching_filter)}
    )
    assert response.status_code == 200
    items = response.json()["items"]
    assert len(items) == 1
    assert items[0]["baseline_session_id"] == str(baseline_session_id)

    other_filter = {
        "field": "baseline_session_id",
        "op": "eq",
        "value": str(uuid.uuid4()),
    }
    response = await client.get(
        "/api/v1/replays", params={"filter": json.dumps(other_filter)}
    )
    assert response.json()["items"] == []


async def test_delete_replay(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Delete a replay and observe HTTP 204."""
    created = (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
            },
        )
    ).json()
    response = await client.delete(f"/api/v1/replays/{created['id']}")
    assert response.status_code == 204
    response = await client.get(f"/api/v1/replays/{created['id']}")
    assert response.status_code == 404


async def test_delete_replay_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when deleting a missing replay."""
    response = await client.delete(f"/api/v1/replays/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_delete_replay_conflicts_for_an_experiment_run_replay(
    client: httpx.AsyncClient,
    services: ReplayServices,
    baseline_session_id: uuid.UUID,
) -> None:
    """Observe HTTP 409 when deleting a replay that belongs to an experiment run."""
    config = await services.experiments.create_replay_config(
        ReplayConfig(
            owner_id=ACCOUNT.id,
            tool_policy=ToolPolicy(default=PassthroughConfig()),
            evaluators=[],
        )
    )
    replay = await create_replay(
        services.replays,
        ACCOUNT.id,
        job_id=uuid.uuid4(),
        replay_config_id=config.id,
        baseline_session_id=baseline_session_id,
        experiment_run_id=uuid.uuid4(),
    )
    response = await client.delete(f"/api/v1/replays/{replay.id}")
    assert response.status_code == 409
    assert (await client.get(f"/api/v1/replays/{replay.id}")).status_code == 200


async def test_tool_lookup_not_configured_for_history(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Observe HTTP 422 when a tool has no history config."""
    created = (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
            },
        )
    ).json()
    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": "a" * 64},
    )
    assert response.status_code == 422


async def test_tool_lookup_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when looking up a tool on a missing replay."""
    response = await client.post(
        f"/api/v1/replays/{uuid.uuid4()}/tool-lookup",
        json={"tool_name": "search", "cache_key": "a" * 64},
    )
    assert response.status_code == 404


async def test_create_replay_rejects_ignore_args_off_baseline(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Observe HTTP 422 for ignore_args on a non-baseline history scope."""
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "tool_policy": {
                "default": {
                    "type": "history",
                    "scope": "agent",
                    "on_miss": "fail",
                    "ignore_args": ["query"],
                }
            },
        },
    )
    assert response.status_code == 422


async def test_create_replay_round_trips_ignore_args(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Return non-empty ignore_args deduplicated and omit empty ignore_args."""
    history = {"type": "history", "scope": "baseline", "on_miss": "fail"}
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "tool_policy": {
                "default": history,
                "tools": {
                    "escalate": {**history, "ignore_args": ["reason", "reason", "note"]}
                },
            },
        },
    )
    assert response.status_code == 201
    policy = response.json()["tool_policy"]
    assert policy["tools"]["escalate"]["ignore_args"] == ["reason", "note"]
    # Omitting empty ignore_args preserves wire compatibility with older clients.
    assert "ignore_args" not in policy["default"]


async def test_create_replay_rejects_unbounded_or_control_char_ignore_args(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Reject overly long lists and control characters in ignore_args."""
    too_many = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "tool_policy": {
                "default": {
                    "type": "history",
                    "scope": "baseline",
                    "on_miss": "fail",
                    "ignore_args": [f"arg_{i}" for i in range(65)],
                }
            },
        },
    )
    assert too_many.status_code == 422

    control_char = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": str(baseline_session_id),
            "evaluators": [{"evaluator": "accuracy"}],
            "tool_policy": {
                "default": {
                    "type": "history",
                    "scope": "baseline",
                    "on_miss": "fail",
                    "ignore_args": ["bad\x00arg"],
                }
            },
        },
    )
    assert control_char.status_code == 422


async def test_tool_lookup_invalid_cache_key_length(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Observe HTTP 422 for a cache key that is not 64 characters."""
    created = (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
            },
        )
    ).json()
    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": "short"},
    )
    assert response.status_code == 422


async def test_tool_lookup_negative_occurrence(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """Observe HTTP 422 for a negative occurrence."""
    created = (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
            },
        )
    ).json()
    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": "a" * 64, "occurrence": -1},
    )
    assert response.status_code == 422


async def _replay_with_history_tool(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> dict[str, object]:
    return (
        await client.post(
            "/api/v1/replays",
            json={
                "baseline_session_id": str(baseline_session_id),
                "evaluators": [{"evaluator": "accuracy"}],
                "tool_policy": {
                    "default": {"type": "passthrough"},
                    "tools": {
                        "search": {
                            "type": "history",
                            "scope": "baseline",
                            "on_miss": "fail",
                        }
                    },
                },
            },
        )
    ).json()


async def test_tool_lookup_match_carries_status_and_error(
    client: httpx.AsyncClient,
    services: ReplayServices,
    baseline_session_id: uuid.UUID,
) -> None:
    """A hit for a failed node nests its status and error under match."""
    created = await _replay_with_history_tool(client, baseline_session_id)
    cache_key = "a" * 64
    await services.session_nodes.upsert_batch(
        baseline_session_id,
        [
            build_session_node(
                baseline_session_id,
                "call-0",
                node_type=NodeType.TOOL_CALL,
                name="search",
                status=NodeStatus.FAILED,
                error="tool raised an exception",
                tool_name="search",
                cache_key=cache_key,
            )
        ],
    )

    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": cache_key, "occurrence": 0},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["match"]["status"] == "failed"
    assert body["match"]["error"] == "tool raised an exception"


async def test_tool_lookup_completed_null_is_a_match(
    client: httpx.AsyncClient,
    services: ReplayServices,
    baseline_session_id: uuid.UUID,
) -> None:
    """A completed null result remains distinct from a lookup miss."""
    created = await _replay_with_history_tool(client, baseline_session_id)
    cache_key = "b" * 64
    await services.session_nodes.upsert_batch(
        baseline_session_id,
        [
            build_session_node(
                baseline_session_id,
                "call-0",
                node_type=NodeType.TOOL_CALL,
                name="search",
                status=NodeStatus.COMPLETED,
                outputs=None,
                tool_name="search",
                cache_key=cache_key,
            )
        ],
    )

    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": cache_key, "occurrence": 0},
    )

    assert response.status_code == 200
    assert response.json() == {
        "match": {"error": None, "result": None, "status": "completed"},
        "rejected_candidate": False,
    }


async def test_tool_lookup_miss_returns_a_null_match(
    client: httpx.AsyncClient, baseline_session_id: uuid.UUID
) -> None:
    """A miss returns a null match."""
    created = await _replay_with_history_tool(client, baseline_session_id)

    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": "a" * 64},
    )

    assert response.status_code == 200
    assert response.json() == {"match": None, "rejected_candidate": False}


async def test_tool_lookup_reports_rejected_candidate(
    client: httpx.AsyncClient,
    services: ReplayServices,
    baseline_session_id: uuid.UUID,
) -> None:
    """A lossy stored result is a miss that consumes a baseline occurrence."""
    created = await _replay_with_history_tool(client, baseline_session_id)
    cache_key = "c" * 64
    await services.session_nodes.upsert_batch(
        baseline_session_id,
        [
            build_session_node(
                baseline_session_id,
                "call-0",
                node_type=NodeType.TOOL_CALL,
                name="search",
                status=NodeStatus.COMPLETED,
                outputs=Payload.from_json({"result": "[truncated]"}),
                attributes=Payload.from_json({"outputs_bounded": True}),
                tool_name="search",
                cache_key=cache_key,
            )
        ],
    )

    response = await client.post(
        f"/api/v1/replays/{created['id']}/tool-lookup",
        json={"tool_name": "search", "cache_key": cache_key, "occurrence": 0},
    )

    assert response.status_code == 200
    assert response.json() == {"match": None, "rejected_candidate": True}
