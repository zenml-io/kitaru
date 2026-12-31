#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Standalone replay CLI behavior."""

import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from tests.cli.task_diagnostic_fakes import EmptyTaskDiagnostics

from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayCreateRequest,
    ReplayListParams,
    ReplayResponse,
    ReplayStatus,
)
from kitaru.api_models.v1.session import SessionDetailResponse, SessionOrigin
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context, replays
from kitaru.cli import sessions as cli_sessions
from kitaru.cli.output import CLIError
from kitaru.client.exceptions import APIError


class StubReplayClient:
    """Protocol-shaped client recording replay and resolution calls."""

    def __init__(self) -> None:
        self.agent = SimpleNamespace(
            id=uuid.uuid4(), name="assistant", latest_version=2
        )
        self.agent_version = SimpleNamespace(
            id=uuid.uuid4(), agent_id=self.agent.id, version=2
        )
        self.evaluator = SimpleNamespace(
            id=uuid.uuid4(), name="quality", latest_version=3
        )
        self.evaluator_version = SimpleNamespace(
            id=uuid.uuid4(), evaluator_id=self.evaluator.id, version=3
        )
        self.replay_id = uuid.uuid4()
        self.job_id = uuid.uuid4()
        self.baseline_id = uuid.uuid4()
        now = datetime.now(UTC)
        self.replay = ReplayResponse(
            id=self.replay_id,
            job_id=self.job_id,
            experiment_run_id=None,
            baseline_session_id=self.baseline_id,
            result_session_id=None,
            override=None,
            tool_policy={"default": {"type": "passthrough"}, "tools": {}},
            evaluators=[{"evaluator": "quality", "version": 3, "params": {}}],
            evaluate_baselines=False,
            baseline_evaluation_mode=BaselineEvaluationMode.NONE,
            status=ReplayStatus.PENDING,
            error=None,
            created=now,
            updated=now,
        )
        self.create_calls: list[ReplayCreateRequest] = []
        self.create_error: APIError | None = None
        self.result_session: SessionDetailResponse | None = None
        self.create_idempotency_keys: list[str | None] = []
        self.list_calls: list[ReplayListParams] = []
        self.get_calls: list[uuid.UUID] = []
        self.tasks = EmptyTaskDiagnostics()
        self.agents = self._Agents(self)
        self.evaluators = self._Evaluators(self)
        self.replays = self._Replays(self)
        self.sessions = self._Sessions(self)

    class _Sessions:
        def __init__(self, owner: "StubReplayClient") -> None:
            self.owner = owner

        async def get(self, session_id: uuid.UUID) -> SessionDetailResponse:
            assert self.owner.result_session is not None
            assert session_id == self.owner.result_session.id
            return self.owner.result_session

    class _Agents:
        def __init__(self, owner: "StubReplayClient") -> None:
            self.owner = owner

        async def list(self, params: Any) -> Any:
            return SimpleNamespace(items=[self.owner.agent], next_cursor=None)

        async def get(self, agent_id: uuid.UUID) -> Any:
            assert agent_id == self.owner.agent.id
            return self.owner.agent

        async def list_versions(self, agent_id: uuid.UUID, params: Any):
            assert agent_id == self.owner.agent.id
            return SimpleNamespace(items=[self.owner.agent_version], next_cursor=None)

    class _Evaluators:
        def __init__(self, owner: "StubReplayClient") -> None:
            self.owner = owner

        async def list(self, params: Any) -> Any:
            return SimpleNamespace(items=[self.owner.evaluator], next_cursor=None)

        async def get(self, evaluator_id: uuid.UUID) -> Any:
            assert evaluator_id == self.owner.evaluator.id
            return self.owner.evaluator

        async def get_version(self, evaluator_id: uuid.UUID, version: int) -> Any:
            assert evaluator_id == self.owner.evaluator.id
            assert version == self.owner.evaluator_version.version
            return self.owner.evaluator_version

    class _Replays:
        def __init__(self, owner: "StubReplayClient") -> None:
            self.owner = owner

        async def create(
            self, request: ReplayCreateRequest, idempotency_key: str | None = None
        ) -> ReplayResponse:
            self.owner.create_calls.append(request)
            self.owner.create_idempotency_keys.append(idempotency_key)
            if self.owner.create_error is not None:
                raise self.owner.create_error
            return self.owner.replay

        async def list(self, params: ReplayListParams) -> Any:
            self.owner.list_calls.append(params)
            return SimpleNamespace(items=[self.owner.replay], next_cursor="next")

        async def get(self, replay_id: uuid.UUID) -> ReplayResponse:
            self.owner.get_calls.append(replay_id)
            return self.owner.replay


async def test_create_forwards_all_supported_fields_and_next_actions() -> None:
    """Create resolves exact versions and returns the finite follow-up commands."""
    client = StubReplayClient()

    result = await replays.create_replay(
        client,
        client.baseline_id,
        evaluators=["quality@3"],
        evaluator_params=['quality@3={"threshold":0.8}'],
        agent="assistant@2",
        override='{"model":"gpt-5"}',
        tool_policy=(
            '{"default":{"type":"history","scope":"baseline",'
            '"on_miss":"fail"},"tools":{}}'
        ),
        baseline_evaluation_mode=BaselineEvaluationMode.IF_MISSING,
    )

    [request] = client.create_calls
    assert request.model_dump(mode="json", exclude_unset=True) == {
        "baseline_session_id": str(client.baseline_id),
        "agent_version_id": str(client.agent_version.id),
        "override": {"model": "gpt-5"},
        "tool_policy": {
            "default": {"type": "history", "scope": "baseline", "on_miss": "fail"},
            "tools": {},
        },
        "evaluators": [
            {
                "evaluator": "quality",
                "version": 3,
                "params": {"threshold": 0.8},
                "connection_id": None,
            }
        ],
        "baseline_evaluation_mode": "if_missing",
    }
    assert result.item["id"] == str(client.replay_id)
    assert result.item["job_id"] == str(client.job_id)
    assert result.next_actions == [
        f"kitaru job watch {client.job_id}",
        f"kitaru job cancel {client.job_id}",
        f"kitaru replay get {client.replay_id}",
    ]


async def test_create_omits_server_decided_optional_fields() -> None:
    """An omitted agent, override, and policy remain unset on the wire model."""
    client = StubReplayClient()

    await replays.create_replay(
        client,
        client.baseline_id,
        evaluators=["quality@3"],
        evaluator_params=None,
        agent=None,
        override=None,
        tool_policy=None,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
    )

    [request] = client.create_calls
    assert request.model_dump(mode="json", exclude_unset=True) == {
        "baseline_session_id": str(client.baseline_id),
        "evaluators": [
            {
                "evaluator": "quality",
                "version": 3,
                "params": {},
                "connection_id": None,
            }
        ],
        "baseline_evaluation_mode": "none",
    }


@pytest.mark.parametrize(
    ("evaluators", "evaluator_params", "override", "message"),
    [
        ([], None, None, "Provide at least one --evaluator"),
        (["quality@3", "quality@3"], None, None, "must be unique"),
        (["quality@3"], ["other@1={}"], None, "is not a selected evaluator"),
        (["quality@3"], ["quality@3"], None, "must be EVALUATOR@VERSION"),
        (["quality@3"], ["quality@3={"], None, "is not valid JSON"),
        (["quality@3"], None, "[]", "must contain a JSON object"),
    ],
)
async def test_invalid_create_inputs_do_not_mutate(
    evaluators: list[str],
    evaluator_params: list[str] | None,
    override: str | None,
    message: str,
) -> None:
    """Local input failures occur before replay creation."""
    client = StubReplayClient()

    with pytest.raises(CLIError, match=message):
        await replays.create_replay(
            client,
            client.baseline_id,
            evaluators=evaluators,
            evaluator_params=evaluator_params,
            agent=None,
            override=override,
            tool_policy=None,
            baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        )

    assert client.create_calls == []


async def test_create_rejects_tokens_resolving_to_same_evaluator_version() -> None:
    """Aliases cannot make one evaluator version run twice."""
    client = StubReplayClient()

    with pytest.raises(CLIError, match="resolved to the same evaluator version"):
        await replays.create_replay(
            client,
            client.baseline_id,
            evaluators=["quality@3", f"{client.evaluator.id}@3"],
            evaluator_params=None,
            agent=None,
            override=None,
            tool_policy=None,
            baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        )

    assert client.create_calls == []


async def test_list_and_get_preserve_sdk_results() -> None:
    """Finite reads forward pagination and do not remap replay state."""
    client = StubReplayClient()

    listed = await replays.list_replays(
        client,
        size=7,
        cursor="cursor",
        sort="created:asc",
        filter='{"field":"status","op":"eq","value":"pending"}',
    )
    pending = await replays.get_replay(client, client.replay_id)
    client.replay.status = ReplayStatus.COMPLETED
    completed = await replays.get_replay(client, client.replay_id)

    [params] = client.list_calls
    assert params.model_dump(mode="json", exclude_unset=True) == {
        "cursor": "cursor",
        "size": 7,
        "sort": "created:asc",
        "filter": '{"field": "status", "op": "eq", "value": "pending"}',
    }
    assert listed.page == {"limit": 7, "next_cursor": "next", "truncated": True}
    assert pending.item["status"] == "pending"
    assert completed.item["status"] == "completed"
    assert client.get_calls == [client.replay_id, client.replay_id]


async def test_get_completed_replay_links_to_result_session() -> None:
    """A CLI replay read retains the session id needed for evidence inspection."""
    client = StubReplayClient()
    result_session_id = uuid.uuid4()
    client.replay.status = ReplayStatus.COMPLETED
    client.replay.result_session_id = result_session_id

    result = await replays.get_replay(client, client.replay_id)

    assert result.item["status"] == "completed"
    assert result.item["result_session_id"] == str(result_session_id)


@pytest.mark.parametrize(
    ("state", "reason"),
    [
        ("diverged", "mastra_om_call_order"),
        ("failed", "replay_failed"),
    ],
)
async def test_get_replay_result_session_exposes_failure_reason(
    state: str, reason: str
) -> None:
    """The linked result session retains a durable replay failure reason."""
    client = StubReplayClient()
    now = datetime.now(UTC)
    result_session_id = uuid.uuid4()
    client.replay.status = ReplayStatus.FAILED
    client.replay.result_session_id = result_session_id
    client.result_session = SessionDetailResponse(
        id=result_session_id,
        owner_id=uuid.uuid4(),
        agent_id=client.agent.id,
        number=2,
        origin=SessionOrigin.REPLAY,
        status="failed",
        inputs={},
        outputs={},
        metadata={"mastra_replay_state": state, "mastra_replay_reason": reason},
        llm_call_count=0,
        tool_call_count=0,
        created=now,
        updated=now,
    )

    replay = await replays.get_replay(client, client.replay_id)
    session = await cli_sessions.get_session(client, result_session_id)

    assert replay.item["result_session_id"] == str(result_session_id)
    assert session.item["metadata"] == {
        "mastra_replay_state": state,
        "mastra_replay_reason": reason,
    }


@pytest.mark.parametrize(
    "reason",
    ["mastra_replay_pending", "mastra_replay_abandoned", "mastra_replay_tape_missing"],
)
def test_public_create_reports_safe_mastra_ineligibility_reason(
    argv_client: StubReplayClient,
    capsys: pytest.CaptureFixture[str],
    reason: str,
) -> None:
    """A rejected replay exposes the server's safe reason in structured output."""
    client = argv_client

    client.create_error = APIError(409, f"Session {client.baseline_id}: {reason}")
    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--output",
                "json",
            ]
        )
        == 5
    )
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["kind"] == "conflict"
    assert error["details"] == {
        "status_code": 409,
        "session_id": str(client.baseline_id),
        "reason": reason,
    }


def test_public_create_keeps_unrelated_conflict_generic(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Only the exact safe Mastra reason grammar gets a reason field."""
    client = argv_client

    client.create_error = APIError(409, "unrelated conflict token=secret")
    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--output",
                "json",
            ]
        )
        == 5
    )
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["kind"] == "conflict"
    assert error["details"] == {"status_code": 409}


@pytest.fixture
def argv_client(monkeypatch: pytest.MonkeyPatch) -> StubReplayClient:
    """Route public replay commands through one recording client."""
    client = StubReplayClient()

    @asynccontextmanager
    async def fake_open_client():
        yield client

    monkeypatch.setattr(invocation_context, "open_asset_client", fake_open_client)
    return client


def test_public_replay_argv_covers_all_leaves(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """The public root exposes create, list, and exact get commands."""
    client = argv_client

    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--output",
                "json",
            ]
        )
        == 0
    )
    created = json.loads(capsys.readouterr().out)
    assert created["command"] == "replay.create"
    assert created["item"]["job_id"] == str(client.job_id)

    assert app_module.main(["replay", "list", "--size", "7"]) == 0
    assert json.loads(capsys.readouterr().out)["command"] == "replay.list"

    assert app_module.main(["replay", "get", str(client.replay_id)]) == 0
    assert json.loads(capsys.readouterr().out)["item"]["status"] == "pending"


def test_public_replay_create_forwards_baseline_evaluation_mode(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """The public create command parses and forwards --baseline-evaluation-mode."""
    client = argv_client

    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--baseline-evaluation-mode",
                "force",
                "--output",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    [request] = client.create_calls
    assert request.baseline_evaluation_mode is BaselineEvaluationMode.FORCE


def test_public_invalid_create_is_structured_and_does_not_mutate(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Malformed inline JSON fails locally before replay creation."""
    client = argv_client

    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--tool-policy",
                "{",
            ]
        )
        == 2
    )
    error = json.loads(capsys.readouterr().err)
    assert error["command"] == "replay.create"
    assert error["error"]["kind"] == "invalid_arguments"
    assert client.create_calls == []


async def test_replay_creation_succeeds_when_diagnostics_are_unavailable() -> None:
    """A failed advisory read must not repeat or invalidate replay submission."""
    import httpx

    class UnavailableDiagnostics(EmptyTaskDiagnostics):
        async def diagnostics(self, **kwargs):
            raise httpx.ConnectError("offline")

    client = StubReplayClient()
    client.tasks = UnavailableDiagnostics()
    result = await replays.create_replay(
        client,
        client.baseline_id,
        evaluators=["quality@3"],
        evaluator_params=None,
        agent=None,
        override=None,
        tool_policy=None,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
    )
    assert result.event == "created"
    assert len(client.create_calls) == 1
    assert "unavailable" in result.warnings[0]


def test_public_create_hints_agent_flag_when_baseline_has_no_agent_version(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Replaying a session without an agent version suggests --agent NAME@VERSION."""
    client = argv_client
    client.create_error = APIError(
        422,
        f"Session {client.baseline_id} carries no agent version, "
        "agent_version_id must be given",
    )

    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--output",
                "json",
            ]
        )
        == 2
    )
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["kind"] == "invalid_arguments"
    assert error["details"] == {"status_code": 422}
    assert "--agent NAME@VERSION" in error["hint"]


def test_public_create_keeps_unrelated_validation_error_without_agent_hint(
    argv_client: StubReplayClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Other 422 errors do not receive the missing-agent-version hint."""
    client = argv_client
    client.create_error = APIError(422, "Agent version has no run spec")

    assert (
        app_module.main(
            [
                "replay",
                "create",
                str(client.baseline_id),
                "--evaluator",
                "quality@3",
                "--output",
                "json",
            ]
        )
        == 2
    )
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["kind"] == "invalid_arguments"
    assert "hint" not in error
