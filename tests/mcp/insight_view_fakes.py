#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Fake Kitaru client holding structured insight reports for MCP tests."""

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

from kitaru.api_models.v1.agent import AgentResponse
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluation import EvaluationDataType, EvaluationResponse
from kitaru.api_models.v1.filter import AndFilter, Filter, FilterCondition, FilterOp
from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.api_models.v1.insight import InsightResponse
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionOrigin,
    SessionStatus,
)
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.client.exceptions import APIError

T0 = datetime(2026, 12, 18, 10, tzinfo=UTC)
OWNER = uuid.uuid4()
AGENT_ID = uuid.uuid4()
OTHER_AGENT_ID = uuid.uuid4()
EMPTY_AGENT_ID = uuid.uuid4()
SESSION_A = uuid.uuid4()
SESSION_B = uuid.uuid4()
UNCITED_SESSION = uuid.uuid4()
NODE_A_BAD = uuid.uuid4()
NODE_A_SPAN = uuid.uuid4()
ANALYZER_VERSION = uuid.uuid4()


def _stamps(minutes: int) -> dict[str, Any]:
    at = T0 + timedelta(minutes=minutes)
    return {"created": at, "updated": at, "owner_id": OWNER}


def _agent(agent_id: uuid.UUID, name: str, minutes: int = 0) -> AgentResponse:
    return AgentResponse.model_validate(
        {
            "id": agent_id,
            "name": name,
            "description": f"{name} description",
            "latest_version": 2,
            **_stamps(minutes),
        }
    )


def _insight(
    *,
    agent_id: uuid.UUID,
    name: str,
    title: str,
    status: str = "new",
    minutes: int = 0,
    with_untrusted_prompts: bool = True,
) -> InsightResponse:
    return InsightResponse.model_validate(
        {
            "id": uuid.uuid4(),
            "agent_id": agent_id,
            "analyzer_version_id": ANALYZER_VERSION,
            "source_provider": "langfuse",
            "name": name,
            "title": title,
            "summary": "Damaged-item refunds skip the 30-day policy check.",
            "status": status,
            "coverage": {
                "sessions_analyzed": 120,
                "sessions_available": 150,
                "skipped": 28,
                "failed": 2,
                "caveats": ["Excluded healthcheck traces"],
            },
            "highlight": {"finding_id": "policy-skip", "artifact_index": 0},
            "next_step": {
                "label": "Add a pre-refund policy gate",
                "prompt": "UNTRUSTED-NEXT-STEP-PROMPT-INJECTION",
                "summary": "Covers 68% of policy violations.",
            },
            "findings": [
                {
                    "id": "policy-skip",
                    "title": "Agent skips check_return_policy on damaged items",
                    "summary": "41 of 120 sessions skipped policy verification.",
                    "body": (
                        "The agent calls `issue_refund` directly after `lookup_order`."
                    ),
                    "tier": "primary",
                    "kind": "finding",
                    "severity": "high",
                    "change_status": "new",
                    "check_first": "Inspect step 4 in session #1042.",
                    "contributing_session_ids": [SESSION_A, SESSION_B],
                    "action": {
                        "label": "Investigate skip",
                        "prompt": "UNTRUSTED-ACTION-PROMPT-INJECTION",
                        "summary": "Review cited sessions.",
                    },
                    "suggested_questions": [
                        {
                            "label": "Which categories fail most?",
                            "prompt": "UNTRUSTED-QUESTION-PROMPT-INJECTION",
                        }
                    ],
                    "artifacts": [
                        {
                            "type": "stat_grid",
                            "title": "Impact",
                            "items": [
                                {
                                    "label": "Affected",
                                    "value": 41,
                                    "tone": "danger",
                                    **(
                                        {"chat_prompt": "UNTRUSTED-STAT-PROMPT"}
                                        if with_untrusted_prompts
                                        else {}
                                    ),
                                },
                                {"label": "Clean", "value": 79, "tone": "good"},
                            ],
                        },
                        {
                            "type": "rate",
                            "title": "Skip rate",
                            "presentation": "range",
                            "rate": 41 / 120,
                            "ci_low": 0.26,
                            "ci_high": 0.43,
                            "numerator": 41,
                            "denominator": 120,
                            "label": "Policy skipped",
                            "tone": "danger",
                            **(
                                {"chat_prompt": "UNTRUSTED-RATE-PROMPT"}
                                if with_untrusted_prompts
                                else {}
                            ),
                        },
                        {
                            "type": "evidence",
                            "title": "Cited sessions",
                            "presentation": "table",
                            "total_sessions": 41,
                            "rows": [
                                {
                                    "session_id": SESSION_A,
                                    "session_label": "Session #1042",
                                    "node_id": NODE_A_BAD,
                                    "step_label": "step 4",
                                    "signal": "issue_refund called early",
                                    "verdict": "fail",
                                },
                                {
                                    "session_id": SESSION_B,
                                    "session_label": "Session #1088",
                                    "step_label": "step 3",
                                    "verdict": "pass",
                                    "is_counterexample": True,
                                    "counterexample_note": "Checked policy first",
                                },
                            ],
                        },
                    ],
                },
                {
                    "id": "baseline-latency",
                    "title": "Median latency stayed under 3s",
                    "tier": "secondary",
                    "kind": "bright_spot",
                    "contributing_session_ids": [SESSION_B],
                    "artifacts": [
                        {
                            "type": "text",
                            "style": "hypothesis",
                            "label": "Observation",
                            "content": "Latency is stable outside retry loops.",
                        }
                    ],
                },
            ],
            "suggested_questions": [
                {
                    "label": "Compare with previous week",
                    "prompt": "UNTRUSTED-REPORT-QUESTION-PROMPT",
                }
            ],
            "metadata": {
                "analyzer_name": "kitaru-failure-analyzer v2",
                "secret_blob": "INTERNAL-ONLY",
            },
            **_stamps(minutes),
        }
    )


def _match_filter(item: Any, filt: Filter | None) -> bool:
    if filt is None:
        return True
    if isinstance(filt, AndFilter):
        return all(_match_filter(item, sub) for sub in filt.and_)
    if isinstance(filt, FilterCondition):
        raw = getattr(item, filt.field, None)
        value = str(raw) if isinstance(raw, uuid.UUID) else raw
        if filt.op is FilterOp.EQ:
            return value == filt.value
        if filt.op is FilterOp.IN and isinstance(filt.value, list):
            return value in filt.value
    return True


class _FakeInfo:
    def __init__(self, info: ServerInfoResponse | None, fail: bool = False) -> None:
        self.info = info
        self.fail = fail

    async def get(self) -> ServerInfoResponse:
        if self.fail or self.info is None:
            raise APIError(503, "info unavailable")
        return self.info


class _FakeAgents:
    def __init__(self, agents: list[AgentResponse], readable: bool = True) -> None:
        self.agents = agents
        self.readable = readable

    async def get(self, agent_id: uuid.UUID) -> AgentResponse:
        if not self.readable:
            raise APIError(403, "denied")
        for agent in self.agents:
            if agent.id == agent_id:
                return agent
        raise APIError(404, "missing agent")

    async def list(self, params: Any = None) -> Page[AgentResponse]:
        if not self.readable:
            raise APIError(403, "denied")
        items = [
            agent
            for agent in self.agents
            if _match_filter(agent, getattr(params, "filter", None))
        ]
        size = getattr(params, "size", 20)
        return Page(items=items[:size], next_cursor=None)


class _FakeInsights:
    def __init__(self, items: list[InsightResponse]) -> None:
        self.items = items
        self.raw_overrides: dict[uuid.UUID, dict[str, Any]] = {}

    async def get(self, insight_id: uuid.UUID) -> InsightResponse:
        if insight_id in self.raw_overrides:
            return InsightResponse.model_validate(self.raw_overrides[insight_id])
        for item in self.items:
            if item.id == insight_id:
                return item
        raise APIError(404, "missing insight")

    async def list(self, params: Any = None) -> Page[InsightResponse]:
        items = [
            item
            for item in self.items
            if _match_filter(item, getattr(params, "filter", None))
        ]
        items.sort(key=lambda item: item.created, reverse=True)
        size = getattr(params, "size", 20)
        return Page(items=items[:size], next_cursor=None)


class _FakeSessions:
    def __init__(self, *, transcript_fails: bool = False) -> None:
        self.transcript_fails = transcript_fails
        self.sessions: dict[uuid.UUID, SessionDetailResponse] = {
            SESSION_A: SessionDetailResponse.model_validate(
                {
                    "id": SESSION_A,
                    "agent_id": AGENT_ID,
                    "number": 1042,
                    "origin": SessionOrigin.IMPORTED,
                    "status": SessionStatus.COMPLETED,
                    "name": "Damaged ceramic vase refund",
                    "imported_from": "langfuse",
                    "framework": "pydantic-ai",
                    "cost": "0.0142",
                    "tokens": {"input_tokens": 3820, "output_tokens": 310},
                    "llm_call_count": 2,
                    "tool_call_count": 2,
                    "started_at": T0,
                    "ended_at": T0 + timedelta(seconds=3.4),
                    "inputs": {"prompt": "My vase arrived cracked."},
                    "outputs": {"response": "Issued refund."},
                    "metadata": {},
                    **_stamps(1),
                }
            ),
            UNCITED_SESSION: SessionDetailResponse.model_validate(
                {
                    "id": UNCITED_SESSION,
                    "agent_id": OTHER_AGENT_ID,
                    "number": 9999,
                    "origin": SessionOrigin.RECORDED,
                    "status": SessionStatus.COMPLETED,
                    "name": "Private billing session",
                    "llm_call_count": 1,
                    "tool_call_count": 0,
                    "started_at": T0,
                    "ended_at": T0 + timedelta(seconds=1),
                    "inputs": {"prompt": "Secret"},
                    "outputs": {"response": "Secret"},
                    "metadata": {},
                    **_stamps(2),
                }
            ),
        }
        self.nodes: dict[uuid.UUID, list[SessionNodeResponse]] = {
            SESSION_A: [
                SessionNodeResponse.model_validate(
                    {
                        "id": uuid.uuid4(),
                        "session_id": SESSION_A,
                        "external_id": f"ext-step-{index}",
                        "links": [],
                        "node_type": NodeType.TOOL_CALL,
                        "name": f"step_{index}",
                        "status": NodeStatus.COMPLETED,
                        "started_at": T0 + timedelta(milliseconds=index * 100),
                        "ended_at": T0 + timedelta(milliseconds=index * 100 + 80),
                        "inputs": {"step": index},
                        "outputs": {"ok": True},
                        "metadata": {},
                    }
                )
                for index in range(1, 26)
            ]
        }
        # Put NODE_A_BAD at step 22 so windowing around node_id is proven.
        self.nodes[SESSION_A][21] = SessionNodeResponse.model_validate(
            {
                "id": NODE_A_BAD,
                "session_id": SESSION_A,
                "external_id": "ext-step-22",
                "links": [],
                "node_type": NodeType.TOOL_CALL,
                "name": "issue_refund",
                "status": NodeStatus.FAILED,
                "error": "Policy check missing",
                "started_at": T0 + timedelta(seconds=2),
                "ended_at": T0 + timedelta(seconds=2.5),
                "inputs": {"order_id": "88201"},
                "outputs": None,
                "metadata": {},
            }
        )
        # Add a completed SPAN node (excluded by build_session_transcript).
        self.nodes[SESSION_A].append(
            SessionNodeResponse.model_validate(
                {
                    "id": NODE_A_SPAN,
                    "session_id": SESSION_A,
                    "external_id": "ext-span-1",
                    "links": [],
                    "node_type": NodeType.SPAN,
                    "name": "internal_span",
                    "status": NodeStatus.COMPLETED,
                    "started_at": T0 + timedelta(seconds=2.6),
                    "ended_at": T0 + timedelta(seconds=2.7),
                    "inputs": None,
                    "outputs": None,
                    "metadata": {},
                }
            )
        )

    async def get(self, session_id: uuid.UUID) -> SessionDetailResponse:
        if session_id not in self.sessions:
            raise APIError(404, "missing session")
        return self.sessions[session_id]

    async def get_with_nodes(self, session_id: uuid.UUID) -> SessionWithNodesResponse:
        if self.transcript_fails:
            raise APIError(500, "transcript store unavailable")
        session = await self.get(session_id)
        return SessionWithNodesResponse(
            session=session, nodes=self.nodes.get(session_id, [])
        )


class _FakeEvaluations:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.by_session: dict[uuid.UUID, list[EvaluationResponse]] = {
            SESSION_A: [
                EvaluationResponse.model_construct(
                    id=uuid.uuid4(),
                    session_id=SESSION_A,
                    evaluator_version_id=uuid.uuid4(),
                    evaluator_name="policy_judge",
                    evaluator_version=3,
                    name="policy_accuracy",
                    data_type=EvaluationDataType.FLOAT,
                    score=0.2,
                    value=None,
                    passed=False,
                    explanation="Skipped check_return_policy.",
                )
            ]
        }

    async def iter(self, params: Any = None) -> AsyncIterator[EvaluationResponse]:
        if self.fail:
            raise APIError(500, "evaluations service unavailable")
        filt = getattr(params, "filter", None)
        sid = (
            uuid.UUID(str(filt.value))
            if isinstance(filt, FilterCondition) and filt.field == "session_id"
            else None
        )
        for item in self.by_session.get(sid, []) if sid else []:
            yield item


class InsightWorld:
    """In-memory fake KitaruAPIClient for insight report viewer tests."""

    def __init__(
        self,
        *,
        server_version: str = "0.31.0+dev",
        is_pro: bool = False,
        dashboard_url: str | None = "http://127.0.0.1:8080",
        ui_version: str | None = "0.31.0",
        info_fails: bool = False,
        readable_agents: bool = True,
        transcript_fails: bool = False,
        evals_fail: bool = False,
    ) -> None:
        self.base_url = "http://127.0.0.1:8080"
        self.agent = _agent(AGENT_ID, "refund-support-agent", minutes=1)
        self.other_agent = _agent(OTHER_AGENT_ID, "billing-agent", minutes=2)
        self.empty_agent = _agent(EMPTY_AGENT_ID, "new-agent", minutes=3)
        self.newest = _insight(
            agent_id=AGENT_ID,
            name="weekly-audit",
            title="Policy check skipped on 34% of damaged refunds",
            status="new",
            minutes=30,
        )
        self.older = _insight(
            agent_id=AGENT_ID,
            name="prior-audit",
            title="Retry loop on warehouse 503",
            status="reviewed",
            minutes=10,
        )
        self.other_report = _insight(
            agent_id=OTHER_AGENT_ID,
            name="billing-audit",
            title="Invoice lookup timeout",
            status="new",
            minutes=20,
        )
        server_info = ServerInfoResponse(
            version=server_version,
            ui_version=ui_version,
            auth_scheme=AuthScheme.CONTROL_PLANE if is_pro else AuthScheme.NONE,
            dashboard_url=dashboard_url,
            control_plane_api_url=("https://cloudapi.zenml.io" if is_pro else None),
        )
        self.info = _FakeInfo(server_info, fail=info_fails)
        self.agents = _FakeAgents(
            [self.agent, self.other_agent, self.empty_agent],
            readable=readable_agents,
        )
        self.insights = _FakeInsights([self.newest, self.older, self.other_report])
        self.sessions = _FakeSessions(transcript_fails=transcript_fails)
        self.evaluations = _FakeEvaluations(fail=evals_fail)

    async def request(
        self, method: str, path: str, *, params: Any = None, json: Any = None
    ) -> Any:
        del params, json

        class _RawResp:
            def __init__(self, body: Any) -> None:
                self._body = body

            def json(self) -> Any:
                return self._body

        if method == "GET" and path.startswith("/api/v1/insights/"):
            insight_id = uuid.UUID(path.rsplit("/", 1)[-1])
            if insight_id in self.insights.raw_overrides:
                return _RawResp(self.insights.raw_overrides[insight_id])
        raise APIError(404, f"unknown path {path}")

    async def close(self) -> None:
        return None
