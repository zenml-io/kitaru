#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Fake Kitaru client for evaluator calibration workbench MCP tests."""

import builtins
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from kitaru.api_models.v1.agent import AgentResponse
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunPreflightResponse,
    CalibrationAutoRunResponse,
    CalibrationAutoRunStepResponse,
)
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseResponse,
    EvaluatorVersionChangesResponse,
)
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.evaluator import EvaluatorResponse, EvaluatorVersionResponse
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunResponse,
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationRunResponse,
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationStatus,
)
from kitaru.api_models.v1.info import AuthScheme, ServerInfoResponse
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.client.exceptions import APIError
from kitaru.server.adapters.rest.mapping.filtering import filter_to_expression
from kitaru.server.application.models.agent import AgentFilter
from kitaru.server.application.models.evaluation import EvaluationFilter
from kitaru.server.application.models.plugin import EvaluatorFilter
from kitaru.server.domain.plugin import PluginKind

T0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
OWNER_ID = uuid.UUID("10000000-0000-0000-0000-000000000001")
AGENT_ID = uuid.UUID("20000000-0000-0000-0000-000000000001")
EVALUATOR_ID = uuid.UUID("30000000-0000-0000-0000-000000000001")
BLOB_V1_ID = uuid.UUID("40000000-0000-0000-0000-000000000001")
BLOB_V2_ID = uuid.UUID("40000000-0000-0000-0000-000000000002")
SESSION_TRAIN_ID = uuid.UUID("50000000-0000-0000-0000-000000000001")
SESSION_TEST_ID = uuid.UUID("50000000-0000-0000-0000-000000000002")
EXP_VISIBLE_ID = uuid.UUID("60000000-0000-0000-0000-000000000001")
EXP_HIDDEN_ID = uuid.UUID("60000000-0000-0000-0000-000000000002")
EXP_CONFIRMED_ID = uuid.UUID("60000000-0000-0000-0000-000000000003")
ROOT_CAUSE_ID = uuid.UUID("70000000-0000-0000-0000-000000000001")
AUTO_RUN_ID = uuid.UUID("80000000-0000-0000-0000-000000000001")
RUN_ID = uuid.UUID("90000000-0000-0000-0000-000000000001")


class _FakeHTTPResponse:
    def __init__(self, payload: Any) -> None:
        self._payload = payload

    def json(self) -> Any:
        return self._payload


def _summary_payload(matches: int = 18, compared: int = 20) -> dict[str, Any]:
    return {
        "labeled": compared,
        "proposed": 0,
        "scored": compared,
        "compared": compared,
        "incomparable": 0,
        "matches": matches,
        "agreement": matches / compared if compared else None,
        "agreement_low": 0.70,
        "agreement_high": 0.97,
        "coverage": 1.0,
        "true_pass": 9,
        "false_pass": 1,
        "true_fail": 9,
        "false_fail": 1,
        "pass_recall": 0.9,
        "failure_recall": 0.9,
        "pass_precision": 0.9,
        "failure_precision": 0.9,
        "pass_f1": 0.9,
        "failure_f1": 0.9,
        "verdict_balanced_accuracy": 0.9,
        "verdict_macro_f1": 0.9,
        "verdict_kappa": 0.8,
        "verdict_mcc": 0.8,
        "score_compared": 0,
        "score_within_tolerance": 0,
        "score_exact": 0,
        "label_counts": [],
        "label_metrics": [],
    }


@dataclass
class FakeCalibrationClient:
    """In-memory fake Kitaru API client covering calibration endpoints."""

    server_version: str = "0.32.0"
    auth_scheme: AuthScheme = AuthScheme.LOCAL
    dashboard_url: str | None = "https://kitaru.example.com"
    control_plane_api_url: str | None = None
    per_version_status_404: bool = False
    accept_conflict_detail: str | None = None
    status_quality: str = "good"
    status_unscored: int = 3
    status_proposed: int = 2
    base_url: str = "https://api.kitaru.example.com"
    calls: list[tuple[str, Any]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.evaluator = EvaluatorResponse.model_validate(
            {
                "id": EVALUATOR_ID,
                "owner_id": OWNER_ID,
                "name": "refund_policy_judge",
                "description": "Checks refund window and restocking waiver.",
                "provider": None,
                "logo_url": None,
                "metadata": {},
                "connection_schema": None,
                "latest_version": 2,
                "current_version": 1,
                "agent_id": AGENT_ID,
                "created": T0,
                "updated": T0,
            }
        )
        spec = {
            "results": [
                {
                    "name": "policy_accuracy",
                    "types": ["bool"],
                    "verdict": "always",
                    "method": "model",
                    "description": "Whether the refund policy was followed.",
                }
            ]
        }
        self.versions = [
            EvaluatorVersionResponse.model_validate(
                {
                    "id": uuid.uuid4(),
                    "evaluator_id": EVALUATOR_ID,
                    "version": 1,
                    "display_version": None,
                    "description": "Initial version.",
                    "source": {
                        "type": "script",
                        "entrypoint": "evals/refund_judge.py:evaluate",
                        "blob_id": BLOB_V1_ID,
                    },
                    "spec": spec,
                    "spec_origin": "declared",
                    "method": "model_judge",
                    "calibrated_from": None,
                    "state": "accepted",
                    "created": T0,
                    "updated": T0,
                }
            ),
            EvaluatorVersionResponse.model_validate(
                {
                    "id": uuid.uuid4(),
                    "evaluator_id": EVALUATOR_ID,
                    "version": 2,
                    "display_version": None,
                    "description": "Waive restocking fee for damaged items.",
                    "source": {
                        "type": "script",
                        "entrypoint": "evals/refund_judge.py:evaluate",
                        "blob_id": BLOB_V2_ID,
                    },
                    "spec": spec,
                    "spec_origin": "declared",
                    "method": "model_judge",
                    "calibrated_from": 1,
                    "state": "tested",
                    "created": T0,
                    "updated": T0,
                }
            ),
        ]
        self.expectations: list[EvaluatorExpectationResponse] = [
            EvaluatorExpectationResponse.model_validate(
                {
                    "id": EXP_VISIBLE_ID,
                    "owner_id": OWNER_ID,
                    "evaluator_id": EVALUATOR_ID,
                    "session_id": SESSION_TRAIN_ID,
                    "name": "policy_accuracy",
                    "passed": False,
                    "status": "proposed",
                    "source": "agent",
                    "split": "train",
                    "proposal_hidden": False,
                    "note": "Agent forgot waiver.",
                    "created": T0,
                    "updated": T0,
                }
            ),
            EvaluatorExpectationResponse.model_validate(
                {
                    "id": EXP_HIDDEN_ID,
                    "owner_id": OWNER_ID,
                    "evaluator_id": EVALUATOR_ID,
                    "session_id": SESSION_TEST_ID,
                    "name": "policy_accuracy",
                    "passed": None,
                    "status": "proposed",
                    "source": "agent",
                    "split": "test",
                    "proposal_hidden": True,
                    "note": None,
                    "created": T0,
                    "updated": T0,
                }
            ),
            EvaluatorExpectationResponse.model_validate(
                {
                    "id": EXP_CONFIRMED_ID,
                    "owner_id": OWNER_ID,
                    "evaluator_id": EVALUATOR_ID,
                    "session_id": SESSION_TRAIN_ID,
                    "name": "tone_check",
                    "passed": True,
                    "status": "confirmed",
                    "source": "human",
                    "split": "train",
                    "proposal_hidden": False,
                    "note": "Courteous reply.",
                    "created": T0,
                    "updated": T0,
                }
            ),
        ]
        self.blobs_data: dict[uuid.UUID, bytes] = {
            BLOB_V1_ID: b"PROMPT = 'Check 30-day window.'\n",
            BLOB_V2_ID: (
                b"PROMPT = 'Check 30-day window and damaged-item fee waiver.'\n"
            ),
        }
        self.info = _FakeInfoResource(self)
        self.evaluators = _FakeEvaluatorsResource(self)
        self.root_causes = _FakeRootCausesResource(self)
        self.calibration_auto_runs = _FakeAutoRunsResource(self)
        self.sessions = _FakeSessionsResource(self)
        self.evaluations = _FakeEvaluationsResource(self)
        self.blobs = _FakeBlobsResource(self)
        self.agents = _FakeAgentsResource(self)

    def _status_payload(self, version: int) -> dict[str, Any]:
        return {
            "evaluator_id": str(EVALUATOR_ID),
            "version": version,
            "state": "out_of_date" if self.status_unscored else "calibrated",
            "quality": self.status_quality,
            "labeled_sessions": 22,
            "results": [
                {
                    "name": "policy_accuracy",
                    "state": "out_of_date" if self.status_unscored else "calibrated",
                    "gaps": [],
                    "labeled": 22,
                    "proposed": self.status_proposed,
                    "unscored": self.status_unscored,
                    "held_out_split": "test",
                    "held_out_compared": 20,
                    "failures": 7,
                    "failures_caught": 6,
                    "agreement": {"good": 0.9, "usable": 0.85, "weak": 0.7}[
                        self.status_quality
                    ],
                    "quality": self.status_quality,
                }
            ],
            "pending_version": 2,
            "pending_state": "calibrated",
            "pending_quality": self.status_quality,
            "activity": {
                "scoring": False,
                "writing_version": None,
                "auto_run_id": None,
                "auto_run_status": None,
                "labeling_round_id": None,
            },
        }

    async def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        **_kwargs: Any,
    ) -> _FakeHTTPResponse:
        self.calls.append((f"{method} {path}", params))
        if path == "/api/v1/ui/evaluators/calibration-status":
            return _FakeHTTPResponse(
                [self._status_payload(self.evaluator.current_version)]
            )
        if path.startswith(
            f"/api/v1/ui/evaluators/{EVALUATOR_ID}/versions/"
        ) and path.endswith("/calibration-status"):
            if self.per_version_status_404:
                raise APIError(404, "Not found")
            ver = int(path.split("/versions/")[1].split("/")[0])
            return _FakeHTTPResponse(self._status_payload(ver))
        if path == f"/api/v1/ui/evaluators/{EVALUATOR_ID}/calibration":
            version = int((params or {}).get("version", 2))
            return _FakeHTTPResponse(
                {
                    "version": version,
                    "compared_version": 1 if version == 2 else None,
                    "split": None,
                    "names": ["policy_accuracy"],
                    "splits": [
                        {
                            "split": "train",
                            "summary": _summary_payload(18, 20),
                            "compared_summary": _summary_payload(15, 20),
                            "changes": {
                                "fixed": 3,
                                "regressed": 0,
                                "still_wrong": 2,
                                "still_right": 15,
                                "newly_scored": 0,
                            },
                            "difference": "better",
                            "labels_needed": None,
                            "root_causes": [
                                {
                                    "id": str(ROOT_CAUSE_ID),
                                    "title": "Missed fee waiver",
                                    "disagreements": 1,
                                    "compared_disagreements": 4,
                                    "fixed": 3,
                                    "regressed": 0,
                                }
                            ],
                            "unassigned_disagreements": 0,
                        },
                        {
                            "split": "validation",
                            "summary": _summary_payload(17, 20),
                            "root_causes": [],
                            "unassigned_disagreements": 0,
                        },
                        {
                            "split": "test",
                            "summary": _summary_payload(18, 20),
                            "compared_summary": _summary_payload(14, 20),
                            "changes": {
                                "fixed": 4,
                                "regressed": 0,
                                "still_wrong": 2,
                                "still_right": 14,
                                "newly_scored": 0,
                            },
                            "difference": "inconclusive",
                            "labels_needed": 16,
                            "root_causes": [],
                            "unassigned_disagreements": 0,
                        },
                    ],
                    "versions": [
                        {
                            "version": 1,
                            "splits": [
                                {"split": "test", "summary": _summary_payload(14, 20)}
                            ],
                        },
                        {
                            "version": 2,
                            "splits": [
                                {"split": "test", "summary": _summary_payload(18, 20)}
                            ],
                        },
                    ],
                    "rows": [
                        {
                            "expectation": self.expectations[0].model_dump(mode="json"),
                            "evaluation": None,
                            "agreement": "mismatch",
                            "change": "still_wrong",
                            "root_cause": {
                                "id": str(ROOT_CAUSE_ID),
                                "title": "Missed fee waiver",
                            },
                        }
                    ],
                    "truncated": False,
                }
            )
        if path == f"/api/v1/ui/evaluators/{EVALUATOR_ID}/calibration-sessions":
            return _FakeHTTPResponse(
                {
                    "items": [
                        {
                            "session_id": str(SESSION_TRAIN_ID),
                            "title": "Cracked headphones return",
                            "number": 101,
                            "created": T0.isoformat(),
                            "split": "train",
                            "label_status": "proposed",
                            "verdict": "pass",
                        },
                        {
                            "session_id": str(SESSION_TEST_ID),
                            "title": "Damaged mug (Test)",
                            "number": 102,
                            "created": T0.isoformat(),
                            "split": "test",
                            "label_status": "proposed",
                            "verdict": "fail",
                        },
                    ],
                    "next_cursor": None,
                    "counts": {"total": 2, "labeled": 0, "pass": 1, "fail": 1},
                }
            )
        raise APIError(404, f"Unexpected path: {path}")

    async def close(self) -> None:
        return None


class _FakeInfoResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def get(self) -> ServerInfoResponse:
        return ServerInfoResponse(
            version=self._parent.server_version,
            auth_scheme=self._parent.auth_scheme,
            dashboard_url=self._parent.dashboard_url,
            control_plane_api_url=self._parent.control_plane_api_url,
        )


class _FakeEvaluatorsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def get(self, evaluator_id: uuid.UUID) -> EvaluatorResponse:
        if evaluator_id != EVALUATOR_ID:
            raise APIError(404, "Evaluator not found")
        return self._parent.evaluator

    async def list(self, params: Any = None) -> Page[EvaluatorResponse]:
        if params is not None:
            EvaluatorFilter(
                kind=PluginKind.EVALUATOR,
                expression=filter_to_expression(params.filter)
                if params.filter is not None
                else None,
                cursor=params.cursor,
                size=params.size,
                sort=params.sort or "created:desc",
            )
        return Page(items=[self._parent.evaluator], next_cursor=None)

    async def list_versions(
        self, _evaluator_id: uuid.UUID, _params: Any = None
    ) -> Page[EvaluatorVersionResponse]:
        return Page(items=list(self._parent.versions), next_cursor=None)

    async def get_version(
        self, _evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionResponse:
        for item in self._parent.versions:
            if item.version == version:
                return item
        raise APIError(404, "Version not found")

    async def list_expectations(
        self, _evaluator_id: uuid.UUID, params: Any = None
    ) -> Page[EvaluatorExpectationResponse]:
        items = list(self._parent.expectations)
        if params is not None and params.filter is not None:
            filt = params.filter
            if getattr(filt, "field", None) == "id":
                items = [e for e in items if str(e.id) == str(filt.value)]
            elif getattr(filt, "field", None) == "session_id":
                items = [e for e in items if str(e.session_id) == str(filt.value)]
        return Page(items=items, next_cursor=None)

    async def confirm_expectations(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorExpectationConfirmRequest,
        idempotency_key: str | None = None,
    ) -> builtins.list[EvaluatorExpectationResponse]:
        self._parent.calls.append(
            (
                "confirm_expectations",
                (evaluator_id, request.expectation_ids, idempotency_key),
            )
        )
        confirmed = []
        for item in self._parent.expectations:
            if item.id in request.expectation_ids:
                if item.proposal_hidden:
                    raise APIError(409, "Cannot confirm hidden test proposal")
                confirmed.append(
                    item.model_copy(update={"status": ExpectationStatus.CONFIRMED})
                )
        return confirmed

    async def create_expectation(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorExpectationCreateRequest,
        idempotency_key: str | None = None,
    ) -> EvaluatorExpectationResponse:
        self._parent.calls.append(
            ("create_expectation", (evaluator_id, request, idempotency_key))
        )
        return EvaluatorExpectationResponse.model_validate(
            {
                "id": uuid.uuid4(),
                "owner_id": OWNER_ID,
                "evaluator_id": evaluator_id,
                "session_id": request.session_id,
                "name": request.name,
                "passed": request.passed,
                "value": request.value,
                "score": request.score,
                "tolerance": request.tolerance,
                "note": request.note,
                "status": request.status,
                "source": request.source,
                "split": "train",
                "proposal_hidden": False,
                "created": T0,
                "updated": T0,
            }
        )

    async def update_expectation(
        self,
        evaluator_id: uuid.UUID,
        expectation_id: uuid.UUID,
        request: EvaluatorExpectationUpdateRequest,
    ) -> EvaluatorExpectationResponse:
        self._parent.calls.append(
            ("update_expectation", (evaluator_id, expectation_id, request))
        )
        for item in self._parent.expectations:
            if item.id == expectation_id:
                updates = request.model_dump(exclude_unset=True)
                updates["proposal_hidden"] = False
                return item.model_copy(update=updates)
        raise APIError(404, "Expectation not found")

    async def delete_expectation(
        self, evaluator_id: uuid.UUID, expectation_id: uuid.UUID
    ) -> None:
        self._parent.calls.append(
            ("delete_expectation", (evaluator_id, expectation_id))
        )

    async def accept_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        rollback: bool = False,
        expected_current_version: int | None = None,
    ) -> EvaluatorVersionResponse:
        self._parent.calls.append(
            (
                "accept_version",
                (evaluator_id, version, rollback, expected_current_version),
            )
        )
        if self._parent.accept_conflict_detail:
            raise APIError(409, self._parent.accept_conflict_detail)
        ver = await self.get_version(evaluator_id, version)
        return ver.model_copy(update={"state": PluginVersionState.ACCEPTED})

    async def reject_version(
        self, evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionResponse:
        self._parent.calls.append(("reject_version", (evaluator_id, version)))
        ver = await self.get_version(evaluator_id, version)
        return ver.model_copy(update={"state": PluginVersionState.REJECTED})

    async def discard_version(
        self, evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionResponse:
        self._parent.calls.append(("discard_version", (evaluator_id, version)))
        ver = await self.get_version(evaluator_id, version)
        return ver.model_copy(update={"state": PluginVersionState.DISCARDED})

    async def calibrate_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorCalibrationCreateRequest,
        idempotency_key: str | None = None,
    ) -> EvaluatorCalibrationRunResponse:
        self._parent.calls.append(
            (
                "calibrate_version",
                (evaluator_id, version, request.split, idempotency_key),
            )
        )
        return EvaluatorCalibrationRunResponse(jobs=[], in_flight_jobs=[], run=None)

    async def list_calibration_runs(
        self, _evaluator_id: uuid.UUID, _params: Any = None
    ) -> Page[CalibrationRunResponse]:
        return Page(
            items=[
                CalibrationRunResponse.model_validate(
                    {
                        "id": RUN_ID,
                        "owner_id": OWNER_ID,
                        "evaluator_id": EVALUATOR_ID,
                        "version": 2,
                        "compared_version": 1,
                        "split": "test",
                        "params_hash": "abc",
                        "status": "completed",
                        "job_ids": [],
                        "labels": 20,
                        "created": T0,
                        "updated": T0,
                    }
                )
            ],
            next_cursor=None,
        )


class _FakeRootCausesResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def list(
        self, _evaluator_id: uuid.UUID, _params: Any = None
    ) -> Page[CalibrationRootCauseResponse]:
        return Page(
            items=[
                CalibrationRootCauseResponse.model_validate(
                    {
                        "id": ROOT_CAUSE_ID,
                        "owner_id": OWNER_ID,
                        "evaluator_id": EVALUATOR_ID,
                        "title": "Missed fee waiver",
                        "description": "Charged fee on damaged item.",
                        "source": "agent",
                        "created": T0,
                        "updated": T0,
                    }
                )
            ],
            next_cursor=None,
        )

    async def list_version_changes(
        self, _evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionChangesResponse:
        return EvaluatorVersionChangesResponse.model_validate(
            {
                "evaluator_id": EVALUATOR_ID,
                "version": version,
                "editable": False,
                "changes": [
                    {
                        "root_cause_id": ROOT_CAUSE_ID,
                        "root_cause_title": "Missed fee waiver",
                        "change": "Require fee waiver when damage_claim is true.",
                    }
                ],
            }
        )


class _FakeAutoRunsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    def _run(self, status: str = "running") -> CalibrationAutoRunResponse:
        return CalibrationAutoRunResponse.model_validate(
            {
                "id": AUTO_RUN_ID,
                "owner_id": OWNER_ID,
                "evaluator_id": EVALUATOR_ID,
                "start_version": 1,
                "status": status,
                "max_rounds": 5,
                "rounds_done": 1,
                "best_version": 2,
                "rounds": [
                    {
                        "round": 0,
                        "version": 1,
                        "description": "Initial",
                        "validation_matches": 14,
                        "validation_labels": 20,
                        "train_disagreements": 6,
                        "best": False,
                    },
                    {
                        "round": 1,
                        "version": 2,
                        "description": "Waive damaged fee",
                        "validation_matches": 17,
                        "validation_labels": 20,
                        "train_disagreements": 2,
                        "best": True,
                    },
                ],
                "created": T0,
                "updated": T0,
            }
        )

    async def list(
        self, _evaluator_id: uuid.UUID, _params: Any = None
    ) -> Page[CalibrationAutoRunResponse]:
        return Page(items=[self._run("completed")], next_cursor=None)

    async def preflight(
        self, _evaluator_id: uuid.UUID, version: int | None = None
    ) -> CalibrationAutoRunPreflightResponse:
        return CalibrationAutoRunPreflightResponse.model_validate(
            {
                "evaluator_id": EVALUATOR_ID,
                "version": version or 1,
                "ok": True,
                "checks": [
                    {
                        "check": "validation_labels",
                        "passed": True,
                        "required": 10,
                        "actual": 20,
                        "message": "Has enough validation labels.",
                    }
                ],
                "estimate": {
                    "max_rounds": 5,
                    "scorings_per_round": 40,
                    "test_scorings": 20,
                    "total_scorings": 220,
                },
            }
        )

    async def start(
        self,
        evaluator_id: uuid.UUID,
        request: CalibrationAutoRunCreateRequest,
        idempotency_key: str | None = None,
    ) -> CalibrationAutoRunResponse:
        self._parent.calls.append(
            ("auto_start", (evaluator_id, request.version, idempotency_key))
        )
        return self._run("running")

    async def pause(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunResponse:
        self._parent.calls.append(("auto_pause", (evaluator_id, auto_run_id)))
        return self._run("paused")

    async def finish(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunResponse:
        self._parent.calls.append(("auto_finish", (evaluator_id, auto_run_id)))
        return self._run("stopped")

    async def resume(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunStepResponse:
        self._parent.calls.append(("auto_resume", (evaluator_id, auto_run_id)))
        return CalibrationAutoRunStepResponse.model_validate(
            {
                "action": "continue",
                "reason": "draft_next",
                "round": 2,
                "base_version": 2,
                "auto_run": self._run("running").model_dump(mode="json"),
            }
        )


class _FakeSessionsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def get(self, session_id: uuid.UUID) -> SessionDetailResponse:
        return SessionDetailResponse.model_validate(
            {
                "id": session_id,
                "owner_id": OWNER_ID,
                "agent_id": AGENT_ID,
                "number": 101,
                "origin": "recorded",
                "status": "failed",
                "name": "Cracked headphones return",
                "inputs": {"text": "Can I get a refund without restocking fee?"},
                "outputs": {"refund_approved": True, "fee_waived": False},
                "error": "ToolError: fee_service unavailable",
                "metadata": {},
                "llm_call_count": 1,
                "tool_call_count": 1,
                "created": T0,
                "updated": T0,
            }
        )

    async def list_nodes(
        self, session_id: uuid.UUID, _params: Any = None
    ) -> Page[SessionNodeResponse]:
        return Page(
            items=[
                SessionNodeResponse.model_validate(
                    {
                        "id": uuid.uuid4(),
                        "session_id": session_id,
                        "external_id": "tool-1",
                        "links": [],
                        "node_type": "tool_call",
                        "name": "lookup_order",
                        "tool_name": "lookup_order",
                        "status": "completed",
                        "inputs": {"order_id": "ORD-42"},
                        "outputs": {"damage_claim": True},
                        "attributes": {},
                        "metadata": {},
                        "created": T0,
                        "updated": T0,
                    }
                ),
                SessionNodeResponse.model_validate(
                    {
                        "id": uuid.uuid4(),
                        "session_id": session_id,
                        "external_id": "llm-1",
                        "links": [],
                        "node_type": "llm_call",
                        "name": "reply",
                        "status": "completed",
                        "inputs": {},
                        "outputs": {"text": "Standard 15% restocking fee applies."},
                        "attributes": {},
                        "metadata": {},
                        "created": T0,
                        "updated": T0,
                    }
                ),
            ],
            next_cursor=None,
        )


class _FakeEvaluationsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def list(self, params: Any = None) -> Page[EvaluationResponse]:
        if params is not None:
            EvaluationFilter(
                expression=filter_to_expression(params.filter)
                if params.filter is not None
                else None,
                cursor=params.cursor,
                size=params.size,
                sort=params.sort or "created:desc",
            )
        return Page(items=[], next_cursor=None)


class _FakeBlobsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def download(self, blob_id: uuid.UUID) -> bytes:
        return self._parent.blobs_data[blob_id]


class _FakeAgentsResource:
    def __init__(self, parent: FakeCalibrationClient) -> None:
        self._parent = parent

    async def list(self, params: Any = None) -> Page[AgentResponse]:
        if params is not None:
            AgentFilter(
                expression=filter_to_expression(params.filter)
                if params.filter is not None
                else None,
                cursor=params.cursor,
                size=params.size,
                sort=params.sort or "created:desc",
            )
        return Page(
            items=[
                AgentResponse(
                    id=AGENT_ID,
                    owner_id=OWNER_ID,
                    name="support_agent",
                    description=None,
                    latest_version=1,
                    created=T0,
                    updated=T0,
                )
            ],
            next_cursor=None,
        )
