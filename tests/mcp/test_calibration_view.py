#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Unit tests for the Kitaru Evaluator Calibration Workbench MCP tools."""

from types import SimpleNamespace
from typing import Any, cast

import pytest
from calibration_view_fakes import (
    AUTO_RUN_ID,
    EVALUATOR_ID,
    EXP_CONFIRMED_ID,
    EXP_HIDDEN_ID,
    EXP_VISIBLE_ID,
    SESSION_TRAIN_ID,
    FakeCalibrationClient,
)
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE, EXTENSION_ID
from mcp.server.mcpserver import Context
from mcp.types import ClientCapabilities, TextContent
from mcp_fakes import build_server_context

from kitaru.api_models.v1.info import AuthScheme
from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.mcp.apps import (
    CALIBRATION_VIEW_URI,
    list_views,
    load_calibration_view_html,
)
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.settings import CapabilityMode, MCPSettings
from kitaru.mcp.tools.calibration_transcript import (
    build_session_transcript,
    build_version_diff,
)
from kitaru.mcp.tools.calibration_view import is_calibration_version_supported


def _data(result: Any) -> dict[str, Any]:
    assert result.is_error is False, result
    assert result.structured_content is not None
    assert result.structured_content["ok"] is True
    return cast(dict[str, Any], result.structured_content["data"])


def _error(result: Any) -> dict[str, Any]:
    assert result.is_error is True, result
    assert result.structured_content is not None
    assert result.structured_content["ok"] is False
    return cast(dict[str, Any], result.structured_content["error"])


def _text(result: Any) -> str:
    return cast(TextContent, result.content[0]).text


def _build_apps_context(
    client: FakeCalibrationClient, *, settings: MCPSettings
) -> tuple[MCPServer[MCPServerState], Context[MCPServerState, Any]]:
    server, ctx = build_server_context(client, settings=settings)
    session = cast(SimpleNamespace, ctx.request_context.session)
    session.client_capabilities = ClientCapabilities(
        extensions={EXTENSION_ID: {"mimeTypes": [APP_MIME_TYPE]}}
    )
    return server, ctx


def test_calibration_view_registered_in_list_views_with_fonts_csp() -> None:
    views = {view.uri: view for view in list_views()}

    assert CALIBRATION_VIEW_URI in views
    spec = views[CALIBRATION_VIEW_URI]
    assert spec.csp is not None
    assert spec.csp.resource_domains == ["https://fonts.gstatic.com"]
    html = load_calibration_view_html()
    assert "https://cloud.zenml.io" not in html


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("0.32.0", True),
        ("0.32.0+dev", True),
        ("0.32.1", True),
        ("0.33.0+dev", True),
        ("1.0.0", True),
        ("0.32.0rc1", False),
        ("0.32.0.dev1", False),
        ("0.31.9", False),
        ("0.31.0", False),
        ("0.31.0+dev", False),
        ("0.0.0", False),
        ("not-a-version", False),
        (None, False),
    ],
)
def test_semver_gating_requires_0_32_0(version: str | None, expected: bool) -> None:
    assert is_calibration_version_supported(version) is expected


async def test_calibration_view_gates_older_server_cleanly() -> None:
    client = FakeCalibrationClient(server_version="0.31.0")
    server, ctx = _build_apps_context(
        client, settings=MCPSettings(mode=CapabilityMode.STANDARD)
    )

    result = await server.call_tool("kitaru_calibration_view", {"request": {}}, ctx)
    payload = _data(result)
    text = _text(result)

    assert payload["supported"] is False
    assert "0.32.0" in payload["unsupported_reason"]
    assert payload["context"]["features"]["calibration"] is False
    assert payload["context"]["features"]["calibration_write"] is False
    assert "0.31.0" in text

    data_res = await server.call_tool(
        "kitaru_calibration_data",
        {"request": {"operation": "list_evaluators"}},
        ctx,
    )
    assert _error(data_res)["code"] == "unsupported_server_version"


async def test_calibration_view_withholds_test_scores_and_uses_runs_on_copy() -> None:
    client = FakeCalibrationClient(server_version="0.32.0")
    server, ctx = build_server_context(
        client, settings=MCPSettings(mode=CapabilityMode.READ_ONLY)
    )

    result = await server.call_tool(
        "kitaru_calibration_view",
        {"request": {"evaluator_id": str(EVALUATOR_ID), "version": 2}},
        ctx,
    )
    payload = _data(result)
    text = _text(result)

    assert payload["supported"] is True
    assert payload["evaluator_id"] == str(EVALUATOR_ID)
    assert payload["selected_version"] == 2
    assert payload["context"]["can_write"] is False
    assert payload["context"]["brand_url"] == "https://kitaru.example.com"
    assert "https://cloud.zenml.io" not in str(payload)
    # Needs phrasing says "run on", never "score".
    assert payload["results"][0]["needs"] == "Review 2 proposals, run on 3 sessions"
    assert "score" not in payload["results"][0]["needs"].lower()
    # Held-out test agreement is withheld from the model-visible tool result.
    assert "agreement" not in payload["results"][0]
    assert "--mode standard" in text


async def test_hosted_readonly_copy_and_pro_context_envelope() -> None:
    client = FakeCalibrationClient(
        server_version="0.32.0",
        auth_scheme=AuthScheme.CONTROL_PLANE,
        dashboard_url="https://pro.example.com/ws/alpha",
    )
    server, ctx = build_server_context(
        client,
        settings=MCPSettings(mode=CapabilityMode.READ_ONLY, stateless=True),
    )

    result = await server.call_tool("kitaru_calibration_view", {"request": {}}, ctx)
    payload = _data(result)
    text = _text(result)

    ctx_env = payload["context"]
    assert ctx_env["is_pro"] is True
    assert ctx_env["hosted"] is True
    assert ctx_env["multi_workspace"] is True
    assert ctx_env["can_write"] is False
    assert ctx_env["access_level"] == "read-only"
    assert ctx_env["dashboard_url"] == "https://pro.example.com/ws/alpha"
    assert ctx_env["brand_url"] == "https://pro.example.com/ws/alpha"
    assert "hosted workspace connection is read-only" in text
    assert "--mode standard" not in text


async def test_calibration_data_loads_workbench_sessions_transcript_and_diff() -> None:
    client = FakeCalibrationClient(per_version_status_404=True)
    server, ctx = _build_apps_context(
        client, settings=MCPSettings(mode=CapabilityMode.READ_ONLY)
    )

    listed = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {"request": {"operation": "list_evaluators"}},
            ctx,
        )
    )
    assert listed["evaluators"][0]["name"] == "refund_policy_judge"
    assert listed["evaluators"][0]["status"]["quality"] == "good"

    # Per-version status 404 falls back cleanly to batch status (70416e2f7).
    wb = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {
                "request": {
                    "operation": "workbench",
                    "evaluator_id": str(EVALUATOR_ID),
                    "version": 2,
                }
            },
            ctx,
        )
    )
    assert wb["selected_version"] == 2
    assert wb["status"]["labeled_sessions"] == 22
    assert (
        wb["status"]["results"][0]["needs"] == "Review 2 proposals, run on 3 sessions"
    )
    assert any(s["split"] == "test" for s in wb["calibration"]["splits"])
    assert wb["version_changes"]["changes"][0]["change"].startswith(
        "Require fee waiver"
    )

    sessions = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {
                "request": {
                    "operation": "calibration_sessions",
                    "evaluator_id": str(EVALUATOR_ID),
                }
            },
            ctx,
        )
    )
    assert len(sessions["items"]) == 2
    assert sessions["counts"]["pass"] == 1

    # Real session transcript preserves non-text JSON outputs and session failure.
    detail = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {
                "request": {
                    "operation": "session_detail",
                    "evaluator_id": str(EVALUATOR_ID),
                    "session_id": str(SESSION_TRAIN_ID),
                    "version": 2,
                }
            },
            ctx,
        )
    )
    transcript = detail["transcript"]
    assert transcript["user"] == "Can I get a refund without restocking fee?"
    assert transcript["agent"] == "Standard 15% restocking fee applies."
    assert transcript["output"] == {"refund_approved": "true", "fee_waived": "false"}
    assert transcript["failure"] == "ToolError: fee_service unavailable"
    assert transcript["steps"][0]["name"] == "lookup_order"

    # Code diff computes real unified diff between v1 and v2 script blobs.
    diff = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {
                "request": {
                    "operation": "version_diff",
                    "evaluator_id": str(EVALUATOR_ID),
                    "version": 2,
                }
            },
            ctx,
        )
    )
    assert diff["has_changes"] is True
    assert diff["added"] == 1
    assert diff["removed"] == 1
    assert diff["path"] == "refund_judge.py"
    assert "damaged-item fee waiver" in diff["diff"]


async def test_calibration_write_human_actions_and_safety_boundaries() -> None:
    client = FakeCalibrationClient()
    server, ctx = _build_apps_context(
        client, settings=MCPSettings(mode=CapabilityMode.STANDARD)
    )

    confirmed = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "confirm_expectations",
                    "evaluator_id": str(EVALUATOR_ID),
                    "expectation_ids": [str(EXP_VISIBLE_ID)],
                }
            },
            ctx,
        )
    )
    assert confirmed["expectations"][0]["status"] == "confirmed"

    saved = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "save_expectation",
                    "evaluator_id": str(EVALUATOR_ID),
                    "session_id": str(SESSION_TRAIN_ID),
                    "name": "policy_accuracy",
                    "passed": False,
                    "note": "Checked manually",
                }
            },
            ctx,
        )
    )
    assert saved["expectation"]["source"] == "human"
    assert saved["expectation"]["status"] == "confirmed"

    # Hidden Test proposals cannot be rejected unseen (397508030).
    hidden_del = await server.call_tool(
        "kitaru_calibration_view_write",
        {
            "request": {
                "operation": "delete_expectation",
                "evaluator_id": str(EVALUATOR_ID),
                "expectation_id": str(EXP_HIDDEN_ID),
            }
        },
        ctx,
    )
    assert _error(hidden_del)["code"] == "conflict"

    # Confirmed human labels can be deleted.
    deleted = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "delete_expectation",
                    "evaluator_id": str(EVALUATOR_ID),
                    "expectation_id": str(EXP_CONFIRMED_ID),
                }
            },
            ctx,
        )
    )
    assert deleted["deleted"] is True

    # Accept passes expected_current_version and surfaces real server stale-version 409.
    client.accept_conflict_detail = (
        f"The current version of plugin '{EVALUATOR_ID}' is now 2, not 1."
    )
    stale = await server.call_tool(
        "kitaru_calibration_view_write",
        {
            "request": {
                "operation": "accept_version",
                "evaluator_id": str(EVALUATOR_ID),
                "version": 2,
                "expected_current_version": 1,
            }
        },
        ctx,
    )
    stale_err = _error(stale)
    assert stale_err["code"] == "conflict"
    assert stale_err["details"]["stale_version"] is True

    client.accept_conflict_detail = None
    accepted = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "accept_version",
                    "evaluator_id": str(EVALUATOR_ID),
                    "version": 2,
                    "expected_current_version": 1,
                }
            },
            ctx,
        )
    )
    assert accepted["version"]["state"] == "accepted"

    started = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "start_calibration_run",
                    "evaluator_id": str(EVALUATOR_ID),
                    "version": 2,
                    "split": "train",
                }
            },
            ctx,
        )
    )
    assert started["operation"] == "start_calibration_run"

    paused = _data(
        await server.call_tool(
            "kitaru_calibration_view_write",
            {
                "request": {
                    "operation": "auto_run_action",
                    "evaluator_id": str(EVALUATOR_ID),
                    "action": "pause",
                    "auto_run_id": str(AUTO_RUN_ID),
                }
            },
            ctx,
        )
    )
    assert paused["auto_run"]["status"] == "paused"


async def test_app_only_calibration_tools_refuse_non_apps_sessions() -> None:
    client = FakeCalibrationClient(server_version="0.32.0")
    server, ctx = build_server_context(
        client, settings=MCPSettings(mode=CapabilityMode.STANDARD)
    )
    non_apps_session = SimpleNamespace(client_capabilities=ClientCapabilities())
    cast(Any, ctx.request_context).session = non_apps_session

    data_res = await server.call_tool(
        "kitaru_calibration_data",
        {"request": {"operation": "list_evaluators"}},
        ctx,
    )
    assert _error(data_res)["code"] == "permission_denied"

    write_res = await server.call_tool(
        "kitaru_calibration_view_write",
        {
            "request": {
                "operation": "confirm_expectations",
                "evaluator_id": str(EVALUATOR_ID),
                "expectation_ids": [str(EXP_VISIBLE_ID)],
            }
        },
        ctx,
    )
    assert _error(write_res)["code"] == "permission_denied"

    apps_session = SimpleNamespace(
        client_capabilities=ClientCapabilities(
            extensions={EXTENSION_ID: {"mimeTypes": [APP_MIME_TYPE]}}
        )
    )
    cast(Any, ctx.request_context).session = apps_session
    allowed = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {"request": {"operation": "list_evaluators"}},
            ctx,
        )
    )
    assert allowed["evaluators"][0]["name"] == "refund_policy_judge"


@pytest.mark.parametrize(
    ("quality", "needs_better_version"), [("weak", True), ("usable", False)]
)
async def test_headless_server_and_held_out_test_quality_withheld(
    quality: str, needs_better_version: bool
) -> None:
    client = FakeCalibrationClient(
        server_version="0.32.0",
        dashboard_url=None,
        status_quality=quality,
        status_unscored=0,
        status_proposed=0,
    )
    server, ctx = _build_apps_context(
        client, settings=MCPSettings(mode=CapabilityMode.STANDARD)
    )

    opened = _data(
        await server.call_tool(
            "kitaru_calibration_view",
            {"request": {"evaluator_id": str(EVALUATOR_ID), "version": 2}},
            ctx,
        )
    )
    assert opened["supported"] is True
    assert opened["context"]["server_version"] == "0.32.0"
    assert opened["context"].get("dashboard_url") is None
    # Held-out Test quality must NOT leak through "A better version" in model view.
    assert "better version" not in opened["results"][0]["needs"].lower()

    # The app-only workbench still receives full status needs for human review.
    wb = _data(
        await server.call_tool(
            "kitaru_calibration_data",
            {
                "request": {
                    "operation": "workbench",
                    "evaluator_id": str(EVALUATOR_ID),
                    "version": 2,
                }
            },
            ctx,
        )
    )
    assert wb["status"]["quality"] == quality
    assert (
        "better version" in wb["status"]["results"][0]["needs"].lower()
    ) is needs_better_version


async def test_save_expectation_patch_preserves_explicit_nulls() -> None:
    client = FakeCalibrationClient()
    server, ctx = _build_apps_context(
        client, settings=MCPSettings(mode=CapabilityMode.STANDARD)
    )

    await server.call_tool(
        "kitaru_calibration_view_write",
        {
            "request": {
                "operation": "save_expectation",
                "evaluator_id": str(EVALUATOR_ID),
                "session_id": str(SESSION_TRAIN_ID),
                "name": "policy_accuracy",
                "expectation_id": str(EXP_VISIBLE_ID),
                "passed": True,
                "value": None,
                "score": None,
                "tolerance": None,
                "note": None,
            }
        },
        ctx,
    )
    update_calls = [c for c in client.calls if c[0] == "update_expectation"]
    assert len(update_calls) == 1
    patch_req = update_calls[0][1][2]
    assert patch_req.passed is True
    assert "value" in patch_req.model_fields_set and patch_req.value is None
    assert "score" in patch_req.model_fields_set and patch_req.score is None
    assert "note" in patch_req.model_fields_set and patch_req.note is None


def test_transcript_redacts_nested_secrets_before_flattening() -> None:
    session = SessionDetailResponse.model_validate(
        {
            "id": SESSION_TRAIN_ID,
            "owner_id": "10000000-0000-0000-0000-000000000001",
            "agent_id": "20000000-0000-0000-0000-000000000001",
            "number": 10,
            "origin": "recorded",
            "status": "completed",
            "inputs": {"text": "Hello"},
            "outputs": {"config": {"api_key": "fake-key-value-999"}},
            "metadata": {},
            "llm_call_count": 0,
            "tool_call_count": 1,
            "created": "2026-12-22T10:00:00Z",
            "updated": "2026-12-22T10:00:00Z",
        }
    )
    node = SessionNodeResponse.model_validate(
        {
            "id": "99999999-0000-0000-0000-000000000001",
            "session_id": SESSION_TRAIN_ID,
            "external_id": "tool-1",
            "links": [],
            "node_type": "tool_call",
            "name": "call_api",
            "tool_name": "call_api",
            "status": "completed",
            "inputs": {"api_key": "fake-arg-value-888"},
            "outputs": {"cfg": {"password": "hunter2-secret"}},
            "attributes": {},
            "metadata": {},
            "created": "2026-12-22T10:00:00Z",
            "updated": "2026-12-22T10:00:00Z",
        }
    )
    transcript = build_session_transcript(session, [node])
    dumped = str(transcript)
    assert "fake-key-value-999" not in dumped
    assert "fake-arg-value-888" not in dumped
    assert "hunter2-secret" not in dumped


def test_version_diff_handles_double_plus_lines_and_entrypoint_changes() -> None:
    client = FakeCalibrationClient()
    base_v, target_v = client.versions[0], client.versions[1]

    diff_plus = build_version_diff(
        target_v,
        base_v,
        target_source_text="x = 1\n++(0)\n",
        base_source_text="x = 1\n",
    )
    assert diff_plus["has_changes"] is True
    assert diff_plus["added"] == 1
    assert diff_plus["removed"] == 0

    renamed_target = target_v.model_copy(
        update={
            "source": target_v.source.model_copy(
                update={"entrypoint": "evals/refund_judge.py:always_pass"}
            )
        }
    )
    diff_ep = build_version_diff(
        renamed_target,
        base_v,
        target_source_text="def a(): pass\ndef b(): pass\n",
        base_source_text="def a(): pass\ndef b(): pass\n",
    )
    assert diff_ep["has_changes"] is True
    assert diff_ep["entrypoint_changed"] is True
    assert diff_ep["base_entrypoint"] == "evals/refund_judge.py:evaluate"
    assert diff_ep["target_entrypoint"] == "evals/refund_judge.py:always_pass"
