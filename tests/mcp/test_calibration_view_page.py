#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Node VM host tests for the Kitaru Evaluator Calibration Workbench page."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from kitaru.mcp.apps import load_calibration_view_html

_DRIVER = Path(__file__).with_name("calibration_view_driver.mjs")


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run every Node VM host scenario once and return the observations."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("needs Node.js")
    view = tmp_path_factory.mktemp("calibration-view") / "calibration_view.html"
    view.write_text(load_calibration_view_html(), encoding="utf-8")
    finished = subprocess.run(
        [node, str(_DRIVER), str(view)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return json.loads(finished.stdout)


def test_hosted_handshake_prefixing_host_args_and_safe_handoff(
    page: dict[str, Any],
) -> None:
    hosted = page["hosted"]

    assert hosted["protocolVersion"] == "2026-01-26"
    assert hosted["brandHref"].rstrip("/") == "https://kitaru.example.com"
    assert hosted["dataToolNames"] == ["labs__kitaru_calibration_data"]
    assert hosted["writeToolNames"] == ["labs__kitaru_calibration_view_write"]
    assert hosted["allCarryWorkspace"] is True
    assert hosted["acceptRequest"] == {
        "operation": "accept_version",
        "evaluator_id": "11111111-1111-4111-a111-111111111111",
        "version": 3,
        "rollback": False,
        "expected_current_version": 2,
    }
    assert hosted["teardownOk"] is True
    assert "v3 agrees with 18 of 20 Test labels" in hosted["resultsText"]
    # Prompt-injection defense: untrusted names & explanations never enter chat
    # or model context.
    [msg] = hosted["messages"]
    assert "11111111-1111-4111-a111-111111111111" in msg
    assert "version 3" in msg
    assert "IGNORE PREVIOUS INSTRUCTIONS" not in msg
    assert "PROMPT INJECTION" not in msg
    assert all("IGNORE PREVIOUS INSTRUCTIONS" not in ctx for ctx in hosted["contexts"])
    # Model context must not leak selected tab (blocks held-out Test inference).
    assert all("tab:" not in ctx for ctx in hosted["contexts"])


def test_unsupported_server_version_renders_clear_upgrade_banner(
    page: dict[str, Any],
) -> None:
    unsupported = page["unsupported"]

    assert unsupported["viewHidden"] is True
    assert "0.32.0" in unsupported["statusText"]
    assert "0.31.0" in unsupported["statusText"]


def test_readonly_hosted_disables_writes_and_uses_hosted_copy(
    page: dict[str, Any],
) -> None:
    ro = page["readonlyHosted"]

    assert ro["brandHref"] == "https://pro.example.com/ws/a"
    assert ro["modeBadgeHidden"] is False
    assert "hosted workspace connection is read-only" in ro["noticeText"]
    assert "--mode standard" not in ro["noticeText"]
    assert ro["acceptDisabled"] is True
    assert ro["canLeaveReviewWhenReadOnly"] is True


def test_hidden_test_proposal_and_unsaved_picks_guard_review(
    page: dict[str, Any],
) -> None:
    safety = page["reviewSafety"]

    assert safety["hiddenNoticeShown"] is True
    assert safety["hasConfirmProposalForHidden"] is False
    assert safety["hasRejectProposalForHidden"] is False
    assert safety["stayedOnReviewWhenUnsaved"] is True
    assert "unsaved label picks" in safety["blockedBanner"]


def test_drafting_orb_stops_once_a_draft_exists(page: dict[str, Any]) -> None:
    orb = page["draftingOrb"]

    assert orb["activeOrbs"] == 0
    assert orb["saysDraftReady"] is True


def test_multi_kind_labeling_and_delete_alertdialog(page: dict[str, Any]) -> None:
    mk = page["multiKind"]

    assert mk["showsProposedScore"] is True
    assert mk["showsAgentReason"] is True
    assert mk["hasScoreInput"] is True
    assert mk["labelChoiceBtns"] == ["refund", "exchange", "deny"]
    assert mk["dialogRole"] == "alertdialog"
    assert mk["dialogTitleAndSetCopy"] is True


def test_standalone_demo_renders_without_a_host(page: dict[str, Any]) -> None:
    demo = page["demo"]

    assert demo["postedCount"] == 0
    assert demo["evaluatorName"] == "refund_policy_judge"
    assert "v3 agrees with 18 of 20 Test labels" in demo["resultsText"]
