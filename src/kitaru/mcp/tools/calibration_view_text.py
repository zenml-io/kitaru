#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Plain-language calibration summaries and needs descriptions."""

from collections.abc import Sequence

from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationGap,
    CalibrationQuality,
    CalibrationState,
    ExpectationSplit,
)
from kitaru.api_models.v1.ui import ResultCalibrationStatusResponse
from kitaru.mcp.models.calibration_view import (
    CalibrationResultNeeds,
    CalibrationViewOpened,
)

MIN_CALIBRATION_LABELS = 20


def describe_result_needs(
    result: ResultCalibrationStatusResponse, *, include_quality: bool = True
) -> str:
    """Return one plain-language sentence describing what a result still needs.

    Uses Zuri's calibration terminology: an evaluator runs on sessions rather
    than scoring them. When `include_quality` is False, Test-derived quality
    advice ("a better version") is omitted so model-visible outputs never leak
    held-out Test agreement bands.
    """
    if result.state is CalibrationState.NOT_APPLICABLE:
        return "Nothing, it measures the session"
    needs = [
        item[0].lower() + item[1:] if item else item
        for item in _get_labeling_needs(result)
    ]
    if result.state is CalibrationState.NOT_RUN:
        needs.append("a run on the labeled sessions")
    elif result.unscored:
        noun = "session" if result.unscored == 1 else "sessions"
        needs.append(f"run on {result.unscored} {noun}")
    if include_quality and result.quality in (
        CalibrationQuality.POOR,
        CalibrationQuality.WEAK,
    ):
        needs.append("a better version")
    if not needs:
        return "Nothing"
    sentence = ", ".join(needs)
    return sentence[0].upper() + sentence[1:]


def _get_labeling_needs(result: ResultCalibrationStatusResponse) -> list[str]:
    if result.state is CalibrationState.NOT_APPLICABLE:
        return []
    needs: list[str] = []
    if result.proposed:
        noun = "proposal" if result.proposed == 1 else "proposals"
        needs.append(f"Review {result.proposed} {noun}")
    if result.labeled < MIN_CALIBRATION_LABELS:
        remaining = MIN_CALIBRATION_LABELS - result.labeled
        needs.append(f"{remaining} more labels")
    if CalibrationGap.NO_HELD_OUT in result.gaps:
        needs.append("Labels in Validation or Test")
    if CalibrationGap.ONE_OUTCOME in result.gaps:
        needs.append("Both passes and fails")
    if CalibrationGap.INCOMPARABLE in result.gaps:
        needs.append("Held-out labels the evaluator returned this result for")
    return needs


def build_result_needs_list(
    results: Sequence[ResultCalibrationStatusResponse],
) -> list[CalibrationResultNeeds]:
    """Convert status rows into compact model-safe needs summaries.

    Omits quality advice whenever held-out agreement came from the Test set so
    the model cannot infer whether a version crossed the good/weak threshold.
    """
    return [
        CalibrationResultNeeds(
            name=item.name,
            state=item.state.value,
            labeled=item.labeled,
            proposed=item.proposed,
            unscored=item.unscored,
            gaps=[gap.value for gap in item.gaps],
            needs=describe_result_needs(
                item,
                include_quality=item.held_out_split is not ExpectationSplit.TEST,
            ),
        )
        for item in results
    ]


def describe_calibration_view(opened: CalibrationViewOpened) -> str:
    """Summarize the calibration workbench in plain text for non-Apps hosts."""
    context = opened.context
    if not opened.supported:
        return (
            opened.unsupported_reason
            or "Evaluator calibration requires Kitaru server 0.32.0 or newer."
        )

    name = opened.evaluator_name or "Evaluator"
    version_label = (
        f"v{opened.selected_version}"
        if opened.selected_version is not None
        else "no version yet"
    )
    lines = [
        f"Evaluator calibration workbench for {name} ({opened.evaluator_id}), "
        f"inspecting {version_label}."
    ]
    if opened.current_version:
        lines.append(
            f"Current version: v{opened.current_version} "
            f"(latest version: v{opened.latest_version})."
        )
    if opened.state:
        lines.append(f"Calibration state: {opened.state.replace('_', ' ')}.")
    if opened.proposed_count:
        noun = "proposal" if opened.proposed_count == 1 else "proposals"
        lines.append(f"{opened.proposed_count} agent {noun} waiting for human review.")
    if opened.results:
        lines.append("What calibration needs:")
        for item in opened.results:
            lines.append(
                f"  - {item.name}: {item.needs} "
                f"({item.labeled} confirmed, {item.proposed} proposed, "
                f"{item.unscored} not yet run)"
            )
    if context.can_write:
        lines.append(
            "Human confirmation, label editing, and version decisions happen in "
            "the interactive calibration workbench."
        )
    elif context.hosted:
        lines.append(
            "Viewing only: this hosted workspace connection is read-only. "
            "Use a workspace session with write access to confirm proposals, "
            "edit labels, or accept versions."
        )
    else:
        lines.append(
            "Viewing only: the Kitaru MCP server is running in read-only mode. "
            "Start it with --mode standard to confirm proposals, edit labels, "
            "or accept versions."
        )
    lines.append(
        "Held-out Test-set agreement and labels are displayed directly to the "
        "reviewer inside the interactive workbench and withheld from model text."
    )
    return "\n".join(lines)
