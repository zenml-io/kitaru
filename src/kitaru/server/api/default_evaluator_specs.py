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
"""Declared specs of the built-in kitaru/* evaluators."""

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.evaluator_spec import (
    EvaluatorResultSpec,
    EvaluatorSpec,
    ResultMethod,
    ResultVerdict,
)
from kitaru.server.domain.names import RESERVED_NAMESPACE

_FLOAT = [EvaluationDataType.FLOAT]
_STR = [EvaluationDataType.STR]


def _count(
    name: str,
    description: str,
    *,
    verdict: ResultVerdict = ResultVerdict.NEVER,
    required: bool = True,
    max_score: float | None = None,
) -> EvaluatorResultSpec:
    """Build the spec of a non-negative numeric result.

    Args:
        name: Result name.
        description: What the result means.
        verdict: Whether the result sets passed.
        required: Whether every run returns the result.
        max_score: Fixed upper bound, None when it depends on the session or
            params.

    Returns:
        Result spec computed by code.
    """
    return EvaluatorResultSpec(
        name=name,
        types=_FLOAT,
        min_score=0.0,
        max_score=max_score,
        verdict=verdict,
        method=ResultMethod.CODE,
        required=required,
        description=description,
    )


def _text(name: str, description: str, *, required: bool = True) -> EvaluatorResultSpec:
    """Build the spec of a structured string result without a verdict.

    Args:
        name: Result name.
        description: What the result means.
        required: Whether every run returns the result.

    Returns:
        Result spec computed by code.
    """
    return EvaluatorResultSpec(
        name=name,
        types=_STR,
        verdict=ResultVerdict.NEVER,
        method=ResultMethod.CODE,
        required=required,
        description=description,
    )


def _budget(name: str, description: str) -> EvaluatorResultSpec:
    """Build the spec of a budget result returned when its ceiling is set.

    The score is the largest observation and may exceed the ceiling, which is
    how the result fails, so no maximum is declared.

    Args:
        name: Result name.
        description: What the result means.

    Returns:
        Result spec computed by code.
    """
    return _count(name, description, verdict=ResultVerdict.SOMETIMES, required=False)


_SOMETIMES = ResultVerdict.SOMETIMES

DEFAULT_EVALUATOR_SPECS: dict[str, EvaluatorSpec] = {
    f"{RESERVED_NAMESPACE}/cost": EvaluatorSpec(
        results=[
            EvaluatorResultSpec(
                name="cost",
                types=[EvaluationDataType.FLOAT, EvaluationDataType.STR],
                labels=["unavailable"],
                min_score=0.0,
                verdict=ResultVerdict.NEVER,
                method=ResultMethod.CODE,
                required=True,
                description=(
                    "Total recorded session cost, or the label unavailable when "
                    "the session has no complete cost record."
                ),
            )
        ]
    ),
    f"{RESERVED_NAMESPACE}/latency": EvaluatorSpec(
        results=[_count("latency_seconds", "Session wall-clock duration in seconds.")]
    ),
    f"{RESERVED_NAMESPACE}/tool-call-patterns": EvaluatorSpec(
        results=[
            _count("tool_call_pattern", "Tool calls that repeat an earlier tool name.")
        ]
    ),
    f"{RESERVED_NAMESPACE}/session-diagnostics": EvaluatorSpec(
        results=[
            _count("terminality", "Whether the session reached a terminal status."),
            _count("node_order", "Nodes recorded out of order."),
            _count("parent_linkage", "Nodes whose parent link is broken."),
            _count("chronology_findings", "Nodes with inconsistent timestamps."),
            _count("payload_coverage", "Nodes that recorded inputs and outputs."),
            _text("recorded_counts", "JSON counts of the recorded node types."),
            _text(
                "duration_seconds",
                "Session duration in seconds as text, or unavailable.",
            ),
            _count("cost_coverage", "Cost-bearing nodes with a recorded cost."),
            _count("token_coverage", "LLM calls with recorded token counts."),
            _count("resource_integrity", "Invalid recorded cost or token values."),
        ]
    ),
    f"{RESERVED_NAMESPACE}/output-contract": EvaluatorSpec(
        results=[
            _count(
                "output_availability",
                "Whether a non-null output can be compared, 1 or 0.",
                max_score=1.0,
            ),
            _count(
                "exact_output",
                "Whether the output equals params.expected, 1 or 0.",
                verdict=_SOMETIMES,
                required=False,
                max_score=1.0,
            ),
            _count(
                "required_paths",
                "JSON Pointers from params.required_paths present in the output.",
                verdict=_SOMETIMES,
                required=False,
            ),
            _count(
                "type_requirements",
                "Output values whose JSON type differs from params.type_requirements.",
                verdict=_SOMETIMES,
                required=False,
            ),
        ]
    ),
    f"{RESERVED_NAMESPACE}/trajectory-signals": EvaluatorSpec(
        results=[
            _count("tool_identity_coverage", "Tool calls with a recorded name."),
            _count("adjacent_identical_calls", "Back-to-back identical tool calls."),
            _count("failed_identical_retries", "Identical retries of a failed call."),
            _count("short_cycles", "Short repeating cycles of tool calls."),
            _text("cycle_detector_bounds", "JSON bounds the cycle detector used."),
        ]
    ),
    f"{RESERVED_NAMESPACE}/tool-health": EvaluatorSpec(
        results=[
            _count("failed_calls", "Tool calls that recorded a failure."),
            _count("null_results", "Tool calls that returned null."),
            _count("empty_results", "Tool calls that returned an empty value."),
            _count(
                "error_status_inconsistencies",
                "Tool calls whose error and status disagree.",
            ),
            _count(
                "adjacent_repeated_failures", "Back-to-back failures of the same tool."
            ),
        ]
    ),
    f"{RESERVED_NAMESPACE}/timing-profile": EvaluatorSpec(
        results=[
            _text(
                "wall_clock_duration_seconds",
                "Session wall-clock duration in seconds as text, or unavailable.",
            ),
            _count("node_duration_coverage", "Nodes with a valid recorded duration."),
            _text("slowest_nodes", "JSON list of the slowest nodes."),
            _count("overlapping_intervals", "Sibling nodes whose intervals overlap."),
            _count("invalid_intervals", "Nodes that end before they start."),
        ]
    ),
    f"{RESERVED_NAMESPACE}/resource-budget": EvaluatorSpec(
        results=[
            _budget(
                "duration_budget", "Session duration against max_duration_seconds."
            ),
            _budget("cost_budget", "Session cost against max_cost."),
            _budget("total_tokens_budget", "Total tokens against max_total_tokens."),
            _budget("node_count_budget", "Recorded nodes against max_nodes."),
            _budget("llm_call_count_budget", "LLM calls against max_llm_calls."),
            _budget("tool_call_count_budget", "Tool calls against max_tool_calls."),
        ]
    ),
    f"{RESERVED_NAMESPACE}/tool-policy": EvaluatorSpec(
        results=[
            _count("tool_name_coverage", "Tool calls with a recorded name."),
            _count(
                "required_tools",
                "Tools from params.required_tools that were never called.",
                verdict=_SOMETIMES,
                required=False,
            ),
            _count(
                "forbidden_tools",
                "Calls to tools in params.forbidden_tools.",
                verdict=_SOMETIMES,
                required=False,
            ),
            _count(
                "per_tool_maximums",
                "Tools called more often than params.max_calls_per_tool allows.",
                verdict=_SOMETIMES,
                required=False,
            ),
            EvaluatorResultSpec(
                name_pattern="numeric_rule.{rule}",
                types=_STR,
                verdict=_SOMETIMES,
                method=ResultMethod.CODE,
                description="JSON outcome of one rule from params.numeric_rules.",
            ),
        ]
    ),
    f"{RESERVED_NAMESPACE}/llm-call-signals": EvaluatorSpec(
        results=[
            _count("failed_calls", "LLM calls that recorded a failure."),
            _count("empty_results", "LLM calls that returned an empty value."),
            _count(
                "adjacent_identical_inputs", "Back-to-back LLM calls with equal input."
            ),
            _count(
                "requested_model_mismatches",
                "LLM calls whose served model differs from the requested one.",
            ),
            _count("metadata_coverage", "LLM calls with model metadata recorded."),
        ]
    ),
    f"{RESERVED_NAMESPACE}/model-policy": EvaluatorSpec(
        results=[
            _count(
                "allowed_models",
                "LLM calls to a model outside params.allowed_models.",
                verdict=_SOMETIMES,
                required=False,
            ),
            _count(
                "allowed_providers",
                "LLM calls to a provider outside params.allowed_providers.",
                verdict=_SOMETIMES,
                required=False,
            ),
            _count(
                "requested_model_match",
                "LLM calls whose served model differs from the requested one.",
                verdict=_SOMETIMES,
                required=False,
            ),
        ]
    ),
    f"{RESERVED_NAMESPACE}/workflow-conformance": EvaluatorSpec(
        results=[
            _count("tool_name_coverage", "Tool calls with a recorded name."),
            _count(
                "workflow_match",
                "Whether the tool sequence matches params.expected_tools, 1 or 0.",
                verdict=_SOMETIMES,
                max_score=1.0,
            ),
        ]
    ),
}
