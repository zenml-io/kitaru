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
"""Evaluator spec models, declared spec rules, and result fit."""

import time
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator import EvaluatorVersionResponse
from kitaru.api_models.v1.evaluator_spec import (
    DeclaredEvaluatorSpec,
    EvaluatorMethod,
    EvaluatorSpec,
    EvaluatorSpecOrigin,
    compile_name_pattern,
    match_name_pattern,
)
from kitaru.server.adapters.rest.mapping.plugins import plugin_version_to_response
from kitaru.server.domain.evaluator_spec import (
    InvalidEvaluatorSpec,
    check_declared_spec,
    find_result_violations,
)
from kitaru.server.domain.plugin import PackagePluginSource, PluginVersion
from kitaru.server.domain.task import EvaluationResultsBreakSpec, EvaluationTask


def _result(name: str, types: list[str], **extra: Any) -> dict[str, Any]:
    return {
        "name": name,
        "types": types,
        "verdict": "sometimes",
        "method": "code",
        "description": f"The {name} result.",
        **extra,
    }


def _spec(*results: dict[str, Any]) -> EvaluatorSpec:
    return EvaluatorSpec.model_validate({"results": list(results)})


@pytest.mark.parametrize(
    ("result", "message"),
    [
        ({"types": ["float"], "verdict": "never"}, "Exactly one of name"),
        (
            {
                "name": "a",
                "name_pattern": "{x}",
                "types": ["float"],
                "verdict": "never",
            },
            "Exactly one of name",
        ),
        (
            {"name_pattern": "fixed", "types": ["float"], "verdict": "never"},
            "placeholder",
        ),
        (
            {"name_pattern": "a b.{x}", "types": ["float"], "verdict": "never"},
            "character",
        ),
        (
            {
                "name_pattern": "{x}",
                "types": ["float"],
                "verdict": "never",
                "required": True,
            },
            "cannot be required",
        ),
        ({"name": "a", "types": ["float", "float"], "verdict": "never"}, "repeat"),
        (
            {"name": "a", "types": ["bool"], "labels": ["x"], "verdict": "never"},
            "labels",
        ),
        (
            {"name": "a", "types": ["str"], "labels": ["x", "x"], "verdict": "never"},
            "repeat",
        ),
        ({"name": "a", "types": ["str"], "min_score": 0, "verdict": "never"}, "float"),
        (
            {
                "name": "a",
                "types": ["float"],
                "min_score": 2,
                "max_score": 1,
                "verdict": "never",
            },
            "exceed",
        ),
        (
            {
                "name": "a",
                "types": ["float"],
                "model": "gpt",
                "method": "code",
                "verdict": "never",
            },
            "method model",
        ),
    ],
)
def test_result_spec_rejects_inconsistent_shapes(
    result: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValidationError, match=message):
        EvaluatorSpec.model_validate({"results": [result]})


def test_spec_rejects_repeated_names_and_overlapping_patterns() -> None:
    with pytest.raises(ValidationError, match="appears twice"):
        _spec(_result("a", ["float"]), _result("a", ["bool"]))
    with pytest.raises(ValidationError, match="overlapping type"):
        _spec(
            {**_result("x", ["float"]), "name": None, "name_pattern": "{q}"},
            {**_result("x", ["float", "str"]), "name": None, "name_pattern": "{q}"},
        )
    _spec(
        {**_result("x", ["float"]), "name": None, "name_pattern": "{q}"},
        {**_result("x", ["str"]), "name": None, "name_pattern": "{q}"},
    )


def test_declared_spec_needs_results_methods_and_descriptions() -> None:
    with pytest.raises(InvalidEvaluatorSpec, match="at least one result"):
        check_declared_spec(_spec())
    with pytest.raises(InvalidEvaluatorSpec, match="method"):
        check_declared_spec(_spec(_result("a", ["float"], method=None)))
    with pytest.raises(InvalidEvaluatorSpec, match="description"):
        check_declared_spec(_spec(_result("a", ["float"], description="  ")))
    check_declared_spec(_spec(_result("a", ["float"])))


def test_update_spec_declares_a_spec_on_a_version_without_one() -> None:
    version = PluginVersion(
        plugin_id=uuid.uuid4(),
        version=1,
        source=PackagePluginSource(requirement="pkg==1.0", entrypoint="m:f"),
    )
    spec = _spec(_result("a", ["float"]))

    version.update_spec(spec)

    assert (version.spec, version.spec_origin) == (spec, EvaluatorSpecOrigin.DECLARED)


def test_version_response_reads_a_version_without_a_spec_as_inferred_empty() -> None:
    """Map a version stored by a pre-spec server without failing."""
    version = PluginVersion(
        plugin_id=uuid.uuid4(),
        version=1,
        source=PackagePluginSource(requirement="pkg==1.0", entrypoint="m:f"),
        created=datetime.now(UTC),
        updated=datetime.now(UTC),
    )

    response = plugin_version_to_response(version, EvaluatorVersionResponse)

    assert response.spec == EvaluatorSpec(results=[])
    assert response.spec_origin is EvaluatorSpecOrigin.INFERRED
    assert response.method is EvaluatorMethod.UNKNOWN


def test_declared_spec_model_requires_results_methods_and_descriptions() -> None:
    with pytest.raises(ValidationError, match="at least 1 item"):
        DeclaredEvaluatorSpec.model_validate({"results": []})
    with pytest.raises(ValidationError, match="method"):
        DeclaredEvaluatorSpec.model_validate(
            {"results": [_result("a", ["float"], method=None)]}
        )
    with pytest.raises(ValidationError, match="blank"):
        DeclaredEvaluatorSpec.model_validate(
            {"results": [_result("a", ["float"], description="  ")]}
        )
    declared = DeclaredEvaluatorSpec.model_validate(
        {"results": [_result("a", ["float"])]}
    )
    check_declared_spec(declared)


@pytest.mark.parametrize(
    ("methods", "expected"),
    [
        (["code", "code"], EvaluatorMethod.DETERMINISTIC),
        (["model"], EvaluatorMethod.MODEL_JUDGE),
        (["code", "model"], EvaluatorMethod.HYBRID),
        (["code", None], EvaluatorMethod.UNKNOWN),
        ([], EvaluatorMethod.UNKNOWN),
    ],
)
def test_evaluator_method_derives_from_result_methods(
    methods: list[str | None], expected: EvaluatorMethod
) -> None:
    spec = _spec(
        *(_result(f"r{index}", ["float"], method=m) for index, m in enumerate(methods))
    )
    assert spec.get_method() is expected


def test_exact_name_wins_over_a_matching_pattern() -> None:
    spec = _spec(
        _result("numeric_rule.total", ["float"]),
        {**_result("x", ["str"]), "name": None, "name_pattern": "numeric_rule.{rule}"},
    )
    assert [item.name for item in spec.find_result_specs("numeric_rule.total")] == [
        "numeric_rule.total"
    ]
    [pattern] = spec.find_result_specs("numeric_rule.max_amount")
    assert pattern.name_pattern == "numeric_rule.{rule}"
    assert spec.find_result_specs("other") == []


@pytest.mark.parametrize(
    ("pattern", "name", "matches"),
    [
        ("numeric_rule.{rule}", "numeric_rule.total", True),
        ("numeric_rule.{rule}", "numeric_rule.", False),
        ("{a}.{b}", "x.y.z", True),
        ("{a}.{b}", "x.", False),
        ("{a}{b}", "xy", True),
        ("{a}{b}", "x", False),
        ("a_{x}_b", "a__b", False),
        ("a_{x}_b", "a___b", True),
        ("{x}_rate", "rate", False),
        ("{x}", "has space", False),
    ],
)
def test_match_name_pattern_agrees_with_the_pattern_regex(
    pattern: str, name: str, matches: bool
) -> None:
    assert match_name_pattern(pattern, name) is matches
    assert (compile_name_pattern(pattern).fullmatch(name) is not None) is matches


def test_match_name_pattern_does_not_backtrack() -> None:
    """Return at once where a regex of greedy placeholders backtracks for ages."""
    pattern = "{p}" * 12 + "z"
    started = time.perf_counter()

    assert not match_name_pattern(pattern, "a" * 200)
    assert match_name_pattern(pattern, "a" * 200 + "z")
    assert time.perf_counter() - started < 0.1


def _violations(spec: EvaluatorSpec, *results: dict[str, Any]) -> list[str]:
    return find_result_violations(
        spec, [EvaluationResult.model_validate(result) for result in results]
    )


def test_fitting_results_have_no_violations() -> None:
    spec = _spec(
        _result(
            "score",
            ["float"],
            min_score=0,
            max_score=1,
            verdict="always",
            required=True,
        ),
        _result("band", ["str"], labels=["high", "low"], verdict="never"),
        _result("ok", ["bool"]),
    )
    assert (
        _violations(
            spec,
            {"name": "score", "score": 0.5, "passed": True},
            {"name": "band", "value": "high"},
        )
        == []
    )


@pytest.mark.parametrize(
    ("result", "message"),
    [
        ({"name": "extra", "score": 1.0}, "'extra' is not declared"),
        ({"name": "score", "value": "high", "passed": True}, "type str"),
        ({"name": "score", "score": 0.5}, "must set passed"),
        ({"name": "band", "value": "high", "passed": True}, "must not set passed"),
        ({"name": "band", "value": "medium"}, "label 'medium'"),
        ({"name": "score", "score": 2.0, "passed": True}, "above the declared maximum"),
        (
            {"name": "score", "score": -1.0, "passed": True},
            "below the declared minimum",
        ),
    ],
)
def test_results_outside_the_spec_are_named(
    result: dict[str, Any], message: str
) -> None:
    spec = _spec(
        _result("score", ["float"], min_score=0, max_score=1, verdict="always"),
        _result("band", ["str"], labels=["high", "low"], verdict="never"),
    )
    [violation] = _violations(spec, result)
    assert message in violation


def test_missing_required_result_is_a_violation() -> None:
    spec = _spec(_result("a", ["float"], required=True), _result("b", ["float"]))
    assert _violations(spec, {"name": "b", "score": 1.0}) == [
        "Required result 'a' is missing"
    ]


def test_result_fits_when_any_pattern_entry_of_its_type_fits() -> None:
    spec = _spec(
        {
            **_result("x", ["str"]),
            "name": None,
            "name_pattern": "{q}",
            "labels": ["unavailable"],
        },
        {
            **_result("x", ["float"]),
            "name": None,
            "name_pattern": "{q}",
            "max_score": 1,
        },
        {**_result("x", ["categorical"]), "name": None, "name_pattern": "{q}"},
    )
    assert (
        _violations(
            spec,
            {"name": "resolved", "score": 0.7},
            {"name": "tool", "value": "search", "score": 0.9},
            {"name": "tone", "value": "unavailable"},
        )
        == []
    )
    [violation] = _violations(spec, {"name": "tone", "value": "rude"})
    assert "label 'rude'" in violation


def _task() -> EvaluationTask:
    return EvaluationTask.model_validate(
        {
            "id": uuid.uuid4(),
            "job_id": uuid.uuid4(),
            "plugin_version_id": uuid.uuid4(),
            "input_session_id": uuid.uuid4(),
        }
    )


def test_declared_spec_violation_rejects_the_completion() -> None:
    task = _task()
    spec = _spec(_result("a", ["float"], required=True))
    with pytest.raises(EvaluationResultsBreakSpec) as error:
        task.check_result_spec(
            [{"name": "b", "score": 1.0}], spec, EvaluatorSpecOrigin.DECLARED
        )
    assert str(task.plugin_version_id) in str(error.value)
    assert "'b' is not declared" in str(error.value)
    assert "Required result 'a' is missing" in str(error.value)


def test_inferred_spec_violation_is_returned_not_raised() -> None:
    task = _task()
    spec = _spec(_result("a", ["float"]))
    violations = task.check_result_spec(
        [{"name": "b", "score": 1.0}], spec, EvaluatorSpecOrigin.INFERRED
    )
    assert violations == ["Result 'b' is not declared in the spec"]
    assert (
        task.check_result_spec(
            [{"name": "a", "score": 1.0}], spec, EvaluatorSpecOrigin.DECLARED
        )
        == []
    )
