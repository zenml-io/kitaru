#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Hold every built-in and TypeSafe evaluator call in these tests to its spec."""

import functools
import importlib
import importlib.resources
from collections.abc import Callable
from typing import Any

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec
from kitaru.server.api.bootstrap import DEFAULT_PLUGIN_DEFINITIONS
from kitaru.server.api.default_evaluator_specs import DEFAULT_EVALUATOR_SPECS
from kitaru.server.domain.evaluator_spec import find_result_violations


def _get_checked_entrypoints() -> dict[tuple[str, str], EvaluatorSpec]:
    """Map each built-in evaluator and the TypeSafe judge to its spec."""
    typesafe_spec = (
        importlib.resources.files("kitaru_typesafe_evaluator") / "spec.json"
    ).read_text(encoding="utf-8")
    entrypoints: dict[tuple[str, str], EvaluatorSpec] = {
        ("kitaru_typesafe_evaluator.judge", "judge"): EvaluatorSpec.model_validate_json(
            typesafe_spec
        )
    }
    for definition in DEFAULT_PLUGIN_DEFINITIONS:
        spec = DEFAULT_EVALUATOR_SPECS.get(definition.name)
        if spec is None:
            continue
        module, function = definition.entrypoint.split(":")
        entrypoints[(module, function)] = spec
    return entrypoints


def _wrap(function: Callable[..., Any], spec: EvaluatorSpec) -> Callable[..., Any]:
    """Wrap an evaluator so every result it returns is checked against the spec."""

    @functools.wraps(function)
    def checked(*args: Any, **kwargs: Any) -> Any:
        returned = function(*args, **kwargs)
        results = returned if isinstance(returned, list) else [returned]
        violations = find_result_violations(
            spec, [EvaluationResult.model_validate(result) for result in results]
        )
        assert not violations, f"Evaluator breaks its spec: {violations}"
        return returned

    return checked


@pytest.fixture(autouse=True)
def _check_builtin_specs(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Patch the checked evaluators, including names a test module imported."""
    test_namespace = vars(request.module)
    for (module_name, function_name), spec in _get_checked_entrypoints().items():
        module = importlib.import_module(module_name)
        original = getattr(module, function_name)
        checked = _wrap(original, spec)
        monkeypatch.setattr(module, function_name, checked)
        if test_namespace.get(function_name) is original:
            monkeypatch.setattr(request.module, function_name, checked)
