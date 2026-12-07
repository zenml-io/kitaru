#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Shipped evaluator specs are complete declared specs."""

import importlib.resources

import pytest

from kitaru.api_models.v1.evaluator_spec import EvaluatorMethod, EvaluatorSpec
from kitaru.server.api.bootstrap import DEFAULT_PLUGIN_DEFINITIONS
from kitaru.server.api.default_evaluator_specs import DEFAULT_EVALUATOR_SPECS
from kitaru.server.domain.evaluator_spec import check_declared_spec
from kitaru.server.domain.plugin import PluginKind


def test_every_builtin_evaluator_declares_a_deterministic_spec() -> None:
    names = {
        definition.name
        for definition in DEFAULT_PLUGIN_DEFINITIONS
        if definition.kind is PluginKind.EVALUATOR
    }
    assert names == set(DEFAULT_EVALUATOR_SPECS)
    for spec in DEFAULT_EVALUATOR_SPECS.values():
        check_declared_spec(spec)
        assert spec.get_method() is EvaluatorMethod.DETERMINISTIC


@pytest.mark.parametrize(
    ("name", "kind"),
    [
        ("which_tool", "categorical"),
        ("resolved", "float"),
        ("tone", "str"),
    ],
)
def test_typesafe_spec_covers_any_question_name(name: str, kind: str) -> None:
    spec = EvaluatorSpec.model_validate_json(
        (
            importlib.resources.files("kitaru_typesafe_evaluator") / "spec.json"
        ).read_text(encoding="utf-8")
    )
    check_declared_spec(spec)
    assert spec.get_method() is EvaluatorMethod.MODEL_JUDGE
    [result_spec] = spec.find_result_specs(name)
    assert kind in result_spec.types
