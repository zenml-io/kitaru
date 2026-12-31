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
"""Evaluator plugin contract and the evaluation flow."""

import inspect
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import (
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.api_models.v1.task import (
    EvaluationBaselineContext,
    EvaluationTaskDetails,
    ScriptPluginSpec,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.task.plugins import PluginLoadError, load_plugin_entrypoint, load_source_ref
from kitaru.task.task_io import (
    TaskProcessSpec,
    get_required_env,
    read_task_spec,
    write_task_result,
)

__all__ = [
    "EvaluationBaselineContext",
    "EvaluationError",
    "EvaluationResult",
    "EvaluatorReturn",
    "SessionView",
    "call_evaluator",
    "run",
]

_LABEL = "Evaluator"


class EvaluationError(Exception):
    """Raised when loading or invoking an evaluator plugin fails."""


class SessionView(BaseModel):
    """Scored session and nodes with optional original-session metadata."""

    session: SessionDetailResponse
    nodes: list[SessionNodeResponse]
    baseline: EvaluationBaselineContext | None = None


EvaluatorReturn = EvaluationResult | list[EvaluationResult]


async def call_evaluator(
    name: str,
    evaluator: Callable[..., EvaluatorReturn | Awaitable[EvaluatorReturn]],
    session: SessionView,
    params: dict[str, Any],
) -> list[EvaluationResult]:
    """Invoke an evaluator and validate its results.

    Args:
        name: Evaluator name, named in error messages.
        evaluator: Evaluator callable, sync or returning an awaitable.
        session: Session view passed to the evaluator.
        params: Parameters passed to the evaluator.

    Raises:
        EvaluationError: The evaluator raised, returned no results, returned
            a non-EvaluationResult value, or returned duplicate result names.

    Returns:
        Evaluation results.
    """
    try:
        result = evaluator(session, **params)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:
        raise EvaluationError(f"Evaluator '{name}' raised an error: {exc}") from exc
    results = result if isinstance(result, list) else [result]
    if not results:
        raise EvaluationError(f"Evaluator '{name}' returned no results")
    if not all(isinstance(item, EvaluationResult) for item in results):
        raise EvaluationError(
            f"Evaluator '{name}' returned a non-EvaluationResult value"
        )
    names = [item.name for item in results]
    if len(set(names)) != len(names):
        raise EvaluationError(f"Evaluator '{name}' returned duplicate result names")
    return results


def _resolve_evaluator(
    details: EvaluationTaskDetails,
) -> Callable[..., EvaluatorReturn | Awaitable[EvaluatorReturn]]:
    """Load the evaluator callable named by a task's plugin spec.

    Args:
        details: Evaluation task details.

    Raises:
        EvaluationError: The plugin file or module fails to import, or the
            entrypoint is missing or not callable.

    Returns:
        Evaluator callable.
    """
    try:
        if isinstance(details.plugin, ScriptPluginSpec):
            path = Path(get_required_env("KITARU_TASK_PLUGIN_PATH"))
            evaluator = load_plugin_entrypoint(path, details.plugin.entrypoint, _LABEL)
        else:
            evaluator = load_source_ref(details.plugin.entrypoint, _LABEL)
    except PluginLoadError as exc:
        raise EvaluationError(str(exc)) from exc
    if not callable(evaluator):
        raise EvaluationError(
            f"{_LABEL} entrypoint '{details.plugin.entrypoint}' is not callable"
        )
    return evaluator


async def run(client: KitaruAPIClient, task_id: str) -> None:
    """Run the evaluation flow: score the input session and write the result.

    Args:
        client: API client.
        task_id: Id of the evaluator task.

    Raises:
        EvaluationError: The task is not an evaluator task, the plugin fails
            to load, or the evaluator invocation fails validation.
    """
    spec = await read_task_spec(client, task_id)
    details = spec.details
    if not isinstance(details, EvaluationTaskDetails):
        raise EvaluationError(f"Task {task_id} is not an evaluator task")
    if isinstance(spec, TaskProcessSpec) and "KITARU_TASK_SESSION_PATH" in os.environ:
        path = Path(get_required_env("KITARU_TASK_SESSION_PATH"))
        try:
            full = SessionWithNodesResponse.model_validate_json(path.read_bytes())
        except ValidationError as exc:
            raise EvaluationError("Invalid evaluator session file.") from exc
        if full.session.id != details.input_session_id:
            raise EvaluationError("The session file belongs to a different session.")
    else:
        full = await client.sessions.get_with_nodes(details.input_session_id)
    evaluator = _resolve_evaluator(details)
    view = SessionView(
        session=full.session, nodes=full.nodes, baseline=details.baseline
    )
    results = await call_evaluator(
        details.evaluator_name, evaluator, view, details.params
    )
    write_task_result(results)
