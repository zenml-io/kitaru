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
"""Task process inputs and result files."""

import json
import os
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict

from kitaru.api_models.v1.task import TaskDetails, TaskSpecResponse
from kitaru.env import get_required_env

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class TaskProcessSpec(BaseModel):
    """Fields a plugin process reads from its claim, excluding credentials."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    task_id: uuid.UUID
    timeout_seconds: int
    details: TaskDetails


async def read_task_spec(
    client: "KitaruAPIClient", task_id: str
) -> TaskProcessSpec | TaskSpecResponse:
    """Read the claim file, fetching the spec when run by an older worker.

    Args:
        client: Client authenticated as the task.
        task_id: Id of the running task.

    Raises:
        ValueError: The file is invalid or belongs to a different task.

    Returns:
        Task details and process timeout.
    """
    task_uuid = uuid.UUID(task_id)
    if "KITARU_TASK_SPEC_PATH" not in os.environ:
        return await client.tasks.get_spec(task_uuid)
    path = Path(get_required_env("KITARU_TASK_SPEC_PATH"))
    spec = TaskProcessSpec.model_validate_json(path.read_bytes())
    if spec.task_id != task_uuid:
        raise ValueError("The spec file belongs to a different task.")
    return spec


def write_task_result(value: Any) -> None:
    """Write a task's result as JSON to the path in KITARU_TASK_RESULT_PATH.

    Args:
        value: A BaseModel, a list of BaseModels, or a plain JSON value.
    """
    if isinstance(value, BaseModel):
        encoded: Any = value.model_dump(mode="json")
    elif isinstance(value, list):
        encoded = [
            item.model_dump(mode="json") if isinstance(item, BaseModel) else item
            for item in value
        ]
    else:
        encoded = value
    path = Path(get_required_env("KITARU_TASK_RESULT_PATH"))
    path.write_text(json.dumps(encoded))
