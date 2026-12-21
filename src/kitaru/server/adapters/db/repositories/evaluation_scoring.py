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
"""Query conditions on the evaluation tasks still scoring sessions."""

import uuid

from sqlalchemy import ColumnElement, or_

from kitaru.api_models.v1.task import TaskKind
from kitaru.server.adapters.db.orm.task import TERMINAL_STATUS_VALUES, TaskORM


def get_scoring_conditions(
    evaluator_version_id: uuid.UUID,
) -> list[ColumnElement[bool]]:
    """Match the unfinished evaluation tasks of a version run without params.

    Args:
        evaluator_version_id: Id of the evaluator version.

    Returns:
        Conditions on the task row.
    """
    return [
        TaskORM.kind == TaskKind.EVALUATOR.value,
        TaskORM.plugin_version_id == evaluator_version_id,
        TaskORM.status.not_in(TERMINAL_STATUS_VALUES),
        or_(TaskORM.inputs.is_(None), TaskORM.inputs == {}),
    ]
