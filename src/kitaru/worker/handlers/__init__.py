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
"""Task kind to handler registry."""

from kitaru.api_models.v1.task import TaskKind
from kitaru.worker.handlers.agent import AgentHandler
from kitaru.worker.handlers.analysis import AnalysisHandler
from kitaru.worker.handlers.base import TaskHandler
from kitaru.worker.handlers.evaluation import EvaluationHandler
from kitaru.worker.handlers.imports import ImportHandler

HANDLERS: dict[TaskKind, TaskHandler] = {
    TaskKind.AGENT: AgentHandler(),
    TaskKind.EVALUATOR: EvaluationHandler(),
    TaskKind.IMPORT_PREFLIGHT: ImportHandler(),
    TaskKind.IMPORTER: ImportHandler(),
    TaskKind.ANALYZER: AnalysisHandler(),
}
