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
"""ORM table definitions."""

from kitaru.server.adapters.db.orm.account import AccountORM
from kitaru.server.adapters.db.orm.agent import AgentORM
from kitaru.server.adapters.db.orm.agent_version import AgentVersionORM
from kitaru.server.adapters.db.orm.agent_version_secret import AgentVersionSecretORM
from kitaru.server.adapters.db.orm.annotation import AnnotationORM
from kitaru.server.adapters.db.orm.api_key import ApiKeyORM
from kitaru.server.adapters.db.orm.blob import BlobORM
from kitaru.server.adapters.db.orm.blob_content import BlobContentORM
from kitaru.server.adapters.db.orm.calibration_auto_run import (
    CalibrationAutoRunORM,
    CalibrationAutoRunRoundORM,
)
from kitaru.server.adapters.db.orm.calibration_labeling_round import (
    CalibrationLabelingRoundORM,
)
from kitaru.server.adapters.db.orm.calibration_root_cause import (
    CalibrationRootCauseAssignmentORM,
    CalibrationRootCauseORM,
    EvaluatorVersionChangeORM,
)
from kitaru.server.adapters.db.orm.calibration_run import (
    CalibrationRunJobORM,
    CalibrationRunLabelORM,
    CalibrationRunORM,
)
from kitaru.server.adapters.db.orm.cohort import CohortORM
from kitaru.server.adapters.db.orm.cohort_version import CohortVersionORM
from kitaru.server.adapters.db.orm.cohort_version_session import (
    CohortVersionSessionORM,
)
from kitaru.server.adapters.db.orm.connection import ConnectionORM
from kitaru.server.adapters.db.orm.device import DeviceORM
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.orm.experiment import ExperimentORM, ReplayConfigORM
from kitaru.server.adapters.db.orm.experiment_run import ExperimentRunORM
from kitaru.server.adapters.db.orm.idempotency_key import IdempotencyKeyORM
from kitaru.server.adapters.db.orm.imports import ImportORM
from kitaru.server.adapters.db.orm.insight import InsightORM
from kitaru.server.adapters.db.orm.investigation import InvestigationORM
from kitaru.server.adapters.db.orm.investigation_session import (
    InvestigationSessionORM,
)
from kitaru.server.adapters.db.orm.job import JobORM
from kitaru.server.adapters.db.orm.plugin import PluginORM, PluginVersionORM
from kitaru.server.adapters.db.orm.replay import ReplayORM
from kitaru.server.adapters.db.orm.replay_evaluation import ReplayEvaluationORM
from kitaru.server.adapters.db.orm.secret import SecretORM
from kitaru.server.adapters.db.orm.server_settings import ServerSettingsORM
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.session_group import (
    SessionGroupORM,
    SessionGroupSessionORM,
)
from kitaru.server.adapters.db.orm.session_node import SessionNodeORM
from kitaru.server.adapters.db.orm.tag import TagLinkORM, TagORM
from kitaru.server.adapters.db.orm.task import TaskORM
from kitaru.server.adapters.db.orm.worker import WorkerORM

__all__ = [
    "AccountORM",
    "AgentORM",
    "AgentVersionORM",
    "AgentVersionSecretORM",
    "AnnotationORM",
    "ApiKeyORM",
    "BlobContentORM",
    "BlobORM",
    "CalibrationAutoRunORM",
    "CalibrationAutoRunRoundORM",
    "CalibrationLabelingRoundORM",
    "CalibrationRootCauseAssignmentORM",
    "CalibrationRootCauseORM",
    "CalibrationRunJobORM",
    "CalibrationRunLabelORM",
    "CalibrationRunORM",
    "CohortORM",
    "CohortVersionORM",
    "CohortVersionSessionORM",
    "ConnectionORM",
    "DeviceORM",
    "EvaluationORM",
    "EvaluatorExpectationORM",
    "EvaluatorVersionChangeORM",
    "ExperimentORM",
    "ExperimentRunORM",
    "IdempotencyKeyORM",
    "ImportORM",
    "InsightORM",
    "InvestigationORM",
    "InvestigationSessionORM",
    "JobORM",
    "PluginORM",
    "PluginVersionORM",
    "ReplayConfigORM",
    "ReplayEvaluationORM",
    "ReplayORM",
    "SecretORM",
    "ServerSettingsORM",
    "SessionGroupORM",
    "SessionGroupSessionORM",
    "SessionNodeORM",
    "SessionORM",
    "TagLinkORM",
    "TagORM",
    "TaskORM",
    "WorkerORM",
]
