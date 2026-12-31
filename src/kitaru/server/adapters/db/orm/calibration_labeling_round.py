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
"""Calibration labeling round ORM table."""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKeyConstraint, Index, String, text
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundStatus,
    CalibrationLabelingRoundStopReason,
)
from kitaru.server.adapters.db.orm.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
)
from kitaru.server.adapters.db.orm.orm_utils import (
    foreign_key_name,
    index_name,
    unique_constraint_name,
)
from kitaru.server.domain.calibration_labeling_round import CalibrationLabelingRound

ENUM_LENGTH = 16

CALIBRATION_LABELING_ROUND_OWNER_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_labeling_round", ["owner_id"]
)
CALIBRATION_LABELING_ROUND_EVALUATOR_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_labeling_round", ["evaluator_id"]
)
CALIBRATION_LABELING_ROUND_OWNER_ID_INDEX = index_name(
    "calibration_labeling_round", ["owner_id"]
)
CALIBRATION_LABELING_ROUND_EVALUATOR_ID_ID_INDEX = index_name(
    "calibration_labeling_round", ["evaluator_id", "id"]
)
# A partial unique index, not a plain unique constraint, since Postgres only
# supports a WHERE predicate on an index. An evaluator has at most one
# running labeling round.
CALIBRATION_LABELING_ROUND_RUNNING_UNIQUE_CONSTRAINT = unique_constraint_name(
    "calibration_labeling_round", ["evaluator_id"]
)
RUNNING_PREDICATE = f"status = '{CalibrationLabelingRoundStatus.RUNNING.value}'"


class CalibrationLabelingRoundORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Calibration labeling round table."""

    __tablename__ = "calibration_labeling_round"
    __table_args__ = (
        ForeignKeyConstraint(
            ["owner_id"],
            ["account.id"],
            name=CALIBRATION_LABELING_ROUND_OWNER_ID_FOREIGN_KEY,
        ),
        ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name=CALIBRATION_LABELING_ROUND_EVALUATOR_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        Index(CALIBRATION_LABELING_ROUND_OWNER_ID_INDEX, "owner_id"),
        Index(CALIBRATION_LABELING_ROUND_EVALUATOR_ID_ID_INDEX, "evaluator_id", "id"),
        Index(
            CALIBRATION_LABELING_ROUND_RUNNING_UNIQUE_CONSTRAINT,
            "evaluator_id",
            unique=True,
            postgresql_where=text(RUNNING_PREDICATE),
        ),
    )

    owner_id: Mapped[uuid.UUID]
    evaluator_id: Mapped[uuid.UUID]
    target: Mapped[int]
    status: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    stop_reason: Mapped[str | None] = mapped_column(String(ENUM_LENGTH))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def from_domain(
        cls, labeling_round: CalibrationLabelingRound
    ) -> "CalibrationLabelingRoundORM":
        """Build a row from a domain labeling round.

        Args:
            labeling_round: Labeling round to store.

        Returns:
            Row without timestamps set.
        """
        row = cls(
            id=labeling_round.id,
            owner_id=labeling_round.owner_id,
            evaluator_id=labeling_round.evaluator_id,
            target=labeling_round.target,
        )
        row.apply(labeling_round)
        return row

    def apply(self, labeling_round: CalibrationLabelingRound) -> None:
        """Copy a domain labeling round's mutable fields onto this row.

        Args:
            labeling_round: Labeling round with modified fields.
        """
        self.status = labeling_round.status.value
        self.stop_reason = (
            labeling_round.stop_reason.value
            if labeling_round.stop_reason is not None
            else None
        )
        self.finished_at = labeling_round.finished_at

    def to_domain(self) -> CalibrationLabelingRound:
        """Build a domain labeling round from this row.

        Returns:
            Labeling round with timestamps set.
        """
        return CalibrationLabelingRound(
            id=self.id,
            owner_id=self.owner_id,
            evaluator_id=self.evaluator_id,
            target=self.target,
            status=CalibrationLabelingRoundStatus(self.status),
            stop_reason=CalibrationLabelingRoundStopReason(self.stop_reason)
            if self.stop_reason is not None
            else None,
            finished_at=self.finished_at,
            created=self.created,
            updated=self.updated,
        )
