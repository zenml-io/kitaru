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
"""Calibration root cause, assignment, and evaluator version change ORM tables."""

import uuid

from sqlalchemy import ForeignKeyConstraint, Index, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.calibration_root_cause import (
    MAX_ROOT_CAUSE_TITLE_LENGTH,
    MAX_VERSION_CHANGE_LENGTH,
)
from kitaru.api_models.v1.evaluator_expectation import ExpectationSource
from kitaru.server.adapters.db.orm.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
)
from kitaru.server.adapters.db.orm.calibration_run import ENUM_LENGTH
from kitaru.server.adapters.db.orm.orm_utils import (
    foreign_key_name,
    index_name,
    unique_constraint_name,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    EvaluatorVersionChange,
    RootCauseAssignment,
)

CALIBRATION_ROOT_CAUSE_OWNER_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_root_cause", ["owner_id"]
)
CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_root_cause", ["evaluator_id"]
)
CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_TITLE_UNIQUE = unique_constraint_name(
    "calibration_root_cause", ["evaluator_id", "title"]
)
CALIBRATION_ROOT_CAUSE_OWNER_ID_INDEX = index_name(
    "calibration_root_cause", ["owner_id"]
)
CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_ID_INDEX = index_name(
    "calibration_root_cause", ["evaluator_id", "id"]
)

CALIBRATION_ROOT_CAUSE_ASSIGNMENT_RUN_ID_EXPECTATION_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_root_cause_assignment", ["run_id", "expectation_id"]
)
CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_root_cause_assignment", ["root_cause_id"]
)
CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_INDEX = index_name(
    "calibration_root_cause_assignment", ["root_cause_id"]
)

EVALUATOR_VERSION_CHANGE_EVALUATOR_VERSION_ID_FOREIGN_KEY = foreign_key_name(
    "evaluator_version_change", ["evaluator_version_id"]
)
EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_FOREIGN_KEY = foreign_key_name(
    "evaluator_version_change", ["root_cause_id"]
)
EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_INDEX = index_name(
    "evaluator_version_change", ["root_cause_id"]
)


class CalibrationRootCauseORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Calibration root cause table."""

    __tablename__ = "calibration_root_cause"
    __table_args__ = (
        ForeignKeyConstraint(
            ["owner_id"],
            ["account.id"],
            name=CALIBRATION_ROOT_CAUSE_OWNER_ID_FOREIGN_KEY,
        ),
        ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name=CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "evaluator_id",
            "title",
            name=CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_TITLE_UNIQUE,
        ),
        Index(CALIBRATION_ROOT_CAUSE_OWNER_ID_INDEX, "owner_id"),
        Index(CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_ID_INDEX, "evaluator_id", "id"),
    )

    owner_id: Mapped[uuid.UUID]
    evaluator_id: Mapped[uuid.UUID]
    title: Mapped[str] = mapped_column(String(MAX_ROOT_CAUSE_TITLE_LENGTH))
    description: Mapped[str | None] = mapped_column(Text)
    source: Mapped[str] = mapped_column(String(ENUM_LENGTH))

    @classmethod
    def from_domain(cls, root_cause: CalibrationRootCause) -> "CalibrationRootCauseORM":
        """Build a row from a domain root cause.

        Args:
            root_cause: Root cause to store.

        Returns:
            Row without timestamps set.
        """
        row = cls(
            id=root_cause.id,
            owner_id=root_cause.owner_id,
            evaluator_id=root_cause.evaluator_id,
        )
        row.apply(root_cause)
        return row

    def apply(self, root_cause: CalibrationRootCause) -> None:
        """Copy a domain root cause's mutable fields onto this row.

        Args:
            root_cause: Root cause with modified fields.
        """
        self.title = root_cause.title
        self.description = root_cause.description
        self.source = root_cause.source.value

    def to_domain(self) -> CalibrationRootCause:
        """Build a domain root cause from this row.

        Returns:
            Root cause with timestamps set.
        """
        return CalibrationRootCause(
            id=self.id,
            owner_id=self.owner_id,
            evaluator_id=self.evaluator_id,
            title=self.title,
            description=self.description,
            source=ExpectationSource(self.source),
            created=self.created,
            updated=self.updated,
        )


class CalibrationRootCauseAssignmentORM(TimestampMixin, Base):
    """Disagreement of a calibration run assigned to a root cause.

    The foreign key to the run's label snapshot keeps every assigned
    expectation inside the snapshot and drops the assignment with the run.
    """

    __tablename__ = "calibration_root_cause_assignment"
    __table_args__ = (
        ForeignKeyConstraint(
            ["run_id", "expectation_id"],
            ["calibration_run_label.run_id", "calibration_run_label.expectation_id"],
            name=CALIBRATION_ROOT_CAUSE_ASSIGNMENT_RUN_ID_EXPECTATION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["root_cause_id"],
            ["calibration_root_cause.id"],
            name=CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        Index(CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_INDEX, "root_cause_id"),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    expectation_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    root_cause_id: Mapped[uuid.UUID]

    def to_domain(self) -> RootCauseAssignment:
        """Build a domain assignment from this row.

        Returns:
            Root cause assignment.
        """
        return RootCauseAssignment(
            run_id=self.run_id,
            expectation_id=self.expectation_id,
            root_cause_id=self.root_cause_id,
        )


class EvaluatorVersionChangeORM(TimestampMixin, Base):
    """One-line change an evaluator version made for a root cause."""

    __tablename__ = "evaluator_version_change"
    __table_args__ = (
        ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name=EVALUATOR_VERSION_CHANGE_EVALUATOR_VERSION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["root_cause_id"],
            ["calibration_root_cause.id"],
            name=EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        Index(EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_INDEX, "root_cause_id"),
    )

    evaluator_version_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    root_cause_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    change: Mapped[str] = mapped_column(String(MAX_VERSION_CHANGE_LENGTH))

    def to_domain(self) -> EvaluatorVersionChange:
        """Build a domain change line from this row.

        Returns:
            Evaluator version change with timestamps set.
        """
        return EvaluatorVersionChange(
            evaluator_version_id=self.evaluator_version_id,
            root_cause_id=self.root_cause_id,
            change=self.change,
            created=self.created,
            updated=self.updated,
        )
