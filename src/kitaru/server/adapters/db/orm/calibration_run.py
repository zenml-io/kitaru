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
"""Calibration run, run job link, and run label snapshot ORM tables."""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, Double, ForeignKeyConstraint, Index, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunStatus,
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.server.adapters.db.orm.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
)
from kitaru.server.adapters.db.orm.orm_utils import foreign_key_name, index_name
from kitaru.server.domain.calibration_run import (
    CalibrationLabelChangeCounts,
    CalibrationRun,
    CalibrationRunJob,
    CalibrationRunLabel,
)
from kitaru.server.domain.names import MAX_NAME_LENGTH

ENUM_LENGTH = 16
PARAMS_HASH_LENGTH = 64

CALIBRATION_RUN_OWNER_ID_FOREIGN_KEY = foreign_key_name("calibration_run", ["owner_id"])
CALIBRATION_RUN_EVALUATOR_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run", ["evaluator_id"]
)
CALIBRATION_RUN_EVALUATOR_VERSION_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run", ["evaluator_version_id"]
)
CALIBRATION_RUN_PREVIOUS_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run", ["previous_run_id"]
)
CALIBRATION_RUN_OWNER_ID_INDEX = index_name("calibration_run", ["owner_id"])
CALIBRATION_RUN_EVALUATOR_ID_ID_INDEX = index_name(
    "calibration_run", ["evaluator_id", "id"]
)
CALIBRATION_RUN_EVALUATOR_VERSION_ID_SPLIT_ID_INDEX = index_name(
    "calibration_run", ["evaluator_version_id", "split", "id"]
)
CALIBRATION_RUN_PREVIOUS_RUN_ID_INDEX = index_name(
    "calibration_run", ["previous_run_id"]
)

CALIBRATION_RUN_JOB_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run_job", ["run_id"]
)
CALIBRATION_RUN_JOB_JOB_ID_INDEX = index_name("calibration_run_job", ["job_id"])

CALIBRATION_RUN_LABEL_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run_label", ["run_id"]
)
CALIBRATION_RUN_LABEL_SESSION_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_run_label", ["session_id"]
)
CALIBRATION_RUN_LABEL_SESSION_ID_INDEX = index_name(
    "calibration_run_label", ["session_id"]
)


class CalibrationRunORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Calibration run table.

    Status and timing stay null until every job of the run ended, and are
    derived from the linked jobs meanwhile.
    """

    __tablename__ = "calibration_run"
    __table_args__ = (
        ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name=CALIBRATION_RUN_OWNER_ID_FOREIGN_KEY
        ),
        ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name=CALIBRATION_RUN_EVALUATOR_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name=CALIBRATION_RUN_EVALUATOR_VERSION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["previous_run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_RUN_PREVIOUS_RUN_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        Index(CALIBRATION_RUN_OWNER_ID_INDEX, "owner_id"),
        Index(CALIBRATION_RUN_EVALUATOR_ID_ID_INDEX, "evaluator_id", "id"),
        Index(
            CALIBRATION_RUN_EVALUATOR_VERSION_ID_SPLIT_ID_INDEX,
            "evaluator_version_id",
            "split",
            "id",
        ),
        Index(CALIBRATION_RUN_PREVIOUS_RUN_ID_INDEX, "previous_run_id"),
    )

    owner_id: Mapped[uuid.UUID]
    evaluator_id: Mapped[uuid.UUID]
    evaluator_version_id: Mapped[uuid.UUID]
    version: Mapped[int]
    compared_version: Mapped[int | None]
    split: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    params_hash: Mapped[str] = mapped_column(String(PARAMS_HASH_LENGTH))
    labels: Mapped[int]
    previous_run_id: Mapped[uuid.UUID | None]
    labels_added: Mapped[int | None]
    labels_removed: Mapped[int | None]
    labels_changed: Mapped[int | None]
    status: Mapped[str | None] = mapped_column(String(ENUM_LENGTH))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def from_domain(cls, run: CalibrationRun) -> "CalibrationRunORM":
        """Build a row from a domain calibration run.

        Args:
            run: Calibration run to store.

        Returns:
            Row without timestamps set.
        """
        row = cls(
            id=run.id,
            owner_id=run.owner_id,
            evaluator_id=run.evaluator_id,
            evaluator_version_id=run.evaluator_version_id,
            version=run.version,
            compared_version=run.compared_version,
            split=run.split.value,
            params_hash=run.params_hash,
        )
        row.apply(run)
        return row

    def apply(self, run: CalibrationRun) -> None:
        """Copy a domain calibration run's snapshot summary and settlement.

        Args:
            run: Calibration run with modified fields.
        """
        self.labels = run.labels
        self.previous_run_id = run.previous_run_id
        changes = run.label_changes
        self.labels_added = changes.added if changes is not None else None
        self.labels_removed = changes.removed if changes is not None else None
        self.labels_changed = changes.changed if changes is not None else None
        self.status = (
            run.settled_status.value if run.settled_status is not None else None
        )
        self.started_at = run.settled_started_at
        self.finished_at = run.settled_finished_at

    def to_domain(self, jobs: list[CalibrationRunJob]) -> CalibrationRun:
        """Build a domain calibration run from this row.

        Args:
            jobs: Progress of the jobs the run waits on.

        Returns:
            Calibration run with timestamps set.
        """
        changes = (
            CalibrationLabelChangeCounts(
                added=self.labels_added,
                removed=self.labels_removed or 0,
                changed=self.labels_changed or 0,
            )
            if self.labels_added is not None
            else None
        )
        return CalibrationRun(
            id=self.id,
            owner_id=self.owner_id,
            evaluator_id=self.evaluator_id,
            evaluator_version_id=self.evaluator_version_id,
            version=self.version,
            compared_version=self.compared_version,
            split=ExpectationSplit(self.split),
            params_hash=self.params_hash,
            labels=self.labels,
            previous_run_id=self.previous_run_id,
            label_changes=changes,
            jobs=jobs,
            settled_status=(
                CalibrationRunStatus(self.status) if self.status is not None else None
            ),
            settled_started_at=self.started_at,
            settled_finished_at=self.finished_at,
            created=self.created,
            updated=self.updated,
        )


class CalibrationRunJobORM(TimestampMixin, Base):
    """Link of a calibration run to a job it waits on.

    Repository-managed. No domain model, the linked jobs load as the run's
    job progress. The job id carries no foreign key and the job's outcome is
    copied here once it settles, so the link outlives a deleted job.
    """

    __tablename__ = "calibration_run_job"
    __table_args__ = (
        ForeignKeyConstraint(
            ["run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_RUN_JOB_RUN_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        Index(CALIBRATION_RUN_JOB_JOB_ID_INDEX, "job_id"),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    status: Mapped[str | None] = mapped_column(String(ENUM_LENGTH))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class CalibrationRunLabelORM(Base):
    """Confirmed expectation copied into a calibration run's snapshot.

    The expectation id carries no foreign key, so the copy outlives an
    edited or deleted expectation.
    """

    __tablename__ = "calibration_run_label"
    __table_args__ = (
        ForeignKeyConstraint(
            ["run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_RUN_LABEL_RUN_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["session_id"],
            ["session.id"],
            name=CALIBRATION_RUN_LABEL_SESSION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        Index(CALIBRATION_RUN_LABEL_SESSION_ID_INDEX, "session_id"),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    expectation_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    owner_id: Mapped[uuid.UUID]
    session_id: Mapped[uuid.UUID]
    name: Mapped[str] = mapped_column(String(MAX_NAME_LENGTH))
    score: Mapped[float | None] = mapped_column(Double)
    value: Mapped[str | None] = mapped_column(Text)
    passed: Mapped[bool | None]
    tolerance: Mapped[float | None] = mapped_column(Double)
    note: Mapped[str | None] = mapped_column(Text)
    source: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    split: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    expectation_created: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expectation_updated: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    def to_domain(self) -> CalibrationRunLabel:
        """Build a domain run label from this row.

        Returns:
            Calibration run label.
        """
        return CalibrationRunLabel(
            run_id=self.run_id,
            expectation_id=self.expectation_id,
            owner_id=self.owner_id,
            session_id=self.session_id,
            name=self.name,
            score=self.score,
            value=self.value,
            passed=self.passed,
            tolerance=self.tolerance,
            note=self.note,
            source=ExpectationSource(self.source),
            split=ExpectationSplit(self.split),
            expectation_created=self.expectation_created,
            expectation_updated=self.expectation_updated,
        )
