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
"""Calibration auto run and auto run round ORM tables."""

import uuid

from sqlalchemy import Double, ForeignKeyConstraint, Index, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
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
from kitaru.server.domain.calibration_auto_run import (
    CalibrationAutoRun,
    CalibrationAutoRunRound,
)

ENUM_LENGTH = 16

CALIBRATION_AUTO_RUN_OWNER_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run", ["owner_id"]
)
CALIBRATION_AUTO_RUN_EVALUATOR_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run", ["evaluator_id"]
)
CALIBRATION_AUTO_RUN_CONNECTION_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run", ["connection_id"]
)
CALIBRATION_AUTO_RUN_TEST_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run", ["test_run_id"]
)
CALIBRATION_AUTO_RUN_OWNER_ID_INDEX = index_name("calibration_auto_run", ["owner_id"])
CALIBRATION_AUTO_RUN_EVALUATOR_ID_ID_INDEX = index_name(
    "calibration_auto_run", ["evaluator_id", "id"]
)
CALIBRATION_AUTO_RUN_CONNECTION_ID_INDEX = index_name(
    "calibration_auto_run", ["connection_id"]
)
CALIBRATION_AUTO_RUN_TEST_RUN_ID_INDEX = index_name(
    "calibration_auto_run", ["test_run_id"]
)
# A partial unique index, not a plain unique constraint, since Postgres only
# supports a WHERE predicate on an index. An evaluator has at most one
# running or paused auto run.
CALIBRATION_AUTO_RUN_ACTIVE_UNIQUE_CONSTRAINT = unique_constraint_name(
    "calibration_auto_run", ["evaluator_id"]
)
ACTIVE_PREDICATE = (
    f"status IN ('{CalibrationAutoRunStatus.RUNNING.value}', "
    f"'{CalibrationAutoRunStatus.PAUSED.value}')"
)

CALIBRATION_AUTO_RUN_ROUND_AUTO_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run_round", ["auto_run_id"]
)
CALIBRATION_AUTO_RUN_ROUND_EVALUATOR_VERSION_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run_round", ["evaluator_version_id"]
)
CALIBRATION_AUTO_RUN_ROUND_TRAIN_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run_round", ["train_run_id"]
)
CALIBRATION_AUTO_RUN_ROUND_VALIDATION_RUN_ID_FOREIGN_KEY = foreign_key_name(
    "calibration_auto_run_round", ["validation_run_id"]
)
CALIBRATION_AUTO_RUN_ROUND_EVALUATOR_VERSION_ID_INDEX = index_name(
    "calibration_auto_run_round", ["evaluator_version_id"]
)
CALIBRATION_AUTO_RUN_ROUND_TRAIN_RUN_ID_INDEX = index_name(
    "calibration_auto_run_round", ["train_run_id"]
)
CALIBRATION_AUTO_RUN_ROUND_VALIDATION_RUN_ID_INDEX = index_name(
    "calibration_auto_run_round", ["validation_run_id"]
)


class CalibrationAutoRunORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Calibration auto run table.

    Only running, paused, and stopped are stored; whether a stopped run
    completed or failed follows from its test calibration run.
    """

    __tablename__ = "calibration_auto_run"
    __table_args__ = (
        ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name=CALIBRATION_AUTO_RUN_OWNER_ID_FOREIGN_KEY
        ),
        ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name=CALIBRATION_AUTO_RUN_EVALUATOR_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["connection_id"],
            ["connection.id"],
            name=CALIBRATION_AUTO_RUN_CONNECTION_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        ForeignKeyConstraint(
            ["test_run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_AUTO_RUN_TEST_RUN_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        Index(CALIBRATION_AUTO_RUN_OWNER_ID_INDEX, "owner_id"),
        Index(CALIBRATION_AUTO_RUN_EVALUATOR_ID_ID_INDEX, "evaluator_id", "id"),
        Index(CALIBRATION_AUTO_RUN_CONNECTION_ID_INDEX, "connection_id"),
        Index(CALIBRATION_AUTO_RUN_TEST_RUN_ID_INDEX, "test_run_id"),
        Index(
            CALIBRATION_AUTO_RUN_ACTIVE_UNIQUE_CONSTRAINT,
            "evaluator_id",
            unique=True,
            postgresql_where=text(ACTIVE_PREDICATE),
        ),
    )

    owner_id: Mapped[uuid.UUID]
    evaluator_id: Mapped[uuid.UUID]
    start_version: Mapped[int]
    status: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    max_rounds: Mapped[int]
    target_agreement: Mapped[float | None] = mapped_column(Double)
    connection_id: Mapped[uuid.UUID | None]
    best_version: Mapped[int]
    stop_reason: Mapped[str | None] = mapped_column(String(ENUM_LENGTH))
    test_run_id: Mapped[uuid.UUID | None]
    test_error: Mapped[str | None] = mapped_column(Text)

    @classmethod
    def from_domain(cls, auto_run: CalibrationAutoRun) -> "CalibrationAutoRunORM":
        """Build a row from a domain auto run.

        Args:
            auto_run: Auto run to store.

        Returns:
            Row without timestamps set.
        """
        row = cls(
            id=auto_run.id,
            owner_id=auto_run.owner_id,
            evaluator_id=auto_run.evaluator_id,
            start_version=auto_run.start_version,
            max_rounds=auto_run.max_rounds,
            target_agreement=auto_run.target_agreement,
            connection_id=auto_run.connection_id,
        )
        row.apply(auto_run)
        return row

    def apply(self, auto_run: CalibrationAutoRun) -> None:
        """Copy a domain auto run's mutable fields onto this row.

        Args:
            auto_run: Auto run with modified fields.
        """
        self.status = auto_run.status.value
        self.best_version = auto_run.best_version
        self.stop_reason = (
            auto_run.stop_reason.value if auto_run.stop_reason is not None else None
        )
        self.test_run_id = auto_run.test_run_id
        self.test_error = auto_run.test_error

    def to_domain(self, rounds: list[CalibrationAutoRunRound]) -> CalibrationAutoRun:
        """Build a domain auto run from this row.

        Args:
            rounds: Recorded rounds in round order.

        Returns:
            Auto run with timestamps set.
        """
        return CalibrationAutoRun(
            id=self.id,
            owner_id=self.owner_id,
            evaluator_id=self.evaluator_id,
            start_version=self.start_version,
            status=CalibrationAutoRunStatus(self.status),
            max_rounds=self.max_rounds,
            target_agreement=self.target_agreement,
            connection_id=self.connection_id,
            best_version=self.best_version,
            stop_reason=CalibrationAutoRunStopReason(self.stop_reason)
            if self.stop_reason is not None
            else None,
            test_run_id=self.test_run_id,
            test_error=self.test_error,
            rounds=rounds,
            created=self.created,
            updated=self.updated,
        )


class CalibrationAutoRunRoundORM(TimestampMixin, Base):
    """Version an auto run tested in one round, with its results.

    Rounds are only appended, so the round rows load as part of the run.
    """

    __tablename__ = "calibration_auto_run_round"
    __table_args__ = (
        ForeignKeyConstraint(
            ["auto_run_id"],
            ["calibration_auto_run.id"],
            name=CALIBRATION_AUTO_RUN_ROUND_AUTO_RUN_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name=CALIBRATION_AUTO_RUN_ROUND_EVALUATOR_VERSION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["train_run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_AUTO_RUN_ROUND_TRAIN_RUN_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        ForeignKeyConstraint(
            ["validation_run_id"],
            ["calibration_run.id"],
            name=CALIBRATION_AUTO_RUN_ROUND_VALIDATION_RUN_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        Index(
            CALIBRATION_AUTO_RUN_ROUND_EVALUATOR_VERSION_ID_INDEX,
            "evaluator_version_id",
        ),
        Index(CALIBRATION_AUTO_RUN_ROUND_TRAIN_RUN_ID_INDEX, "train_run_id"),
        Index(CALIBRATION_AUTO_RUN_ROUND_VALIDATION_RUN_ID_INDEX, "validation_run_id"),
    )

    auto_run_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    round: Mapped[int] = mapped_column(primary_key=True)
    version: Mapped[int]
    evaluator_version_id: Mapped[uuid.UUID]
    train_run_id: Mapped[uuid.UUID | None]
    validation_run_id: Mapped[uuid.UUID | None]
    validation_matches: Mapped[int]
    validation_labels: Mapped[int]
    train_disagreements: Mapped[int]

    @classmethod
    def from_domain(
        cls, auto_run_id: uuid.UUID, item: CalibrationAutoRunRound
    ) -> "CalibrationAutoRunRoundORM":
        """Build a row from a domain round.

        Args:
            auto_run_id: Id of the auto run.
            item: Round to store.

        Returns:
            Row without timestamps set.
        """
        return cls(
            auto_run_id=auto_run_id,
            round=item.round,
            version=item.version,
            evaluator_version_id=item.evaluator_version_id,
            train_run_id=item.train_run_id,
            validation_run_id=item.validation_run_id,
            validation_matches=item.validation_matches,
            validation_labels=item.validation_labels,
            train_disagreements=item.train_disagreements,
        )

    def to_domain(self) -> CalibrationAutoRunRound:
        """Build a domain round from this row.

        Returns:
            Round with its creation time set.
        """
        return CalibrationAutoRunRound(
            round=self.round,
            version=self.version,
            evaluator_version_id=self.evaluator_version_id,
            train_run_id=self.train_run_id,
            validation_run_id=self.validation_run_id,
            validation_matches=self.validation_matches,
            validation_labels=self.validation_labels,
            train_disagreements=self.train_disagreements,
            created=self.created,
        )
