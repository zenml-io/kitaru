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
"""Evaluator expectation ORM model."""

import uuid

from sqlalchemy import (
    CheckConstraint,
    Double,
    ForeignKeyConstraint,
    Index,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.adapters.db.orm.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
)
from kitaru.server.adapters.db.orm.orm_utils import (
    check_constraint_name,
    foreign_key_name,
    index_name,
    unique_constraint_name,
)
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.names import MAX_NAME_LENGTH

ENUM_LENGTH = 16

EVALUATOR_EXPECTATION_OWNER_ID_FOREIGN_KEY = foreign_key_name(
    "evaluator_expectation", ["owner_id"]
)
EVALUATOR_EXPECTATION_EVALUATOR_ID_FOREIGN_KEY = foreign_key_name(
    "evaluator_expectation", ["evaluator_id"]
)
EVALUATOR_EXPECTATION_SESSION_ID_FOREIGN_KEY = foreign_key_name(
    "evaluator_expectation", ["session_id"]
)
EVALUATOR_EXPECTATION_EVALUATOR_ID_SESSION_ID_NAME_UNIQUE_CONSTRAINT = (
    unique_constraint_name(
        "evaluator_expectation", ["evaluator_id", "session_id", "name"]
    )
)
EVALUATOR_EXPECTATION_OUTCOME_CHECK_CONSTRAINT = check_constraint_name(
    "evaluator_expectation", ["score", "value", "passed"]
)
EVALUATOR_EXPECTATION_TOLERANCE_CHECK_CONSTRAINT = check_constraint_name(
    "evaluator_expectation", ["tolerance", "score"]
)
EVALUATOR_EXPECTATION_OWNER_ID_INDEX = index_name("evaluator_expectation", ["owner_id"])
EVALUATOR_EXPECTATION_SESSION_ID_INDEX = index_name(
    "evaluator_expectation", ["session_id"]
)


class EvaluatorExpectationORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Evaluator expectation table."""

    __tablename__ = "evaluator_expectation"
    __table_args__ = (
        ForeignKeyConstraint(
            ["owner_id"],
            ["account.id"],
            name=EVALUATOR_EXPECTATION_OWNER_ID_FOREIGN_KEY,
        ),
        ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name=EVALUATOR_EXPECTATION_EVALUATOR_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["session_id"],
            ["session.id"],
            name=EVALUATOR_EXPECTATION_SESSION_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "evaluator_id",
            "session_id",
            "name",
            name=EVALUATOR_EXPECTATION_EVALUATOR_ID_SESSION_ID_NAME_UNIQUE_CONSTRAINT,
        ),
        # Mirror the domain invariants so concurrent partial updates can never
        # commit a row that fails to load.
        CheckConstraint(
            "score IS NOT NULL OR value IS NOT NULL OR passed IS NOT NULL",
            name=EVALUATOR_EXPECTATION_OUTCOME_CHECK_CONSTRAINT,
        ),
        CheckConstraint(
            "tolerance IS NULL OR score IS NOT NULL",
            name=EVALUATOR_EXPECTATION_TOLERANCE_CHECK_CONSTRAINT,
        ),
        Index(EVALUATOR_EXPECTATION_OWNER_ID_INDEX, "owner_id"),
        Index(EVALUATOR_EXPECTATION_SESSION_ID_INDEX, "session_id"),
    )

    owner_id: Mapped[uuid.UUID]
    evaluator_id: Mapped[uuid.UUID]
    session_id: Mapped[uuid.UUID]
    name: Mapped[str] = mapped_column(String(MAX_NAME_LENGTH))
    score: Mapped[float | None] = mapped_column(Double)
    value: Mapped[str | None] = mapped_column(Text)
    passed: Mapped[bool | None]
    tolerance: Mapped[float | None] = mapped_column(Double)
    note: Mapped[str | None] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    source: Mapped[str] = mapped_column(String(ENUM_LENGTH))
    split: Mapped[str] = mapped_column(String(ENUM_LENGTH))

    @classmethod
    def column_values(cls, expectation: EvaluatorExpectation) -> dict[str, object]:
        """Map a domain evaluator expectation to its column values, id included.

        Args:
            expectation: Evaluator expectation to store.

        Returns:
            Column values keyed by column name.
        """
        return {
            "id": expectation.id,
            "owner_id": expectation.owner_id,
            "evaluator_id": expectation.evaluator_id,
            "session_id": expectation.session_id,
            "name": expectation.name,
            "score": expectation.score,
            "value": expectation.value,
            "passed": expectation.passed,
            "tolerance": expectation.tolerance,
            "note": expectation.note,
            "status": expectation.status.value,
            "source": expectation.source.value,
            "split": expectation.split.value,
        }

    @classmethod
    def from_domain(
        cls, expectation: EvaluatorExpectation
    ) -> "EvaluatorExpectationORM":
        """Build a row from a domain evaluator expectation.

        Args:
            expectation: Evaluator expectation to store.

        Returns:
            Row without timestamps set.
        """
        return cls(**cls.column_values(expectation))

    def to_domain(self) -> EvaluatorExpectation:
        """Build a domain evaluator expectation from this row.

        Returns:
            Evaluator expectation with timestamps set.
        """
        return EvaluatorExpectation(
            id=self.id,
            owner_id=self.owner_id,
            evaluator_id=self.evaluator_id,
            session_id=self.session_id,
            name=self.name,
            score=self.score,
            value=self.value,
            passed=self.passed,
            tolerance=self.tolerance,
            note=self.note,
            status=ExpectationStatus(self.status),
            source=ExpectationSource(self.source),
            split=ExpectationSplit(self.split),
            created=self.created,
            updated=self.updated,
        )
