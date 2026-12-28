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
"""Plugin and plugin version ORM tables."""

import uuid
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    ForeignKeyConstraint,
    Index,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.plugin import PluginVersionState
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
from kitaru.server.domain.names import MAX_NAME_LENGTH
from kitaru.server.domain.plugin import (
    MAX_REQUIREMENT_LENGTH,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginSource,
    PluginVersion,
    ScriptPluginSource,
)

PLUGIN_KIND_NAME_UNIQUE_CONSTRAINT = unique_constraint_name("plugin", ["kind", "name"])
PLUGIN_OWNER_ID_FOREIGN_KEY = foreign_key_name("plugin", ["owner_id"])
PLUGIN_OWNER_ID_INDEX = index_name("plugin", ["owner_id"])
PLUGIN_KIND_PROVIDER_INDEX = index_name("plugin", ["kind", "provider"])
PLUGIN_AGENT_ID_FOREIGN_KEY = foreign_key_name("plugin", ["agent_id"])
PLUGIN_AGENT_ID_INDEX = index_name("plugin", ["agent_id"])


class PluginORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Plugin table."""

    __tablename__ = "plugin"
    __table_args__ = (
        UniqueConstraint("kind", "name", name=PLUGIN_KIND_NAME_UNIQUE_CONSTRAINT),
        ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name=PLUGIN_OWNER_ID_FOREIGN_KEY
        ),
        ForeignKeyConstraint(
            ["agent_id"],
            ["agent.id"],
            name=PLUGIN_AGENT_ID_FOREIGN_KEY,
            ondelete="SET NULL",
        ),
        Index(PLUGIN_OWNER_ID_INDEX, "owner_id"),
        Index(PLUGIN_KIND_PROVIDER_INDEX, "kind", "provider"),
        Index(PLUGIN_AGENT_ID_INDEX, "agent_id"),
    )

    owner_id: Mapped[uuid.UUID | None]
    kind: Mapped[str] = mapped_column(String(32))
    name: Mapped[str] = mapped_column(String(MAX_NAME_LENGTH))
    description: Mapped[str | None] = mapped_column(Text)
    provider: Mapped[str | None] = mapped_column(String(MAX_NAME_LENGTH))
    logo_url: Mapped[str | None] = mapped_column(Text)
    metadata_: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB)
    connection_schema: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True)
    )
    latest_version: Mapped[int]
    # Servers from before the version lifecycle still insert plugins during
    # a rolling upgrade, so the database fills in the pointer for them.
    current_version: Mapped[int] = mapped_column(server_default=text("0"))
    agent_id: Mapped[uuid.UUID | None]

    @classmethod
    def from_domain(cls, plugin: Plugin) -> "PluginORM":
        """Build a row from a domain plugin.

        Args:
            plugin: Plugin to store.

        Returns:
            Row without timestamps set.
        """
        return cls(
            id=plugin.id,
            owner_id=plugin.owner_id,
            kind=plugin.kind.value,
            name=plugin.name,
            description=plugin.description,
            provider=plugin.provider,
            logo_url=plugin.logo_url,
            metadata_=plugin.metadata,
            connection_schema=plugin.connection_schema,
            latest_version=plugin.latest_version,
            current_version=plugin.current_version,
            agent_id=plugin.agent_id,
        )

    def to_domain(self) -> Plugin:
        """Build a domain plugin from this row.

        Returns:
            Plugin with timestamps set.
        """
        return Plugin(
            id=self.id,
            owner_id=self.owner_id,
            kind=PluginKind(self.kind),
            name=self.name,
            description=self.description,
            provider=self.provider,
            logo_url=self.logo_url,
            metadata=self.metadata_,
            connection_schema=self.connection_schema,
            latest_version=self.latest_version,
            current_version=self.current_version,
            agent_id=self.agent_id,
            created=self.created,
            updated=self.updated,
        )


PLUGIN_VERSION_PLUGIN_ID_VERSION_UNIQUE_CONSTRAINT = unique_constraint_name(
    "plugin_version", ["plugin_id", "version"]
)
PLUGIN_VERSION_PLUGIN_ID_FOREIGN_KEY = foreign_key_name("plugin_version", ["plugin_id"])
PLUGIN_VERSION_BLOB_ID_FOREIGN_KEY = foreign_key_name("plugin_version", ["blob_id"])
PLUGIN_VERSION_SOURCE_CHECK_CONSTRAINT = check_constraint_name(
    "plugin_version", ["type", "blob_id", "requirement"]
)
PLUGIN_VERSION_SPEC_CHECK_CONSTRAINT = check_constraint_name(
    "plugin_version", ["spec", "spec_origin"]
)
PLUGIN_VERSION_STATE_CHECK_CONSTRAINT = check_constraint_name(
    "plugin_version", ["state"]
)
_PLUGIN_VERSION_SPEC_CHECK_SQL = "(spec IS NULL) = (spec_origin IS NULL)"
_PLUGIN_VERSION_STATE_CHECK_SQL = "state IN ({})".format(
    ", ".join(f"'{state.value}'" for state in PluginVersionState)
)
_PLUGIN_VERSION_SOURCE_CHECK_SQL = (
    "(type = 'script' AND blob_id IS NOT NULL AND requirement IS NULL) "
    "OR (type = 'package' AND blob_id IS NULL AND requirement IS NOT NULL)"
)


class PluginVersionORM(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Plugin version table."""

    __tablename__ = "plugin_version"
    __table_args__ = (
        UniqueConstraint(
            "plugin_id",
            "version",
            name=PLUGIN_VERSION_PLUGIN_ID_VERSION_UNIQUE_CONSTRAINT,
        ),
        ForeignKeyConstraint(
            ["plugin_id"],
            ["plugin.id"],
            name=PLUGIN_VERSION_PLUGIN_ID_FOREIGN_KEY,
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["blob_id"], ["blob.id"], name=PLUGIN_VERSION_BLOB_ID_FOREIGN_KEY
        ),
        CheckConstraint(
            _PLUGIN_VERSION_SOURCE_CHECK_SQL,
            name=PLUGIN_VERSION_SOURCE_CHECK_CONSTRAINT,
        ),
        CheckConstraint(
            _PLUGIN_VERSION_SPEC_CHECK_SQL,
            name=PLUGIN_VERSION_SPEC_CHECK_CONSTRAINT,
        ),
        CheckConstraint(
            _PLUGIN_VERSION_STATE_CHECK_SQL,
            name=PLUGIN_VERSION_STATE_CHECK_CONSTRAINT,
        ),
    )

    plugin_id: Mapped[uuid.UUID]
    version: Mapped[int]
    display_version: Mapped[str | None] = mapped_column(String(255))
    description: Mapped[str | None] = mapped_column(Text)
    # Discriminates the flattened source union: "script" populates blob_id,
    # "package" populates requirement, exactly one of the two is set.
    type: Mapped[str] = mapped_column(String(16))
    blob_id: Mapped[uuid.UUID | None]
    requirement: Mapped[str | None] = mapped_column(String(MAX_REQUIREMENT_LENGTH))
    entrypoint: Mapped[str] = mapped_column(Text)
    # Only evaluator versions carry a spec, the check constraint keeps the
    # origin set exactly when the spec is.
    spec: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    spec_origin: Mapped[str | None] = mapped_column(String(16))
    calibrated_from: Mapped[int | None]
    # Servers from before the version lifecycle still insert versions during
    # a rolling upgrade, and every version they register is accepted.
    state: Mapped[str] = mapped_column(
        String(16), server_default=text(f"'{PluginVersionState.ACCEPTED.value}'")
    )
    change_request: Mapped[str | None] = mapped_column(Text)
    decision_note: Mapped[str | None] = mapped_column(Text)

    @classmethod
    def from_domain(
        cls,
        plugin_id: uuid.UUID,
        version: int,
        display_version: str | None,
        source: PluginSource,
        spec: EvaluatorSpec | None,
        description: str | None = None,
        calibrated_from: int | None = None,
        state: PluginVersionState = PluginVersionState.ACCEPTED,
        spec_origin: EvaluatorSpecOrigin = EvaluatorSpecOrigin.DECLARED,
    ) -> "PluginVersionORM":
        """Build a row from a plugin id, version number, code source, and spec.

        Args:
            plugin_id: Id of the owning plugin.
            version: Server-assigned version number.
            display_version: Human-readable designator.
            source: Plugin code source.
            spec: Evaluator spec, None for other plugin kinds.
            description: What changed in this version.
            calibrated_from: Version number of the same evaluator this
                version was calibrated from.
            state: Lifecycle state.
            spec_origin: Where the spec came from, ignored without a spec.

        Returns:
            Row without timestamps set.
        """
        row = cls(
            plugin_id=plugin_id,
            version=version,
            display_version=display_version,
            description=description,
            calibrated_from=calibrated_from,
            state=state.value,
        )
        row.set_source(source)
        row.set_spec(spec, spec_origin if spec else None)
        return row

    def set_source(self, source: PluginSource) -> None:
        """Store a code source in the flattened source columns.

        Args:
            source: Plugin code source.
        """
        self.entrypoint = source.entrypoint
        if isinstance(source, ScriptPluginSource):
            self.type = "script"
            self.blob_id = source.blob_id
            self.requirement = None
        else:
            self.type = "package"
            self.blob_id = None
            self.requirement = source.requirement

    def set_spec(
        self, spec: EvaluatorSpec | None, origin: EvaluatorSpecOrigin | None
    ) -> None:
        """Store a spec and its origin.

        Args:
            spec: Spec to store, None to clear it.
            origin: Where the spec came from.
        """
        self.spec = spec.model_dump(mode="json") if spec is not None else None
        self.spec_origin = origin.value if origin is not None else None

    def to_domain(self) -> PluginVersion:
        """Build a domain plugin version from this row.

        Returns:
            Plugin version with timestamps set.
        """
        source: PluginSource
        if self.type == "script":
            assert self.blob_id is not None
            source = ScriptPluginSource(
                blob_id=self.blob_id,
                entrypoint=self.entrypoint,
            )
        else:
            assert self.requirement is not None
            source = PackagePluginSource(
                requirement=self.requirement,
                entrypoint=self.entrypoint,
            )
        return PluginVersion(
            id=self.id,
            plugin_id=self.plugin_id,
            version=self.version,
            display_version=self.display_version,
            description=self.description,
            source=source,
            spec=EvaluatorSpec.model_validate(self.spec)
            if self.spec is not None
            else None,
            spec_origin=EvaluatorSpecOrigin(self.spec_origin)
            if self.spec_origin is not None
            else None,
            calibrated_from=self.calibrated_from,
            state=PluginVersionState(self.state),
            change_request=self.change_request,
            decision_note=self.decision_note,
            created=self.created,
            updated=self.updated,
        )
