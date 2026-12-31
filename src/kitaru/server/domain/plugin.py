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
"""Plugin registry entities, code sources, and errors."""

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal

from packaging.requirements import InvalidRequirement, Requirement
from pydantic import AfterValidator, Field, model_validator

from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.base import FrozenModel
from kitaru.server.domain.base import (
    ConflictError,
    DomainModel,
    ForbiddenError,
    NotFoundError,
    ValidationError,
)
from kitaru.server.domain.evaluator_spec import (
    EvaluatorSpecNotAllowed,
    EvaluatorSpecRequired,
    check_declared_spec,
)
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.names import (
    NAMESPACE_SEPARATOR,
    RESERVED_NAMESPACE,
    NamespacedName,
    VersionName,
)
from kitaru.source_refs import parse_source_ref

MAX_REQUIREMENT_LENGTH = 255


class PluginKind(StrEnum):
    """Plugin kind."""

    EVALUATOR = "evaluator"
    IMPORTER = "importer"
    ANALYZER = "analyzer"


class PluginNotFound(NotFoundError):
    """Raised when a plugin lookup does not resolve."""

    def __init__(self, plugin: uuid.UUID | str) -> None:
        """Initialize the error.

        Args:
            plugin: Id or name of the missing plugin.
        """
        super().__init__(f"Plugin {plugin} was not found")


class DuplicatePluginName(ConflictError):
    """Raised when a plugin name is already registered for its kind."""

    def __init__(self, kind: PluginKind, name: str) -> None:
        """Initialize the error.

        Args:
            kind: Kind the name is already registered under.
            name: Name that is already registered.
        """
        super().__init__(
            f"{kind.value.capitalize()} name '{name}' is already registered"
        )


class ReservedPluginName(ValidationError):
    """Raised when a plugin name uses the reserved namespace."""

    def __init__(self, name: str) -> None:
        """Initialize the error.

        Args:
            name: Name that uses the reserved namespace.
        """
        super().__init__(
            f"Plugin name '{name}' uses the reserved namespace '{RESERVED_NAMESPACE}'"
        )


class DefaultPluginReadOnly(ForbiddenError):
    """Modification of a server-managed default plugin is forbidden."""

    def __init__(self, name: str) -> None:
        """Initialize the error for the default plugin name."""
        super().__init__(f"Default plugin '{name}' is read-only")


class DuplicatePluginVersion(ConflictError):
    """Raised when a plugin version number is already registered."""

    def __init__(self, plugin_id: uuid.UUID, version: int) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            version: Version number that is already registered.
        """
        super().__init__(
            f"Version {version} of plugin {plugin_id} is already registered"
        )


class PluginVersionNotFound(NotFoundError):
    """Raised when a plugin version lookup does not resolve."""

    def __init__(self, plugin_id: uuid.UUID, version: int) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            version: Missing version number.
        """
        super().__init__(f"Version {version} of plugin {plugin_id} was not found")


class PluginVersionIdNotFound(NotFoundError):
    """Raised when a plugin version lookup by id does not resolve."""

    def __init__(self, plugin_version_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            plugin_version_id: Id of the missing plugin version.
        """
        super().__init__(f"Plugin version {plugin_version_id} was not found")


class InvalidPluginAgentScope(ValidationError):
    """Raised when a plugin kind that does not carry an agent id has one set."""

    def __init__(self, kind: PluginKind) -> None:
        """Initialize the error.

        Args:
            kind: Kind that does not carry an agent id.
        """
        super().__init__(f"{kind.value.capitalize()} plugins do not carry an agent id")


class InvalidCalibratedFrom(ValidationError):
    """Raised when a new version names a calibration source it cannot have."""

    def __init__(self, plugin_id: uuid.UUID, calibrated_from: int) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin the new version belongs to.
            calibrated_from: Version number the new version names as its source.
        """
        super().__init__(
            f"calibrated_from {calibrated_from} is not an existing version of "
            f"plugin {plugin_id}"
        )


class CalibratedFromNotAllowed(ValidationError):
    """Raised when a version of a plugin other than an evaluator names one."""

    def __init__(self, kind: str) -> None:
        """Initialize the error.

        Args:
            kind: Plugin kind of the version.
        """
        super().__init__(f"A {kind} version does not take calibrated_from")


class DraftsNotAllowed(ValidationError):
    """Raised when a draft is requested for a plugin other than an evaluator."""

    def __init__(self, kind: PluginKind) -> None:
        """Initialize the error.

        Args:
            kind: Kind of the plugin.
        """
        super().__init__(f"{kind.value.capitalize()} plugins do not take drafts")


class InvalidPluginVersionState(ConflictError):
    """Raised when a version's lifecycle state does not allow an operation."""

    def __init__(
        self, plugin_id: uuid.UUID, version: int, state: PluginVersionState, action: str
    ) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            state: Current state of the version.
            action: What was attempted, as a verb phrase.
        """
        super().__init__(
            f"Version {version} of plugin {plugin_id} is {state.value} and cannot "
            f"{action}"
        )


class CurrentPluginVersionRejection(ConflictError):
    """Raised when the plugin's current version is rejected."""

    def __init__(self, plugin_id: uuid.UUID, version: int) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            version: Current version number.
        """
        super().__init__(
            f"Version {version} is the current version of plugin {plugin_id} and "
            "cannot be rejected; accept another version first"
        )


class UnconfirmedPluginVersionRollback(ConflictError):
    """Raised when accepting a version would replace the current one unasked."""

    def __init__(
        self, plugin_id: uuid.UUID, version: int, current_version: int, reason: str
    ) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            version: Version number being accepted.
            current_version: Current version number.
            reason: Why accepting the version is a rollback.
        """
        super().__init__(
            f"Accepting version {version} of plugin {plugin_id} would replace "
            f"current version {current_version}, but {reason}. Draft again from "
            f"version {current_version}, or pass rollback=true to replace it anyway"
        )


class StalePluginCurrentVersion(ConflictError):
    """Raised when the current version changed since the caller read it."""

    def __init__(
        self, plugin_id: uuid.UUID, expected_version: int, current_version: int
    ) -> None:
        """Initialize the error.

        Args:
            plugin_id: Id of the plugin.
            expected_version: Current version number the caller read.
            current_version: Current version number now.
        """
        super().__init__(
            f"The current version of plugin {plugin_id} is now {current_version}, "
            f"not {expected_version}. Read the evaluator again before deciding"
        )


class InvalidPluginRequirement(ValidationError):
    """Raised when a package plugin requirement fails validation."""


class IncompatiblePluginVersion(ValidationError):
    """Raised when a built-in plugin version cannot run on this server."""

    def __init__(
        self,
        plugin_name: str,
        version: int,
        distribution: str,
        package_version: str,
        latest_version: int,
    ) -> None:
        """Initialize the error.

        Args:
            plugin_name: Built-in plugin name.
            version: Plugin version number that cannot run.
            distribution: Pinned distribution name.
            package_version: Pinned distribution version.
            latest_version: Plugin's latest version number.
        """
        super().__init__(
            f"{plugin_name}@{version} uses {distribution} {package_version}, which is "
            "incompatible with this server. "
            f"Use {plugin_name}@latest (currently @{latest_version})."
        )


class InvalidPluginEntrypoint(ValidationError):
    """Raised when a plugin entrypoint fails validation."""


def validate_requirement(value: str) -> str:
    """Validate a package plugin requirement as an exact pin.

    Args:
        value: Requirement string to validate.

    Raises:
        InvalidPluginRequirement: ``value`` is not a valid PEP 508
            requirement, exceeds the length limit, references a URL, carries
            a marker, or does not pin exactly one non-wildcard ``==``
            version.

    Returns:
        Validated requirement.
    """
    if len(value) > MAX_REQUIREMENT_LENGTH:
        raise InvalidPluginRequirement(
            f"Requirement exceeds {MAX_REQUIREMENT_LENGTH} characters"
        )
    try:
        parsed = Requirement(value)
    except InvalidRequirement as exc:
        raise InvalidPluginRequirement(
            f"Requirement '{value}' is not a valid PEP 508 requirement"
        ) from exc
    if parsed.url is not None:
        raise InvalidPluginRequirement(
            f"Requirement '{value}' must not reference a URL"
        )
    if parsed.marker is not None:
        raise InvalidPluginRequirement(f"Requirement '{value}' must not carry a marker")
    specifiers = list(parsed.specifier)
    if len(specifiers) != 1 or specifiers[0].operator != "==":
        raise InvalidPluginRequirement(
            f"Requirement '{value}' must pin exactly one '==' version"
        )
    if "*" in specifiers[0].version:
        raise InvalidPluginRequirement(
            f"Requirement '{value}' version must not contain '*'"
        )
    return value


PluginRequirement = Annotated[str, AfterValidator(validate_requirement)]


def validate_package_entrypoint(value: str) -> str:
    """Validate a package plugin entrypoint as a module:attribute reference.

    Args:
        value: Entrypoint string to validate.

    Raises:
        InvalidPluginEntrypoint: ``value`` is not a well-formed
            ``module:attribute`` reference.

    Returns:
        Validated entrypoint.
    """
    try:
        parse_source_ref(value)
    except ValueError as exc:
        raise InvalidPluginEntrypoint(str(exc)) from exc
    return value


PackageEntrypoint = Annotated[str, AfterValidator(validate_package_entrypoint)]


def validate_script_entrypoint(value: str) -> str:
    """Validate a script plugin entrypoint as a bare attribute name.

    Args:
        value: Entrypoint string to validate.

    Raises:
        InvalidPluginEntrypoint: ``value`` is empty or contains a colon.

    Returns:
        Validated entrypoint.
    """
    if not value or ":" in value:
        raise InvalidPluginEntrypoint(
            f"Invalid script entrypoint '{value}', expected a bare attribute name"
        )
    return value


ScriptEntrypoint = Annotated[str, AfterValidator(validate_script_entrypoint)]


class ScriptPluginSource(FrozenModel):
    """Script plugin source."""

    type: Literal["script"] = "script"
    blob_id: uuid.UUID
    entrypoint: ScriptEntrypoint


class PackagePluginSource(FrozenModel):
    """Package plugin source."""

    type: Literal["package"] = "package"
    requirement: PluginRequirement
    entrypoint: PackageEntrypoint


PluginSource = Annotated[
    ScriptPluginSource | PackagePluginSource, Field(discriminator="type")
]


class Plugin(DomainModel):
    """Plugin."""

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID | None
    kind: PluginKind
    name: NamespacedName
    description: str | None = None
    provider: str | None = None
    logo_url: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    connection_schema: dict[str, Any] | None = None
    latest_version: int = 0
    current_version: int = 0
    agent_id: uuid.UUID | None = None
    created: datetime | None = None
    updated: datetime | None = None

    def check_modify(self) -> None:
        """Reject changes to plugins provided by server bootstrap.

        Raises:
            DefaultPluginReadOnly: The plugin uses the reserved namespace.
        """
        if self.name.startswith(RESERVED_NAMESPACE + NAMESPACE_SEPARATOR):
            raise DefaultPluginReadOnly(self.name)

    def check_version_spec(self, spec: EvaluatorSpec | None) -> None:
        """Require a declared spec on an evaluator version and none on others.

        Args:
            spec: Spec the new version declares.

        Raises:
            EvaluatorSpecRequired: The plugin is an evaluator and the spec is
                missing.
            EvaluatorSpecNotAllowed: The plugin is not an evaluator and a spec
                is set.
            InvalidEvaluatorSpec: The declared spec is incomplete.
        """
        if self.kind is not PluginKind.EVALUATOR:
            if spec is not None:
                raise EvaluatorSpecNotAllowed(self.kind.value)
            return
        if spec is None:
            raise EvaluatorSpecRequired
        check_declared_spec(spec)

    def check_calibrated_from(self, calibrated_from: int | None) -> None:
        """Require the calibration source to be an existing version of this plugin.

        Args:
            calibrated_from: Version number the new version was calibrated
                from, None when it was not.

        Raises:
            CalibratedFromNotAllowed: The plugin is not an evaluator and a
                source is set.
            InvalidCalibratedFrom: No version with this number exists.
        """
        if calibrated_from is None:
            return
        if self.kind is not PluginKind.EVALUATOR:
            raise CalibratedFromNotAllowed(self.kind.value)
        # Versions are numbered from 1 without gaps and never deleted on their
        # own, so every number up to latest_version exists, and the new
        # version's number is always higher.
        if not 1 <= calibrated_from <= self.latest_version:
            raise InvalidCalibratedFrom(self.id, calibrated_from)

    def check_drafts_allowed(self) -> None:
        """Require an evaluator, the only plugin kind with drafts.

        Raises:
            DraftsNotAllowed: The plugin is not an evaluator.
        """
        if self.kind is not PluginKind.EVALUATOR:
            raise DraftsNotAllowed(self.kind)

    def get_default_version(self, version: int | None) -> int:
        """Pick the version number a run uses.

        Args:
            version: Explicit version number, None picks the current version.

        Returns:
            The explicit number, else the current version number.
        """
        return version if version is not None else self.current_version

    def update_current_version(self, plugin_version: "PluginVersion") -> None:
        """Make an accepted version of this plugin the current one.

        Args:
            plugin_version: Version to make current.

        Raises:
            InvalidPluginVersionState: The version is not accepted.
        """
        assert plugin_version.plugin_id == self.id
        if plugin_version.state is not PluginVersionState.ACCEPTED:
            raise InvalidPluginVersionState(
                self.id,
                plugin_version.version,
                plugin_version.state,
                "become the current version",
            )
        self.current_version = plugin_version.version

    def check_current_version(self, expected_version: int | None) -> None:
        """Require the current version a caller read before deciding.

        Args:
            expected_version: Current version number the caller read, None
                skips the check.

        Raises:
            StalePluginCurrentVersion: The current version changed since.
        """
        if expected_version is not None and expected_version != self.current_version:
            raise StalePluginCurrentVersion(
                self.id, expected_version, self.current_version
            )

    def check_acceptance(self, plugin_version: "PluginVersion", rollback: bool) -> None:
        """Require a confirmed rollback for an acceptance that drops newer work.

        Accepting the current version again, or a version drafted from the
        current one, needs no confirmation. Any other acceptance replaces the
        current version with one that does not build on it.

        Args:
            plugin_version: Version to accept.
            rollback: Whether the caller confirmed replacing the current
                version.

        Raises:
            UnconfirmedPluginVersionRollback: The acceptance replaces the
                current version and rollback is False.
        """
        assert plugin_version.plugin_id == self.id
        if rollback or plugin_version.version == self.current_version:
            return
        if plugin_version.state in (
            PluginVersionState.ACCEPTED,
            PluginVersionState.REJECTED,
        ):
            reason = f"version {plugin_version.version} was already decided on"
        elif plugin_version.calibrated_from != self.current_version:
            reason = (
                f"version {plugin_version.version} was drafted from version "
                f"{plugin_version.calibrated_from}, not from the current version"
            )
        else:
            return
        raise UnconfirmedPluginVersionRollback(
            self.id, plugin_version.version, self.current_version, reason
        )

    @model_validator(mode="after")
    def _check_agent_id(self) -> "Plugin":
        """Reject an agent id on an importer or analyzer plugin.

        Raises:
            InvalidPluginAgentScope: The kind is importer or analyzer and
                agent_id is set.

        Returns:
            The validated plugin.
        """
        if (
            self.kind in (PluginKind.IMPORTER, PluginKind.ANALYZER)
            and self.agent_id is not None
        ):
            raise InvalidPluginAgentScope(self.kind)
        return self

    def update_description(self, description: str | None) -> None:
        """Set a new plugin description.

        Args:
            description: New description.
        """
        self.description = description

    def update_logo_url(self, logo_url: str | None) -> None:
        """Set a new plugin logo URL.

        Args:
            logo_url: New logo URL.
        """
        self.logo_url = logo_url

    def update_metadata(self, metadata: dict[str, Any]) -> None:
        """Set new plugin metadata.

        Args:
            metadata: New metadata.
        """
        self.metadata = metadata

    def update_connection_schema(
        self, connection_schema: dict[str, Any] | None
    ) -> None:
        """Set a new plugin connection schema.

        Args:
            connection_schema: New connection schema.
        """
        self.connection_schema = connection_schema

    def get_connection_keys(self) -> set[str]:
        """Get the property names of the connection schema.

        Returns:
            Property names, empty without a schema.
        """
        properties = (self.connection_schema or {}).get("properties")
        return set(properties) if isinstance(properties, dict) else set()


class PluginVersion(DomainModel):
    """Plugin version."""

    id: uuid.UUID = Field(default_factory=uuid7)
    plugin_id: uuid.UUID
    version: int
    display_version: VersionName | None = None
    description: str | None = None
    source: PluginSource
    spec: EvaluatorSpec | None = None
    spec_origin: EvaluatorSpecOrigin | None = None
    calibrated_from: int | None = None
    state: PluginVersionState = PluginVersionState.ACCEPTED
    change_request: str | None = None
    decision_note: str | None = None
    created: datetime | None = None
    updated: datetime | None = None

    @model_validator(mode="after")
    def _check_spec_origin(self) -> "PluginVersion":
        """Require an origin exactly when a spec is set.

        Raises:
            ValueError: Only one of spec and spec_origin is set.

        Returns:
            The validated version.
        """
        if (self.spec is None) != (self.spec_origin is None):
            raise ValueError("spec and spec_origin must be set together")
        return self

    def update_display_version(self, display_version: VersionName | None) -> None:
        """Set a new display version.

        Args:
            display_version: New display version.
        """
        self.display_version = display_version

    def update_description(self, description: str | None) -> None:
        """Set a new version description.

        Args:
            description: New description, None clears it.
        """
        self.description = description

    def update_decision_note(self, note: str | None) -> None:
        """Set why the version was turned down.

        Args:
            note: New note, None clears it.

        Raises:
            InvalidPluginVersionState: The version was not rejected or
                discarded.
        """
        if self.state not in (
            PluginVersionState.REJECTED,
            PluginVersionState.DISCARDED,
        ):
            self._raise_state("have a note on why it was turned down")
        self.decision_note = note

    def update_spec(self, spec: EvaluatorSpec) -> None:
        """Replace the spec with a declared one.

        Args:
            spec: New declared spec.
        """
        check_declared_spec(spec)
        # Write both fields at once because validate_assignment checks their
        # pairing after every single assignment, which fails from no spec.
        self.__dict__.update(spec=spec, spec_origin=EvaluatorSpecOrigin.DECLARED)
        self.__pydantic_fields_set__.update(("spec", "spec_origin"))

    def _raise_state(self, action: str) -> None:
        """Raise the state conflict for an action this state does not allow.

        Args:
            action: What was attempted, as a verb phrase.

        Raises:
            InvalidPluginVersionState: Always.
        """
        raise InvalidPluginVersionState(
            self.plugin_id, self.version, self.state, action
        )

    def is_editable(self) -> bool:
        """Tell whether the version's code and spec may still change.

        Returns:
            True while the version is being written or is an unrun draft.
        """
        return self.state in (PluginVersionState.WRITING, PluginVersionState.DRAFT)

    def check_editable(self) -> None:
        """Require a version whose code and spec may still change.

        Raises:
            InvalidPluginVersionState: The version has run or was decided on.
        """
        if not self.is_editable():
            self._raise_state("be edited; create a new draft from it instead")

    def check_runnable(self) -> None:
        """Require a version that may run, meaning its code is locked.

        Raises:
            InvalidPluginVersionState: The version is still being written,
                is an unrun draft, or was discarded.
        """
        if self.state is PluginVersionState.WRITING:
            self._raise_state("run while it is being written")
        if self.state is PluginVersionState.DRAFT:
            self._raise_state("run outside calibration; calibrate it to lock it")
        if self.state is PluginVersionState.DISCARDED:
            self._raise_state("run")

    def check_draft_base(self) -> None:
        """Require a version a new draft may start from.

        Raises:
            InvalidPluginVersionState: The version is still being written.
        """
        if self.state is PluginVersionState.WRITING:
            self._raise_state("be drafted from while it is being written")

    def update_source(self, source: PluginSource) -> None:
        """Replace the code of an editable version.

        Args:
            source: New code source.

        Raises:
            InvalidPluginVersionState: The version is no longer editable.
        """
        self.check_editable()
        self.source = source

    def mark_ready(self) -> None:
        """Mark a version being written as a draft ready to run.

        An unrun draft stays a draft, so retrying is safe.

        Raises:
            InvalidPluginVersionState: The version has run or was decided on.
        """
        self.check_editable()
        self.state = PluginVersionState.DRAFT
        self.change_request = None

    def request_changes(self, request: str) -> None:
        """Send a draft back to writing with the changes a person asked for.

        Writing cannot run, so the draft cannot be calibrated while the
        changes are being made. Marking it ready again clears the request.

        Args:
            request: Changes the person asked for.

        Raises:
            InvalidPluginVersionState: The version has run or was decided on.
        """
        self.check_editable()
        self.state = PluginVersionState.WRITING
        self.change_request = request

    def check_comparable(self) -> None:
        """Require a version that may still be compared to decide on it.

        Raises:
            InvalidPluginVersionState: The version was rejected.
        """
        if self.state is PluginVersionState.REJECTED:
            self._raise_state(
                "be calibrated on train or validation; create a new draft instead"
            )

    def lock_for_calibration(self) -> None:
        """Lock a draft's code because calibration is about to score it.

        Versions already locked stay as they are.

        Raises:
            InvalidPluginVersionState: The version is still being written or
                was discarded.
        """
        if self.state is PluginVersionState.WRITING:
            self._raise_state("be calibrated while it is being written")
        if self.state is PluginVersionState.DISCARDED:
            self._raise_state("be calibrated")
        if self.state is PluginVersionState.DRAFT:
            self.state = PluginVersionState.TESTED

    def accept(self) -> None:
        """Accept a version that has run.

        Raises:
            InvalidPluginVersionState: The version has not run yet or was
                discarded.
        """
        if self.is_editable():
            self._raise_state("be accepted before it has run")
        if self.state is PluginVersionState.DISCARDED:
            self._raise_state("be accepted")
        self.state = PluginVersionState.ACCEPTED
        self.decision_note = None

    def reject(self, current_version: int, note: str | None = None) -> None:
        """Reject a version that has run, keeping its number in history.

        Args:
            current_version: The plugin's current version number.
            note: Why it was rejected, None keeps an earlier note.

        Raises:
            InvalidPluginVersionState: The version has not run yet or was
                discarded.
            CurrentPluginVersionRejection: The version is the current one.
        """
        if self.is_editable():
            self._raise_state("be rejected before it has run; discard it instead")
        if self.state is PluginVersionState.DISCARDED:
            self._raise_state("be rejected")
        if self.version == current_version:
            raise CurrentPluginVersionRejection(self.plugin_id, self.version)
        self.state = PluginVersionState.REJECTED
        if note is not None:
            self.update_decision_note(note)

    def discard(self, note: str | None = None) -> None:
        """Discard a draft that never ran, keeping its number in history.

        A discarded version stays discarded, so retrying is safe.

        Args:
            note: Why it was discarded, None keeps an earlier note.

        Raises:
            InvalidPluginVersionState: The version has run, so it is
                rejected instead.
        """
        if self.state is not PluginVersionState.DISCARDED:
            if not self.is_editable():
                self._raise_state("be discarded after it has run; reject it instead")
            self.state = PluginVersionState.DISCARDED
        if note is not None:
            self.update_decision_note(note)


class PluginConfig(FrozenModel):
    """Plugin config."""

    version: int
    params: dict[str, Any] = Field(default_factory=dict)
    provider: str | None = None
    connection_id: uuid.UUID | None = None
    requires_credentials: bool = False

    @property
    def plugin_version_id(self) -> uuid.UUID:
        """Id of the resolved plugin version."""
        raise NotImplementedError


class EvaluatorConfig(PluginConfig):
    """Evaluator config."""

    evaluator: NamespacedName
    evaluator_version_id: uuid.UUID

    @property
    def plugin_version_id(self) -> uuid.UUID:
        """Id of the resolved plugin version."""
        return self.evaluator_version_id


class AnalyzerConfig(PluginConfig):
    """Analyzer config."""

    analyzer: NamespacedName
    min_sessions: int | None = Field(default=None, ge=1)
    analyzer_version_id: uuid.UUID

    @property
    def plugin_version_id(self) -> uuid.UUID:
        """Id of the resolved plugin version."""
        return self.analyzer_version_id

    def get_min_sessions(self) -> int:
        """Return the explicit minimum or the analyzer's default."""
        if self.min_sessions is not None:
            return self.min_sessions
        if self.analyzer in {
            "kitaru/post-import-insights",
            "kitaru/openai-post-import-insights",
        }:
            return 5
        return 1
