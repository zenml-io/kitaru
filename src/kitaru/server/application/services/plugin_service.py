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
"""Plugin registry use cases, bound to one plugin kind."""

import uuid

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.interfaces.blob_repository import BlobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.plugin import (
    PluginCreate,
    PluginDraftCreate,
    PluginFilter,
    PluginUpdate,
    PluginVersionFilter,
    PluginVersionUpdate,
)
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.names import NAMESPACE_SEPARATOR, RESERVED_NAMESPACE
from kitaru.server.domain.plugin import (
    Plugin,
    PluginKind,
    PluginSource,
    PluginVersion,
    ReservedPluginName,
    ScriptPluginSource,
)


class PluginService:
    """Plugin and version registry, bound to a single plugin kind."""

    def __init__(
        self,
        kind: PluginKind,
        repository: PluginRepository,
        blob_repository: BlobRepository,
        analytics: ServerAnalytics | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            kind: Plugin kind this service manages.
            repository: Plugin repository.
            blob_repository: Blob repository, for script source validation.
            analytics: Analytics tracker, None skips tracking.
        """
        self.kind = kind
        self._repository = repository
        self._blob_repository = blob_repository
        self._analytics = analytics

    async def create_plugin(self, command: PluginCreate, actor: AuthContext) -> Plugin:
        """Create a plugin owned by the caller.

        Args:
            command: Fields for the new plugin.
            actor: Caller context.

        Raises:
            AgentNotFound: The command names an agent id and no agent has
                it.
            DuplicatePluginName: The (kind, name) pair is already registered.
            InvalidPluginAgentScope: The kind is importer and agent_id is
                set.
            ReservedPluginName: The name is under the reserved namespace.

        Returns:
            Created plugin.
        """
        if command.name.startswith(RESERVED_NAMESPACE + NAMESPACE_SEPARATOR):
            raise ReservedPluginName(command.name)
        plugin = Plugin(
            owner_id=actor.account.id,
            kind=self.kind,
            name=command.name,
            description=command.description,
            provider=command.provider,
            logo_url=command.logo_url,
            metadata=command.metadata,
            connection_schema=command.connection_schema,
            agent_id=command.agent_id,
        )
        return await self._repository.create(plugin)

    async def get_plugin(self, plugin_id: uuid.UUID, actor: AuthContext) -> Plugin:
        """Get a plugin by id.

        Args:
            plugin_id: Id of the plugin.
            actor: Caller context.

        Raises:
            PluginNotFound: No plugin has this id.

        Returns:
            Stored plugin.
        """
        _ = actor
        return await self._repository.get(plugin_id)

    async def list_plugins(
        self, plugin_filter: PluginFilter, actor: AuthContext
    ) -> tuple[list[Plugin], str | None]:
        """List plugins matching a filter.

        Args:
            plugin_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching plugins and the next cursor.
        """
        _ = actor
        return await self._repository.query(plugin_filter)

    async def update_plugin(
        self, plugin_id: uuid.UUID, update: PluginUpdate, actor: AuthContext
    ) -> Plugin:
        """Partially update a plugin.

        Args:
            plugin_id: Id of the plugin.
            update: Fields to change, omitted fields stay unchanged.
            actor: Caller context.

        Raises:
            PluginNotFound: No plugin has this id.

        Returns:
            Updated plugin.
        """
        _ = actor
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        if "description" in update.model_fields_set:
            plugin.update_description(update.description)
        if "logo_url" in update.model_fields_set:
            plugin.update_logo_url(update.logo_url)
        if "metadata" in update.model_fields_set:
            assert update.metadata is not None
            plugin.update_metadata(update.metadata)
        if "connection_schema" in update.model_fields_set:
            plugin.update_connection_schema(update.connection_schema)
        return await self._repository.update(plugin)

    async def delete_plugin(self, plugin_id: uuid.UUID, actor: AuthContext) -> None:
        """Delete a plugin, cascading its versions.

        Args:
            plugin_id: Id of the plugin.
            actor: Caller context.

        Raises:
            PluginNotFound: No plugin has this id.
        """
        _ = actor
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        await self._repository.delete(plugin_id)

    async def create_version(
        self,
        plugin_id: uuid.UUID,
        source: PluginSource,
        display_version: str | None,
        actor: AuthContext,
        spec: EvaluatorSpec | None = None,
        description: str | None = None,
        calibrated_from: int | None = None,
    ) -> PluginVersion:
        """Create a plugin version with a server-assigned version number.

        Args:
            plugin_id: Id of the plugin.
            source: Plugin code source.
            display_version: Human-readable designator.
            actor: Caller context.
            spec: Declared spec, required for evaluator versions and
                rejected for every other plugin kind.
            description: What changed in this version.
            calibrated_from: Version number of the same evaluator this
                version was calibrated from.

        Raises:
            PluginNotFound: No plugin has this id.
            BlobNotFound: The script source names an unknown blob.
            EvaluatorSpecRequired: An evaluator version carries no spec.
            EvaluatorSpecNotAllowed: A version of another kind carries one.
            InvalidEvaluatorSpec: The spec is incomplete.
            CalibratedFromNotAllowed: A version of another kind names a
                calibration source.
            InvalidCalibratedFrom: The calibration source is not an existing
                version of this plugin.

        Returns:
            Created plugin version.
        """
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        plugin.check_version_spec(spec)
        plugin.check_calibrated_from(calibrated_from)
        await self._check_source(source)
        version = await self._repository.create_version(
            plugin_id, source, display_version, spec, description, calibrated_from
        )
        if self._analytics is not None:
            self._analytics.track(
                actor.account.id,
                AnalyticsEvent.PLUGIN_VERSION_REGISTERED,
                analytics_events.build_plugin_version_registered_properties(
                    self.kind, source
                ),
            )
        return version

    async def get_version(
        self, plugin_id: uuid.UUID, version: int, actor: AuthContext
    ) -> PluginVersion:
        """Get a plugin version by plugin id and version number.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            actor: Caller context.

        Raises:
            PluginVersionNotFound: No version with this number exists for
                this plugin.

        Returns:
            Stored plugin version.
        """
        _ = actor
        return await self._repository.get_version(plugin_id, version)

    async def list_versions(
        self, version_filter: PluginVersionFilter, actor: AuthContext
    ) -> tuple[list[PluginVersion], str | None]:
        """List plugin versions matching a filter.

        Args:
            version_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching plugin versions and the next cursor.
        """
        _ = actor
        return await self._repository.query_versions(version_filter)

    async def update_version(
        self,
        plugin_id: uuid.UUID,
        version: int,
        command: PluginVersionUpdate,
        actor: AuthContext,
    ) -> PluginVersion:
        """Partially update a plugin version.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            command: Fields to change, omitted fields stay unchanged.
            actor: Caller context.

        The display version and description change on any version; the code
        and spec change only while the version is being written or is an
        unrun draft.

        Raises:
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The command changes the code or spec
                of a version that has run or was decided on, or the decision
                note of one that was not turned down.
            BlobNotFound: The new script source names an unknown blob.
            InvalidEvaluatorSpec: The new spec is incomplete.

        Returns:
            Updated plugin version.
        """
        _ = actor
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        # Lock even for a description change, since the row is written back
        # whole and must not revert a state change committed meanwhile.
        plugin_version = await self._repository.get_version(
            plugin_id, version, exclusive=True
        )
        if "display_version" in command.model_fields_set:
            plugin_version.update_display_version(command.display_version)
        if "description" in command.model_fields_set:
            plugin_version.update_description(command.description)
        if "decision_note" in command.model_fields_set:
            plugin_version.update_decision_note(command.decision_note)
        if command.spec is not None:
            plugin.check_version_spec(command.spec)
            plugin_version.check_editable()
            plugin_version.update_spec(command.spec)
        if command.source is not None:
            await self._check_source(command.source)
            plugin_version.update_source(command.source)
        return await self._repository.update_version(plugin_version)

    async def _check_source(self, source: PluginSource) -> None:
        """Require the blob a script source names to exist.

        Args:
            source: Plugin code source.

        Raises:
            BlobNotFound: The script source names an unknown blob.
        """
        if isinstance(source, ScriptPluginSource):
            await self._blob_repository.get(source.blob_id)

    async def create_draft(
        self, plugin_id: uuid.UUID, command: PluginDraftCreate, actor: AuthContext
    ) -> PluginVersion:
        """Start a draft of the next version from an existing version.

        The draft takes the next version number at once and starts in the
        writing state. Code and spec the command leaves out are copied from
        the base version, so the draft is complete from the start and its
        author replaces them while writing.

        Args:
            plugin_id: Id of the evaluator.
            command: Base version and the draft's initial fields.
            actor: Caller context.

        Raises:
            PluginNotFound: No plugin has this id.
            DraftsNotAllowed: The plugin is not an evaluator.
            PluginVersionNotFound: The base version does not exist.
            InvalidPluginVersionState: The base version is still being
                written.
            BlobNotFound: The script source names an unknown blob.
            InvalidEvaluatorSpec: The spec is incomplete.

        Returns:
            Created draft.
        """
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        plugin.check_drafts_allowed()
        base = await self._repository.get_version(plugin_id, command.calibrated_from)
        base.check_draft_base()
        if command.source is not None:
            await self._check_source(command.source)
        source = command.source if command.source is not None else base.source
        if command.spec is not None:
            plugin.check_version_spec(command.spec)
            spec, spec_origin = command.spec, EvaluatorSpecOrigin.DECLARED
        elif base.spec_origin is EvaluatorSpecOrigin.DECLARED:
            assert base.spec is not None
            spec, spec_origin = base.spec, EvaluatorSpecOrigin.DECLARED
        else:
            # An inferred spec reflects the base version's own results, so
            # the draft starts with nothing inferred, as a new version would.
            spec, spec_origin = EvaluatorSpec(results=[]), EvaluatorSpecOrigin.INFERRED
        return await self._repository.create_version(
            plugin_id,
            source,
            command.display_version,
            spec=spec,
            description=command.description,
            calibrated_from=base.version,
            state=PluginVersionState.WRITING,
            spec_origin=spec_origin,
        )

    async def mark_version_ready(
        self, plugin_id: uuid.UUID, version: int, actor: AuthContext
    ) -> PluginVersion:
        """Mark a draft being written as ready to run.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            actor: Caller context.

        Raises:
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The version has run or was decided on.

        Returns:
            Draft ready to run.
        """
        _ = actor
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        plugin_version = await self._repository.get_version(
            plugin_id, version, exclusive=True
        )
        plugin_version.mark_ready()
        return await self._repository.update_version(plugin_version)

    async def request_version_changes(
        self, plugin_id: uuid.UUID, version: int, request: str, actor: AuthContext
    ) -> PluginVersion:
        """Send a draft back to writing with the changes a person asked for.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            request: Changes the person asked for.
            actor: Caller context.

        Raises:
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The version has run or was decided on.

        Returns:
            Draft being written again.
        """
        _ = actor
        plugin = await self._repository.get(plugin_id)
        plugin.check_modify()
        plugin_version = await self._repository.get_version(
            plugin_id, version, exclusive=True
        )
        plugin_version.request_changes(request)
        return await self._repository.update_version(plugin_version)

    async def _lock_version(
        self, plugin_id: uuid.UUID, version: int
    ) -> tuple[Plugin, PluginVersion]:
        """Lock a plugin and one of its versions for a decision on the version.

        The plugin is locked first, so concurrent decisions on any version of
        it run one at a time and each reads the current version the previous
        one committed.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.

        Raises:
            PluginNotFound: No plugin has this id.
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            DefaultPluginReadOnly: The plugin is server-managed.

        Returns:
            Locked plugin and version.
        """
        plugin = await self._repository.get(plugin_id, exclusive=True)
        plugin.check_modify()
        plugin_version = await self._repository.get_version(
            plugin_id, version, exclusive=True
        )
        return plugin, plugin_version

    async def accept_version(
        self,
        plugin_id: uuid.UUID,
        version: int,
        actor: AuthContext,
        rollback: bool = False,
        expected_current_version: int | None = None,
    ) -> PluginVersion:
        """Accept a version that has run and make it the current version.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            actor: Caller context.
            rollback: Confirm replacing the current version with one that
                was not drafted from it.
            expected_current_version: Current version number the caller read,
                checked under the lock; None skips the check.

        Raises:
            PluginNotFound: No plugin has this id.
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The version has not run yet or was
                discarded.
            UnconfirmedPluginVersionRollback: The version does not build on
                the current version and rollback is False.
            StalePluginCurrentVersion: The current version is no longer the
                expected one.

        Returns:
            Accepted version.
        """
        _ = actor
        plugin, plugin_version = await self._lock_version(plugin_id, version)
        plugin.check_current_version(expected_current_version)
        plugin.check_acceptance(plugin_version, rollback)
        plugin_version.accept()
        plugin.update_current_version(plugin_version)
        updated = await self._repository.update_version(plugin_version)
        await self._repository.set_current_version(plugin_id, plugin.current_version)
        return updated

    async def reject_version(
        self,
        plugin_id: uuid.UUID,
        version: int,
        actor: AuthContext,
        note: str | None = None,
    ) -> PluginVersion:
        """Reject a version that has run, keeping it in the history.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            actor: Caller context.
            note: Why it was rejected, None keeps an earlier note.

        Raises:
            PluginNotFound: No plugin has this id.
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The version has not run yet or was
                discarded.
            CurrentPluginVersionRejection: The version is the current one.

        Returns:
            Rejected version.
        """
        _ = actor
        plugin, plugin_version = await self._lock_version(plugin_id, version)
        plugin_version.reject(plugin.current_version, note)
        return await self._repository.update_version(plugin_version)

    async def discard_version(
        self,
        plugin_id: uuid.UUID,
        version: int,
        actor: AuthContext,
        note: str | None = None,
    ) -> PluginVersion:
        """Discard a draft that never ran, keeping it in the history.

        Args:
            plugin_id: Id of the plugin.
            version: Version number.
            actor: Caller context.
            note: Why it was discarded, None keeps an earlier note.

        Raises:
            PluginNotFound: No plugin has this id.
            PluginVersionNotFound: No version with this number exists for
                this plugin.
            InvalidPluginVersionState: The version has run.

        Returns:
            Discarded version.
        """
        _ = actor
        _, plugin_version = await self._lock_version(plugin_id, version)
        plugin_version.discard(note)
        return await self._repository.update_version(plugin_version)
