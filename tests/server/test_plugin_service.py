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
"""Tests for plugin registry use cases."""

import uuid
from typing import Any

import pytest

from kitaru.analytics.events import AnalyticsEvent
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.plugin import (
    PluginCreate,
    PluginFilter,
    PluginUpdate,
    PluginVersionFilter,
    PluginVersionUpdate,
)
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import AgentNotFound
from kitaru.server.domain.base import ForbiddenError
from kitaru.server.domain.blob import BlobNotFound
from kitaru.server.domain.plugin import (
    CalibratedFromNotAllowed,
    DuplicatePluginName,
    InvalidCalibratedFrom,
    InvalidPluginAgentScope,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginNotFound,
    PluginVersionNotFound,
    ReservedPluginName,
    ScriptPluginSource,
)
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC,
    FakeAgentRepository,
    FakeBlobRepository,
    FakePluginRepository,
    create_agent,
    create_blob,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


@pytest.mark.parametrize("kind", list(PluginKind))
@pytest.mark.parametrize("owner_id", [None, ACTOR.account.id])
@pytest.mark.parametrize(
    "operation", ["update", "delete", "create_version", "update_version"]
)
async def test_default_plugins_cannot_be_modified(
    kind: PluginKind,
    owner_id: uuid.UUID | None,
    operation: str,
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> None:
    """Keep code in the trusted namespace controlled by server bootstrap."""
    plugin = await repository.create(
        Plugin(owner_id=owner_id, kind=kind, name="kitaru/default")
    )
    source = PackagePluginSource(requirement="example==1.0.0", entrypoint="example:run")
    await repository.create_version(plugin.id, source, "1.0.0")
    service = PluginService(
        kind=kind, repository=repository, blob_repository=blob_repository
    )

    with pytest.raises(ForbiddenError, match="read-only"):
        if operation == "update":
            await service.update_plugin(
                plugin.id, PluginUpdate(description="changed"), actor=ACTOR
            )
        elif operation == "delete":
            await service.delete_plugin(plugin.id, actor=ACTOR)
        elif operation == "create_version":
            await service.create_version(plugin.id, source, "2.0.0", actor=ACTOR)
        else:
            await service.update_version(
                plugin.id,
                1,
                PluginVersionUpdate(display_version="changed"),
                actor=ACTOR,
            )

    stored = await repository.get(plugin.id)
    assert stored.latest_version == 1
    assert stored.description is None
    assert (await repository.get_version(plugin.id, 1)).display_version == "1.0.0"


@pytest.mark.parametrize("kind", list(PluginKind))
async def test_ownerless_plugins_outside_reserved_namespace_can_be_modified(
    kind: PluginKind,
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> None:
    """Account deletion does not make user plugins server-managed."""
    plugin = await repository.create(
        Plugin(owner_id=None, kind=kind, name="kitaru-community")
    )
    service = PluginService(
        kind=kind, repository=repository, blob_repository=blob_repository
    )
    updated = await service.update_plugin(
        plugin.id, PluginUpdate(description="changed"), actor=ACTOR
    )
    assert updated.description == "changed"
    version = await service.create_version(
        plugin.id,
        PackagePluginSource(requirement="example==1.0.0", entrypoint="example:run"),
        "v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC if kind is PluginKind.EVALUATOR else None,
    )
    updated_version = await service.update_version(
        plugin.id,
        version.version,
        PluginVersionUpdate(display_version="v2"),
        actor=ACTOR,
    )
    assert updated_version.display_version == "v2"
    await service.delete_plugin(plugin.id, actor=ACTOR)
    with pytest.raises(PluginNotFound):
        await repository.get(plugin.id)


class _RecordingAnalytics(ServerAnalytics):
    """Analytics tracker recording track calls instead of buffering them."""

    def __init__(self) -> None:
        """Initialize the tracker."""
        self.tracked: list[tuple[uuid.UUID, AnalyticsEvent | str, dict[str, Any]]] = []

    def track(
        self,
        user_id: uuid.UUID,
        event: AnalyticsEvent | str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Record a track call instead of buffering it.

        Args:
            user_id: User id.
            event: Event name.
            properties: Event properties.
        """
        self.tracked.append((user_id, event, properties or {}))


@pytest.fixture
def blob_repository() -> FakeBlobRepository:
    """Provide a fake blob repository."""
    return FakeBlobRepository()


@pytest.fixture
def agent_repository() -> FakeAgentRepository:
    """Provide a fake agent repository."""
    return FakeAgentRepository()


@pytest.fixture
def repository(
    blob_repository: FakeBlobRepository, agent_repository: FakeAgentRepository
) -> FakePluginRepository:
    """Provide a fake plugin repository wired to the fake blob repository."""
    return FakePluginRepository(
        blob_repository=blob_repository, agent_repository=agent_repository
    )


@pytest.fixture
def evaluator_service(
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> PluginService:
    """Provide a plugin service bound to the evaluator kind."""
    return PluginService(
        kind=PluginKind.EVALUATOR,
        repository=repository,
        blob_repository=blob_repository,
    )


@pytest.fixture
def importer_service(
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> PluginService:
    """Provide a plugin service bound to the importer kind, sharing the repository."""
    return PluginService(
        kind=PluginKind.IMPORTER,
        repository=repository,
        blob_repository=blob_repository,
    )


@pytest.fixture
def analyzer_service(
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> PluginService:
    """Provide a plugin service bound to the analyzer kind, sharing the repository."""
    return PluginService(
        kind=PluginKind.ANALYZER,
        repository=repository,
        blob_repository=blob_repository,
    )


async def test_create_plugin(evaluator_service: PluginService) -> None:
    """Create a plugin owned by the caller."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(
            name="accuracy",
            description="Scores accuracy",
            provider=None,
            metadata={"team": "eval"},
        ),
        actor=ACTOR,
    )
    assert plugin.kind is PluginKind.EVALUATOR
    assert plugin.name == "accuracy"
    assert plugin.description == "Scores accuracy"
    assert plugin.owner_id == ACTOR.account.id
    assert plugin.metadata == {"team": "eval"}
    assert plugin.latest_version == 0
    assert plugin.created is not None
    assert plugin.updated is not None


async def test_create_plugin_duplicate_name(evaluator_service: PluginService) -> None:
    """Reject a second evaluator with the same name."""
    await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    with pytest.raises(
        DuplicatePluginName, match="Evaluator name 'accuracy' is already registered"
    ):
        await evaluator_service.create_plugin(
            PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
            actor=ACTOR,
        )


async def test_create_plugin_reserved_name(evaluator_service: PluginService) -> None:
    """Reject a name that uses the reserved namespace."""
    with pytest.raises(
        ReservedPluginName,
        match="Plugin name 'kitaru/accuracy' uses the reserved namespace 'kitaru'",
    ):
        await evaluator_service.create_plugin(
            PluginCreate(
                name="kitaru/accuracy", description=None, provider=None, metadata={}
            ),
            actor=ACTOR,
        )
    plugins, _ = await evaluator_service.list_plugins(
        PluginFilter(kind=PluginKind.EVALUATOR), actor=ACTOR
    )
    assert plugins == []


async def test_create_plugin_evaluator_allows_provider(
    evaluator_service: PluginService,
) -> None:
    """Store the provider on an evaluator plugin."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(
            name="accuracy", description=None, provider="langfuse", metadata={}
        ),
        actor=ACTOR,
    )
    assert plugin.provider == "langfuse"


async def test_create_plugin_importer_allows_provider(
    importer_service: PluginService,
) -> None:
    """Store the provider on an importer plugin."""
    plugin = await importer_service.create_plugin(
        PluginCreate(
            name="langfuse-import", description=None, provider="langfuse", metadata={}
        ),
        actor=ACTOR,
    )
    assert plugin.provider == "langfuse"


async def test_create_plugin_analyzer_allows_provider(
    analyzer_service: PluginService,
) -> None:
    """Store the provider on an analyzer plugin."""
    plugin = await analyzer_service.create_plugin(
        PluginCreate(name="trends", description=None, provider="langfuse", metadata={}),
        actor=ACTOR,
    )
    assert plugin.provider == "langfuse"


async def test_evaluator_and_importer_share_a_name(
    evaluator_service: PluginService, importer_service: PluginService
) -> None:
    """Let an evaluator and an importer register the same name."""
    evaluator = await evaluator_service.create_plugin(
        PluginCreate(name="shared", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    importer = await importer_service.create_plugin(
        PluginCreate(name="shared", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    assert evaluator.id != importer.id
    assert evaluator.name == importer.name == "shared"


async def test_get_plugin(evaluator_service: PluginService) -> None:
    """Get a plugin by id."""
    created = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    loaded = await evaluator_service.get_plugin(created.id, actor=ACTOR)
    assert loaded == created


async def test_get_plugin_not_found(evaluator_service: PluginService) -> None:
    """Raise for an unknown plugin id."""
    missing_id = uuid.uuid4()
    with pytest.raises(PluginNotFound, match=f"Plugin {missing_id} was not found"):
        await evaluator_service.get_plugin(missing_id, actor=ACTOR)


async def test_list_plugins_scoped_to_kind(
    evaluator_service: PluginService, importer_service: PluginService
) -> None:
    """List only plugins matching the service's bound kind."""
    await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    await importer_service.create_plugin(
        PluginCreate(
            name="langfuse-import", description=None, provider=None, metadata={}
        ),
        actor=ACTOR,
    )

    evaluators, next_cursor = await evaluator_service.list_plugins(
        PluginFilter(kind=PluginKind.EVALUATOR), actor=ACTOR
    )
    assert next_cursor is None
    assert [plugin.name for plugin in evaluators] == ["accuracy"]

    importers, next_cursor = await importer_service.list_plugins(
        PluginFilter(kind=PluginKind.IMPORTER), actor=ACTOR
    )
    assert next_cursor is None
    assert [plugin.name for plugin in importers] == ["langfuse-import"]


async def test_update_plugin_description(evaluator_service: PluginService) -> None:
    """Update the description, leaving metadata unchanged."""
    created = await evaluator_service.create_plugin(
        PluginCreate(
            name="accuracy", description="old", provider=None, metadata={"team": "eval"}
        ),
        actor=ACTOR,
    )
    updated = await evaluator_service.update_plugin(
        created.id, PluginUpdate(description="new"), actor=ACTOR
    )
    assert updated.description == "new"
    assert updated.metadata == {"team": "eval"}


async def test_update_plugin_explicit_null_clears_description(
    evaluator_service: PluginService,
) -> None:
    """Clear the description when it is explicitly set to null."""
    created = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description="old", provider=None, metadata={}),
        actor=ACTOR,
    )
    updated = await evaluator_service.update_plugin(
        created.id, PluginUpdate(description=None), actor=ACTOR
    )
    assert updated.description is None


async def test_update_plugin_omitted_description_stays_unchanged(
    evaluator_service: PluginService,
) -> None:
    """Leave the description unchanged when the update omits it."""
    created = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description="old", provider=None, metadata={}),
        actor=ACTOR,
    )
    updated = await evaluator_service.update_plugin(
        created.id, PluginUpdate(metadata={"team": "eval"}), actor=ACTOR
    )
    assert updated.description == "old"
    assert updated.metadata == {"team": "eval"}


async def test_update_plugin_not_found(evaluator_service: PluginService) -> None:
    """Raise for an unknown plugin id."""
    with pytest.raises(PluginNotFound):
        await evaluator_service.update_plugin(
            uuid.uuid4(), PluginUpdate(description="new"), actor=ACTOR
        )


async def test_delete_plugin(evaluator_service: PluginService) -> None:
    """Delete a stored plugin."""
    created = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    await evaluator_service.delete_plugin(created.id, actor=ACTOR)
    with pytest.raises(PluginNotFound):
        await evaluator_service.get_plugin(created.id, actor=ACTOR)


async def test_delete_plugin_not_found(evaluator_service: PluginService) -> None:
    """Raise for an unknown plugin id."""
    with pytest.raises(PluginNotFound):
        await evaluator_service.delete_plugin(uuid.uuid4(), actor=ACTOR)


async def test_create_version_numbers_sequentially(
    evaluator_service: PluginService,
) -> None:
    """Assign sequential version numbers starting at 1."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    first = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version="v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    second = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==2.0.0", entrypoint="pkg:score"),
        display_version="v2",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    assert first.version == 1
    assert second.version == 2
    reloaded = await evaluator_service.get_plugin(plugin.id, actor=ACTOR)
    assert reloaded.latest_version == 2


async def test_create_version_plugin_not_found(
    evaluator_service: PluginService,
) -> None:
    """Raise for an unknown plugin id."""
    with pytest.raises(PluginNotFound):
        await evaluator_service.create_version(
            uuid.uuid4(),
            PackagePluginSource(
                requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
            ),
            display_version=None,
            actor=ACTOR,
            spec=OPEN_EVALUATOR_SPEC,
        )


async def test_create_version_script_source_checks_blob(
    evaluator_service: PluginService, blob_repository: FakeBlobRepository
) -> None:
    """Reject a script version naming an unknown blob."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    missing_blob_id = uuid.uuid4()
    with pytest.raises(BlobNotFound, match=f"Blob {missing_blob_id} was not found"):
        await evaluator_service.create_version(
            plugin.id,
            ScriptPluginSource(blob_id=missing_blob_id, entrypoint="score"),
            display_version=None,
            actor=ACTOR,
            spec=OPEN_EVALUATOR_SPEC,
        )


async def test_create_version_script_source_with_known_blob(
    evaluator_service: PluginService, blob_repository: FakeBlobRepository
) -> None:
    """Accept a script version naming a stored blob."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    blob = await create_blob(blob_repository, ACTOR.account.id)
    version = await evaluator_service.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="score"),
        display_version=None,
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    assert isinstance(version.source, ScriptPluginSource)
    assert version.source.blob_id == blob.id


async def test_get_version(evaluator_service: PluginService) -> None:
    """Get a plugin version by version number."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    created = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    loaded = await evaluator_service.get_version(
        plugin.id, created.version, actor=ACTOR
    )
    assert loaded == created


async def test_get_version_not_found(evaluator_service: PluginService) -> None:
    """Raise for an unknown version number."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    with pytest.raises(
        PluginVersionNotFound, match=f"Version 1 of plugin {plugin.id} was not found"
    ):
        await evaluator_service.get_version(plugin.id, 1, actor=ACTOR)


async def test_list_versions(evaluator_service: PluginService) -> None:
    """List a plugin's versions."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==2.0.0", entrypoint="pkg:score"),
        display_version=None,
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    versions, next_cursor = await evaluator_service.list_versions(
        PluginVersionFilter(plugin_id=plugin.id), actor=ACTOR
    )
    assert next_cursor is None
    assert sorted(version.version for version in versions) == [1, 2]


async def test_update_version_display_version(evaluator_service: PluginService) -> None:
    """Update a version's display version."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    created = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version="v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    updated = await evaluator_service.update_version(
        plugin.id,
        created.version,
        PluginVersionUpdate(display_version="v1.0.1"),
        actor=ACTOR,
    )
    assert updated.display_version == "v1.0.1"


@pytest.mark.parametrize(
    ("command", "expected"),
    [(PluginVersionUpdate(), "v1"), (PluginVersionUpdate(display_version=None), None)],
)
async def test_update_version_preserves_omitted_and_clears_null_display_version(
    evaluator_service: PluginService,
    command: PluginVersionUpdate,
    expected: str | None,
) -> None:
    """Distinguish an omitted display version from an explicit null."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    created = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version="v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )

    updated = await evaluator_service.update_version(
        plugin.id, created.version, command, actor=ACTOR
    )

    assert updated.display_version == expected


async def test_update_version_not_found(evaluator_service: PluginService) -> None:
    """Raise for an unknown version number."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    with pytest.raises(PluginVersionNotFound):
        await evaluator_service.update_version(
            plugin.id, 1, PluginVersionUpdate(display_version="v1"), actor=ACTOR
        )


async def test_create_version_tracks_plugin_version_registered(
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> None:
    """Fire PLUGIN_VERSION_REGISTERED with the plugin kind and source type."""
    analytics = _RecordingAnalytics()
    service = PluginService(
        kind=PluginKind.EVALUATOR,
        repository=repository,
        blob_repository=blob_repository,
        analytics=analytics,
    )
    plugin = await service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )

    await service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version="v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )

    assert len(analytics.tracked) == 1
    user_id, event, properties = analytics.tracked[0]
    assert user_id == ACTOR.account.id
    assert event == AnalyticsEvent.PLUGIN_VERSION_REGISTERED
    assert properties == {"kind": "evaluator", "plugin_source": "package"}


async def test_create_version_without_analytics_tracker(
    evaluator_service: PluginService,
) -> None:
    """Register a plugin version normally when no analytics tracker is configured."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    version = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version="v1",
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
    )
    assert version.version == 1


async def test_create_plugin_with_logo_url(evaluator_service: PluginService) -> None:
    """Store the logo URL given at creation."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", logo_url="https://example.com/accuracy.svg"),
        actor=ACTOR,
    )
    assert plugin.logo_url == "https://example.com/accuracy.svg"


async def test_create_plugin_without_logo_url(
    evaluator_service: PluginService,
) -> None:
    """Leave the logo URL unset when the command omits it."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy"), actor=ACTOR
    )
    assert plugin.logo_url is None


async def test_update_plugin_logo_url(evaluator_service: PluginService) -> None:
    """Update the logo URL, leaving the description unchanged."""
    created = await evaluator_service.create_plugin(
        PluginCreate(
            name="accuracy",
            description="scores",
            logo_url="https://example.com/old.svg",
        ),
        actor=ACTOR,
    )
    updated = await evaluator_service.update_plugin(
        created.id,
        PluginUpdate(logo_url="https://example.com/new.svg"),
        actor=ACTOR,
    )
    assert updated.logo_url == "https://example.com/new.svg"
    assert updated.description == "scores"


async def test_update_plugin_explicit_null_clears_logo_url(
    evaluator_service: PluginService,
) -> None:
    """Clear the logo URL when it is explicitly set to null."""
    created = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", logo_url="https://example.com/accuracy.svg"),
        actor=ACTOR,
    )
    updated = await evaluator_service.update_plugin(
        created.id, PluginUpdate(logo_url=None), actor=ACTOR
    )
    assert updated.logo_url is None


async def test_create_plugin_scoped_to_agent(
    evaluator_service: PluginService, agent_repository: FakeAgentRepository
) -> None:
    """Store the agent id given at creation."""
    agent = await create_agent(agent_repository, ACTOR.account.id)
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy", agent_id=agent.id), actor=ACTOR
    )
    assert plugin.agent_id == agent.id


async def test_create_plugin_without_agent_id(evaluator_service: PluginService) -> None:
    """Leave the agent id unset when the command omits it."""
    plugin = await evaluator_service.create_plugin(
        PluginCreate(name="accuracy"), actor=ACTOR
    )
    assert plugin.agent_id is None


async def test_create_plugin_unknown_agent_id(evaluator_service: PluginService) -> None:
    """Reject an agent id naming no agent."""
    missing_agent_id = uuid.uuid4()
    with pytest.raises(AgentNotFound, match=f"Agent {missing_agent_id} was not found"):
        await evaluator_service.create_plugin(
            PluginCreate(name="accuracy", agent_id=missing_agent_id), actor=ACTOR
        )


async def test_create_plugin_importer_rejects_agent_id(
    importer_service: PluginService, agent_repository: FakeAgentRepository
) -> None:
    """Reject an agent id on an importer plugin."""
    agent = await create_agent(agent_repository, ACTOR.account.id)
    with pytest.raises(InvalidPluginAgentScope):
        await importer_service.create_plugin(
            PluginCreate(name="langfuse-import", agent_id=agent.id), actor=ACTOR
        )


async def test_create_plugin_analyzer_rejects_agent_id(
    analyzer_service: PluginService, agent_repository: FakeAgentRepository
) -> None:
    """Reject an agent id on an analyzer plugin."""
    agent = await create_agent(agent_repository, ACTOR.account.id)
    with pytest.raises(InvalidPluginAgentScope):
        await analyzer_service.create_plugin(
            PluginCreate(name="trends", agent_id=agent.id), actor=ACTOR
        )


async def _create_evaluator_with_versions(
    service: PluginService, name: str, count: int
) -> Plugin:
    plugin = await service.create_plugin(
        PluginCreate(name=name, description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    for number in range(1, count + 1):
        await service.create_version(
            plugin.id,
            PackagePluginSource(
                requirement=f"kitaru-scorer=={number}.0.0", entrypoint="pkg:score"
            ),
            display_version=None,
            actor=ACTOR,
            spec=OPEN_EVALUATOR_SPEC,
        )
    return plugin


async def test_create_version_records_calibrated_from(
    evaluator_service: PluginService,
) -> None:
    """Store the version a calibrated evaluator version was made from."""
    plugin = await _create_evaluator_with_versions(evaluator_service, "accuracy", 2)
    created = await evaluator_service.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==3.0.0", entrypoint="pkg:score"),
        display_version=None,
        actor=ACTOR,
        spec=OPEN_EVALUATOR_SPEC,
        calibrated_from=2,
    )
    assert created.version == 3
    assert created.calibrated_from == 2
    loaded = await evaluator_service.get_version(plugin.id, 3, actor=ACTOR)
    assert loaded.calibrated_from == 2
    first = await evaluator_service.get_version(plugin.id, 1, actor=ACTOR)
    assert first.calibrated_from is None


@pytest.mark.parametrize("calibrated_from", [0, 3, 99])
async def test_create_version_rejects_unknown_calibrated_from(
    evaluator_service: PluginService, calibrated_from: int
) -> None:
    """Reject a calibration source that is not an existing version number."""
    plugin = await _create_evaluator_with_versions(evaluator_service, "accuracy", 2)
    with pytest.raises(InvalidCalibratedFrom, match="is not an existing version"):
        await evaluator_service.create_version(
            plugin.id,
            PackagePluginSource(
                requirement="kitaru-scorer==3.0.0", entrypoint="pkg:score"
            ),
            display_version=None,
            actor=ACTOR,
            spec=OPEN_EVALUATOR_SPEC,
            calibrated_from=calibrated_from,
        )
    reloaded = await evaluator_service.get_plugin(plugin.id, actor=ACTOR)
    assert reloaded.latest_version == 2


async def test_create_version_rejects_other_evaluators_version(
    evaluator_service: PluginService,
) -> None:
    """Reject a version number that exists only on a different evaluator."""
    await _create_evaluator_with_versions(evaluator_service, "tone", 3)
    plugin = await _create_evaluator_with_versions(evaluator_service, "accuracy", 1)
    with pytest.raises(InvalidCalibratedFrom):
        await evaluator_service.create_version(
            plugin.id,
            PackagePluginSource(
                requirement="kitaru-scorer==2.0.0", entrypoint="pkg:score"
            ),
            display_version=None,
            actor=ACTOR,
            spec=OPEN_EVALUATOR_SPEC,
            calibrated_from=3,
        )


async def test_create_version_rejects_calibrated_from_on_importer(
    importer_service: PluginService,
) -> None:
    """Reject a calibration source on a plugin kind that is not an evaluator."""
    plugin = await importer_service.create_plugin(
        PluginCreate(name="langfuse", description=None, provider=None, metadata={}),
        actor=ACTOR,
    )
    source = PackagePluginSource(
        requirement="kitaru-importer==1.0.0", entrypoint="pkg:load"
    )
    await importer_service.create_version(
        plugin.id, source, display_version=None, actor=ACTOR
    )
    with pytest.raises(CalibratedFromNotAllowed):
        await importer_service.create_version(
            plugin.id, source, display_version=None, actor=ACTOR, calibrated_from=1
        )
