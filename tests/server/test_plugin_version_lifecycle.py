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
"""Tests for the evaluator version lifecycle use cases and resolution."""

import uuid

import pytest

from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.plugin import (
    PluginCreate,
    PluginDraftCreate,
    PluginVersionUpdate,
)
from kitaru.server.application.services.plugin_resolution import (
    resolve_plugin_version,
)
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.base import ForbiddenError
from kitaru.server.domain.blob import BlobNotFound
from kitaru.server.domain.plugin import (
    CurrentPluginVersionRejection,
    DraftsNotAllowed,
    InvalidPluginVersionState,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
    PluginVersionNotFound,
    ScriptPluginSource,
    StalePluginCurrentVersion,
    UnconfirmedPluginVersionRollback,
)
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC,
    FakeBlobRepository,
    FakePluginRepository,
    create_blob,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))
SOURCE_V1 = PackagePluginSource(requirement="judge==1.0.0", entrypoint="judge:run")
SOURCE_V2 = PackagePluginSource(requirement="judge==2.0.0", entrypoint="judge:run")


@pytest.fixture
def blob_repository() -> FakeBlobRepository:
    """Provide a fake blob repository."""
    return FakeBlobRepository()


@pytest.fixture
def repository(blob_repository: FakeBlobRepository) -> FakePluginRepository:
    """Provide a fake plugin repository."""
    return FakePluginRepository(blob_repository=blob_repository)


@pytest.fixture
def service(
    repository: FakePluginRepository, blob_repository: FakeBlobRepository
) -> PluginService:
    """Provide an evaluator plugin service over the fakes."""
    return PluginService(
        kind=PluginKind.EVALUATOR,
        repository=repository,
        blob_repository=blob_repository,
    )


async def _create_evaluator(service: PluginService, name: str = "judge") -> Plugin:
    """Create an evaluator with one registered version."""
    plugin = await service.create_plugin(PluginCreate(name=name), actor=ACTOR)
    await service.create_version(
        plugin.id, SOURCE_V1, "1.0.0", actor=ACTOR, spec=OPEN_EVALUATOR_SPEC
    )
    return await service.get_plugin(plugin.id, actor=ACTOR)


async def _create_tested_draft(
    service: PluginService, repository: FakePluginRepository, plugin: Plugin
) -> PluginVersion:
    """Create a draft from version 1 and lock it as calibration does."""
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)
    version = await repository.get_version(plugin.id, draft.version)
    version.lock_for_calibration()
    return await repository.update_version(version)


async def test_registration_is_accepted_and_current(service: PluginService) -> None:
    """Keep normal registration unchanged: accepted and current at once."""
    plugin = await _create_evaluator(service)
    second = await service.create_version(
        plugin.id, SOURCE_V2, "2.0.0", actor=ACTOR, spec=OPEN_EVALUATOR_SPEC
    )

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert second.state is PluginVersionState.ACCEPTED
    assert stored.latest_version == 2
    assert stored.current_version == 2


async def test_create_draft_allocates_number_and_copies_base(
    service: PluginService,
) -> None:
    """Start a writing draft numbered next, copying the base code and spec."""
    plugin = await _create_evaluator(service)

    draft = await service.create_draft(
        plugin.id,
        PluginDraftCreate(calibrated_from=1, description="Tighten the rubric"),
        actor=ACTOR,
    )

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert draft.version == 2
    assert draft.state is PluginVersionState.WRITING
    assert draft.calibrated_from == 1
    assert draft.source == SOURCE_V1
    assert draft.spec == OPEN_EVALUATOR_SPEC
    assert draft.spec_origin is EvaluatorSpecOrigin.DECLARED
    assert draft.description == "Tighten the rubric"
    assert stored.latest_version == 2
    assert stored.current_version == 1


async def test_create_draft_from_inferred_spec_starts_empty(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Infer nothing for a draft whose base only had an inferred spec."""
    plugin = await service.create_plugin(PluginCreate(name="legacy"), actor=ACTOR)
    await repository.create_version(
        plugin.id,
        SOURCE_V1,
        None,
        spec=OPEN_EVALUATOR_SPEC,
        spec_origin=EvaluatorSpecOrigin.INFERRED,
    )

    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )

    assert draft.spec == EvaluatorSpec(results=[])
    assert draft.spec_origin is EvaluatorSpecOrigin.INFERRED


async def test_create_draft_with_initial_code(
    service: PluginService, blob_repository: FakeBlobRepository
) -> None:
    """Take the initial code and spec from the command when given."""
    plugin = await _create_evaluator(service)
    blob = await create_blob(blob_repository, ACTOR.account.id)
    source = ScriptPluginSource(blob_id=blob.id, entrypoint="evaluate")

    draft = await service.create_draft(
        plugin.id,
        PluginDraftCreate(calibrated_from=1, source=source, spec=OPEN_EVALUATOR_SPEC),
        actor=ACTOR,
    )

    assert draft.source == source


async def test_create_draft_rejects_unknown_blob(service: PluginService) -> None:
    """Reject an initial script source naming an unknown blob."""
    plugin = await _create_evaluator(service)
    source = ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="evaluate")

    with pytest.raises(BlobNotFound):
        await service.create_draft(
            plugin.id,
            PluginDraftCreate(calibrated_from=1, source=source),
            actor=ACTOR,
        )


async def test_create_draft_requires_existing_base(service: PluginService) -> None:
    """Reject a draft from a version that does not exist."""
    plugin = await _create_evaluator(service)

    with pytest.raises(PluginVersionNotFound):
        await service.create_draft(
            plugin.id, PluginDraftCreate(calibrated_from=7), actor=ACTOR
        )


async def test_create_draft_rejects_writing_base(service: PluginService) -> None:
    """Reject a draft from a draft that is still being written."""
    plugin = await _create_evaluator(service)
    await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )

    with pytest.raises(InvalidPluginVersionState, match="writing"):
        await service.create_draft(
            plugin.id, PluginDraftCreate(calibrated_from=2), actor=ACTOR
        )


@pytest.mark.parametrize("kind", [PluginKind.IMPORTER, PluginKind.ANALYZER])
async def test_create_draft_only_for_evaluators(
    kind: PluginKind,
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> None:
    """Reject drafts of plugin kinds other than evaluators."""
    service = PluginService(
        kind=kind, repository=repository, blob_repository=blob_repository
    )
    plugin = await repository.create(
        Plugin(owner_id=ACTOR.account.id, kind=kind, name="other")
    )
    await repository.create_version(plugin.id, SOURCE_V1, None)

    with pytest.raises(DraftsNotAllowed):
        await service.create_draft(
            plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
        )


async def test_create_draft_of_default_evaluator_is_forbidden(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Keep server-managed evaluators read-only, drafts included."""
    plugin = await repository.create(
        Plugin(owner_id=None, kind=PluginKind.EVALUATOR, name="kitaru/default")
    )
    await repository.create_version(plugin.id, SOURCE_V1, None, OPEN_EVALUATOR_SPEC)

    with pytest.raises(ForbiddenError):
        await service.create_draft(
            plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
        )


@pytest.mark.parametrize("ready", [False, True])
async def test_update_draft_edits_in_place(service: PluginService, ready: bool) -> None:
    """Change a writing or draft version's code without a new number."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    if ready:
        await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    updated = await service.update_version(
        plugin.id,
        draft.version,
        PluginVersionUpdate(source=SOURCE_V2, description="Request changes"),
        actor=ACTOR,
    )

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert updated.version == 2
    assert updated.source == SOURCE_V2
    assert updated.description == "Request changes"
    assert stored.latest_version == 2


@pytest.mark.parametrize("field", ["source", "spec"])
async def test_update_locked_version_code_conflicts(
    service: PluginService, field: str, repository: FakePluginRepository
) -> None:
    """Reject code and spec changes once a version has run."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)
    command = (
        PluginVersionUpdate(source=SOURCE_V2)
        if field == "source"
        else PluginVersionUpdate(spec=OPEN_EVALUATOR_SPEC)
    )

    for version in (1, tested.version):
        with pytest.raises(InvalidPluginVersionState, match="cannot be edited"):
            await service.update_version(plugin.id, version, command, actor=ACTOR)


async def test_update_locked_version_description_still_allowed(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Keep descriptions editable on every version, as before."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)

    updated = await service.update_version(
        plugin.id,
        tested.version,
        PluginVersionUpdate(description="Notes"),
        actor=ACTOR,
    )

    assert updated.description == "Notes"
    assert updated.state is PluginVersionState.TESTED


async def test_mark_ready_is_idempotent_and_locked_after_run(
    service: PluginService,
) -> None:
    """Move writing to draft, keep draft, and refuse a version that ran."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )

    first = await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)
    again = await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    assert first.state is PluginVersionState.DRAFT
    assert again.state is PluginVersionState.DRAFT
    with pytest.raises(InvalidPluginVersionState):
        await service.mark_version_ready(plugin.id, 1, actor=ACTOR)


async def test_accept_refuses_a_stale_expected_current_version(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Refuse a decision made on a current version that changed since."""
    plugin = await _create_evaluator(service)
    first = await _create_tested_draft(service, repository, plugin)
    second = await _create_tested_draft(service, repository, plugin)
    await service.accept_version(
        plugin.id, first.version, actor=ACTOR, expected_current_version=1
    )

    with pytest.raises(StalePluginCurrentVersion):
        await service.accept_version(
            plugin.id,
            second.version,
            actor=ACTOR,
            rollback=True,
            expected_current_version=1,
        )
    accepted = await service.accept_version(
        plugin.id,
        second.version,
        actor=ACTOR,
        rollback=True,
        expected_current_version=first.version,
    )
    assert accepted.state is PluginVersionState.ACCEPTED


async def test_request_changes_blocks_calibration_until_ready(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Send a draft back to writing so it cannot be calibrated mid-edit."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    sent_back = await service.request_version_changes(
        plugin.id, draft.version, "Fail refunds without a policy", actor=ACTOR
    )

    assert sent_back.state is PluginVersionState.WRITING
    assert sent_back.change_request == "Fail refunds without a policy"
    stored = await repository.get_version(plugin.id, draft.version)
    with pytest.raises(InvalidPluginVersionState):
        stored.lock_for_calibration()
    ready = await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)
    assert (ready.state, ready.change_request) == (PluginVersionState.DRAFT, None)
    tested = await _create_tested_draft(service, repository, plugin)
    with pytest.raises(InvalidPluginVersionState):
        await service.request_version_changes(
            plugin.id, tested.version, "too late", actor=ACTOR
        )


async def test_accept_tested_version_makes_it_current(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Use the tested draft: accept it and point the evaluator at it."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)

    accepted = await service.accept_version(plugin.id, tested.version, actor=ACTOR)

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert accepted.state is PluginVersionState.ACCEPTED
    assert stored.current_version == tested.version


@pytest.mark.parametrize("ready", [False, True])
async def test_accept_unrun_draft_conflicts(
    service: PluginService, ready: bool
) -> None:
    """Refuse to accept a draft that has not been calibrated."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    if ready:
        await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    with pytest.raises(InvalidPluginVersionState, match="before it has run"):
        await service.accept_version(plugin.id, draft.version, actor=ACTOR)
    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert stored.current_version == 1


async def test_reject_keeps_number_and_current(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Keep the current version: reject the tested draft, numbers stay used."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)

    rejected = await service.reject_version(plugin.id, tested.version, actor=ACTOR)
    next_draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert rejected.state is PluginVersionState.REJECTED
    assert rejected.calibrated_from == 1
    assert stored.current_version == 1
    assert next_draft.version == 3


async def test_decision_note_says_why_a_version_was_turned_down(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Keep the note of a rejection until it is changed or the version accepted."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)
    edit = PluginVersionUpdate(decision_note="Misses late refunds")

    with pytest.raises(InvalidPluginVersionState):
        await service.update_version(plugin.id, tested.version, edit, actor=ACTOR)
    rejected = await service.reject_version(
        plugin.id, tested.version, actor=ACTOR, note="Too strict"
    )
    again = await service.reject_version(plugin.id, tested.version, actor=ACTOR)
    edited = await service.update_version(plugin.id, tested.version, edit, actor=ACTOR)
    accepted = await service.accept_version(
        plugin.id, tested.version, actor=ACTOR, rollback=True
    )

    assert rejected.decision_note == "Too strict"
    assert again.decision_note == "Too strict"
    assert edited.decision_note == "Misses late refunds"
    assert accepted.decision_note is None


@pytest.mark.parametrize("ready", [False, True])
async def test_discard_unrun_draft(service: PluginService, ready: bool) -> None:
    """Discard a draft that never ran; rejecting it instead conflicts."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    if ready:
        await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    with pytest.raises(InvalidPluginVersionState, match="discard it instead"):
        await service.reject_version(plugin.id, draft.version, actor=ACTOR)
    discarded = await service.discard_version(plugin.id, draft.version, actor=ACTOR)
    again = await service.discard_version(plugin.id, draft.version, actor=ACTOR)

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert discarded.state is PluginVersionState.DISCARDED
    assert discarded.calibrated_from == 1
    assert again.state is PluginVersionState.DISCARDED
    assert stored.current_version == 1
    assert stored.latest_version == 2


async def test_discard_version_that_ran_conflicts(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Refuse to discard a tested or accepted version; it is rejected instead."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)

    for version in (1, tested.version):
        with pytest.raises(InvalidPluginVersionState, match="reject it instead"):
            await service.discard_version(plugin.id, version, actor=ACTOR)


async def _create_discarded_draft(service: PluginService, plugin: Plugin) -> int:
    """Create a writing draft from version 1 and discard it."""
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    await service.discard_version(plugin.id, draft.version, actor=ACTOR)
    return draft.version


async def test_discarded_draft_cannot_be_accepted(service: PluginService) -> None:
    """Regression: writing, discard, accept must not make an unrun draft current."""
    plugin = await _create_evaluator(service)
    version = await _create_discarded_draft(service, plugin)

    for rollback in (False, True):
        with pytest.raises(InvalidPluginVersionState, match="discarded"):
            await service.accept_version(
                plugin.id, version, actor=ACTOR, rollback=rollback
            )
    with pytest.raises(InvalidPluginVersionState, match="discarded"):
        await service.reject_version(plugin.id, version, actor=ACTOR)
    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert stored.current_version == 1


async def test_discarded_draft_cannot_run(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Regression: writing, discard, explicit run must be refused."""
    plugin = await _create_evaluator(service)
    version = await _create_discarded_draft(service, plugin)

    with pytest.raises(InvalidPluginVersionState, match="discarded"):
        await resolve_plugin_version(plugin, version, repository)
    discarded = await repository.get_version(plugin.id, version)
    with pytest.raises(InvalidPluginVersionState, match="discarded"):
        discarded.lock_for_calibration()


async def test_discarded_draft_cannot_be_edited(service: PluginService) -> None:
    """Regression: draft, discard, edit must be refused."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)
    await service.discard_version(plugin.id, draft.version, actor=ACTOR)

    with pytest.raises(InvalidPluginVersionState, match="discarded"):
        await service.update_version(
            plugin.id, draft.version, PluginVersionUpdate(source=SOURCE_V2), actor=ACTOR
        )
    with pytest.raises(InvalidPluginVersionState, match="discarded"):
        await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)


async def test_accept_stale_draft_needs_rollback(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Refuse a draft of an older version once a newer one became current."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)
    await service.create_version(
        plugin.id, SOURCE_V2, "3.0.0", actor=ACTOR, spec=OPEN_EVALUATOR_SPEC
    )

    with pytest.raises(UnconfirmedPluginVersionRollback, match="rollback=true"):
        await service.accept_version(plugin.id, tested.version, actor=ACTOR)
    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert stored.current_version == 3

    await service.accept_version(plugin.id, tested.version, actor=ACTOR, rollback=True)
    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert stored.current_version == tested.version


async def test_reject_current_version_conflicts(service: PluginService) -> None:
    """Refuse to reject the version runs resolve to."""
    plugin = await _create_evaluator(service)

    with pytest.raises(CurrentPluginVersionRejection):
        await service.reject_version(plugin.id, 1, actor=ACTOR)


async def test_accept_rejected_version_restores_it(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Accept a version that was rejected earlier and make it current."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)
    await service.reject_version(plugin.id, tested.version, actor=ACTOR)

    with pytest.raises(UnconfirmedPluginVersionRollback, match="decided on"):
        await service.accept_version(plugin.id, tested.version, actor=ACTOR)
    accepted = await service.accept_version(
        plugin.id, tested.version, actor=ACTOR, rollback=True
    )

    assert accepted.state is PluginVersionState.ACCEPTED


async def test_accept_older_version_rolls_back(service: PluginService) -> None:
    """Point the evaluator back at an older accepted version."""
    plugin = await _create_evaluator(service)
    await service.create_version(
        plugin.id, SOURCE_V2, "2.0.0", actor=ACTOR, spec=OPEN_EVALUATOR_SPEC
    )

    with pytest.raises(UnconfirmedPluginVersionRollback):
        await service.accept_version(plugin.id, 1, actor=ACTOR)
    await service.accept_version(plugin.id, 1, actor=ACTOR, rollback=True)

    stored = await service.get_plugin(plugin.id, actor=ACTOR)
    assert stored.current_version == 1
    assert stored.latest_version == 2


async def test_resolution_uses_current_not_latest(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Resolve an omitted version to the current version, never a newer draft."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)
    await service.reject_version(plugin.id, tested.version, actor=ACTOR)
    await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    stored = await service.get_plugin(plugin.id, actor=ACTOR)

    resolved = await resolve_plugin_version(stored, None, repository)

    assert stored.latest_version == 3
    assert resolved.version == 1


async def test_resolution_of_rolled_back_evaluator(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Resolve to an older version once it is current again."""
    plugin = await _create_evaluator(service)
    await service.create_version(
        plugin.id, SOURCE_V2, "2.0.0", actor=ACTOR, spec=OPEN_EVALUATOR_SPEC
    )
    await service.accept_version(plugin.id, 1, actor=ACTOR, rollback=True)
    stored = await service.get_plugin(plugin.id, actor=ACTOR)

    resolved = await resolve_plugin_version(stored, None, repository)

    assert resolved.version == 1


@pytest.mark.parametrize("ready", [False, True])
async def test_resolution_refuses_explicit_unrun_draft(
    service: PluginService, repository: FakePluginRepository, ready: bool
) -> None:
    """Refuse to run a draft explicitly until calibration locks it."""
    plugin = await _create_evaluator(service)
    draft = await service.create_draft(
        plugin.id, PluginDraftCreate(calibrated_from=1), actor=ACTOR
    )
    if ready:
        await service.mark_version_ready(plugin.id, draft.version, actor=ACTOR)

    with pytest.raises(InvalidPluginVersionState):
        await resolve_plugin_version(plugin, draft.version, repository)


async def test_resolution_allows_explicit_tested_and_rejected(
    service: PluginService, repository: FakePluginRepository
) -> None:
    """Run locked versions by number, whatever the decision on them."""
    plugin = await _create_evaluator(service)
    tested = await _create_tested_draft(service, repository, plugin)

    assert (await resolve_plugin_version(plugin, tested.version, repository)).version
    await service.reject_version(plugin.id, tested.version, actor=ACTOR)
    resolved = await resolve_plugin_version(plugin, tested.version, repository)

    assert resolved.state is PluginVersionState.REJECTED
