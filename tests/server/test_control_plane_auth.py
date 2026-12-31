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
"""Tests for the control plane authenticator."""

import asyncio
import hashlib
import uuid
from collections.abc import Callable
from importlib.metadata import version
from typing import Any

import httpx
import pytest

from conftest import control_plane_settings
from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.adapters.auth import control_plane
from kitaru.server.adapters.auth.control_plane import (
    SERVER_ID_HEADER,
    SERVER_URL_HEADER,
    SERVER_VERSION_HEADER,
    ControlPlaneAuthenticator,
    ControlPlaneClient,
    ControlPlaneError,
    ControlPlaneUser,
)
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.account import Account
from kitaru_test_support import (
    FakeAccountRepository,
    FakeControlPlaneClient,
    FakeServerSettingsRepository,
)

SERVER_ID = uuid.uuid4()
KEY = f"{CONTROL_PLANE_API_KEY_PREFIX}test"
WORKSPACE = WorkspaceIdentity(
    organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
)


class _RecordingAnalytics(ServerAnalytics):
    """Analytics tracker recording calls instead of buffering them."""

    def __init__(self) -> None:
        """Initialize the tracker."""
        self.identified: list[tuple[uuid.UUID, dict[str, Any]]] = []
        self.tracked: list[tuple[uuid.UUID, str, dict[str, Any]]] = []
        self.aliased: list[tuple[uuid.UUID, uuid.UUID]] = []
        self.workspaces: list[WorkspaceIdentity] = []

    def set_workspace(self, workspace: WorkspaceIdentity) -> None:
        """Record the workspace instead of buffering it."""
        self.workspaces.append(workspace)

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

    def identify(
        self, user_id: uuid.UUID, traits: dict[str, Any] | None = None
    ) -> None:
        """Record an identify call instead of buffering it.

        Args:
            user_id: User id.
            traits: User traits.
        """
        self.identified.append((user_id, traits or {}))

    def alias(self, user_id: uuid.UUID, previous_id: uuid.UUID) -> None:
        """Record an alias call instead of buffering it.

        Args:
            user_id: User id the alias points to.
            previous_id: User id the events were recorded under.
        """
        self.aliased.append((user_id, previous_id))


@pytest.fixture
def account_repository() -> FakeAccountRepository:
    """Provide a fake account repository."""
    return FakeAccountRepository()


def control_plane_user(
    username: str | None = "alice",
    email: str | None = "alice@example.com",
    is_service_account: bool = False,
    user_id: uuid.UUID | None = None,
) -> ControlPlaneUser:
    """Build a control plane user.

    Args:
        username: Control plane username.
        email: Control plane email.
        is_service_account: Whether the user is a service account.
        user_id: Control plane user id.

    Returns:
        Control plane user.
    """
    return ControlPlaneUser(
        id=user_id or uuid.uuid4(),
        username=username,
        email=email,
        is_service_account=is_service_account,
    )


def build_authenticator(
    account_repository: FakeAccountRepository,
    user: ControlPlaneUser | None,
    analytics: ServerAnalytics | None = None,
    server_settings_repository: FakeServerSettingsRepository | None = None,
) -> tuple[ControlPlaneAuthenticator, FakeControlPlaneClient]:
    """Build an authenticator wired to a fake control plane client.

    Args:
        account_repository: Fake account repository.
        user: Control plane user returned by the fake client.
        analytics: Analytics tracker, None skips tracking.
        server_settings_repository: Fake server settings repository.

    Returns:
        Authenticator under test and the fake client it calls.
    """
    client = FakeControlPlaneClient(user=user)
    authenticator = ControlPlaneAuthenticator(
        client=client,
        account_repository=account_repository,
        server_settings_repository=server_settings_repository
        or FakeServerSettingsRepository(),
        server_id=SERVER_ID,
        analytics=analytics,
    )
    return authenticator, client


async def test_authenticate_creates_new_account(
    account_repository: FakeAccountRepository,
) -> None:
    """Create a mirrored account when no account matches the control plane user."""
    user = control_plane_user()
    authenticator, _ = build_authenticator(account_repository, user)

    context = await authenticator.authenticate("credential")

    account = context.account
    assert account.external_id == user.id
    assert account.name == user.username
    assert account.email == user.email
    assert account.is_service_account == user.is_service_account
    assert account.active is True


async def test_authenticate_refreshes_existing_mirrored_account(
    account_repository: FakeAccountRepository,
) -> None:
    """Refresh the name and email on an account already mirroring this user."""
    external_id = uuid.uuid4()
    stored = await account_repository.create(
        Account(external_id=external_id, name="alice", email="old@example.com")
    )
    user = control_plane_user(
        username="alice2", email="new@example.com", user_id=external_id
    )
    authenticator, _ = build_authenticator(account_repository, user)

    context = await authenticator.authenticate("credential")

    assert context.account.id == stored.id
    assert context.account.name == "alice2"
    assert context.account.email == "new@example.com"


class CountingAccountRepository(FakeAccountRepository):
    """Account repository counting the updates it received."""

    def __init__(self) -> None:
        """Initialize the repository with no recorded updates."""
        super().__init__()
        self.updates = 0

    async def update(self, account: Account) -> Account:
        """Record the update and persist the account.

        Args:
            account: Account with modified fields.

        Returns:
            Stored account with the updated timestamp renewed.
        """
        self.updates += 1
        return await super().update(account)


async def test_authenticate_skips_the_write_when_nothing_changed() -> None:
    """Leave a mirrored account untouched when the control plane reports no change."""
    external_id = uuid.uuid4()
    account_repository = CountingAccountRepository()
    await account_repository.create(
        Account(external_id=external_id, name="alice", email="alice@example.com")
    )
    user = control_plane_user(
        username="alice", email="alice@example.com", user_id=external_id
    )
    authenticator, _ = build_authenticator(account_repository, user)

    await authenticator.authenticate("credential")
    await authenticator.authenticate("credential")

    assert account_repository.updates == 0


async def test_key_approval_expires_even_when_used_and_never_caches_a_failure(
    account_repository: FakeAccountRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recheck a busy key at the original deadline and fail closed on errors."""
    now = 0.0
    monkeypatch.setattr(control_plane, "monotonic", lambda: now)
    auth, client = build_authenticator(account_repository, control_plane_user())
    first = await auth.authenticate(KEY)
    client.error = ControlPlaneError("Revoked.")
    now = 29.99
    assert (await auth.authenticate(KEY)).account == first.account
    assert client.received_credentials == [KEY]
    now = 30.0
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await auth.authenticate(KEY)
    client.error = None
    await auth.authenticate(KEY)
    assert client.received_credentials == [KEY, KEY, KEY]


async def test_key_approvals_are_bounded_and_store_only_digests(
    account_repository: FakeAccountRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Evict the oldest approval when the server's cache fills."""
    monkeypatch.setattr(control_plane, "_AUTH_CACHE_CAPACITY", 2)
    auth, client = build_authenticator(account_repository, control_plane_user())
    for key in (KEY, KEY + "2", KEY + "3", KEY + "3", KEY):
        await auth.authenticate(key)
    assert client.received_credentials == [KEY, KEY + "2", KEY + "3", KEY]
    assert hashlib.sha256(KEY.encode()).digest() in client.auth_cache.accounts
    assert KEY not in repr(vars(client.auth_cache))


async def test_approval_is_isolated_by_client_and_workspace(
    account_repository: FakeAccountRepository,
) -> None:
    """Even matching API keys cannot transfer between distinct servers."""
    user = control_plane_user()
    auth, client = build_authenticator(account_repository, user)
    await auth.authenticate(KEY)
    other, other_client = build_authenticator(account_repository, user)
    other_client.error = ControlPlaneError("Different client.")
    with pytest.raises(ControlPlaneError, match="Different client"):
        await other.authenticate(KEY)
    other_workspace = ControlPlaneAuthenticator(
        client=client,
        account_repository=account_repository,
        server_settings_repository=FakeServerSettingsRepository(),
        server_id=uuid.uuid4(),
    )
    client.workspace_id = SERVER_ID
    with pytest.raises(ControlPlaneError, match="not this server"):
        await other_workspace.authenticate(KEY)


async def test_incomplete_or_failed_auth_is_not_reused(
    account_repository: FakeAccountRepository,
) -> None:
    """Require a valid workspace, a complete identity and a successful mirror."""
    user = control_plane_user()
    auth, client = build_authenticator(account_repository, user)
    client.workspace_id = uuid.uuid4()
    with pytest.raises(ControlPlaneError, match="not this server"):
        await auth.authenticate(KEY)
    client.workspace_id = SERVER_ID
    client.workspace = WORKSPACE.model_copy(update={"workspace_name": ""})
    await auth.authenticate(KEY)
    client.workspace = WORKSPACE
    client.user = control_plane_user(username=None)
    with pytest.raises(ControlPlaneError, match="no username"):
        await auth.authenticate(KEY)
    client.user = user
    await auth.authenticate(KEY)
    await auth.authenticate(KEY)
    assert client.received_credentials == [KEY] * 4


async def test_changed_account_link_cannot_use_an_old_approval(
    account_repository: FakeAccountRepository,
) -> None:
    """A cached key cannot claim an account reassigned to another identity."""
    auth, client = build_authenticator(account_repository, control_plane_user())
    account = (await auth.authenticate(KEY)).account
    await account_repository.update(
        account.model_copy(update={"external_id": uuid.uuid4()})
    )
    with pytest.raises(ControlPlaneError):
        await auth.authenticate(KEY)
    await account_repository.update(account)
    client.error = ControlPlaneError("Revoked.")
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await auth.authenticate(KEY)


async def test_unrelated_logins_do_not_discard_concurrent_key_approvals(
    account_repository: FakeAccountRepository,
) -> None:
    """Keep both cold fills when a different credential fails before commit."""
    client = FakeControlPlaneClient(user=control_plane_user())
    pending: list[Callable[[], None]] = []
    auth = ControlPlaneAuthenticator(
        client=client,
        account_repository=account_repository,
        server_settings_repository=FakeServerSettingsRepository(),
        server_id=SERVER_ID,
        after_commit=pending.append,
    )
    await auth.authenticate(KEY)
    await auth.authenticate(KEY + "2")
    client.error = ControlPlaneError("Revoked.")
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await auth.authenticate(KEY + "3", for_login=True)
    for publish in pending:
        publish()

    await auth.authenticate(KEY)
    await auth.authenticate(KEY + "2")
    assert client.received_credentials == [KEY, KEY + "2", KEY + "3"]


async def test_a_workspace_move_invalidates_pending_and_committed_key_approvals(
    account_repository: FakeAccountRepository,
) -> None:
    """A later session login observes a move while a key request awaits commit."""
    settings = FakeServerSettingsRepository()
    auth, client = build_authenticator(
        account_repository, control_plane_user(), server_settings_repository=settings
    )
    await auth.authenticate(KEY)
    pending: list[Callable[[], None]] = []
    slow = ControlPlaneAuthenticator(
        client=client,
        account_repository=account_repository,
        server_settings_repository=settings,
        server_id=SERVER_ID,
        after_commit=pending.append,
    )
    await slow.authenticate(KEY + "2")
    client.workspace = WORKSPACE
    await auth.authenticate("session-token")
    pending.pop()()

    client.error = ControlPlaneError("Revoked.")
    for credential in (KEY, KEY + "2", "session-token"):
        with pytest.raises(ControlPlaneError, match="Revoked"):
            await auth.authenticate(credential)


async def test_a_slow_commit_cannot_restore_an_approval_after_login_rejection(
    account_repository: FakeAccountRepository,
) -> None:
    """A late workspace change invalidates old keys without restoring a rejected one."""
    client = FakeControlPlaneClient(user=control_plane_user())
    pending: list[Callable[[], None]] = []
    auth = ControlPlaneAuthenticator(
        client=client,
        account_repository=account_repository,
        server_settings_repository=FakeServerSettingsRepository(),
        server_id=SERVER_ID,
        after_commit=pending.append,
    )
    await auth.authenticate(KEY + "old")
    pending.pop()()
    client.workspace = WORKSPACE
    await auth.authenticate(KEY)
    client.error = ControlPlaneError("Revoked.")
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await auth.authenticate(KEY, for_login=True)
    pending.pop()()
    for key in (KEY, KEY + "old"):
        with pytest.raises(ControlPlaneError, match="Revoked"):
            await auth.authenticate(key)


async def test_login_rejection_supersedes_a_concurrent_direct_approval(
    account_repository: FakeAccountRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A direct request finished while a fresh login was awaiting rejection."""
    auth, client = build_authenticator(account_repository, control_plane_user())
    started = asyncio.Event()
    finish = asyncio.Event()

    async def reject(credential: str, server_id: uuid.UUID) -> None:
        started.set()
        await finish.wait()
        raise ControlPlaneError("Revoked.")

    with monkeypatch.context() as patch:
        patch.setattr(client, "authorize_user", reject)
        login = asyncio.create_task(auth.authenticate(KEY, for_login=True))
        await started.wait()
    await auth.authenticate(KEY)
    finish.set()
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await login
    client.error = ControlPlaneError("Revoked.")
    with pytest.raises(ControlPlaneError, match="Revoked"):
        await auth.authenticate(KEY)


class CountingServerSettingsRepository(FakeServerSettingsRepository):
    """Server settings repository counting the workspace writes it received."""

    def __init__(self) -> None:
        """Initialize the repository with no recorded writes."""
        super().__init__()
        self.workspace_writes = 0

    async def update_workspace_identity(self, identity: WorkspaceIdentity) -> None:
        """Record the write and store the workspace.

        Args:
            identity: Workspace identity to store.
        """
        self.workspace_writes += 1
        await super().update_workspace_identity(identity)


async def test_authenticate_stores_the_workspace_only_when_it_changes(
    account_repository: FakeAccountRepository,
) -> None:
    """Write a reported workspace once, and again only after it changes."""
    server_settings = CountingServerSettingsRepository()
    authenticator, client = build_authenticator(
        account_repository,
        control_plane_user(),
        server_settings_repository=server_settings,
    )
    client.workspace = WORKSPACE

    await authenticator.authenticate("credential")
    await authenticator.authenticate("credential")
    assert server_settings.workspace_writes == 1

    moved = WORKSPACE.model_copy(update={"organization_id": uuid.uuid4()})
    client.workspace = moved
    await authenticator.authenticate("credential")
    assert server_settings.workspace_writes == 2
    assert server_settings.workspace_identity == moved


@pytest.mark.parametrize("name", ["x" * 256, "a\x00b"])
async def test_authenticate_keeps_the_stored_workspace_when_a_reported_name_is_invalid(
    account_repository: FakeAccountRepository,
    caplog: pytest.LogCaptureFixture,
    name: str,
) -> None:
    """Sign the user in, logging the faulty workspace field but not its value.

    The stored workspace and the analytics context stay as they were, with or
    without a workspace stored.
    """
    analytics = _RecordingAnalytics()
    server_settings = CountingServerSettingsRepository()
    authenticator, client = build_authenticator(
        account_repository,
        control_plane_user(),
        analytics,
        server_settings_repository=server_settings,
    )
    invalid = WORKSPACE.model_copy(update={"workspace_name": name})
    client.workspace = invalid
    await authenticator.authenticate("credential")

    assert server_settings.workspace_writes == 0
    assert analytics.workspaces == []

    client.workspace = WORKSPACE
    await authenticator.authenticate("credential")
    client.workspace = invalid
    await authenticator.authenticate("credential")

    assert server_settings.workspace_writes == 1
    assert server_settings.workspace_identity == WORKSPACE
    assert analytics.workspaces == [WORKSPACE]
    assert "('workspace_name',)" in caplog.text
    assert name not in caplog.text


async def test_authenticate_reactivates_deactivated_account(
    account_repository: FakeAccountRepository,
) -> None:
    """Reactivate a mirrored account that was deactivated locally."""
    external_id = uuid.uuid4()
    stored = await account_repository.create(
        Account(external_id=external_id, name="alice", active=False)
    )
    user = control_plane_user(username="alice", user_id=external_id)
    authenticator, _ = build_authenticator(account_repository, user)

    context = await authenticator.authenticate("credential")

    assert context.account.id == stored.id
    assert context.account.active is True


async def test_authenticate_never_claims_a_local_account(
    account_repository: FakeAccountRepository,
) -> None:
    """Raise instead of turning a same-named local account into an external one."""
    local_account = await account_repository.create(Account(name="alice"))
    user = control_plane_user(username="alice")
    authenticator, _ = build_authenticator(account_repository, user)

    with pytest.raises(ControlPlaneError):
        await authenticator.authenticate("credential")

    stored = await account_repository.get(local_account.id)
    assert stored.external_id is None


async def test_authenticate_keeps_user_and_service_account_namespaces_separate(
    account_repository: FakeAccountRepository,
) -> None:
    """Mirror a service account alongside a same-named local user account."""
    user_account = await account_repository.create(
        Account(name="alice", is_service_account=False)
    )
    user = control_plane_user(username="alice", is_service_account=True)
    authenticator, _ = build_authenticator(account_repository, user)

    context = await authenticator.authenticate("credential")

    assert context.account.id != user_account.id
    assert context.account.is_service_account is True


def _client_routed_to(
    handler: Callable[[httpx.Request], httpx.Response], **overrides: Any
) -> ControlPlaneClient:
    """Build a control plane client whose requests reach a handler.

    Only the transport is replaced, so the client keeps the headers and
    timeouts it configures itself.

    Args:
        handler: Answers each request.
        **overrides: Settings values applied to the client.

    Returns:
        Client wired to a mock transport.
    """
    client = ControlPlaneClient(control_plane_settings(**overrides))
    client._client._transport = httpx.MockTransport(handler)
    return client


def _build_authorization_payload() -> dict[str, Any]:
    """Build a minimal control plane authorization of alice on this workspace.

    Returns:
        JSON payload.
    """
    return {
        "user": {"id": str(uuid.uuid4()), "username": "alice"},
        "workspace": {
            "workspace_id": str(SERVER_ID),
            **WORKSPACE.model_dump(mode="json"),
        },
    }


def _answer_with_authorization(request: httpx.Request) -> httpx.Response:
    """Answer any request with a minimal control plane authorization.

    Args:
        request: Incoming request.

    Returns:
        HTTP response.
    """
    _ = request
    return httpx.Response(200, json=_build_authorization_payload())


async def test_authorize_user_reads_the_user_and_the_workspace() -> None:
    """Ask the workspace's authorize route and read both parts of its answer."""
    requests: list[httpx.Request] = []
    user_id = uuid.uuid4()

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "user": {
                    "id": str(user_id),
                    "username": "alice",
                    "email": "alice@example.com",
                    "is_service_account": False,
                    "password": None,
                    "is_onboarded": True,
                },
                "workspace": {
                    "workspace_id": str(SERVER_ID),
                    **WORKSPACE.model_dump(mode="json"),
                    "added_later": True,
                },
            },
        )

    client = _client_routed_to(answer)

    authorization = await client.authorize_user("credential", SERVER_ID)
    await client.close()

    assert requests[0].url.path == f"/workspaces/{SERVER_ID}/authorize"
    assert not requests[0].url.query
    assert requests[0].headers["Authorization"] == "Bearer credential"
    assert authorization.user.id == user_id
    assert authorization.user.username == "alice"
    assert authorization.user.email == "alice@example.com"
    assert authorization.workspace.workspace_id == SERVER_ID
    assert authorization.workspace.organization_id == WORKSPACE.organization_id
    assert authorization.workspace.workspace_name == WORKSPACE.workspace_name


async def test_authorize_user_asks_no_other_route_after_a_404() -> None:
    """Refuse the credential on a control plane without the workspace's route."""
    requests: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == f"/workspaces/{SERVER_ID}/authorize":
            return httpx.Response(404)
        return httpx.Response(200, json={"id": str(uuid.uuid4()), "username": "alice"})

    client = _client_routed_to(answer)

    with pytest.raises(ControlPlaneError, match="HTTP 404"):
        await client.authorize_user("credential", SERVER_ID)
    await client.close()

    assert [r.url.path for r in requests] == [f"/workspaces/{SERVER_ID}/authorize"]


async def test_authorize_user_refuses_a_null_workspace() -> None:
    """Take no authorization that names no workspace."""
    payload = {**_build_authorization_payload(), "workspace": None}
    client = _client_routed_to(lambda _: httpx.Response(200, json=payload))

    with pytest.raises(ControlPlaneError, match="no recognizable authorization"):
        await client.authorize_user("credential", SERVER_ID)
    await client.close()


async def test_authorize_user_describes_this_server_to_the_control_plane() -> None:
    """Send the id, version, and URL the control plane tracks the server by."""
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _answer_with_authorization(request)

    client = _client_routed_to(record, SERVER_URL="https://kitaru.example.com")

    await client.authorize_user("credential", SERVER_ID)
    await client.close()

    headers = requests[0].headers
    assert headers[SERVER_ID_HEADER] == str(client._settings.SERVER_ID)
    assert headers[SERVER_VERSION_HEADER] == version("kitaru")
    assert headers[SERVER_URL_HEADER] == "https://kitaru.example.com"


async def test_authorize_user_omits_the_url_header_when_unset() -> None:
    """Leave the URL header off rather than reporting an empty server URL."""
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _answer_with_authorization(request)

    client = _client_routed_to(record)

    await client.authorize_user("credential", SERVER_ID)
    await client.close()

    assert SERVER_URL_HEADER not in requests[0].headers


async def test_a_rejected_credential_is_not_retried() -> None:
    """Fail a rejected credential rather than sending it again."""
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(401)

    client = _client_routed_to(handle)

    with pytest.raises(ControlPlaneError, match="HTTP 401"):
        await client.authorize_user("credential", SERVER_ID)
    await client.close()

    assert [r.url.path for r in requests] == [f"/workspaces/{SERVER_ID}/authorize"]


async def test_authorize_user_raises_when_the_response_is_not_an_authorization() -> (
    None
):
    """Raise a control plane error rather than escaping as a validation error."""
    client = _client_routed_to(
        lambda _: httpx.Response(200, json={"detail": "nothing here"})
    )

    with pytest.raises(ControlPlaneError, match="no recognizable authorization"):
        await client.authorize_user("credential", SERVER_ID)
    await client.close()


async def test_authenticate_raises_when_username_missing(
    account_repository: FakeAccountRepository,
) -> None:
    """Raise when the control plane user has no username to mirror."""
    user = control_plane_user(username=None)
    authenticator, _ = build_authenticator(account_repository, user)

    with pytest.raises(ControlPlaneError, match="no username to mirror"):
        await authenticator.authenticate("credential")


async def test_authenticate_mirrors_an_email_username(
    account_repository: FakeAccountRepository,
) -> None:
    """Mirror an account for an SSO user, whose username is an email address."""
    user = control_plane_user(username="michael@zenml.io", email="michael@zenml.io")
    authenticator, _ = build_authenticator(account_repository, user)

    context = await authenticator.authenticate("credential")

    assert context.account.name == "michael@zenml.io"
    assert context.account.external_id == user.id


async def test_authenticate_raises_when_username_invalid(
    account_repository: FakeAccountRepository,
) -> None:
    """Raise when the control plane username is not a valid account name."""
    user = control_plane_user(username="alice smith")
    authenticator, _ = build_authenticator(account_repository, user)

    with pytest.raises(ControlPlaneError, match="not a valid account name"):
        await authenticator.authenticate("credential")


async def test_authenticate_passes_server_id_to_client(
    account_repository: FakeAccountRepository,
) -> None:
    """Pass the configured server id through to the control plane client."""
    user = control_plane_user()
    authenticator, client = build_authenticator(account_repository, user)

    await authenticator.authenticate("credential")

    assert client.received_server_id == SERVER_ID
    assert client.received_credentials == ["credential"]


async def test_authenticate_new_account_identifies_and_aliases(
    account_repository: FakeAccountRepository,
) -> None:
    """Identify a mirrored account and alias it to the control plane user."""
    analytics = _RecordingAnalytics()
    user = control_plane_user()
    authenticator, _ = build_authenticator(account_repository, user, analytics)

    context = await authenticator.authenticate("credential")

    assert len(analytics.identified) == 1
    user_id, traits = analytics.identified[0]
    assert user_id == context.account.id
    assert traits == {
        "is_service_account": False,
        "account_origin": "control_plane",
        "email": user.email,
        "control_plane_user_id": user.id,
    }
    assert analytics.tracked == [
        (
            context.account.id,
            AnalyticsEvent.ACCOUNT_CREATED,
            {"account_origin": "control_plane", "is_service_account": False},
        )
    ]
    assert analytics.aliased == [(user.id, context.account.id)]


async def test_authenticate_existing_account_does_not_identify(
    account_repository: FakeAccountRepository,
) -> None:
    """Skip identify and alias when the account already mirrors the user."""
    analytics = _RecordingAnalytics()
    external_id = uuid.uuid4()
    await account_repository.create(
        Account(external_id=external_id, name="alice", email="alice@example.com")
    )
    user = control_plane_user(user_id=external_id)
    authenticator, _ = build_authenticator(account_repository, user, analytics)

    await authenticator.authenticate("credential")

    assert analytics.identified == []
    assert analytics.tracked == []
    assert analytics.aliased == []


async def test_authenticate_service_account_identifies_the_flag(
    account_repository: FakeAccountRepository,
) -> None:
    """Carry the service account flag into the mirrored account's traits."""
    analytics = _RecordingAnalytics()
    user = control_plane_user(is_service_account=True)
    authenticator, _ = build_authenticator(account_repository, user, analytics)

    await authenticator.authenticate("credential")

    _, traits = analytics.identified[0]
    assert traits["is_service_account"] is True


@pytest.mark.parametrize(
    ("loc", "value"),
    [
        (("workspace",), None),
        (("workspace", "workspace_id"), "not-a-uuid"),
        (("workspace", "organization_id"), "not-a-uuid"),
    ],
)
async def test_authorize_user_refuses_a_missing_or_invalid_workspace(
    caplog: pytest.LogCaptureFixture, loc: tuple[str, ...], value: str | None
) -> None:
    """Refuse the answer, logging the faulty workspace field but not its value."""
    payload = _build_authorization_payload()
    if value is None:
        del payload["workspace"]
    else:
        payload["workspace"][loc[-1]] = value
    client = _client_routed_to(lambda _: httpx.Response(200, json=payload))

    with pytest.raises(ControlPlaneError, match="no recognizable authorization"):
        await client.authorize_user("credential", SERVER_ID)
    await client.close()

    assert "Refusing an invalid control plane authorization" in caplog.text
    assert str(loc) in caplog.text
    if value is not None:
        assert value not in caplog.text
