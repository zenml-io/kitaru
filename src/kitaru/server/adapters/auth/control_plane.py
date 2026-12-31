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
"""Control plane API client and the authentication it backs."""

import hashlib
import logging
import uuid
from collections import OrderedDict
from collections.abc import Callable, Mapping
from functools import cached_property, partial
from importlib.metadata import version
from time import monotonic
from typing import Any, NamedTuple
from weakref import WeakValueDictionary

import httpx
from pydantic import BaseModel, ConfigDict, ValidationError

from kitaru.analytics.events import AccountOrigin, AnalyticsEvent
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.server.api.config import APISettings
from kitaru.server.application.interfaces.account_repository import (
    AccountRepository,
)
from kitaru.server.application.interfaces.server_settings_repository import (
    ServerSettingsRepository,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.application.services.analytics_events import (
    build_account_created_properties,
    build_account_traits,
)
from kitaru.server.application.services.server_analytics import (
    ServerAnalytics,
)
from kitaru.server.domain.account import (
    Account,
    AccountNotFound,
    DuplicateAccountName,
)
from kitaru.server.domain.names import InvalidName, validate_account_name
from kitaru.transport import RetryTransport

logger = logging.getLogger(__name__)

# Headers the control plane reads to track a server it does not manage.
SERVER_ID_HEADER = "zenml-server-id"
SERVER_VERSION_HEADER = "zenml-server-version"
SERVER_URL_HEADER = "zenml-server-url"

_AUTH_CACHE_SECONDS = 30
_AUTH_CACHE_CAPACITY = 1024


class ControlPlaneError(Exception):
    """Raised when the control plane API cannot authorize a request."""


def _get_server_headers(settings: APISettings) -> dict[str, str]:
    """Describe this server to the control plane.

    The control plane records the version and URL it is told here, so it can
    report the server as reachable without polling it.

    Args:
        settings: Runtime settings identifying this server.

    Returns:
        Headers sent on every control plane API request.
    """
    headers = {
        SERVER_ID_HEADER: str(settings.SERVER_ID),
        SERVER_VERSION_HEADER: version("kitaru"),
    }
    if settings.SERVER_URL:
        headers[SERVER_URL_HEADER] = settings.SERVER_URL
    return headers


class ControlPlaneWorkspace(BaseModel):
    """Workspace the control plane authorized a user on, with its organization."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    workspace_id: uuid.UUID
    organization_id: uuid.UUID
    organization_name: str
    workspace_name: str

    def to_identity(self) -> WorkspaceIdentity:
        """Build the workspace identity a server stores.

        Raises:
            ValidationError: A name is not one the server stores.

        Returns:
            Organization ID with the organization and workspace names.
        """
        return WorkspaceIdentity(
            organization_id=self.organization_id,
            organization_name=self.organization_name,
            workspace_name=self.workspace_name,
        )


class ControlPlaneUser(BaseModel):
    """Control plane API user accepted for server access."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    id: uuid.UUID
    username: str | None = None
    email: str | None = None
    is_service_account: bool = False


class ControlPlaneAuthorization(BaseModel):
    """Control plane API user authorized on a workspace."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    user: ControlPlaneUser
    workspace: ControlPlaneWorkspace


class _AuthorizedAccount(NamedTuple):
    """Local identity authorized by a successful Control Plane check."""

    account_id: uuid.UUID
    external_id: uuid.UUID
    is_service_account: bool
    expires_at: float


class _PendingApproval:
    """Mark checks of the same key that began before its next invalidation."""


class _AuthorizationCache:
    """Short-lived API key approvals for one server and workspace."""

    def __init__(self) -> None:
        self._workspace: tuple[uuid.UUID, WorkspaceIdentity] | None = None
        self._workspace_expires_at = 0.0
        # Only in-flight requests keep a marker alive, including across commit.
        # Canceled requests and rollbacks leave no record of arbitrary keys.
        self._pending: WeakValueDictionary[bytes, _PendingApproval] = (
            WeakValueDictionary()
        )
        self.accounts: OrderedDict[bytes, _AuthorizedAccount] = OrderedDict()

    def begin(self, digest: bytes) -> _PendingApproval:
        """Track an authorization until it commits or the key is rejected."""
        return self._pending.setdefault(digest, _PendingApproval())

    def invalidate(self, digest: bytes) -> None:
        """Supersede committed and pending approvals for a rejected or rechecked key."""
        self._pending.pop(digest, None)
        self.accounts.pop(digest, None)

    def lookup(self, server_id: uuid.UUID, digest: bytes) -> _AuthorizedAccount | None:
        """Return a live approval only for direct requests on this workspace."""
        cached = self.accounts.get(digest)
        if (
            cached is not None
            and cached.expires_at > monotonic()
            and self._workspace is not None
            and self._workspace[0] == server_id
        ):
            return cached
        self.accounts.pop(digest, None)
        return None

    def matches_workspace(
        self, server_id: uuid.UUID, identity: WorkspaceIdentity
    ) -> bool:
        """Check the last committed workspace before querying server settings."""
        return (
            self._workspace == (server_id, identity)
            and self._workspace_expires_at > monotonic()
        )

    def remember(
        self,
        pending: _PendingApproval | None,
        workspace: tuple[uuid.UUID, WorkspaceIdentity],
        digest: bytes | None,
        account: _AuthorizedAccount,
    ) -> None:
        """Publish a committed approval without extending older approvals."""
        now = monotonic()
        current = digest is None or self._pending.get(digest) is pending
        if self._workspace is not None and self._workspace != workspace:
            # Even a late commit can change the stored workspace. Drop stale
            # approvals without trusting that commit to authorize a key.
            self._pending.clear()
            self.accounts.clear()
            self._workspace = None
        if not current or account.expires_at <= now:
            return
        if self._workspace is None or self._workspace_expires_at <= now:
            self._workspace = workspace
            self._workspace_expires_at = account.expires_at
        # A session-token login can reveal a workspace move. Only API keys
        # authenticate subsequent requests directly.
        if digest is None:
            return
        self.accounts[digest] = account
        self.accounts.move_to_end(digest)
        if len(self.accounts) > _AUTH_CACHE_CAPACITY:
            self.accounts.popitem(last=False)


class ControlPlaneClient:
    """Call control plane API endpoints needed by a Kitaru server."""

    def __init__(self, settings: APISettings) -> None:
        """Create a control plane API client from server settings.

        Args:
            settings: Runtime settings with the control plane API URL and the
                identity of this server.
        """
        self._settings = settings
        limits = httpx.Limits(
            max_connections=settings.CONTROL_PLANE_CONNECTION_POOL_SIZE,
            max_keepalive_connections=(settings.CONTROL_PLANE_CONNECTION_POOL_SIZE),
        )
        transport = RetryTransport(
            httpx.AsyncHTTPTransport(
                limits=limits,
                retries=settings.CONTROL_PLANE_RETRY_CONNECT,
            ),
            retries=(
                settings.CONTROL_PLANE_RETRY_READ
                + settings.CONTROL_PLANE_RETRY_STATUS
                + settings.CONTROL_PLANE_RETRY_OTHER
            ),
            backoff=settings.CONTROL_PLANE_RETRY_BACKOFF_SECONDS,
        )
        self._client = httpx.AsyncClient(
            base_url=settings.CONTROL_PLANE_API_URL.rstrip("/"),
            timeout=settings.CONTROL_PLANE_TIMEOUT_SECONDS,
            transport=transport,
            headers={"Accept": "application/json", **_get_server_headers(settings)},
        )

    @cached_property
    def auth_cache(self) -> _AuthorizationCache:
        """Share approvals across request-scoped authenticators on this client."""
        return _AuthorizationCache()

    async def close(self) -> None:
        """Close pooled control plane API connections."""
        await self._client.aclose()

    async def authorize_user(
        self, credential: str, server_id: uuid.UUID
    ) -> ControlPlaneAuthorization:
        """Validate a caller credential for direct server access.

        Args:
            credential: Bearer token supplied by the caller.
            server_id: Workspace this server serves.

        Raises:
            ControlPlaneError: The response does not describe a user and the
                workspace it is authorized on.

        Returns:
            Control plane user the credential identifies, with the workspace
            the control plane authorized it on.
        """
        payload = await self._request_json(
            "GET", f"/workspaces/{server_id}/authorize", token=credential
        )
        try:
            return ControlPlaneAuthorization.model_validate(payload)
        except ValidationError as exc:
            # Log only where and how it failed, never the values it carried.
            logger.warning(
                "Refusing an invalid control plane authorization: %s",
                [(error["loc"], error["type"]) for error in exc.errors()],
            )
            raise ControlPlaneError(
                "Control plane API returned no recognizable authorization."
            ) from exc

    async def _request_json(
        self,
        method: str,
        path: str,
        token: str | None = None,
        query: Mapping[str, str | list[str]] | None = None,
        json_body: object | None = None,
        form_body: dict[str, str] | None = None,
    ) -> Any:
        """Run one control plane API request and decode its JSON response.

        Retryable statuses and transport errors are retried by the transport.

        Args:
            method: HTTP method.
            path: Absolute API path.
            token: Optional bearer token.
            query: Optional query parameters.
            json_body: Optional JSON request body.
            form_body: Optional form request body.

        Raises:
            ControlPlaneError: The request fails or returns invalid JSON.

        Returns:
            Decoded JSON response, or an empty object for empty responses.
        """
        response = await self._send(method, path, token, query, json_body, form_body)
        if response.status_code >= 400:
            raise ControlPlaneError(
                f"Control plane API returned HTTP {response.status_code}."
            )
        if not response.content:
            return {}
        try:
            return response.json()
        except ValueError as exc:
            raise ControlPlaneError("Control plane API returned invalid JSON.") from exc

    async def _send(
        self,
        method: str,
        path: str,
        token: str | None,
        query: Mapping[str, str | list[str]] | None,
        json_body: object | None,
        form_body: dict[str, str] | None,
    ) -> httpx.Response:
        """Send one control plane API request.

        Args:
            method: HTTP method.
            path: Absolute API path.
            token: Optional bearer token.
            query: Optional query parameters.
            json_body: Optional JSON request body.
            form_body: Optional form request body.

        Raises:
            ControlPlaneError: The request could not be delivered.

        Returns:
            HTTP response, including error statuses.
        """
        headers = {"Authorization": f"Bearer {token}"} if token else None
        try:
            return await self._client.request(
                method.upper(),
                path,
                params=query,
                headers=headers,
                json=json_body,
                data=form_body,
            )
        except httpx.HTTPError as exc:
            raise ControlPlaneError("Control plane API request failed.") from exc


class ControlPlaneAuthenticator:
    """Resolve control plane credentials into locally mirrored accounts."""

    def __init__(
        self,
        client: ControlPlaneClient,
        account_repository: AccountRepository,
        server_settings_repository: ServerSettingsRepository,
        server_id: uuid.UUID,
        analytics: ServerAnalytics | None = None,
        after_commit: Callable[[Callable[[], None]], None] | None = None,
    ) -> None:
        """Create a control plane authenticator.

        Args:
            client: Control plane API client.
            account_repository: Account repository holding mirrored accounts.
            server_settings_repository: Repository storing the workspace this
                server serves.
            server_id: Server instance this API represents.
            analytics: Analytics tracker, None skips tracking.
            after_commit: Defer cache writes until the auth transaction commits.
                In-memory repositories can publish immediately.
        """
        self._client = client
        self._account_repository = account_repository
        self._server_settings_repository = server_settings_repository
        self._server_id = server_id
        self._analytics = analytics
        self._after_commit = after_commit

    async def authenticate(
        self, credential: str, *, for_login: bool = False
    ) -> AuthContext:
        """Authorize a control plane credential and mirror its user.

        Args:
            credential: Control plane session token or API key.
            for_login: Always reauthorize before issuing a new session.

        Raises:
            ControlPlaneError: The credential does not identify a user this
                server accepts, or the control plane authorized it on another
                workspace.

        Returns:
            Request context for the mirrored account.
        """
        cache = self._client.auth_cache
        digest = None
        if credential.startswith(CONTROL_PLANE_API_KEY_PREFIX):
            digest = hashlib.sha256(credential.encode()).digest()
            if for_login:
                cache.invalidate(digest)
            elif (cached := cache.lookup(self._server_id, digest)) is not None:
                try:
                    return await self._resolve_cached_account(cached)
                except ControlPlaneError:
                    cache.invalidate(digest)
                    raise

        pending = cache.begin(digest) if digest is not None else None
        expires_at = monotonic() + _AUTH_CACHE_SECONDS
        try:
            authorization = await self._client.authorize_user(
                credential, self._server_id
            )
            workspace = authorization.workspace
            if workspace.workspace_id != self._server_id:
                raise ControlPlaneError(
                    f"Control plane API authorized workspace {workspace.workspace_id}, "
                    f"not this server's workspace {self._server_id}."
                )
        except ControlPlaneError:
            # Another request may have approved this key while we awaited a reply.
            if digest is not None:
                cache.invalidate(digest)
            raise
        identity = None
        try:
            identity = workspace.to_identity()
        except ValidationError as exc:
            logger.warning(
                "Ignoring an invalid control plane workspace identity: %s",
                [(error["loc"], error["type"]) for error in exc.errors()],
            )
        if identity is not None and not cache.matches_workspace(
            self._server_id, identity
        ):
            stored = await self._server_settings_repository.get_workspace_identity()
            if stored != identity:
                await self._server_settings_repository.update_workspace_identity(
                    identity
                )
        account = await self._mirror_account(authorization.user)
        if identity is not None:
            if self._analytics is not None:
                # The first events of a new account should already name its
                # workspace when the auth session commits.
                self._analytics.set_workspace(identity)
            approval = _AuthorizedAccount(
                account.id,
                authorization.user.id,
                account.is_service_account,
                expires_at,
            )
            publish = partial(
                cache.remember,
                pending,
                (self._server_id, identity),
                digest,
                approval,
            )
            if self._after_commit is None:
                publish()
            else:
                self._after_commit(publish)
        return AuthContext(account=account)

    async def _resolve_cached_account(self, cached: _AuthorizedAccount) -> AuthContext:
        # Never replay a stale profile, reactivate an account, or cache permissions.
        try:
            account = await self._account_repository.get(
                cached.account_id, cached.is_service_account
            )
        except AccountNotFound as exc:
            raise ControlPlaneError("The mirrored account no longer exists.") from exc
        if not account.active or account.external_id != cached.external_id:
            raise ControlPlaneError(
                "The mirrored account is no longer active or linked."
            )
        return AuthContext(account=account)

    async def _mirror_account(self, user: ControlPlaneUser) -> Account:
        name = self._get_account_name(user)
        # An account is external from creation onwards. A local account is
        # never claimed by a control plane user, not even on a name match.
        try:
            account = await self._account_repository.get_by_external_id(
                user.id, user.is_service_account
            )
        except AccountNotFound:
            return await self._create_account(user, name)
        if account.name == name and account.email == user.email and account.active:
            # Nothing to update, save the DB roundtrip.
            return account
        account.update_identity(name, user.email)
        account.update_active(True)
        try:
            return await self._account_repository.update(account)
        except DuplicateAccountName as exc:
            raise ControlPlaneError(self._get_name_taken_message(name)) from exc

    async def _create_account(self, user: ControlPlaneUser, name: str) -> Account:
        logger.info("Creating account mirroring control plane user %s.", user.id)
        try:
            account = await self._account_repository.create(
                Account(
                    is_service_account=user.is_service_account,
                    external_id=user.id,
                    name=name,
                    email=user.email,
                )
            )
        except DuplicateAccountName as exc:
            raise ControlPlaneError(self._get_name_taken_message(name)) from exc
        if self._analytics is not None:
            self._analytics.identify(
                account.id,
                build_account_traits(account, AccountOrigin.CONTROL_PLANE),
            )
            self._analytics.track(
                account.id,
                AnalyticsEvent.ACCOUNT_CREATED,
                build_account_created_properties(account, AccountOrigin.CONTROL_PLANE),
            )
            self._analytics.alias(user_id=user.id, previous_id=account.id)
        return account

    @staticmethod
    def _get_name_taken_message(name: str) -> str:
        return f"Account name '{name}' is already registered to another account."

    @staticmethod
    def _get_account_name(user: ControlPlaneUser) -> str:
        if not user.username:
            raise ControlPlaneError(
                f"Control plane user {user.id} has no username to mirror."
            )
        try:
            return validate_account_name(user.username)
        except InvalidName as exc:
            raise ControlPlaneError(
                f"Control plane username '{user.username}' is not a valid account name."
            ) from exc
