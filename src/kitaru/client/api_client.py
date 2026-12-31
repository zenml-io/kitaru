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
"""Kitaru API client."""

import copy
import os
from collections.abc import AsyncIterable
from functools import cached_property
from importlib import import_module
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import httpx

from kitaru.analytics.source import AnalyticsSource
from kitaru.api_models.v1.auth import CONTROL_PLANE_API_KEY_PREFIX
from kitaru.client.auth import (
    CredentialStoreTokenSource,
    RenewingTokenAuth,
    StaticTokenAuth,
    TokenAuth,
)
from kitaru.client.config import get_analytics_id, get_server_url
from kitaru.client.credential_store import CredentialStore
from kitaru.client.exceptions import (
    APIError,
    InvalidServerResponseError,
    raise_for_response,
)
from kitaru.headers import CLIENT_HEADER, SKILL_HEADER, format_client_header
from kitaru.transport import IDEMPOTENCY_KEY_HEADER, build_async_client, is_trace_upload

if TYPE_CHECKING:
    from kitaru.client.resources.accounts import AccountsResource as AccountsResource
    from kitaru.client.resources.agent_versions import (
        AgentVersionsResource as AgentVersionsResource,
    )
    from kitaru.client.resources.agents import AgentsResource as AgentsResource
    from kitaru.client.resources.analyses import AnalysesResource as AnalysesResource
    from kitaru.client.resources.analyzers import AnalyzersResource as AnalyzersResource
    from kitaru.client.resources.annotations import (
        AnnotationsResource as AnnotationsResource,
    )
    from kitaru.client.resources.api_keys import ApiKeysResource as ApiKeysResource
    from kitaru.client.resources.auth import AuthResource as AuthResource
    from kitaru.client.resources.blobs import BlobsResource as BlobsResource
    from kitaru.client.resources.cohort_versions import (
        CohortVersionsResource as CohortVersionsResource,
    )
    from kitaru.client.resources.cohorts import CohortsResource as CohortsResource
    from kitaru.client.resources.connections import (
        ConnectionsResource as ConnectionsResource,
    )
    from kitaru.client.resources.devices import DevicesResource as DevicesResource
    from kitaru.client.resources.evaluations import (
        EvaluationsResource as EvaluationsResource,
    )
    from kitaru.client.resources.evaluators import (
        EvaluatorsResource as EvaluatorsResource,
    )
    from kitaru.client.resources.experiment_runs import (
        ExperimentRunsResource as ExperimentRunsResource,
    )
    from kitaru.client.resources.experiments import (
        ExperimentsResource as ExperimentsResource,
    )
    from kitaru.client.resources.importers import ImportersResource as ImportersResource
    from kitaru.client.resources.imports import ImportsResource as ImportsResource
    from kitaru.client.resources.info import InfoResource as InfoResource
    from kitaru.client.resources.insights import InsightsResource as InsightsResource
    from kitaru.client.resources.investigations import (
        InvestigationsResource as InvestigationsResource,
    )
    from kitaru.client.resources.jobs import JobsResource as JobsResource
    from kitaru.client.resources.replays import ReplaysResource as ReplaysResource
    from kitaru.client.resources.secrets import SecretsResource as SecretsResource
    from kitaru.client.resources.service_accounts import (
        ServiceAccountsResource as ServiceAccountsResource,
    )
    from kitaru.client.resources.session_runs import (
        SessionRunsResource as SessionRunsResource,
    )
    from kitaru.client.resources.sessions import SessionsResource as SessionsResource
    from kitaru.client.resources.tags import TagsResource as TagsResource
    from kitaru.client.resources.tasks import TasksResource as TasksResource
    from kitaru.client.resources.users import UsersResource as UsersResource
    from kitaru.client.resources.workers import WorkersResource as WorkersResource

_MAX_IDEMPOTENCY_KEY_LENGTH = 255


def validate_idempotency_key(key: str | None, parameter: str) -> str | None:
    """Validate and normalize an idempotency key.

    Args:
        key: Idempotency key, or None to use the default behavior.
        parameter: Public parameter name used in validation errors.

    Raises:
        APIError: The key is empty, non-ASCII, too long, or contains non-printable
            characters.

    Returns:
        Normalized key, or None when no key was supplied.
    """
    if key is None:
        return None
    normalized = key.strip()
    if (
        not normalized
        or len(normalized) > _MAX_IDEMPOTENCY_KEY_LENGTH
        or not normalized.isascii()
        or not normalized.isprintable()
    ):
        raise APIError(400, f"Invalid {parameter}.")
    return normalized


_T = TypeVar("_T")


class _Resource(cached_property[_T]):
    """Import the module named by the attribute and bind its resource once."""

    def __init__(self, class_name: str) -> None:
        """Register a resource class without importing its API models."""

        def bind(client: "KitaruAPIClient") -> _T:
            module = import_module(f"kitaru.client.resources.{self.attrname}")
            return getattr(module, class_name)(client)

        super().__init__(bind)


class KitaruAPIClient:
    """Kitaru API client."""

    accounts = _Resource["AccountsResource"]("AccountsResource")
    agent_versions = _Resource["AgentVersionsResource"]("AgentVersionsResource")
    agents = _Resource["AgentsResource"]("AgentsResource")
    analyses = _Resource["AnalysesResource"]("AnalysesResource")
    analyzers = _Resource["AnalyzersResource"]("AnalyzersResource")
    annotations = _Resource["AnnotationsResource"]("AnnotationsResource")
    api_keys = _Resource["ApiKeysResource"]("ApiKeysResource")
    auth = _Resource["AuthResource"]("AuthResource")
    blobs = _Resource["BlobsResource"]("BlobsResource")
    cohort_versions = _Resource["CohortVersionsResource"]("CohortVersionsResource")
    cohorts = _Resource["CohortsResource"]("CohortsResource")
    connections = _Resource["ConnectionsResource"]("ConnectionsResource")
    devices = _Resource["DevicesResource"]("DevicesResource")
    evaluations = _Resource["EvaluationsResource"]("EvaluationsResource")
    evaluators = _Resource["EvaluatorsResource"]("EvaluatorsResource")
    experiment_runs = _Resource["ExperimentRunsResource"]("ExperimentRunsResource")
    experiments = _Resource["ExperimentsResource"]("ExperimentsResource")
    importers = _Resource["ImportersResource"]("ImportersResource")
    imports = _Resource["ImportsResource"]("ImportsResource")
    info = _Resource["InfoResource"]("InfoResource")
    insights = _Resource["InsightsResource"]("InsightsResource")
    investigations = _Resource["InvestigationsResource"]("InvestigationsResource")
    jobs = _Resource["JobsResource"]("JobsResource")
    replays = _Resource["ReplaysResource"]("ReplaysResource")
    secrets = _Resource["SecretsResource"]("SecretsResource")
    service_accounts = _Resource["ServiceAccountsResource"]("ServiceAccountsResource")
    session_runs = _Resource["SessionRunsResource"]("SessionRunsResource")
    sessions = _Resource["SessionsResource"]("SessionsResource")
    tags = _Resource["TagsResource"]("TagsResource")
    tasks = _Resource["TasksResource"]("TasksResource")
    users = _Resource["UsersResource"]("UsersResource")
    workers = _Resource["WorkersResource"]("WorkersResource")

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        credential_store: CredentialStore | None = None,
        timeout: float = 30.0,
        retries: int = 3,
        pool_size: int = 20,
        analytics_source: AnalyticsSource = AnalyticsSource.PYTHON,
    ) -> None:
        """Initialize the client.

        Args:
            base_url: Server base URL, read from KITARU_API_URL and then the
                stored server URL when omitted.
            api_key: API key authenticating this client. A server key is sent
                as a bearer token, a control plane key is exchanged for a
                session token held in memory. Read from KITARU_API_TOKEN and
                then KITARU_API_KEY when omitted.
            credential_store: Store holding the credentials this client
                authenticates with, renewing its token as it expires. Defaults
                to the on-disk store when no API key is given.
            timeout: Request timeout in seconds.
            retries: Retry count for failed requests.
            pool_size: Connection pool size.
            analytics_source: Client sending the requests.

        Raises:
            RuntimeError: No server URL is configured.
            ValueError: Both an API key and a credential store were supplied.
        """
        if api_key is not None and credential_store is not None:
            raise ValueError("api_key and credential_store are mutually exclusive")
        if base_url is None:
            base_url = os.environ.get("KITARU_API_URL") or get_server_url()
            if not base_url:
                raise RuntimeError("No server URL is configured")

        self._base_url = base_url
        self._owns_transport = True
        self._owns_auth = True
        self._request_headers: dict[str, str] = {}
        identification = format_client_header(analytics_source)
        client_identification = format_client_header(
            analytics_source, get_analytics_id()
        )
        headers = {"User-Agent": identification, CLIENT_HEADER: client_identification}
        if skill := os.environ.get("KITARU_ACTIVE_SKILL"):
            headers[SKILL_HEADER] = skill
        self._http = build_async_client(
            base_url, headers, timeout=timeout, retries=retries, pool_size=pool_size
        )
        self._auth: TokenAuth | None = None

        if api_key is None and credential_store is None:
            if api_token := os.environ.get("KITARU_API_TOKEN"):
                self._auth = StaticTokenAuth(api_token)
            elif api_key := os.environ.get("KITARU_API_KEY"):
                # Used later
                pass
            else:
                # Nothing configured, fall back to the on-disk credential store.
                credential_store = CredentialStore()

        if api_key:
            if api_key.startswith(CONTROL_PLANE_API_KEY_PREFIX):
                # Control plane API keys are exchanged for a session token, so
                # we need an in-memory credential store to hold it.
                credential_store = CredentialStore(persist=False)
                credential_store.set_api_key(base_url, api_key)
            else:
                self._auth = StaticTokenAuth(api_key)

        if credential_store is not None:
            self._auth = RenewingTokenAuth(
                CredentialStoreTokenSource(base_url, credential_store, self.auth)
            )

    def _copy_for_view(self) -> "KitaruAPIClient":
        """Share transport state without reusing resources bound to this client."""
        view = copy.copy(self)
        for name, descriptor in vars(KitaruAPIClient).items():
            if isinstance(descriptor, _Resource):
                vars(view).pop(name, None)
        return view

    def with_token(self, token: str) -> "KitaruAPIClient":
        """Return a view of this client authenticating with a fixed bearer token.

        Args:
            token: Bearer token attached to every request sent through the
                view.

        Returns:
            Client view authenticating with the given token.
        """
        return self.with_auth(StaticTokenAuth(token))

    @property
    def base_url(self) -> str:
        """Return the server base URL this client resolved.

        Returns:
            Server base URL.
        """
        return self._base_url

    def with_auth(self, auth: TokenAuth) -> "KitaruAPIClient":
        """Return a view of this client authenticating with the given auth flow.

        The view shares this client's HTTP transport instead of opening a new
        connection pool. Closing the view closes only its auth flow, and
        closing this client also invalidates the view.

        Args:
            auth: Auth flow attached to every request sent through the view.

        Returns:
            Client view authenticating with the given auth flow.
        """
        view: KitaruAPIClient = self._copy_for_view()
        view._auth = auth
        view._owns_transport = False
        view._owns_auth = True
        return view

    def with_options(
        self, consistency: Literal["strong"] | None = None
    ) -> "KitaruAPIClient":
        """Return a view of this client with request options applied.

        The view shares this client's HTTP transport and auth flow, and
        closing it leaves both open.

        Args:
            consistency: ``strong`` sends ``Prefer: consistency=strong`` on
                every request, so endpoints that serve reads from a replica
                serve the view from the primary database.

        Returns:
            Client view with the options applied.
        """
        view: KitaruAPIClient = self._copy_for_view()
        if consistency == "strong":
            view._request_headers = {
                **self._request_headers,
                "Prefer": "consistency=strong",
            }
        view._owns_transport = False
        view._owns_auth = False
        return view

    async def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        json: Any = None,
        data: dict[str, str] | None = None,
        files: dict[str, tuple[str | None, bytes, str]] | None = None,
        content: bytes | AsyncIterable[bytes] | None = None,
        headers: dict[str, str] | None = None,
        idempotency_key: str | None = None,
        authenticate: bool = True,
    ) -> httpx.Response:
        """Send a request and raise a typed error on failure.

        Args:
            method: HTTP method.
            path: Request path relative to the base URL.
            params: Query parameters.
            json: JSON request body.
            data: Form request body.
            files: Multipart file fields, filename/content/content-type per
                field.
            content: Raw or streaming request body.
            headers: Additional request headers.
            idempotency_key: Idempotency key overriding the transport's
                random default.
            authenticate: Whether to send the request through this client's
                auth flow. The login endpoints send their own credential.

        Raises:
            APIError: The explicit idempotency key is invalid or the response
                has an error status code.
            InvalidServerResponseError: The response is not an API response.

        Returns:
            HTTP response.
        """
        if params is not None:
            # httpx renders None query values as empty strings, which the
            # server rejects for typed filters.
            params = {key: value for key, value in params.items() if value is not None}
        normalized_idempotency_key = validate_idempotency_key(
            idempotency_key, "idempotency_key"
        )
        if normalized_idempotency_key is not None:
            headers = {
                **(headers or {}),
                IDEMPOTENCY_KEY_HEADER: normalized_idempotency_key,
            }
        if self._request_headers:
            headers = {**self._request_headers, **(headers or {})}
        response = await self._http.request(
            method,
            path,
            params=params,
            json=json,
            data=data,
            files=files,
            content=content,
            headers=headers,
            auth=self._auth if authenticate else None,
            extensions={"kitaru.gzip": True}
            if json is not None and is_trace_upload(method, path)
            else None,
        )
        raise_for_response(response)
        # A UI catch-all or proxy answers an unknown path with an HTML page
        # and a success status, usually on a client/server version mismatch.
        if response.headers.get("Content-Type", "").startswith("text/html"):
            raise InvalidServerResponseError(
                f"The server answered {method} {path} with an HTML page "
                "instead of an API response"
            )
        return response

    async def close(self) -> None:
        """Close the auth flow and HTTP transport this client owns."""
        if self._auth is not None and self._owns_auth:
            await self._auth.close()
        if self._owns_transport:
            await self._http.aclose()

    async def __aenter__(self) -> "KitaruAPIClient":
        """Enter the context manager.

        Returns:
            The client.
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and close the client.

        Args:
            exc_type: Exception type.
            exc: Exception instance.
            traceback: Exception traceback.
        """
        await self.close()
