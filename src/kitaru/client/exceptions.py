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
"""Typed client exceptions."""

import re
import uuid
from collections.abc import Sequence

import httpx

from kitaru.api_models.v1.agent import AgentResponse
from kitaru.api_models.v1.agent_version import AgentVersionCreateRequest


class KitaruClientError(Exception):
    """Kitaru client error."""


class InvalidReferenceError(KitaruClientError, ValueError):
    """Reference string is blank or malformed."""


class AmbiguousReferenceError(KitaruClientError):
    """Reference matched more than one stored record."""

    def __init__(self, message: str, *, ids: Sequence[uuid.UUID] = ()) -> None:
        """Initialize the error.

        Args:
            message: Human-readable conflict description.
            ids: Conflicting record ids, when known.
        """
        super().__init__(message)
        self.ids: tuple[uuid.UUID, ...] = tuple(ids)


class AgentRegistrationError(KitaruClientError):
    """Initial-version request failure after successful agent creation."""

    def __init__(
        self,
        agent: AgentResponse,
        version_request: AgentVersionCreateRequest,
        version_idempotency_key: str,
        cause: Exception,
    ) -> None:
        """Initialize the error.

        Args:
            agent: Successfully created agent.
            version_request: Exact initial-version request.
            version_idempotency_key: Idempotency key used for the version request.
            cause: Original request error.
        """
        super().__init__(
            f"Agent {agent.id} was created, but its initial version request did not "
            f"return successfully: {cause}"
        )
        self.agent = agent
        self.version_request = version_request
        self.version_idempotency_key = version_idempotency_key
        self.cause = cause


class APIError(KitaruClientError):
    """API error."""

    def __init__(
        self, status_code: int, detail: str, *, code: str | None = None
    ) -> None:
        """Initialize the error.

        Args:
            status_code: HTTP status code.
            detail: Error detail.
            code: Optional machine-readable error code.
        """
        super().__init__(f"{status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail
        self.code = code


_MASTRA_REPLAY_REFUSAL = re.compile(
    r"Session ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}): "
    r"(mastra_replay_[a-z][a-z0-9_]{0,63})"
)


def parse_mastra_replay_refusal(detail: str) -> dict[str, str] | None:
    """Extract the refused session id and safe reason code from a conflict detail.

    Args:
        detail: Error detail returned by the server.

    Returns:
        ``session_id`` and ``reason`` of the refusal, or ``None`` when the
        detail is not a Mastra replay refusal.
    """
    match = _MASTRA_REPLAY_REFUSAL.fullmatch(detail)
    if match is None:
        return None
    return {"session_id": match.group(1), "reason": match.group(2)}


class AuthenticationError(APIError):
    """Authentication error."""


class AuthorizationError(APIError):
    """Authorization error."""


class NotFoundError(APIError):
    """Not found error."""


class ReferenceNotFoundError(NotFoundError):
    """Reference lookup found no matching stored record."""


class ValidationError(APIError):
    """Validation error."""


class ServerError(APIError):
    """Server error."""


class TokenGrantError(APIError):
    """Token grant error."""

    def __init__(
        self,
        status_code: int,
        detail: str,
        error: str,
        *,
        code: str | None = None,
    ) -> None:
        """Initialize the error.

        Args:
            status_code: HTTP status code.
            detail: Error detail.
            error: OAuth 2.0 error code.
            code: Optional machine-readable API error code.
        """
        super().__init__(status_code, detail, code=code)
        self.error = error


class InvalidServerResponseError(KitaruClientError):
    """Invalid server response error."""


class ResponseTooLargeError(KitaruClientError):
    """Response exceeded a caller-selected byte limit."""

    def __init__(self, max_bytes: int, content_length: int | None = None) -> None:
        """Initialize the error.

        Args:
            max_bytes: Maximum response bytes accepted by the caller.
            content_length: Declared response size when the server supplied one.
        """
        detail = f"Response exceeds the {max_bytes}-byte limit"
        if content_length is not None:
            detail = f"{detail} (declared {content_length} bytes)"
        super().__init__(detail)
        self.max_bytes = max_bytes
        self.content_length = content_length


_STATUS_ERRORS: dict[int, type[APIError]] = {
    401: AuthenticationError,
    403: AuthorizationError,
    404: NotFoundError,
    422: ValidationError,
}


def raise_for_response(response: httpx.Response) -> None:
    """Raise a typed error for an error response.

    Args:
        response: HTTP response.

    Raises:
        APIError: The response has an error status code.
        InvalidServerResponseError: The response has a malformed error code.
    """
    if response.is_success:
        return

    detail = response.text
    try:
        payload = response.json()
    except ValueError:
        payload = None
    code = None
    if isinstance(payload, dict):
        code = payload.get("code")
        if code is not None and not isinstance(code, str):
            raise InvalidServerResponseError(
                "Error response code must be a string or null"
            )
        if isinstance(payload.get("detail"), str):
            detail = payload["detail"]
    if response.status_code == httpx.codes.BAD_REQUEST and isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, str):
            # OAuth 2.0 error bodies carry error_description where Kitaru's own
            # error bodies carry detail.
            description = payload.get("error_description")
            if isinstance(description, str):
                detail = description
            raise TokenGrantError(response.status_code, detail, error, code=code)

    error_class = _STATUS_ERRORS.get(response.status_code)
    if error_class is None:
        error_class = ServerError if response.status_code >= 500 else APIError
    raise error_class(response.status_code, detail, code=code)
