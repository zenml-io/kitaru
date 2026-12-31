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
"""User-facing Langfuse connection and API errors."""

import os
import ssl

import httpx
from langfuse.api.core import ApiError

from kitaru.task.importer import SessionImportError

_DEFAULT_HOST = "https://cloud.langfuse.com"
_AUTH_HELP = (
    "Check that the public and secret key come from the same project, and that "
    "the host matches where that project lives (EU: https://cloud.langfuse.com, "
    "US: https://us.cloud.langfuse.com)."
)


def is_auth_error(exc: BaseException) -> bool:
    """Return whether Langfuse rejected the credentials."""
    return isinstance(exc, ApiError) and exc.status_code in {401, 403}


def is_connection_error(exc: BaseException) -> bool:
    """Return whether a trace read failed to reach the configured host."""
    return _chain_has(
        exc,
        (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError, ssl.SSLError),
    )


def get_configured_host() -> str:
    """Return the Langfuse host from the connection env, without credentials."""
    raw = next(
        (
            value.strip()
            for value in (
                os.environ.get("LANGFUSE_BASE_URL", ""),
                os.environ.get("LANGFUSE_HOST", ""),
                _DEFAULT_HOST,
            )
            if value.strip()
        ),
        _DEFAULT_HOST,
    )
    try:
        url = httpx.URL(raw)
    except httpx.InvalidURL:
        return "the configured host"
    if url.scheme not in {"http", "https"} or not url.host:
        return "the configured host"
    return str(url.copy_with(username=None, password=None, query=None, fragment=None))


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    """Return the exception, its causes, and its contexts without cycling."""
    seen: set[int] = set()
    pending = [exc]
    chain: list[BaseException] = []
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        chain.append(current)
        if current.__cause__ is not None:
            pending.append(current.__cause__)
        if current.__context__ is not None:
            pending.append(current.__context__)
    return chain


def _chain_has(exc: BaseException, types: tuple[type[BaseException], ...]) -> bool:
    """Return whether the exception chain contains any of the given types."""
    return any(isinstance(item, types) for item in _iter_exception_chain(exc))


def translate_langfuse_error(exc: Exception) -> Exception:
    """Map known Langfuse failures to short SessionImportError messages.

    Unmapped exceptions are returned unchanged.
    """
    if isinstance(exc, SessionImportError):
        return exc
    host = get_configured_host()
    if isinstance(exc, ApiError) and exc.status_code == 401:
        return SessionImportError(
            f"Langfuse rejected the API keys for {host}. {_AUTH_HELP}"
        )
    if _chain_has(exc, (ssl.SSLCertVerificationError,)):
        return SessionImportError(
            f"Langfuse at {host} presented a TLS certificate that could not be "
            f"verified. Check the host's TLS certificate."
        )
    if _chain_has(
        exc,
        (
            httpx.ReadError,
            httpx.WriteError,
            httpx.CloseError,
            httpx.RemoteProtocolError,
        ),
    ):
        return SessionImportError(
            f"The connection to Langfuse at {host} was interrupted. Try again."
        )
    if _chain_has(exc, (ssl.SSLError,)):
        return SessionImportError(
            f"Couldn't make a secure connection to Langfuse at {host}. Check "
            f"whether the host URL should start with https:// or http://."
        )
    if _chain_has(exc, (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)):
        return SessionImportError(
            f"Couldn't reach Langfuse at {host}. Check the host URL in the connection."
        )
    if _chain_has(exc, (httpx.TimeoutException,)):
        return SessionImportError(
            f"Langfuse at {host} took too long to respond. Try again, or import "
            f"a shorter time window."
        )
    if _chain_has(exc, (httpx.UnsupportedProtocol, httpx.InvalidURL)):
        return SessionImportError(
            "The Langfuse host URL isn't valid. It must start with https:// or http://."
        )
    if isinstance(exc, ApiError):
        if exc.status_code == 403:
            return SessionImportError(
                f"Langfuse refused access at {host} (403). Check that the keys "
                f"belong to the project you want to import."
            )
        if exc.status_code == 404:
            return SessionImportError(
                f"Langfuse at {host} returned 404. Use the base URL only, e.g. "
                f"https://cloud.langfuse.com, without /api or a project path. "
                f"Self-hosted Langfuse must be 4.59.0 or later."
            )
        if exc.status_code == 429:
            return SessionImportError(
                f"Langfuse kept rate-limiting the import from {host}. Try again "
                f"in a few minutes, or import a shorter time window."
            )
        if exc.status_code is not None and exc.status_code >= 500:
            return SessionImportError(
                f"Langfuse at {host} had a server error ({exc.status_code}). "
                f"Try again in a few minutes."
            )
        status = "unknown" if exc.status_code is None else str(exc.status_code)
        return SessionImportError(f"Langfuse at {host} returned an error ({status}).")
    return exc
