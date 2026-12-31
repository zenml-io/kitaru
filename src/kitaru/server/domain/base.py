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
"""Shared domain primitives."""

from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict

from kitaru.api_models.v1.base import JsonValue


class DomainModel(BaseModel):
    """Base type for mutable domain entities and value objects."""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)


class DomainError(Exception):
    """Base exception for domain rule violations visible to callers."""

    def __init__(
        self,
        message: str = "",
        *,
        code: str | None = None,
        details: Mapping[str, JsonValue] | None = None,
    ) -> None:
        """Initialize the error.

        Args:
            message: Human-readable error message.
            code: Optional machine-readable error code.
            details: Optional structured details safe to expose to callers.
        """
        super().__init__(message)
        self.code = code
        self.details = dict(details) if details is not None else None


class NotFoundError(DomainError):
    """Raised when a lookup does not resolve in the caller's scope."""

    def __init__(
        self,
        message: str = "",
        *,
        resource: str | None = None,
        resource_id: object | None = None,
        code: str | None = None,
        details: Mapping[str, JsonValue] | None = None,
    ) -> None:
        """Initialize the error.

        Args:
            message: Human-readable error message.
            resource: Optional resource kind that was not found.
            resource_id: Optional identifier of the missing resource.
            code: Optional machine-readable error code.
            details: Optional structured details safe to expose to callers.
        """
        structured: dict[str, JsonValue] = dict(details) if details is not None else {}
        if resource is not None:
            structured["resource"] = resource
        if resource_id is not None:
            structured["id"] = str(resource_id)
        super().__init__(message, code=code, details=structured or None)


class ForbiddenError(DomainError):
    """Raised when the caller may not perform an operation."""


class ConflictError(DomainError):
    """Raised when an operation conflicts with existing state."""


class UpgradeRequiredError(DomainError):
    """Raised when the caller must upgrade before performing an operation."""


class PayloadTooLargeError(DomainError):
    """Raised when a request payload exceeds a size limit."""


class ValidationError(DomainError):
    """Raised when input fails domain shape or invariant checks."""


class InvalidCursorError(ValidationError):
    """Raised when a pagination cursor is malformed or does not match the query."""

    def __init__(self) -> None:
        """Initialize the invalid cursor error."""
        super().__init__(
            "Invalid cursor",
            code="invalid_cursor",
            details={"argument": "cursor"},
        )


class QueryTimeoutError(DomainError):
    """Raised when a query exceeds its statement timeout."""
