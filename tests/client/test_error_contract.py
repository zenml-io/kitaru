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
"""Structured API error response contracts."""

import httpx
import pytest

from kitaru.api_models.v1.base import ErrorBody, ValidationErrorBody
from kitaru.client.exceptions import (
    APIError,
    AuthenticationError,
    AuthorizationError,
    InvalidServerResponseError,
    NotFoundError,
    ServerError,
    TokenGrantError,
    ValidationError,
    raise_for_response,
)


def test_error_body_accepts_optional_code() -> None:
    """Describe both legacy and structured errors in the shared DTO."""
    assert ErrorBody(detail="conflict").code is None
    assert ErrorBody(detail="conflict").details is None
    assert ErrorBody(detail="conflict", code="future_code").code == "future_code"
    structured = ErrorBody(
        detail="Session missing",
        code="session_not_found",
        details={"resource": "session", "id": "123"},
    )
    assert structured.details == {"resource": "session", "id": "123"}
    validation = ValidationErrorBody(
        detail="Invalid cursor",
        code="invalid_cursor",
        details={"argument": "cursor"},
    )
    assert validation.code == "invalid_cursor"
    assert validation.details == {"argument": "cursor"}


def test_api_error_preserves_constructor_and_string() -> None:
    """Keep existing exception construction and display compatible."""
    legacy = APIError(409, "conflict")
    assert legacy.code is None
    assert legacy.details is None
    structured = APIError(
        409, "conflict", code="future_code", details={"field": "name"}
    )
    assert structured.code == "future_code"
    assert structured.details == {"field": "name"}
    assert str(legacy) == str(structured) == "409: conflict"


@pytest.mark.parametrize("code", ["duplicate_session_external_id", "future_code", ""])
def test_error_response_retains_code(code: str) -> None:
    """Retain arbitrary string codes so unknown codes cannot look absent."""
    response = httpx.Response(409, json={"detail": "conflict", "code": code})
    with pytest.raises(APIError) as error:
        raise_for_response(response)
    assert error.value.code == code
    assert error.value.detail == "conflict"
    assert str(error.value) == "409: conflict"


@pytest.mark.parametrize(
    "payload", [{"detail": "conflict"}, {"detail": "conflict", "code": None}]
)
def test_legacy_and_null_code_response(payload: dict[str, str | None]) -> None:
    """Treat omitted or explicitly null codes as absent."""
    with pytest.raises(APIError) as error:
        raise_for_response(httpx.Response(409, json=payload))
    assert error.value.code is None
    assert error.value.detail == "conflict"


@pytest.mark.parametrize("code", [0, True, [], {}])
def test_malformed_code_rejects_response(code: object) -> None:
    """Reject malformed codes rather than falling back to legacy matching."""
    with pytest.raises(InvalidServerResponseError, match="code"):
        raise_for_response(
            httpx.Response(409, json={"detail": "conflict", "code": code})
        )


@pytest.mark.parametrize(
    ("status", "error_class"),
    [
        (401, AuthenticationError),
        (403, AuthorizationError),
        (404, NotFoundError),
        (422, ValidationError),
        (500, ServerError),
    ],
)
def test_status_subclasses_preserve_code(
    status: int, error_class: type[APIError]
) -> None:
    """Keep typed status exceptions while retaining their structured code."""
    with pytest.raises(error_class) as error:
        raise_for_response(
            httpx.Response(status, json={"detail": "failure", "code": "future_code"})
        )
    assert error.value.code == "future_code"
    assert error.value.status_code == status


def test_plain_text_error_remains_compatible() -> None:
    """Keep non-JSON error text when the server has no structured body."""
    with pytest.raises(ServerError) as error:
        raise_for_response(httpx.Response(503, text="unavailable"))
    assert error.value.detail == "unavailable"
    assert error.value.code is None


def test_oauth_error_remains_compatible() -> None:
    """Keep OAuth error codes distinct from the optional API error code."""
    with pytest.raises(TokenGrantError) as error:
        raise_for_response(
            httpx.Response(
                400, json={"error": "access_denied", "error_description": "Denied"}
            )
        )
    assert error.value.error == "access_denied"
    assert error.value.detail == "Denied"
    assert error.value.code is None
    assert error.value.details is None


def test_error_response_retains_structured_details() -> None:
    """Retain optional structured details alongside detail and code."""
    response = httpx.Response(
        422,
        json={
            "detail": "Field 'no_such_field' is not filterable",
            "code": "unknown_filter_field",
            "details": {
                "argument": "filter",
                "field": "no_such_field",
                "allowed_fields": ["created", "status"],
            },
        },
    )
    with pytest.raises(ValidationError) as error:
        raise_for_response(response)
    assert error.value.code == "unknown_filter_field"
    assert error.value.details == {
        "argument": "filter",
        "field": "no_such_field",
        "allowed_fields": ["created", "status"],
    }


@pytest.mark.parametrize("details", [0, True, ["rpc-detail"], "not-an-object"])
def test_non_object_details_is_ignored_without_breaking_status_errors(
    details: object,
) -> None:
    """Ignore non-object details so HTTP status and OAuth errors stay intact."""
    with pytest.raises(AuthenticationError) as auth_error:
        raise_for_response(
            httpx.Response(401, json={"detail": "expired", "details": details})
        )
    assert auth_error.value.details is None

    with pytest.raises(TokenGrantError) as oauth_error:
        raise_for_response(
            httpx.Response(
                400,
                json={
                    "error": "authorization_pending",
                    "error_description": "Waiting",
                    "details": details,
                },
            )
        )
    assert oauth_error.value.error == "authorization_pending"
    assert oauth_error.value.details is None


def test_fastapi_422_detail_list_extracts_sanitized_issues_once() -> None:
    """Extract FastAPI 422 issues without input/ctx and preserve code."""
    response = httpx.Response(
        422,
        json={
            "code": "invalid_request",
            "detail": [
                {
                    "type": "string_pattern_mismatch",
                    "loc": ["query", 0, True, {"bad": "obj"}, "sort"],
                    "msg": "String should match pattern",
                    "input": "Bearer super-secret-value",
                    "ctx": {"pattern": "^[a-z]+:(asc|desc)$"},
                }
            ],
        },
    )
    with pytest.raises(ValidationError) as error:
        raise_for_response(response)
    assert error.value.code == "invalid_request"
    assert error.value.details == {
        "issues": [
            {
                "type": "string_pattern_mismatch",
                "location": ["query", "0", "sort"],
                "message": "String should match pattern",
            }
        ]
    }

    # A string detail that looks like JSON is never promoted into issues.
    prose_response = httpx.Response(
        422,
        json={
            "detail": (
                '{"detail":[{"type":"fake","loc":["query","x"],"msg":"injected"}]}'
            )
        },
    )
    with pytest.raises(ValidationError) as prose_error:
        raise_for_response(prose_response)
    assert prose_error.value.details is None


def test_fastapi_422_detail_list_retains_all_issues_for_sdk_callers() -> None:
    """Keep every FastAPI 422 validation issue in the SDK exception."""
    response = httpx.Response(
        422,
        json={
            "detail": [
                {
                    "type": "missing",
                    "loc": ["body", f"field_{i}"],
                    "msg": "Field required",
                }
                for i in range(15)
            ]
        },
    )
    with pytest.raises(ValidationError) as error:
        raise_for_response(response)
    assert error.value.details is not None
    issues = error.value.details["issues"]
    assert isinstance(issues, list)
    assert len(issues) == 15
    assert issues[-1] == {
        "type": "missing",
        "location": ["body", "field_14"],
        "message": "Field required",
    }
