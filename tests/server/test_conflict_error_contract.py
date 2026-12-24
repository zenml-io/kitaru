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
"""Structured domain error response contracts."""

import uuid

import httpx
import pytest
from fastapi import FastAPI

from conftest import local_settings
from kitaru.api_models.v1.base import ErrorBody, ValidationErrorBody
from kitaru.api_models.v1.filter import FilterOp
from kitaru.server.api.app import create_app
from kitaru.server.application.models.session import SessionFilter
from kitaru.server.application.pagination import decode_cursor
from kitaru.server.domain.base import ConflictError
from kitaru.server.domain.session import (
    DuplicateSessionExternalId,
    SessionBaselineNotFound,
    SessionNotFound,
)
from kitaru.server.filtering import FilterCondition


@pytest.mark.parametrize("duplicate", [True, False])
async def test_conflict_error_code(duplicate: bool) -> None:
    """Identify duplicate external IDs without changing other conflict bodies."""
    app: FastAPI = create_app(local_settings())
    conflict = (
        DuplicateSessionExternalId("source", "external")
        if duplicate
        else ConflictError("other conflict")
    )

    @app.get("/probe-conflict")
    async def raise_conflict() -> None:
        raise conflict

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/probe-conflict")
    assert response.status_code == 409
    expected = {"detail": str(conflict)}
    if duplicate:
        expected["code"] = "duplicate_session_external_id"
    assert response.json() == expected


async def test_structured_validation_error_bodies() -> None:
    """Emit structured code and details for filter, sort, and cursor errors."""
    app: FastAPI = create_app(local_settings())

    @app.get("/probe-filter")
    async def probe_filter() -> None:
        SessionFilter(
            expression=FilterCondition(field="no_such_field", op=FilterOp.EQ, value=1)
        )

    @app.get("/probe-op")
    async def probe_op() -> None:
        SessionFilter(
            expression=FilterCondition(
                field="status", op=FilterOp.CONTAINS, value="completed"
            )
        )

    @app.get("/probe-sort")
    async def probe_sort() -> None:
        SessionFilter(sort="no_such_sort:asc")

    @app.get("/probe-cursor")
    async def probe_cursor() -> None:
        decode_cursor("not-a-real-cursor", "created:desc", "0" * 16)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        filter_resp = await client.get("/probe-filter")
        op_resp = await client.get("/probe-op")
        sort_resp = await client.get("/probe-sort")
        cursor_resp = await client.get("/probe-cursor")

    assert filter_resp.status_code == 422
    filter_body = ValidationErrorBody.model_validate(filter_resp.json())
    assert filter_body.code == "unknown_filter_field"
    assert filter_body.details is not None
    assert filter_body.details["argument"] == "filter"
    assert filter_body.details["field"] == "no_such_field"
    allowed_fields = filter_body.details["allowed_fields"]
    assert isinstance(allowed_fields, list)
    assert "status" in allowed_fields

    assert op_resp.status_code == 422
    op_body = ValidationErrorBody.model_validate(op_resp.json())
    assert op_body.code == "unsupported_filter_operator"
    assert op_body.details is not None
    assert op_body.details["field"] == "status"
    assert op_body.details["op"] == "contains"
    assert isinstance(op_body.details["allowed_ops"], list)

    assert sort_resp.status_code == 422
    sort_body = ValidationErrorBody.model_validate(sort_resp.json())
    assert sort_body.code == "invalid_sort"
    assert sort_body.details == {
        "argument": "sort",
        "field": "no_such_sort",
        "allowed_fields": ["created", "number", "started_at"],
        "allowed_directions": ["asc", "desc"],
    }

    assert cursor_resp.status_code == 422
    cursor_body = ValidationErrorBody.model_validate(cursor_resp.json())
    assert cursor_body.code == "invalid_cursor"
    assert cursor_body.details == {"argument": "cursor"}


async def test_structured_not_found_error_bodies() -> None:
    """Emit structured resource and id details for domain not-found errors."""
    app: FastAPI = create_app(local_settings())
    session_id = uuid.uuid4()

    @app.get("/probe-session-not-found")
    async def probe_session_not_found() -> None:
        raise SessionNotFound(session_id)

    @app.get("/probe-session-baseline-not-found")
    async def probe_session_baseline_not_found() -> None:
        raise SessionBaselineNotFound(session_id)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        missing_resp = await client.get("/probe-session-not-found")
        baseline_resp = await client.get("/probe-session-baseline-not-found")

    assert missing_resp.status_code == 404
    missing_body = ErrorBody.model_validate(missing_resp.json())
    assert missing_body.code is None
    assert missing_body.details == {"resource": "session", "id": str(session_id)}

    assert baseline_resp.status_code == 404
    baseline_body = ErrorBody.model_validate(baseline_resp.json())
    assert baseline_body.code == "session_baseline_not_found"
    assert baseline_body.details == {"resource": "session", "id": str(session_id)}
