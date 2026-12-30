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
"""Tests for the UI routes."""

import json
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import httpx
import pytest
from _helpers import session_api_client

from kitaru.server.domain.account import Account

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with fake-backed session services."""
    async with session_api_client(ACCOUNT) as client:
        yield client


def _session_body(**overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "agent_id": str(uuid.uuid4()),
        "origin": "recorded",
        "inputs": {"prompt": "hi"},
        "outputs": None,
        "metadata": {},
    }
    body.update(overrides)
    return body


async def test_list_sessions_with_evaluations(client: httpx.AsyncClient) -> None:
    """List sessions with each session's evaluations attached."""
    scored = (
        await client.post("/api/v1/sessions", json=_session_body(status="completed"))
    ).json()
    unscored = (await client.post("/api/v1/sessions", json=_session_body())).json()
    await client.post(
        f"/api/v1/sessions/{scored['id']}/evaluations",
        json={"evaluations": [{"name": "accuracy", "score": 0.9}]},
    )

    response = await client.get("/api/v1/ui/sessions")
    assert response.status_code == 200
    items = response.json()["items"]

    by_id = {item["session"]["id"]: item for item in items}
    assert by_id[scored["id"]]["session"] == scored
    assert [
        (evaluation["name"], evaluation["score"])
        for evaluation in by_id[scored["id"]]["evaluations"]
    ] == [("accuracy", 0.9)]
    assert by_id[unscored["id"]]["evaluations"] == []


async def test_list_sessions_with_evaluations_walks_pages(
    client: httpx.AsyncClient,
) -> None:
    """Walk every page of sessions with evaluations without duplicates or gaps."""
    sessions = [
        (
            await client.post(
                "/api/v1/sessions", json=_session_body(status="completed")
            )
        ).json()
        for _ in range(3)
    ]
    names = ["accuracy", "relevance", "coherence"]
    for session, name in zip(sessions, names, strict=True):
        await client.post(
            f"/api/v1/sessions/{session['id']}/evaluations",
            json={"evaluations": [{"name": name, "score": 0.5}]},
        )

    collected: dict[str, list[str]] = {}
    cursor = None
    while True:
        params: dict[str, Any] = {"size": 2}
        if cursor is not None:
            params["cursor"] = cursor
        response = await client.get("/api/v1/ui/sessions", params=params)
        assert response.status_code == 200
        page = response.json()
        for item in page["items"]:
            collected[item["session"]["id"]] = [
                evaluation["name"] for evaluation in item["evaluations"]
            ]
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert set(collected) == {session["id"] for session in sessions}
    for session, name in zip(sessions, names, strict=True):
        assert collected[session["id"]] == [name]


async def test_list_sessions_with_evaluations_applies_filter(
    client: httpx.AsyncClient,
) -> None:
    """Filter sessions with evaluations down to the matching session."""
    await client.post("/api/v1/sessions", json=_session_body(origin="recorded"))
    matching = (
        await client.post("/api/v1/sessions", json=_session_body(origin="imported"))
    ).json()

    filter_expression = {"field": "origin", "op": "eq", "value": "imported"}
    response = await client.get(
        "/api/v1/ui/sessions", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    items = response.json()["items"]
    assert len(items) == 1
    assert items[0]["session"]["id"] == matching["id"]


async def test_get_session_with_evaluations(client: httpx.AsyncClient) -> None:
    """Get a session with its evaluations attached."""
    created = (
        await client.post("/api/v1/sessions", json=_session_body(status="completed"))
    ).json()
    await client.post(
        f"/api/v1/sessions/{created['id']}/evaluations",
        json={
            "evaluations": [
                {"name": "accuracy", "score": 0.9},
                {"name": "verdict", "value": "good"},
            ]
        },
    )

    response = await client.get(f"/api/v1/ui/sessions/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["session"] == {
        **created,
        "input_text_selector": None,
        "output_text_selector": None,
        "inputs": {"prompt": "hi"},
        "outputs": None,
    }
    assert {evaluation["name"] for evaluation in body["evaluations"]} == {
        "accuracy",
        "verdict",
    }


async def test_get_session_with_evaluations_not_found(
    client: httpx.AsyncClient,
) -> None:
    """Observe HTTP 404 for a missing session."""
    response = await client.get(f"/api/v1/ui/sessions/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_list_sessions_with_evaluations_exceeds_in_filter_chunk_and_gzips(
    client: httpx.AsyncClient,
) -> None:
    """Load evaluations across more than 100 sessions and gzip large responses."""
    session_ids: list[str] = []
    for index in range(105):
        created = (
            await client.post(
                "/api/v1/sessions",
                json=_session_body(status="completed", name=f"s-{index}"),
            )
        ).json()
        session_ids.append(created["id"])
        await client.post(
            f"/api/v1/sessions/{created['id']}/evaluations",
            json={
                "evaluations": [
                    {
                        "name": "accuracy",
                        "score": 0.9,
                        "explanation": "Detailed evaluator reasoning for session.",
                    }
                ]
            },
        )

    response = await client.get(
        "/api/v1/ui/sessions",
        params={"size": 1000},
        headers={"Accept-Encoding": "gzip"},
    )
    assert response.status_code == 200
    assert response.headers.get("content-encoding") == "gzip"
    items = response.json()["items"]
    assert len(items) == 105
    by_id = {item["session"]["id"]: item["evaluations"] for item in items}
    assert set(by_id) == set(session_ids)
    assert all(
        len(evals) == 1 and evals[0]["name"] == "accuracy" for evals in by_id.values()
    )
