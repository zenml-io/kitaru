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
"""Tests for the calibration labeling round routes over fake repositories."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru_test_support import LabelingRoundHarness


@pytest.fixture
async def harness() -> LabelingRoundHarness:
    """Provide an evaluator with a few confirmed labels."""
    harness = LabelingRoundHarness()
    await harness.setup(train=1, validation=1, test=1)
    return harness


@pytest.fixture
async def client(
    harness: LabelingRoundHarness,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app backed by the harness fakes."""
    transport = httpx.ASGITransport(app=harness.build_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_start_progress_stop_and_done(
    client: httpx.AsyncClient, harness: LabelingRoundHarness
) -> None:
    """Start a round, read its progress, stop it, and keep the stop on done."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/labeling-rounds"
    response = await client.post(base, json={"target": 3})
    assert response.status_code == 201
    started = response.json()
    assert started["status"] == "running"
    assert (started["proposed"], started["confirmed"]) == (0, 0)
    assert started["should_stop"] is False
    round_id = started["id"]

    conflict = await client.post(base, json={"target": 2})
    assert conflict.status_code == 409

    await harness.propose(1)
    await harness.propose(1, split=ExpectationSplit.TEST)
    await harness.propose(1, status=ExpectationStatus.CONFIRMED)
    progress = (await client.get(f"{base}/{round_id}")).json()
    assert (progress["proposed"], progress["confirmed"]) == (3, 1)

    stopped = (await client.post(f"{base}/{round_id}/stop")).json()
    assert stopped["status"] == "stopped"
    assert stopped["stop_reason"] == "stopped_by_user"
    assert stopped["should_stop"] is True
    assert stopped["finished_at"] is not None
    again = await client.post(f"{base}/{round_id}/stop")
    assert again.status_code == 200
    assert again.json()["finished_at"] == stopped["finished_at"]
    done = (await client.post(f"{base}/{round_id}/done")).json()
    assert done["status"] == "stopped"

    page = (await client.get(base, params={"size": 1})).json()
    assert [item["id"] for item in page["items"]] == [round_id]


async def test_done_and_missing_rounds(
    client: httpx.AsyncClient, harness: LabelingRoundHarness
) -> None:
    """Mark a round done and answer 404 for unknown rounds and evaluators."""
    base = f"/api/v1/evaluators/{harness.evaluator_id}/labeling-rounds"
    round_id = (await client.post(base, json={"target": 1})).json()["id"]
    done = (await client.post(f"{base}/{round_id}/done")).json()
    assert (done["status"], done["stop_reason"]) == ("done", "done")
    assert done["should_stop"] is True

    assert (await client.get(f"{base}/{uuid.uuid4()}")).status_code == 404
    missing = f"/api/v1/evaluators/{uuid.uuid4()}/labeling-rounds"
    assert (await client.get(f"{missing}/{round_id}")).status_code == 404
    assert (await client.post(missing, json={"target": 1})).status_code == 404
    assert (await client.get(missing)).status_code == 404
    assert (await client.post(base, json={"target": 0})).status_code == 422
