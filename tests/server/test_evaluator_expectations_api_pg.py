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
"""Postgres-backed integration tests for the evaluator expectation routes."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from conftest import db_settings, lifespan_client
from kitaru_test_support import OPEN_EVALUATOR_SPEC_JSON

VERSION_BODY = {
    "spec": OPEN_EVALUATOR_SPEC_JSON,
    "source": {
        "type": "package",
        "requirement": "kitaru-scorer==1.0.0",
        "entrypoint": "pkg:score",
    },
}


@pytest.fixture
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan."""
    async with lifespan_client(db_settings()) as client:
        yield client


@pytest.fixture
async def evaluator_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an evaluator with one version."""
    return await _create_evaluator(client)


async def _create_evaluator(client: httpx.AsyncClient) -> str:
    """Store an evaluator with one version and return its id."""
    created = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    response = await client.post(
        f"/api/v1/evaluators/{created['id']}/versions", json=VERSION_BODY
    )
    assert response.status_code == 201
    return created["id"]


async def _create_session(
    client: httpx.AsyncClient, agent_name: str, status: str = "completed"
) -> str:
    """Store a session under a new agent and return its id."""
    agent = (await client.post("/api/v1/agents", json={"name": agent_name})).json()
    session = (
        await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent["id"],
                "origin": "recorded",
                "status": status,
                "inputs": {"prompt": "hi"},
                "outputs": None,
                "metadata": {},
            },
        )
    ).json()
    return session["id"]


async def test_expectation_lifecycle(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Create, list, update, and delete an expectation across requests."""
    session_id = await _create_session(client, "assistant")
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    response = await client.post(
        base,
        json={
            "session_id": session_id,
            "name": "accuracy",
            "score": 0.8,
            "tolerance": 0.1,
            "note": "clear case",
        },
    )
    assert response.status_code == 201
    created = response.json()
    assert created["evaluator_id"] == evaluator_id
    assert created["session_id"] == session_id
    assert created["score"] == 0.8
    assert created["tolerance"] == 0.1

    response = await client.post(
        base, json={"session_id": session_id, "name": "accuracy", "passed": True}
    )
    assert response.status_code == 409

    filter_expression = {"field": "session_id", "op": "eq", "value": session_id}
    response = await client.get(base, params={"filter": json.dumps(filter_expression)})
    assert response.status_code == 200
    assert response.json() == {"items": [created], "next_cursor": None}

    response = await client.patch(
        f"{base}/{created['id']}", json={"passed": False, "note": None}
    )
    assert response.status_code == 200
    updated = response.json()
    assert updated["passed"] is False
    assert updated["score"] == 0.8
    assert updated["note"] is None

    response = await client.patch(
        f"{base}/{created['id']}", json={"score": None, "passed": None}
    )
    assert response.status_code == 422

    response = await client.delete(f"{base}/{created['id']}")
    assert response.status_code == 204
    response = await client.delete(f"{base}/{created['id']}")
    assert response.status_code == 404


async def test_create_validation(client: httpx.AsyncClient, evaluator_id: str) -> None:
    """Reject incomplete bodies, unknown references, and unfinished sessions."""
    session_id = await _create_session(client, "assistant")
    running = await _create_session(client, "runner", status="in_progress")
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    response = await client.post(
        base, json={"session_id": session_id, "name": "accuracy"}
    )
    assert response.status_code == 422
    response = await client.post(
        base,
        json={
            "session_id": session_id,
            "name": "accuracy",
            "passed": True,
            "tolerance": 0.1,
        },
    )
    assert response.status_code == 422
    response = await client.post(
        base, json={"session_id": str(uuid.uuid4()), "name": "accuracy", "passed": True}
    )
    assert response.status_code == 404
    response = await client.post(
        f"/api/v1/evaluators/{uuid.uuid4()}/expectations",
        json={"session_id": session_id, "name": "accuracy", "passed": True},
    )
    assert response.status_code == 404
    response = await client.post(
        base, json={"session_id": running, "name": "accuracy", "passed": True}
    )
    assert response.status_code == 409


async def test_expectations_of_a_session_share_one_set(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Put a proposal in its session's set and reject a different named set."""
    session_id = await _create_session(client, "assistant")
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    response = await client.post(
        base,
        json={
            "session_id": session_id,
            "name": "accuracy",
            "passed": True,
            "split": "test",
        },
    )
    assert response.status_code == 201
    response = await client.post(
        base,
        json={
            "session_id": session_id,
            "name": "tone",
            "value": "kind",
            "status": "proposed",
            "source": "agent",
        },
    )
    assert response.status_code == 201
    assert response.json()["split"] == "test"
    response = await client.post(
        base,
        json={
            "session_id": session_id,
            "name": "polite",
            "passed": True,
            "split": "train",
        },
    )
    assert response.status_code == 422
    assert "test set" in response.json()["detail"]


async def test_concurrent_first_expectations_share_one_set() -> None:
    """Serialize the first expectations of new sessions on one set."""
    # Each racer holds its own request connection, so the pool fits them all.
    async with lifespan_client(
        db_settings(DB_POOL_SIZE=16, DB_MAX_OVERFLOW=0)
    ) as racing_client:
        evaluator_id = await _create_evaluator(racing_client)
        base = f"/api/v1/evaluators/{evaluator_id}/expectations"
        session_ids = [
            await _create_session(racing_client, f"racer-{number}")
            for number in range(8)
        ]
        responses = await asyncio.gather(
            *(
                racing_client.post(
                    base,
                    json={"session_id": session_id, "name": name, "passed": True},
                )
                for session_id in session_ids
                for name in ("accuracy", "tone")
            )
        )
        assert [response.status_code for response in responses] == [201] * 16
        for session_id in session_ids:
            splits = {
                response.json()["split"]
                for response in responses
                if response.json()["session_id"] == session_id
            }
            assert len(splits) == 1, splits

        conflicting = await _create_session(racing_client, "conflicting")
        responses = await asyncio.gather(
            *(
                racing_client.post(
                    base,
                    json={
                        "session_id": conflicting,
                        "name": name,
                        "passed": True,
                        "split": split,
                    },
                )
                for name, split in (("accuracy", "train"), ("tone", "test"))
            )
        )
        assert sorted(response.status_code for response in responses) == [201, 422]


async def test_expectations_follow_their_evaluator_and_session(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Cascade the delete of a session to its expectations."""
    session_id = await _create_session(client, "assistant")
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    response = await client.post(
        base, json={"session_id": session_id, "name": "accuracy", "passed": True}
    )
    assert response.status_code == 201
    response = await client.delete(f"/api/v1/sessions/{session_id}")
    assert response.status_code == 204
    response = await client.get(base)
    assert response.json()["items"] == []


async def test_calibrate_creates_one_job_per_agent(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Score every expected session the version has not scored."""
    path = f"/api/v1/evaluators/{evaluator_id}/versions/1/calibrate"
    response = await client.post(path)
    assert response.status_code == 201
    assert response.json()["jobs"] == []
    assert response.json()["in_flight_jobs"] == []
    assert response.json()["run"]["labels"] == 0

    for agent_name in ("assistant", "support"):
        session_id = await _create_session(client, agent_name)
        response = await client.post(
            f"/api/v1/evaluators/{evaluator_id}/expectations",
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "split": "test",
            },
        )
        assert response.status_code == 201

    response = await client.post(path, json={"params": {}})
    assert response.status_code == 201
    assert response.json()["jobs"] == []
    assert response.json()["in_flight_jobs"] == []
    response = await client.post(path, json={"split": "test"})
    assert response.status_code == 201
    jobs = response.json()["jobs"]
    assert len(jobs) == 2
    assert {job["kind"] for job in jobs} == {"evaluation"}
    assert response.json()["in_flight_jobs"] == []
    response = await client.post(path, json={"split": "test"})
    assert response.status_code == 201
    assert response.json()["jobs"] == []
    assert sorted(job["id"] for job in response.json()["in_flight_jobs"]) == sorted(
        job["id"] for job in jobs
    )

    session_id = await _create_session(client, "trainer")
    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/expectations",
        json={
            "session_id": session_id,
            "name": "accuracy",
            "passed": True,
            "split": "train",
        },
    )
    assert response.status_code == 201
    response = await client.post(path)
    assert response.status_code == 201
    assert len(response.json()["jobs"]) == 1
    assert response.json()["in_flight_jobs"] == []

    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions/9/calibrate"
    )
    assert response.status_code == 404


async def test_concurrent_calibrations_score_each_session_once() -> None:
    """Serialize calibrations of one version and set so neither duplicates jobs."""
    # Each racer holds its own request connection, so the pool fits them all.
    async with lifespan_client(
        db_settings(DB_POOL_SIZE=8, DB_MAX_OVERFLOW=0)
    ) as racing_client:
        evaluator_id = await _create_evaluator(racing_client)
        for number in range(4):
            session_id = await _create_session(racing_client, f"racer-{number}")
            response = await racing_client.post(
                f"/api/v1/evaluators/{evaluator_id}/expectations",
                json={
                    "session_id": session_id,
                    "name": "accuracy",
                    "passed": True,
                    "split": "train",
                },
            )
            assert response.status_code == 201

        path = f"/api/v1/evaluators/{evaluator_id}/versions/1/calibrate"
        responses = await asyncio.gather(
            racing_client.post(path), racing_client.post(path)
        )
        assert [response.status_code for response in responses] == [201, 201]
        created = sorted(
            (response.json() for response in responses),
            key=lambda body: len(body["jobs"]),
        )
        assert created[0]["jobs"] == []
        assert len(created[1]["jobs"]) == 4
        assert sorted(job["id"] for job in created[0]["in_flight_jobs"]) == sorted(
            job["id"] for job in created[1]["jobs"]
        )
        # The second call waits on the first call's scoring, so it joins
        # that run rather than starting another one.
        assert created[0]["run"]["id"] == created[1]["run"]["id"]


async def test_calibration_lists_unscored_expectations(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Return every expectation without an evaluation before a run."""
    session_id = await _create_session(client, "assistant")
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    created = (
        await client.post(
            base,
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "split": "validation",
            },
        )
    ).json()
    await client.post(
        base,
        json={
            "session_id": await _create_session(client, "support"),
            "name": "accuracy",
            "passed": True,
            "status": "proposed",
            "split": "validation",
        },
    )
    path = f"/api/v1/ui/evaluators/{evaluator_id}/calibration"
    response = await client.get(path, params={"version": 1, "name": "accuracy"})
    assert response.status_code == 200
    body = response.json()
    assert body["version"] == 1
    assert body["compared_version"] is None
    assert body["split"] is None
    assert body["names"] == ["accuracy"]
    assert [item["split"] for item in body["splits"]] == [
        "train",
        "validation",
        "test",
    ]
    validation = body["splits"][1]
    assert validation["summary"]["labeled"] == 1
    assert validation["summary"]["proposed"] == 1
    assert validation["summary"]["scored"] == 0
    assert validation["summary"]["agreement"] is None
    assert validation["summary"]["agreement_low"] is None
    assert validation["summary"]["agreement_high"] is None
    assert validation["compared_summary"] is None
    assert validation["changes"] is None
    assert validation["difference"] is None
    assert validation["labels_needed"] is None
    assert [item["summary"]["labeled"] for item in body["splits"]] == [0, 1, 0]
    assert "summary" not in body
    assert [item["version"] for item in body["versions"]] == [1]
    assert [item["split"] for item in body["versions"][0]["splits"]] == [
        "train",
        "validation",
        "test",
    ]
    assert body["rows"] == [
        {
            "expectation": created,
            "evaluation": None,
            "agreement": None,
            "compared_evaluation": None,
            "compared_agreement": None,
            "change": None,
            "root_cause": None,
            "compared_root_cause": None,
        }
    ]
    assert body["truncated"] is False

    public = await client.get(
        f"/api/v1/evaluators/{evaluator_id}/versions/1/calibration",
        params={"name": "accuracy"},
    )
    assert public.status_code == 200
    assert public.json() == body
    one_set = (
        await client.get(
            f"/api/v1/evaluators/{evaluator_id}/versions/1/calibration",
            params={"split": "validation"},
        )
    ).json()
    assert [item["split"] for item in one_set["splits"]] == ["validation"]
    assert [item["split"] for item in one_set["versions"][0]["splits"]] == [
        "validation"
    ]
    assert one_set["splits"][0]["summary"]["labeled"] == 1

    response = await client.get(path, params={"version": 1, "split": "test"})
    assert response.json()["split"] == "test"
    assert response.json()["rows"] == []
    assert response.json()["splits"][1]["summary"]["labeled"] == 1
    response = await client.get(path, params={"version": 1, "compare_to": 9})
    assert response.status_code == 404
    response = await client.get(path)
    assert response.status_code == 422


async def test_confirm_proposed_expectations(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Confirm several proposed expectations in one request."""
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    ids = []
    for agent_name in ("assistant", "support"):
        session_id = await _create_session(client, agent_name)
        response = await client.post(
            base,
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "status": "proposed",
                "source": "agent",
                "split": "validation",
            },
        )
        assert response.status_code == 201
        assert response.json()["status"] == "proposed"
        ids.append(response.json()["id"])

    filter_expression = {"field": "status", "op": "eq", "value": "proposed"}
    response = await client.get(base, params={"filter": json.dumps(filter_expression)})
    assert len(response.json()["items"]) == 2

    response = await client.post(
        f"{base}/confirm", json={"expectation_ids": [ids[0], str(uuid.uuid4())]}
    )
    assert response.status_code == 404
    response = await client.get(base, params={"filter": json.dumps(filter_expression)})
    assert len(response.json()["items"]) == 2

    response = await client.post(f"{base}/confirm", json={"expectation_ids": ids})
    assert response.status_code == 200
    assert [item["status"] for item in response.json()] == ["confirmed", "confirmed"]
    assert [item["source"] for item in response.json()] == ["agent", "agent"]


async def test_test_proposal_is_hidden_until_labeled(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Withhold a test proposal, refuse to confirm it, and store a person's label."""
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    response = await client.post(
        base,
        json={
            "session_id": await _create_session(client, "assistant"),
            "name": "accuracy",
            "passed": False,
            "note": "agent reasoning",
            "status": "proposed",
            "source": "agent",
            "split": "test",
        },
    )
    assert response.status_code == 201
    expectation_id = response.json()["id"]
    hidden = (await client.get(base)).json()["items"][0]
    assert hidden["proposal_hidden"] is True
    assert [hidden[field] for field in ("passed", "score", "value", "note")] == [
        None,
        None,
        None,
        None,
    ]

    response = await client.post(
        f"{base}/confirm", json={"expectation_ids": [expectation_id]}
    )
    assert response.status_code == 409
    for body in ({"status": "confirmed"}, {"passed": True, "status": "proposed"}):
        response = await client.patch(f"{base}/{expectation_id}", json=body)
        assert response.status_code == 409

    response = await client.patch(
        f"{base}/{expectation_id}", json={"passed": True, "status": "confirmed"}
    )
    assert response.status_code == 200
    labeled = (await client.get(base)).json()["items"][0]
    assert labeled["proposal_hidden"] is False
    assert [labeled[field] for field in ("passed", "note", "status", "source")] == [
        True,
        None,
        "confirmed",
        "human",
    ]


async def test_confirm_with_a_hidden_proposal_confirms_nothing(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Leave every proposal of a batch proposed when one of them is hidden."""
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    ids = []
    for name, split in (("validation-agent", "validation"), ("test-agent", "test")):
        response = await client.post(
            base,
            json={
                "session_id": await _create_session(client, name),
                "name": "accuracy",
                "passed": True,
                "status": "proposed",
                "source": "agent",
                "split": split,
            },
        )
        assert response.status_code == 201
        ids.append(response.json()["id"])

    response = await client.post(f"{base}/confirm", json={"expectation_ids": ids})

    assert response.status_code == 409
    statuses = {
        item["id"]: item["status"] for item in (await client.get(base)).json()["items"]
    }
    assert [statuses[item] for item in ids] == ["proposed", "proposed"]


async def test_list_sessions_without_an_expectation_for_an_evaluator(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Select the sessions an evaluator has no expected result for, either status."""
    confirmed = await _create_session(client, "confirmed-agent")
    proposed = await _create_session(client, "proposed-agent")
    unlabeled = await _create_session(client, "unlabeled-agent")
    other = (await client.post("/api/v1/evaluators", json={"name": "other"})).json()
    await client.post(f"/api/v1/evaluators/{other['id']}/versions", json=VERSION_BODY)
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    for session_id, status in ((confirmed, "confirmed"), (proposed, "proposed")):
        response = await client.post(
            base,
            json={
                "session_id": session_id,
                "name": "accuracy",
                "score": 0.8,
                "status": status,
            },
        )
        assert response.status_code == 201
    response = await client.post(
        f"/api/v1/evaluators/{other['id']}/expectations",
        json={"session_id": unlabeled, "name": "accuracy", "score": 0.5},
    )
    assert response.status_code == 201

    has_expectation = {
        "field": "expectation_evaluator_id",
        "op": "eq",
        "value": evaluator_id,
    }
    response = await client.get(
        "/api/v1/sessions", params={"filter": json.dumps({"not": has_expectation})}
    )

    assert response.status_code == 200
    ids = {item["id"] for item in response.json()["items"]}
    assert unlabeled in ids
    assert confirmed not in ids
    assert proposed not in ids


async def test_calibration_status_per_evaluator(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Report each evaluator's calibration status in the order requested."""
    path = "/api/v1/ui/evaluators/calibration-status"
    unversioned = (
        await client.post("/api/v1/evaluators", json={"name": "tone"})
    ).json()["id"]
    base = f"/api/v1/evaluators/{evaluator_id}/expectations"
    for passed in (True, False):
        await client.post(
            base,
            json={
                "session_id": await _create_session(client, f"agent-{passed}"),
                "name": "accuracy",
                "passed": passed,
                "split": "validation",
            },
        )
    await client.post(
        f"/api/v1/evaluators/{unversioned}/expectations",
        json={
            "session_id": await _create_session(client, "proposed"),
            "name": "friendly",
            "passed": True,
            "status": "proposed",
            "split": "test",
        },
    )

    response = await client.get(
        path, params={"evaluator_id": [unversioned, evaluator_id]}
    )

    assert response.status_code == 200
    first, second = response.json()
    assert first["evaluator_id"] == unversioned
    assert first["version"] is None
    assert first["state"] == "not_calibrated"
    assert [item["proposed"] for item in first["results"]] == [1]
    assert second["evaluator_id"] == evaluator_id
    assert second["version"] == 1
    assert second["state"] == "needs_labels"
    assert second["quality"] is None
    accuracy = next(item for item in second["results"] if item["name"] == "accuracy")
    assert accuracy == {
        "name": "accuracy",
        "state": "needs_labels",
        "gaps": ["too_few"],
        "labeled": 2,
        "proposed": 0,
        "unscored": 2,
        "held_out_split": None,
        "held_out_compared": 0,
        "test_labels": 0,
        "answers": [
            {"answer": "Pass", "labels": 0, "minimum": 5, "verdict": True},
            {"answer": "Fail", "labels": 0, "minimum": 5, "verdict": True},
        ],
        "failures": 0,
        "failures_caught": 0,
        "misses_failures": False,
        "agreement": None,
        "quality": None,
    }
    assert second["pending_version"] is None
    assert second["activity"] == {
        "scoring": False,
        "writing_version": None,
        "auto_run_id": None,
        "auto_run_status": None,
        "labeling_round_id": None,
    }
    labeling = (
        await client.post(
            f"/api/v1/evaluators/{evaluator_id}/labeling-rounds", json={"target": 5}
        )
    ).json()
    (labeling_status,) = (
        await client.get(path, params={"evaluator_id": evaluator_id})
    ).json()
    assert labeling_status["activity"]["labeling_round_id"] == labeling["id"]

    await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts", json={"calibrated_from": 1}
    )
    versions = f"/api/v1/evaluators/{evaluator_id}/versions"
    writing = (await client.get(path, params={"evaluator_id": evaluator_id})).json()
    assert writing[0]["activity"]["writing_version"] == 2
    await client.post(f"{versions}/2/ready")
    response = await client.post(
        f"{versions}/2/calibrate", json={"split": "validation"}
    )
    assert response.status_code == 201
    (tested,) = (await client.get(path, params={"evaluator_id": evaluator_id})).json()
    # The current version keeps the badge; the tested draft waits for a decision.
    assert (tested["version"], tested["pending_version"]) == (1, 2)
    assert tested["pending_state"] == "needs_labels"
    assert tested["activity"]["scoring"] is True
    assert tested["activity"]["writing_version"] is None
    by_version = f"/api/v1/ui/evaluators/{evaluator_id}/versions"
    older = (await client.get(f"{by_version}/2/calibration-status")).json()
    assert (older["version"], older["state"]) == (2, "needs_labels")
    assert older["activity"]["scoring"] is True
    assert (await client.get(f"{by_version}/9/calibration-status")).status_code == 404

    missing = await client.get(path, params={"evaluator_id": str(uuid.uuid4())})
    assert missing.status_code == 404
    assert (await client.get(path)).status_code == 422
    too_many = [str(uuid.uuid4()) for _ in range(101)]
    assert (
        await client.get(path, params={"evaluator_id": too_many})
    ).status_code == 422


async def test_calibrate_rejects_params(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Refuse params, which calibration cannot tell apart from other runs."""
    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions/1/calibrate",
        json={"params": {"strict": True}},
    )
    assert response.status_code == 422
    assert "params" in json.dumps(response.json())


async def test_calibrate_splits_an_agent_past_the_pair_cap(
    client: httpx.AsyncClient, evaluator_id: str
) -> None:
    """Score more sessions of one agent than one job may hold."""
    agent = (await client.post("/api/v1/agents", json={"name": "busy"})).json()
    for _ in range(101):
        session = (
            await client.post(
                "/api/v1/sessions",
                json={
                    "agent_id": agent["id"],
                    "origin": "recorded",
                    "status": "completed",
                    "inputs": None,
                    "outputs": None,
                    "metadata": {},
                },
            )
        ).json()
        response = await client.post(
            f"/api/v1/evaluators/{evaluator_id}/expectations",
            json={
                "session_id": session["id"],
                "name": "accuracy",
                "passed": True,
                "split": "validation",
            },
        )
        assert response.status_code == 201

    path = f"/api/v1/evaluators/{evaluator_id}/versions/1/calibrate"
    headers = {"Idempotency-Key": "calibrate-busy"}
    response = await client.post(path, json={"split": "validation"}, headers=headers)
    assert response.status_code == 201
    jobs = response.json()["jobs"]
    assert len(jobs) == 2
    task_counts = []
    for job in jobs:
        tasks = await client.get(
            f"/api/v1/jobs/{job['id']}/tasks", params={"size": 200}
        )
        task_counts.append(len(tasks.json()["items"]))
    assert sorted(task_counts) == [1, 100]

    replayed = await client.post(path, json={"split": "validation"}, headers=headers)
    assert replayed.status_code == 201
    assert [job["id"] for job in replayed.json()["jobs"]] == [job["id"] for job in jobs]
