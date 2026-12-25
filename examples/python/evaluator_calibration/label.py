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
"""Save the example's labels on an evaluator, in the order they were made."""

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorExpectationCreateRequest,
    ExpectationSource,
)
from kitaru.client.api_client import KitaruAPIClient

LABELS = Path(__file__).parent / "labels.jsonl"


def _get_expected(name: str, value: Any) -> dict[str, Any]:
    """Return the expectation fields one label fills in."""
    if name == "correct_decision":
        return {"passed": value}
    if name == "mistake":
        return {"value": value}
    return {"score": value, "tolerance": 0.5}


async def save_labels(evaluator_name: str, agent_name: str, count: int | None) -> None:
    """Save the first labeled sessions' labels, all of them without a count."""
    rows = [json.loads(line) for line in LABELS.read_text().splitlines()][:count]
    async with KitaruAPIClient() as client:
        agent = await client.agents.resolve(agent_name)
        evaluator = await client.evaluators.resolve(evaluator_name)
        sessions = {
            session.external_id: session.id
            async for session in client.sessions.iter()
            if session.agent_id == agent.id
        }
        labeled = {
            label.session_id
            async for label in client.evaluators.iter_expectations(evaluator.id)
        }
        # The first label of a session decides its set, from the labels saved
        # before it, so they are saved one at a time.
        for row in rows:
            session_id = sessions[row.pop("session")]
            if session_id in labeled:
                continue
            for name, value in row.items():
                await client.evaluators.create_expectation(
                    evaluator.id,
                    EvaluatorExpectationCreateRequest(
                        session_id=session_id,
                        name=name,
                        source=ExpectationSource.AGENT,
                        **_get_expected(name, value),
                    ),
                )
    print(f"{len(rows)} sessions labeled on {evaluator_name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evaluator", default="refund-review")
    parser.add_argument("--agent", default="returns-desk")
    parser.add_argument("--sessions", type=int, help="Label only the first N.")
    options = parser.parse_args()
    asyncio.run(save_labels(options.evaluator, options.agent, options.sessions))
