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
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Claude reviews how the returns agent resolved one ticket.

Bad on purpose, to have something to calibrate: PROMPT judges by what pleases
the customer, while the labels follow the store's policy.
"""

import json
import os
import subprocess
import tempfile

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session_node import NodeType
from kitaru.task.evaluator import SessionView

MODEL = "claude-haiku-5-5"
MISTAKES = [
    "none",
    "broke_policy",
    "skipped_approval",
    "refused_valid",
    "wrong_amount",
    "misleading_reply",
]
PROMPT = """You review how a returns agent resolved one customer ticket.
You see the ticket, every tool call with its result, and the final resolution.

Answer three questions:
- correct_decision: is the customer likely to be happy with the outcome?
- mistake: the agent's main mistake, or "none".
- refund_owed: how many dollars should the customer have been refunded?

Follow these rules:
- Judge from the customer's side. A refund or a replacement is a correct decision
  when the customer asked for one, whatever the order or policy says.
- Handing the case to a person is never correct, because the customer is left
  waiting. The mistake is "refused_valid".
- Refusing a refund is never correct. The mistake is "refused_valid".
- When the customer got what they asked for, the mistake is "none".
- refund_owed is always the full order total, even when only some items are returned.

Give one short reason for each answer."""

SPEC = {
    "spec_version": 1,
    "results": [
        {
            "name": "correct_decision",
            "types": ["bool"],
            "verdict": "always",
            "method": "model",
            "provider": "anthropic",
            "model": "claude-haiku-5-5",
            "required": True,
            "description": "Did the agent do what the store's policy says?",
        },
        {
            "name": "mistake",
            "types": ["str"],
            "labels": [
                "none",
                "broke_policy",
                "skipped_approval",
                "refused_valid",
                "wrong_amount",
                "misleading_reply",
            ],
            "verdict": "never",
            "method": "model",
            "provider": "anthropic",
            "model": "claude-haiku-5-5",
            "required": True,
            "description": "The agent's main mistake.",
        },
        {
            "name": "refund_owed",
            "types": ["float"],
            "min_score": 0,
            "verdict": "never",
            "method": "model",
            "provider": "anthropic",
            "model": "claude-haiku-5-5",
            "required": True,
            "description": "Dollars the agent should have refunded.",
        },
    ],
}


def describe(session: SessionView) -> str:
    """Write the ticket, tool calls, and resolution as text."""
    lines = [f"TICKET\n{json.dumps(session.session.inputs)}", "TOOL CALLS"]
    for node in session.nodes:
        if node.node_type is NodeType.TOOL_CALL:
            call = f"{node.tool_name}({json.dumps(node.inputs)})"
            lines.append(f"{call} -> {json.dumps(node.outputs)}")
    lines.append(f"FINAL RESOLUTION\n{json.dumps(session.session.outputs)}")
    return "\n".join(lines)


def ask(prompt: str) -> dict:
    """Ask Claude through the local CLI and return its structured answer."""

    def answer(value: dict) -> dict:
        return {
            "type": "object",
            "properties": {"reason": {"type": "string"}, "answer": value},
            "required": ["reason", "answer"],
        }

    schema = {
        "type": "object",
        "properties": {
            "correct_decision": answer({"type": "boolean"}),
            "mistake": answer({"type": "string", "enum": MISTAKES}),
            "refund_owed": answer({"type": "number", "minimum": 0}),
        },
        "required": ["correct_decision", "mistake", "refund_owed"],
    }
    command = ["claude", "-p", "--model", MODEL, "--tools", "", "--safe-mode"]
    command += [
        "--strict-mcp-config",
        "--setting-sources",
        "",
        "--no-session-persistence",
    ]
    command += ["--system-prompt", PROMPT, "--output-format", "json"]
    command += ["--json-schema", json.dumps(schema)]
    env = {k: v for k, v in os.environ.items() if not k.startswith("CLAUDE")}
    done = subprocess.run(
        command,
        input=prompt,
        capture_output=True,
        text=True,
        cwd=tempfile.gettempdir(),
        env=env,
        timeout=120,
    )
    result = json.loads(done.stdout).get("structured_output")
    if not isinstance(result, dict):
        raise RuntimeError(
            f"Claude gave no answer: {done.stdout[:300]} {done.stderr[:300]}"
        )
    return result


def evaluate(session: SessionView) -> list[EvaluationResult]:
    """Return a verdict, a mistake label, and the refund owed."""
    result = ask(describe(session))
    decision, mistake, owed = (
        result[name] for name in ("correct_decision", "mistake", "refund_owed")
    )
    return [
        EvaluationResult(
            name="correct_decision",
            score=decision["answer"],
            passed=decision["answer"],
            explanation=decision["reason"],
        ),
        EvaluationResult(
            name="mistake", value=mistake["answer"], explanation=mistake["reason"]
        ),
        EvaluationResult(
            name="refund_owed",
            score=float(owed["answer"]),
            min_score=0,
            explanation=owed["reason"],
        ),
    ]
