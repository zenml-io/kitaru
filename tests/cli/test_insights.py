#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Insight CLI behavior over the existing SDK resource."""

import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from kitaru.api_models.v1.insight import (
    InsightInput,
    InsightListParams,
    InsightUpdateRequest,
)
from kitaru.cli import app as app_module
from kitaru.cli import insights, invocation_context
from kitaru.cli.output import CLIError
from kitaru.cli.schema import describe_schema
from kitaru.cli.workspace_push_references import PUSH_METADATA_KEY


@dataclass
class StubModel:
    """Small response exposing the Pydantic serialization surface."""

    id: uuid.UUID
    values: dict[str, Any] = field(default_factory=dict)

    def __getattr__(self, name: str) -> Any:
        try:
            return self.values[name]
        except KeyError as error:
            raise AttributeError(name) from error

    def model_dump(self, *, mode: str) -> dict[str, Any]:
        assert mode == "json"
        return {"id": str(self.id), **self.values}


class StubInsightClient:
    """Protocol-shaped client recording insight SDK calls."""

    def __init__(self) -> None:
        self.agent = StubModel(uuid.uuid4(), {"name": "assistant"})
        self.experiment = StubModel(
            uuid.uuid4(), {"name": "prompt-ab", "agent_id": str(self.agent.id)}
        )
        self.insight = StubModel(
            uuid.uuid4(),
            {
                "agent_id": str(self.agent.id),
                "name": "latency-regressed",
                "title": "Latency regressed",
                "summary": "p95 latency doubled after the deploy",
                "status": "new",
                "findings": [
                    {
                        "id": "f1",
                        "title": "Latency regressed",
                        "artifacts": [
                            {
                                "type": "text",
                                "style": "body",
                                "content": "Latency doubled after the deploy.",
                            }
                        ],
                    }
                ],
                "metadata": {},
            },
        )
        self.agent_lookups = 0
        self.create_calls: list[tuple[uuid.UUID, list[InsightInput]]] = []
        self.create_experiment_run_ids: list[uuid.UUID | None] = []
        self.create_idempotency_keys: list[str | None] = []
        self.list_calls: list[InsightListParams] = []
        self.get_calls: list[uuid.UUID] = []
        self.update_calls: list[tuple[uuid.UUID, InsightUpdateRequest]] = []
        self.deleted: list[uuid.UUID] = []
        self.agents = self._Agents(self)
        self.experiments = self._Experiments(self)
        self.insights = self._Insights(self)

    class _Agents:
        def __init__(self, owner: "StubInsightClient") -> None:
            self.owner = owner

        async def get(self, agent_id: uuid.UUID) -> StubModel:
            self.owner.agent_lookups += 1
            assert agent_id == self.owner.agent.id
            return self.owner.agent

        async def list(self, params: Any) -> Any:
            assert params.size == 2
            self.owner.agent_lookups += 1
            return SimpleNamespace(items=[self.owner.agent], next_cursor=None)

    class _Experiments:
        def __init__(self, owner: "StubInsightClient") -> None:
            self.owner = owner

        async def get(self, experiment_id: uuid.UUID) -> StubModel:
            assert experiment_id == self.owner.experiment.id
            return self.owner.experiment

        async def list(self, params: Any) -> Any:
            assert params.size == 2
            return SimpleNamespace(items=[self.owner.experiment], next_cursor=None)

    class _Insights:
        def __init__(self, owner: "StubInsightClient") -> None:
            self.owner = owner

        async def create(
            self,
            agent_id: uuid.UUID,
            insight_inputs: list[InsightInput],
            idempotency_key: str | None = None,
            experiment_run_id: uuid.UUID | None = None,
        ) -> list[StubModel]:
            self.owner.create_calls.append((agent_id, insight_inputs))
            self.owner.create_experiment_run_ids.append(experiment_run_id)
            self.owner.create_idempotency_keys.append(idempotency_key)
            return [self.owner.insight]

        async def list(self, params: InsightListParams) -> Any:
            self.owner.list_calls.append(params)
            return SimpleNamespace(
                items=[self.owner.insight], next_cursor="next-insight"
            )

        async def get(self, insight_id: uuid.UUID) -> StubModel:
            self.owner.get_calls.append(insight_id)
            assert insight_id == self.owner.insight.id
            return self.owner.insight

        async def update(
            self, insight_id: uuid.UUID, request: InsightUpdateRequest
        ) -> StubModel:
            self.owner.update_calls.append((insight_id, request))
            return self.owner.insight

        async def delete(self, insight_id: uuid.UUID) -> None:
            self.owner.deleted.append(insight_id)


async def test_create_resolves_agent_and_parses_each_insight_json() -> None:
    """Create resolves the agent and validates each --insight JSON object."""
    client = StubInsightClient()

    result = await insights.create_insights(
        client,
        agent="assistant",
        insight=[
            json.dumps(
                {
                    "name": "latency-regressed",
                    "title": "Latency regressed",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "Latency regressed",
                            "artifacts": [
                                {"type": "text", "content": "It got slower."}
                            ],
                        }
                    ],
                }
            ),
            json.dumps(
                {
                    "name": "error-mix",
                    "title": "Error mix",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "Error mix",
                            "artifacts": [
                                {
                                    "type": "categorical",
                                    "unit": "sessions",
                                    "values": [
                                        {"label": "timeout", "value": 3},
                                        {"label": "other", "value": 1},
                                    ],
                                }
                            ],
                        }
                    ],
                }
            ),
        ],
        idempotency_key="retry-insights",
    )

    [(agent_id, insight_inputs)] = client.create_calls
    assert agent_id == client.agent.id
    assert [item.name for item in insight_inputs] == [
        "latency-regressed",
        "error-mix",
    ]
    assert insight_inputs[0].findings[0].artifacts[0].type == "text"
    assert insight_inputs[1].findings[0].artifacts[0].type == "categorical"
    assert client.create_idempotency_keys == ["retry-insights"]
    assert result.items == [client.insight.model_dump(mode="json")]


async def test_create_requires_at_least_one_insight() -> None:
    """Create fails before resolving the agent when no --insight is given."""
    client = StubInsightClient()

    with pytest.raises(CLIError, match="Provide at least one --insight"):
        await insights.create_insights(client, agent="assistant", insight=[])

    assert client.agent_lookups == 0
    assert client.create_calls == []


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ("not-json", "not valid JSON"),
        ("[]", "must contain a JSON object"),
    ],
)
async def test_create_rejects_malformed_insight_json(
    payload: str, message: str
) -> None:
    """Malformed --insight values fail before resolving the agent."""
    client = StubInsightClient()

    with pytest.raises(CLIError, match=message):
        await insights.create_insights(client, agent="assistant", insight=[payload])

    assert client.agent_lookups == 0
    assert client.create_calls == []


_TEXT_INSIGHT = {
    "name": "latency-regressed",
    "title": "Latency regressed",
    "findings": [
        {
            "id": "f1",
            "title": "Latency regressed",
            "artifacts": [{"type": "text", "content": "It got slower."}],
        }
    ],
}


def _write_insight_file(tmp_path: Path, content: str) -> Path:
    """Write ``content`` to a UTF-8 insight file under ``tmp_path``."""
    insight_file = tmp_path / "cards.json"
    insight_file.write_text(content, encoding="utf-8")
    return insight_file


@pytest.mark.parametrize(
    ("content", "names"),
    [
        (_TEXT_INSIGHT, ["latency-regressed"]),
        (
            [_TEXT_INSIGHT, {**_TEXT_INSIGHT, "name": "latency-again"}],
            ["latency-regressed", "latency-again"],
        ),
    ],
    ids=["object", "array"],
)
async def test_create_reads_one_insight_or_an_array_from_insight_file(
    tmp_path: Path, content: object, names: list[str]
) -> None:
    """--insight-file accepts one insight object or an array, in file order."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, json.dumps(content))

    await insights.create_insights(client, agent="assistant", insight_file=insight_file)

    [(agent_id, insight_inputs)] = client.create_calls
    assert agent_id == client.agent.id
    assert [item.name for item in insight_inputs] == names


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("not-json", "--insight-file is not valid JSON"),
        ("[]", "Provide at least one --insight or a nonempty --insight-file"),
        ("null", "--insight-file must contain a JSON object or an array"),
        ("[1]", "--insight-file item 1 must be a JSON object"),
        (
            json.dumps([_TEXT_INSIGHT, {"name": "missing-title"}]),
            "--insight-file item 2 has invalid title: Field required",
        ),
    ],
)
async def test_create_rejects_bad_insight_files(
    tmp_path: Path, content: str, message: str
) -> None:
    """Bad --insight-file content fails before resolving the agent."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, content)

    with pytest.raises(CLIError, match=message):
        await insights.create_insights(
            client, agent="assistant", insight_file=insight_file
        )

    assert client.agent_lookups == 0
    assert client.create_calls == []


async def test_create_rejects_insight_with_insight_file(tmp_path: Path) -> None:
    """One batch comes from either --insight or --insight-file, never both."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, json.dumps(_TEXT_INSIGHT))

    with pytest.raises(CLIError, match="either --insight or --insight-file"):
        await insights.create_insights(
            client,
            agent="assistant",
            insight=[json.dumps(_TEXT_INSIGHT)],
            insight_file=insight_file,
        )

    assert client.create_calls == []


async def test_list_combines_agent_and_status_filters_with_the_generic_filter() -> None:
    """Fold --agent, --name, --status, --source-provider, and --filter into AND."""
    client = StubInsightClient()

    result = await insights.list_insights(
        client,
        size=10,
        cursor=None,
        sort="created:desc",
        filter=json.dumps({"field": "title", "op": "eq", "value": "Latency"}),
        agent="assistant",
        name="latency-regressed",
        status="new",
        source_provider="Langfuse",
    )

    [params] = client.list_calls
    dumped = params.model_dump(mode="json", exclude_unset=True)
    assert json.loads(dumped["filter"]) == {
        "and": [
            {"field": "title", "op": "eq", "value": "Latency"},
            {"field": "agent_id", "op": "eq", "value": str(client.agent.id)},
            {"field": "name", "op": "eq", "value": "latency-regressed"},
            {"field": "status", "op": "eq", "value": "new"},
            {"field": "source_provider", "op": "eq", "value": "Langfuse"},
        ]
    }
    assert client.agent_lookups == 1
    assert result.page is not None
    assert result.page["next_cursor"] == "next-insight"


async def test_list_without_shortcuts_uses_the_generic_filter_only() -> None:
    """List without shortcut flags leaves the generic filter untouched."""
    client = StubInsightClient()

    await insights.list_insights(
        client,
        size=20,
        cursor=None,
        sort="created:desc",
        filter=None,
        agent=None,
        name=None,
        status=None,
        source_provider=None,
    )

    [params] = client.list_calls
    assert params.filter is None
    assert client.agent_lookups == 0


async def test_crud_commands_map_to_sdk() -> None:
    """Reads, sparse updates, and deletion use the corresponding SDK calls."""
    client = StubInsightClient()
    insight_id = client.insight.id

    fetched = await insights.get_insight(client, insight_id)
    assert fetched.item["id"] == str(insight_id)

    await insights.update_insight(
        client,
        insight_id,
        title="renamed",
        summary=None,
        clear_summary=True,
        status="reviewed",
    )
    _, request = client.update_calls[-1]
    assert request.model_dump(mode="json", exclude_unset=True) == {
        "title": "renamed",
        "summary": None,
        "status": "reviewed",
    }

    with pytest.raises(CLIError, match="requires --force"):
        await insights.delete_insight(client, insight_id, force=False)
    assert client.deleted == []
    deleted = await insights.delete_insight(client, insight_id, force=True)
    assert deleted.item == {"id": str(insight_id), "deleted": True}


async def test_get_and_list_pass_through_analyzer_provenance() -> None:
    """Get and list surface the analyzer version and params stamped by a task."""
    client = StubInsightClient()
    analyzer_version_id = str(uuid.uuid4())
    client.insight = StubModel(
        client.insight.id,
        {
            **client.insight.values,
            "analyzer_version_id": analyzer_version_id,
            "analyzer_params": {"window_days": 7},
        },
    )

    fetched = await insights.get_insight(client, client.insight.id)
    assert fetched.item["analyzer_version_id"] == analyzer_version_id
    assert fetched.item["analyzer_params"] == {"window_days": 7}

    listed = await insights.list_insights(
        client,
        size=20,
        cursor=None,
        sort="created:desc",
        filter=None,
        agent=None,
        name=None,
        status=None,
        source_provider=None,
    )
    assert listed.items is not None
    assert listed.items[0]["analyzer_version_id"] == analyzer_version_id


async def test_sparse_update_rejects_conflicts_and_empty_changes() -> None:
    """Sparse update validation happens before an SDK request."""
    client = StubInsightClient()

    with pytest.raises(CLIError, match="cannot be used together"):
        await insights.update_insight(
            client,
            client.insight.id,
            title=None,
            summary="set",
            clear_summary=True,
            status=None,
        )
    with pytest.raises(CLIError, match="Select at least one"):
        await insights.update_insight(
            client,
            client.insight.id,
            title=None,
            summary=None,
            clear_summary=False,
            status=None,
        )
    assert client.update_calls == []


@pytest.mark.parametrize(
    "content",
    [_TEXT_INSIGHT, [_TEXT_INSIGHT]],
    ids=["object", "one-item-array"],
)
async def test_update_from_insight_file_replaces_all_report_fields(
    tmp_path: Path, content: object
) -> None:
    """--insight-file sends every InsightInput field so omitted optionals clear."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, json.dumps(content))

    await insights.update_insight(
        client,
        client.insight.id,
        title=None,
        summary=None,
        clear_summary=False,
        status=None,
        insight_file=insight_file,
    )

    [(insight_id, request)] = client.update_calls
    assert insight_id == client.insight.id
    assert set(InsightInput.model_fields) <= request.model_fields_set
    assert "status" not in request.model_fields_set
    dumped = request.model_dump(mode="json", exclude_unset=True)
    assert dumped["name"] == "latency-regressed"
    assert dumped["title"] == "Latency regressed"
    assert dumped["summary"] is None
    assert dumped["source_provider"] is None
    assert dumped["coverage"] is None
    assert dumped["highlight"] is None
    assert dumped["next_step"] is None
    assert dumped["suggested_questions"] == []
    assert dumped["metadata"] == {}
    assert [f["id"] for f in dumped["findings"]] == ["f1"]


async def test_update_from_insight_file_preserves_push_marker(tmp_path: Path) -> None:
    """Replacing report content from a file keeps an existing push marker."""
    client = StubInsightClient()
    marker = {
        "source_insight_id": str(uuid.uuid4()),
        "source_server": "http://source.example",
    }
    client.insight.values["metadata"] = {
        PUSH_METADATA_KEY: marker,
        "stale": "removed",
    }
    insight_file = _write_insight_file(
        tmp_path,
        json.dumps({**_TEXT_INSIGHT, "metadata": {"revision": 2}}),
    )

    await insights.update_insight(
        client,
        client.insight.id,
        title=None,
        summary=None,
        clear_summary=False,
        status=None,
        insight_file=insight_file,
    )

    assert client.get_calls == [client.insight.id]
    [(_, request)] = client.update_calls
    assert request.metadata == {"revision": 2, PUSH_METADATA_KEY: marker}

    # Explicit push marker in the file is kept as-is without refetching.
    client.get_calls.clear()
    client.update_calls.clear()
    custom_marker = {"source_insight_id": str(uuid.uuid4())}
    explicit_file = _write_insight_file(
        tmp_path,
        json.dumps({**_TEXT_INSIGHT, "metadata": {PUSH_METADATA_KEY: custom_marker}}),
    )
    await insights.update_insight(
        client,
        client.insight.id,
        title=None,
        summary=None,
        clear_summary=False,
        status=None,
        insight_file=explicit_file,
    )
    assert client.get_calls == []
    [(_, explicit_request)] = client.update_calls
    assert explicit_request.metadata == {PUSH_METADATA_KEY: custom_marker}


async def test_update_from_insight_file_allows_status_and_rejects_conflicts(
    tmp_path: Path,
) -> None:
    """--insight-file combines with --status and rejects --title/--summary flags."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, json.dumps(_TEXT_INSIGHT))

    await insights.update_insight(
        client,
        client.insight.id,
        title=None,
        summary=None,
        clear_summary=False,
        status="reviewed",
        insight_file=insight_file,
    )
    assert client.update_calls[-1][1].status == "reviewed"

    client.update_calls.clear()
    for title, summary, clear_summary in [
        ("override", None, False),
        (None, "override", False),
        (None, None, True),
    ]:
        with pytest.raises(CLIError, match="--insight-file cannot be combined"):
            await insights.update_insight(
                client,
                client.insight.id,
                title=title,
                summary=summary,
                clear_summary=clear_summary,
                status=None,
                insight_file=insight_file,
            )
    assert client.update_calls == []


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("not-json", "--insight-file is not valid JSON"),
        ("[]", "--insight-file must contain exactly one insight object"),
        (
            json.dumps([_TEXT_INSIGHT, _TEXT_INSIGHT]),
            "--insight-file must contain exactly one insight object",
        ),
        ("null", "--insight-file must contain a JSON object or an array"),
        (
            json.dumps({"name": "missing-title"}),
            "--insight-file item 1 has invalid title: Field required",
        ),
    ],
)
async def test_update_rejects_bad_insight_files(
    tmp_path: Path, content: str, message: str
) -> None:
    """Bad --insight-file content fails before calling the SDK."""
    client = StubInsightClient()
    insight_file = _write_insight_file(tmp_path, content)

    with pytest.raises(CLIError, match=message):
        await insights.update_insight(
            client,
            client.insight.id,
            title=None,
            summary=None,
            clear_summary=False,
            status=None,
            insight_file=insight_file,
        )

    assert client.update_calls == []


def test_public_argv_updates_insight_from_insight_file(
    argv_client: StubInsightClient,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """The public insight update --insight-file option sends a full replacement."""
    insight_file = _write_insight_file(tmp_path, json.dumps(_TEXT_INSIGHT))
    insight_id = str(argv_client.insight.id)

    assert (
        app_module.main(
            [
                "insight",
                "update",
                insight_id,
                "--insight-file",
                str(insight_file),
                "--status",
                "reviewed",
            ]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["command"] == "insight.update"
    [(received_id, request)] = argv_client.update_calls
    assert received_id == argv_client.insight.id
    assert request.title == "Latency regressed"
    assert request.status == "reviewed"
    assert set(InsightInput.model_fields) <= request.model_fields_set


@pytest.fixture
def argv_client(monkeypatch: pytest.MonkeyPatch) -> StubInsightClient:
    """Route public CLI invocations through one recording client."""
    client = StubInsightClient()

    @asynccontextmanager
    async def fake_open_client():
        yield client

    monkeypatch.setattr(invocation_context, "open_asset_client", fake_open_client)
    return client


def test_public_argv_and_schema_cover_insight_lifecycle(
    argv_client: StubInsightClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Every public insight leaf is registered with structured output."""
    client = argv_client
    insight_id = str(client.insight.id)
    payload = json.dumps(_TEXT_INSIGHT)

    commands = [
        (
            ["insight", "create", "--agent", "assistant", "--insight", payload],
            "create",
        ),
        (["insight", "list"], "list"),
        (["insight", "get", insight_id], "get"),
        (["insight", "update", insight_id, "--title", "renamed"], "update"),
        (["insight", "delete", insight_id, "--force"], "delete"),
    ]
    for argv, command in commands:
        assert app_module.main(argv) == 0
        response = json.loads(capsys.readouterr().out)
        assert response["command"] == f"insight.{command}"

    specs = {item["command"]: item for item in describe_schema(("insight",))}
    assert set(specs) == {
        "insight.create",
        "insight.delete",
        "insight.get",
        "insight.list",
        "insight.update",
    }
    assert specs["insight.delete"]["side_effects"]["deletes_remote_state"]
    assert specs["insight.create"]["side_effects"]["creates_remote_state"]


def test_public_argv_creates_insights_from_insight_file(
    argv_client: StubInsightClient,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """The public --insight-file option sends the file's batch to the SDK."""
    insight_file = _write_insight_file(tmp_path, json.dumps([_TEXT_INSIGHT]))

    argv = ["insight", "create", "--agent", "assistant"]
    assert app_module.main([*argv, "--insight-file", str(insight_file)]) == 0

    assert json.loads(capsys.readouterr().out)["command"] == "insight.create"
    [(_, insight_inputs)] = argv_client.create_calls
    assert [item.name for item in insight_inputs] == ["latency-regressed"]


def test_public_argv_supports_experiment_run_flags(
    argv_client: StubInsightClient,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Create accepts --experiment-run and list filters by experiment and run."""
    run_id = uuid.uuid4()
    insight_file = _write_insight_file(tmp_path, json.dumps(_TEXT_INSIGHT))

    assert (
        app_module.main(
            [
                "insight",
                "create",
                "--agent",
                "assistant",
                "--experiment-run",
                str(run_id),
                "--insight-file",
                str(insight_file),
            ]
        )
        == 0
    )
    create_payload = json.loads(capsys.readouterr().out)
    assert create_payload["command"] == "insight.create"
    assert argv_client.create_experiment_run_ids == [run_id]

    assert (
        app_module.main(
            [
                "insight",
                "list",
                "--experiment",
                "prompt-ab",
                "--experiment-run",
                str(run_id),
            ]
        )
        == 0
    )
    list_payload = json.loads(capsys.readouterr().out)
    assert list_payload["command"] == "insight.list"
    [params] = argv_client.list_calls
    assert params.filter is not None
    dumped = params.filter.model_dump(mode="json", by_alias=True)
    assert dumped == {
        "and": [
            {
                "field": "experiment_id",
                "op": "eq",
                "value": str(argv_client.experiment.id),
            },
            {
                "field": "experiment_run_id",
                "op": "eq",
                "value": str(run_id),
            },
        ]
    }
