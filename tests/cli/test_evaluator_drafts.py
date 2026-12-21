#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Tests for the evaluator draft and version decision commands."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorVersionCreateRequest,
)
from kitaru.api_models.v1.plugin import PackagePluginSource
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.client.api_client import KitaruAPIClient
from kitaru.server.adapters.rest.dependencies import authorize, get_evaluator_service
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PluginKind
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC,
    OPEN_EVALUATOR_SPEC_JSON,
    FakeBlobRepository,
    FakePluginRepository,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
async def api_client(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[KitaruAPIClient, None]:
    """Route the CLI's client to an app with a fake-backed evaluator service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    blobs = FakeBlobRepository()
    service = PluginService(
        kind=PluginKind.EVALUATOR,
        repository=FakePluginRepository(blob_repository=blobs),
        blob_repository=blobs,
    )
    app.dependency_overrides[get_evaluator_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)

    # The CLI runs its own event loop, so it gets its own client on the app.
    @asynccontextmanager
    async def open_client() -> AsyncGenerator[KitaruAPIClient, None]:
        async with asgi_api_client(app) as cli_client:
            yield cli_client

    monkeypatch.setattr(invocation_context, "open_asset_client", open_client)
    async with asgi_api_client(app) as client:
        evaluator = await client.evaluators.create(EvaluatorCreateRequest(name="judge"))
        await client.evaluators.create_version(
            evaluator.id,
            EvaluatorVersionCreateRequest(
                spec=OPEN_EVALUATOR_SPEC,
                source=PackagePluginSource(
                    requirement="judge==1.0.0", entrypoint="judge:run"
                ),
            ),
        )
        yield client


async def _run(args: list[str], capsys: pytest.CaptureFixture[str]) -> Any:
    """Run one command in a worker thread and parse its JSON output."""
    code = await asyncio.to_thread(app_module.main, [*args, "--output", "json"])
    captured = capsys.readouterr()
    output = json.loads(captured.out or captured.err)
    assert code == 0, output
    return output


async def test_draft_edit_ready_and_discard(
    api_client: KitaruAPIClient,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Start a draft, edit its spec, mark it ready, and discard it."""
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps(OPEN_EVALUATOR_SPEC_JSON))

    draft = await _run(
        ["evaluator", "version", "draft", "judge@1", "--version-description", "v2"],
        capsys,
    )
    edited = await _run(
        ["evaluator", "version", "edit", "judge@2", "--spec", str(spec)], capsys
    )
    ready = await _run(["evaluator", "version", "ready", "judge@2"], capsys)
    discarded = await _run(["evaluator", "version", "discard", "judge@2"], capsys)

    assert draft["item"]["version"] == 2
    assert draft["item"]["state"] == "writing"
    assert draft["item"]["calibrated_from"] == 1
    assert edited["item"]["state"] == "writing"
    assert ready["item"]["state"] == "draft"
    assert discarded["item"]["state"] == "discarded"


async def test_draft_ready_flag_and_accept(
    api_client: KitaruAPIClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Create a ready draft and accept the current version again."""
    draft = await _run(
        ["evaluator", "version", "draft", "judge@latest", "--ready"], capsys
    )
    accepted = await _run(["evaluator", "version", "accept", "judge@1"], capsys)

    assert draft["item"]["state"] == "draft"
    assert draft["item"]["calibrated_from"] == 1
    assert accepted["item"]["state"] == "accepted"


async def test_accept_rollback_flag(
    api_client: KitaruAPIClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Roll back to an older accepted version only with --rollback."""
    evaluator = await api_client.evaluators.resolve("judge")
    await api_client.evaluators.create_version(
        evaluator.id,
        EvaluatorVersionCreateRequest(
            spec=OPEN_EVALUATOR_SPEC,
            source=PackagePluginSource(
                requirement="judge==2.0.0", entrypoint="judge:run"
            ),
        ),
    )

    code = await asyncio.to_thread(
        app_module.main,
        ["evaluator", "version", "accept", "judge@1", "--output", "json"],
    )
    refused = capsys.readouterr()
    rolled_back = await _run(
        ["evaluator", "version", "accept", "judge@1", "--rollback"], capsys
    )

    assert code != 0
    assert "rollback" in refused.out + refused.err
    assert rolled_back["item"]["state"] == "accepted"
