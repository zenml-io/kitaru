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
"""Regression tests for session-scoped PostgreSQL template database isolation."""

import asyncio
import gc
import weakref

import pytest

import conftest
from conftest import db_settings, drop_test_database, lifespan_client
from kitaru.server.api import bootstrap
from kitaru.server.api.bootstrap import DefaultPluginDefinition
from kitaru.server.domain.names import RESERVED_NAMESPACE
from kitaru.server.domain.plugin import PluginKind


async def test_lifespan_client_concurrent_clones_stay_isolated() -> None:
    """Concurrent lifespan clients build one template safely and stay isolated."""
    previous_template = conftest._lifespan_template_settings
    conftest._lifespan_template_settings = None
    created_template = None
    try:

        async def create_and_list(agent_name: str) -> list[str]:
            async with lifespan_client(db_settings()) as client:
                created = await client.post("/api/v1/agents", json={"name": agent_name})
                assert created.status_code == 201
                listed = await client.get("/api/v1/agents")
                assert listed.status_code == 200
                return [item["name"] for item in listed.json()["items"]]

        first_agents, second_agents = await asyncio.gather(
            create_and_list("alpha"),
            create_and_list("beta"),
        )
        created_template = conftest._lifespan_template_settings

        assert first_agents == ["alpha"]
        assert second_agents == ["beta"]
        assert created_template is not None
    finally:
        conftest._lifespan_template_settings = previous_template
        if created_template is not None and created_template is not previous_template:
            await drop_test_database(created_template)


async def test_lifespan_client_bypasses_template_when_default_plugins_monkeypatched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monkeypatched default plugins bypass and never poison the shared template."""
    synthetic = DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/synthetic-template-check",
        description="Synthetic evaluator.",
        provider=None,
        entrypoint="package.synthetic:evaluate",
        requirement="kitaru-evaluator==1.0.0",
        display_version="1.0.0",
    )

    with monkeypatch.context() as patched:
        patched.setattr(bootstrap, "DEFAULT_PLUGIN_DEFINITIONS", (synthetic,))
        async with lifespan_client(db_settings()) as client:
            evaluators = (await client.get("/api/v1/evaluators")).json()["items"]
        assert [item["name"] for item in evaluators] == [synthetic.name]

    async with lifespan_client(db_settings()) as client:
        evaluators = (await client.get("/api/v1/evaluators")).json()["items"]
    names = {item["name"] for item in evaluators}
    assert synthetic.name not in names
    assert any(name.startswith(f"{RESERVED_NAMESPACE}/") for name in names)


async def test_lifespan_client_fresh_db_initializes_blank_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passing fresh_db=True skips template cloning and runs first-boot setup."""

    async def fail_clone(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("fresh_db=True must not clone the template database")

    monkeypatch.setattr(conftest, "_clone_database_from_template", fail_clone)

    async with lifespan_client(db_settings(), fresh_db=True) as client:
        info = await client.get("/api/v1/info")
        assert info.status_code == 200
        analyzers = (await client.get("/api/v1/analyzers")).json()["items"]
        assert any(item["name"] == "kitaru/post-import-insights" for item in analyzers)


def test_db_settings_clears_ambient_database_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ambient server database URLs do not override generated test databases."""
    monkeypatch.setenv(
        "KITARU_SERVER_DATABASE_URL",
        "postgresql+asyncpg://postgres:password@localhost:5433/production_db",
    )
    monkeypatch.setenv(
        "KITARU_SERVER_READ_DATABASE_URL",
        "postgresql+asyncpg://postgres:password@localhost:5433/production_read_db",
    )
    settings = db_settings()
    assert settings.DATABASE_URL is None
    assert settings.READ_DATABASE_URL is None
    assert settings.DB_NAME.startswith(f"{conftest.TEST_DB_PREFIX}_")


async def test_drop_test_database_rejects_non_test_name() -> None:
    """Refuse to drop databases that do not carry the test database prefix."""
    settings = db_settings(DB_NAME="kitaru_dev")
    with pytest.raises(ValueError, match="Refusing to drop non-test database"):
        await drop_test_database(settings)


def test_template_lock_does_not_retain_closed_event_loops() -> None:
    """Contended per-loop template locks allow closed event loops to be collected."""
    loop_refs: list[weakref.ref[asyncio.AbstractEventLoop]] = []

    async def contend_on_lock() -> None:
        lock = conftest._get_template_lock()

        async def hold() -> None:
            async with lock:
                await asyncio.sleep(0)

        await asyncio.gather(hold(), hold())

    for _ in range(3):
        loop = asyncio.new_event_loop()
        loop_refs.append(weakref.ref(loop))
        loop.run_until_complete(contend_on_lock())
        loop.close()
        del loop

    gc.collect()
    assert all(ref() is None for ref in loop_refs)
