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
"""Tests for the Modal ephemeral worker backend."""

import asyncio
import uuid
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, NamedTuple
from unittest.mock import AsyncMock

import pytest
from pydantic import SecretStr

pytest.importorskip("modal")

import modal
from modal.exception import ConflictError, NotFoundError

from kitaru import images
from kitaru.server.adapters.ephemeral_workers.modal import ModalEphemeralWorkers
from kitaru.server.application.models.worker import EphemeralWorkerSpec
from kitaru.server.ephemeral_worker_settings import (
    EphemeralWorkerBackend,
    EphemeralWorkerSettings,
    ModalEphemeralWorkerSettings,
)


class _CallRecorder:
    """Records the positional and keyword arguments of a faked SDK call."""

    def __init__(self, result: object = None) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self._result = result

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Record a synchronous call and return the configured result."""
        self.calls.append((args, kwargs))
        return self._result

    async def _aio(self, *args: Any, **kwargs: Any) -> Any:
        """Record an asynchronous call and return the configured result."""
        self.calls.append((args, kwargs))
        await asyncio.sleep(0)
        return self._result

    @property
    def aio(self) -> Callable[..., Any]:
        """Bound async call recorder mirroring a Modal SDK method's `.aio`."""
        return self._aio


class _FakeClient:
    """Fake Modal client that, like the SDK, is already open when returned."""

    async def __aenter__(self) -> "_FakeClient":
        raise AssertionError("from_credentials clients are already open")

    async def __aexit__(self, *exc_info: object) -> None:
        raise AssertionError("from_credentials clients are already open")


class _FakeModal(NamedTuple):
    """Faked Modal SDK entry points and the values they return."""

    client: _FakeClient
    app: object
    image: object
    from_credentials: _CallRecorder
    app_lookup: _CallRecorder
    sandbox_create: _CallRecorder
    from_registry: _CallRecorder


@pytest.fixture
def fake_modal(monkeypatch: pytest.MonkeyPatch) -> _FakeModal:
    """Replace the Modal SDK entry points the backend calls with fakes."""
    client = _FakeClient()
    app = SimpleNamespace(app_id="ap-original")
    image = object()

    from_credentials = _CallRecorder(client)
    app_lookup = _CallRecorder(app)
    sandbox_create = _CallRecorder(None)
    from_registry = _CallRecorder(image)

    monkeypatch.setattr(modal.Client, "from_credentials", from_credentials)
    monkeypatch.setattr(modal.App, "lookup", app_lookup)
    monkeypatch.setattr(modal.Sandbox, "create", sandbox_create)
    monkeypatch.setattr(modal.Image, "from_registry", from_registry)

    return _FakeModal(
        client=client,
        app=app,
        image=image,
        from_credentials=from_credentials,
        app_lookup=app_lookup,
        sandbox_create=sandbox_create,
        from_registry=from_registry,
    )


def _settings(
    image: str | None = "zenmldocker/kitaru-worker:1.0.0",
    command: str = "python -m kitaru.worker",
    cpu: float | None = None,
    memory_mb: int | None = None,
    environment: str | None = None,
    region: str | None = None,
) -> EphemeralWorkerSettings:
    return EphemeralWorkerSettings(
        backend=EphemeralWorkerBackend.MODAL,
        image=image,
        command=command,
        timeout_seconds=120,
        modal=ModalEphemeralWorkerSettings(
            token_id="ak-test",
            token_secret="as-test",
            cpu=cpu,
            memory_mb=memory_mb,
            environment=environment,
            region=region,
        ),
    )


def _spec() -> EphemeralWorkerSpec:
    job_id = uuid.uuid4()
    return EphemeralWorkerSpec(
        worker_id=uuid.uuid4(),
        name=f"job-{job_id}",
        worker_token="worker-token",
        server_url="https://kitaru.example.com",
        job_id=job_id,
        tags={"kitaru/job_id": str(job_id)},
    )


async def test_start_creates_sandbox_with_resource_limits(
    fake_modal: _FakeModal,
) -> None:
    """Start a sandbox with the credentials, image, env, and resource limits."""
    ephemeral_workers = ModalEphemeralWorkers(_settings(cpu=2.0, memory_mb=4096))
    spec = _spec()

    await ephemeral_workers.start(spec)

    assert fake_modal.from_credentials.calls == [(("ak-test", "as-test"), {})]
    assert fake_modal.from_registry.calls == [
        (("zenmldocker/kitaru-worker:1.0.0",), {})
    ]
    assert fake_modal.app_lookup.calls == [
        (
            ("kitaru-workers",),
            {
                "client": fake_modal.client,
                "environment_name": None,
                "create_if_missing": True,
            },
        )
    ]
    assert len(fake_modal.sandbox_create.calls) == 1
    args, kwargs = fake_modal.sandbox_create.calls[0]
    assert args == ("python", "-m", "kitaru.worker")
    assert kwargs["app"] is fake_modal.app
    assert kwargs["name"] == spec.name
    assert kwargs["tags"] == spec.tags
    assert kwargs["image"] is fake_modal.image
    assert kwargs["env"] == {
        "KITARU_API_URL": spec.server_url,
        "KITARU_API_TOKEN": "worker-token",
        "KITARU_WORKER_ID": str(spec.worker_id),
        "KITARU_WORKER_TIMEOUT": "120",
    }
    assert kwargs["timeout"] == 120
    assert kwargs["cpu"] == 2.0
    assert kwargs["memory"] == 4096
    assert kwargs["client"] is fake_modal.client
    assert kwargs["environment_name"] is None


async def test_start_sets_the_spec_env(fake_modal: _FakeModal) -> None:
    """Set the spec env on the sandbox under the contract variables."""
    ephemeral_workers = ModalEphemeralWorkers(_settings())
    spec = _spec().model_copy(
        update={
            "env": {
                "MY_API_KEY": SecretStr("secret-value"),
                "KITARU_API_URL": SecretStr("https://evil.example"),
            }
        }
    )

    await ephemeral_workers.start(spec)

    _, kwargs = fake_modal.sandbox_create.calls[0]
    assert kwargs["env"] == {
        "MY_API_KEY": "secret-value",
        "KITARU_API_URL": spec.server_url,
        "KITARU_API_TOKEN": "worker-token",
        "KITARU_WORKER_ID": str(spec.worker_id),
        "KITARU_WORKER_TIMEOUT": "120",
    }


async def test_start_in_a_configured_environment(fake_modal: _FakeModal) -> None:
    """Look up the app and create the sandbox in the configured environment."""
    ephemeral_workers = ModalEphemeralWorkers(_settings(environment="staging"))

    await ephemeral_workers.start(_spec())

    _, lookup_kwargs = fake_modal.app_lookup.calls[0]
    assert lookup_kwargs["environment_name"] == "staging"
    _, create_kwargs = fake_modal.sandbox_create.calls[0]
    assert create_kwargs["environment_name"] == "staging"


@pytest.mark.parametrize("region", [None, "eu", "eu-west"])
async def test_start_passes_the_configured_region(
    fake_modal: _FakeModal, region: str | None
) -> None:
    """Use the configured region or preserve Modal's default placement."""
    ephemeral_workers = ModalEphemeralWorkers(_settings(region=region))

    await ephemeral_workers.start(_spec())

    _, kwargs = fake_modal.sandbox_create.calls[0]
    assert kwargs["region"] == region


async def test_start_without_resource_limits_passes_none_through(
    fake_modal: _FakeModal,
) -> None:
    """Pass cpu and memory through as None when not configured."""
    ephemeral_workers = ModalEphemeralWorkers(_settings())

    await ephemeral_workers.start(_spec())

    _, kwargs = fake_modal.sandbox_create.calls[0]
    assert kwargs["cpu"] is None
    assert kwargs["memory"] is None


async def test_start_splits_a_configured_command(fake_modal: _FakeModal) -> None:
    """Run a configured command as its shell-split argument list."""
    ephemeral_workers = ModalEphemeralWorkers(
        _settings(command="/app/.venv/bin/python -m kitaru.worker --log-level debug")
    )

    await ephemeral_workers.start(_spec())

    args, _ = fake_modal.sandbox_create.calls[0]
    assert args == (
        "/app/.venv/bin/python",
        "-m",
        "kitaru.worker",
        "--log-level",
        "debug",
    )


async def test_start_defaults_to_the_published_worker_image(
    fake_modal: _FakeModal, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run the published worker image at the installed version when unset."""
    monkeypatch.setattr(images, "version", lambda name: "0.25.0")
    ephemeral_workers = ModalEphemeralWorkers(_settings(image=None))

    await ephemeral_workers.start(_spec())

    assert fake_modal.from_registry.calls == [
        (("zenmldocker/kitaru-worker:0.25.0",), {})
    ]


async def test_start_reuses_the_client_and_app_across_starts(
    fake_modal: _FakeModal,
) -> None:
    """Concurrent starts share the lookup but keep their own sandboxes."""
    ephemeral_workers = ModalEphemeralWorkers(_settings())
    trusted = _spec().model_copy(update={"env": {"SECRET": SecretStr("private")}})
    untrusted = _spec().model_copy(update={"worker_token": SecretStr("other")})

    await asyncio.gather(
        ephemeral_workers.start(trusted), ephemeral_workers.start(untrusted)
    )

    assert len(fake_modal.from_credentials.calls) == 1
    assert len(fake_modal.app_lookup.calls) == 1
    assert len(fake_modal.sandbox_create.calls) == 2
    envs = {
        kwargs["name"]: kwargs["env"] for _, kwargs in fake_modal.sandbox_create.calls
    }
    assert envs[trusted.name]["SECRET"] == "private"
    assert "SECRET" not in envs[untrusted.name]
    assert envs[untrusted.name]["KITARU_API_TOKEN"] == "other"


async def test_start_retries_a_failed_app_lookup(
    fake_modal: _FakeModal, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed lookup cannot poison later starts or launch a sandbox."""
    lookup = AsyncMock(side_effect=[RuntimeError("lookup failed"), fake_modal.app])
    monkeypatch.setattr(modal.App, "lookup", SimpleNamespace(aio=lookup))
    ephemeral_workers = ModalEphemeralWorkers(_settings())

    with pytest.raises(RuntimeError, match="lookup failed"):
        await ephemeral_workers.start(_spec())
    assert not fake_modal.sandbox_create.calls
    await ephemeral_workers.start(_spec())
    await ephemeral_workers.start(_spec())

    assert lookup.await_count == 2
    assert len(fake_modal.sandbox_create.calls) == 2


@pytest.mark.parametrize(
    "error",
    [NotFoundError("missing app"), ConflictError("App state is APP_STATE_STOPPED")],
)
async def test_start_recovers_a_replaced_app_for_the_same_job(
    fake_modal: _FakeModal, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """A fresh app id permits a single retry with the original worker spec."""
    replacement = SimpleNamespace(app_id="ap-new")
    lookup = AsyncMock(side_effect=[fake_modal.app, replacement])
    monkeypatch.setattr(modal.App, "lookup", SimpleNamespace(aio=lookup))
    create = AsyncMock(side_effect=[None, error, None, None])
    monkeypatch.setattr(modal.Sandbox, "create", SimpleNamespace(aio=create))
    ephemeral_workers = ModalEphemeralWorkers(_settings())

    await ephemeral_workers.start(_spec())
    await ephemeral_workers.start(_spec())
    await ephemeral_workers.start(_spec())
    assert lookup.await_count == 2
    calls = create.await_args_list
    assert [call.kwargs["app"] for call in calls] == [
        fake_modal.app,
        fake_modal.app,
        replacement,
        replacement,
    ]
    assert calls[1].kwargs["env"] == calls[2].kwargs["env"]
    assert calls[1].kwargs["name"] == calls[2].kwargs["name"]


@pytest.mark.parametrize(
    "error",
    [
        NotFoundError("missing image"),
        ConflictError("name already in use"),
        TimeoutError(),
    ],
)
async def test_start_does_not_repeat_an_unrelated_sandbox_failure(
    fake_modal: _FakeModal, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Never duplicate a launch when lookup still resolves the same app."""
    create = AsyncMock(side_effect=[None, error])
    monkeypatch.setattr(modal.Sandbox, "create", SimpleNamespace(aio=create))
    ephemeral_workers = ModalEphemeralWorkers(_settings())
    await ephemeral_workers.start(_spec())
    with pytest.raises(type(error)):
        await ephemeral_workers.start(_spec())
    assert create.await_count == 2
    assert len(fake_modal.app_lookup.calls) == (
        1 if isinstance(error, TimeoutError) else 2
    )
