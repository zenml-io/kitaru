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
"""Ephemeral workers backed by Modal sandboxes."""

import asyncio
import shlex

import modal
from modal.exception import ConflictError, NotFoundError

from kitaru.server.application.models.worker import EphemeralWorkerSpec
from kitaru.server.ephemeral_worker_settings import EphemeralWorkerSettings


class ModalEphemeralWorkers:
    """Ephemeral workers starting one Modal sandbox per worker."""

    def __init__(self, settings: EphemeralWorkerSettings) -> None:
        """Initialize the backend.

        Args:
            settings: Ephemeral worker settings.
        """
        assert settings.modal is not None
        self._modal_settings = settings.modal
        self._image = settings.get_image()
        self._command = shlex.split(settings.command)
        self._timeout_seconds = settings.timeout_seconds
        self._client: modal.Client | None = None
        self._app: modal.App | None = None
        self._lookup_lock = asyncio.Lock()

    async def _get_client_and_app(self) -> tuple[modal.Client, modal.App]:
        """Open the client and resolve the app once per backend.

        Returns:
            Authenticated client and its app.
        """
        async with self._lookup_lock:
            if self._client is None:
                self._client = await modal.Client.from_credentials.aio(
                    self._modal_settings.token_id,
                    self._modal_settings.token_secret.get_secret_value(),
                )
            if self._app is None:
                self._app = await modal.App.lookup.aio(
                    self._modal_settings.app_name,
                    client=self._client,
                    environment_name=self._modal_settings.environment,
                    create_if_missing=True,
                )
            return self._client, self._app

    async def start(self, spec: EphemeralWorkerSpec) -> None:
        """Start a worker for a job.

        Args:
            spec: Ephemeral worker spec.
        """
        client, app = await self._get_client_and_app()
        try:
            await self._create_sandbox(spec, client, app)
        except (NotFoundError, ConflictError):
            # Only retry a confirmed app replacement. An unrelated missing
            # resource must not cause another attempt to start the same job.
            if self._app is app:
                self._app = None
            client, replacement = await self._get_client_and_app()
            if replacement.app_id == app.app_id:
                raise
            await self._create_sandbox(spec, client, replacement)

    async def _create_sandbox(
        self, spec: EphemeralWorkerSpec, client: modal.Client, app: modal.App
    ) -> None:
        """Launch one sandbox with this worker's credentials and resource limits."""
        await modal.Sandbox.create.aio(
            *self._command,
            app=app,
            name=spec.name,
            tags=spec.tags,
            image=modal.Image.from_registry(self._image),
            # The contract variables go last so a configured value cannot
            # override them.
            env={
                **{key: value.get_secret_value() for key, value in spec.env.items()},
                "KITARU_API_URL": spec.server_url,
                "KITARU_API_TOKEN": spec.worker_token.get_secret_value(),
                "KITARU_WORKER_ID": str(spec.worker_id),
                "KITARU_WORKER_TIMEOUT": str(self._timeout_seconds),
            },
            timeout=self._timeout_seconds,
            cpu=self._modal_settings.cpu,
            memory=self._modal_settings.memory_mb,
            region=self._modal_settings.region,
            client=client,
            environment_name=self._modal_settings.environment,
        )
