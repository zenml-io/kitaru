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
"""Tests for blob use cases."""

import hashlib
import threading
import uuid
from collections.abc import AsyncIterator
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from kitaru.server.application.interfaces.blob_data_store import BlobDataStores
from kitaru.server.application.models.auth import (
    AuthContext,
    GrantKind,
    TaskPrincipal,
)
from kitaru.server.application.services.blob_service import BlobService
from kitaru.server.domain.account import Account
from kitaru.server.domain.blob import (
    BlobAccessDenied,
    BlobInUse,
    BlobNotFound,
    BlobStorageBackend,
    BlobTooLarge,
)
from kitaru_test_support import (
    FakeBlobDataStore,
    FakeBlobRepository,
    create_blob,
)

ACTOR = AuthContext(account=Account(id=uuid.uuid4(), name="ann"))


async def _chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


@pytest.fixture
def repository() -> FakeBlobRepository:
    """Provide a fake blob repository."""
    return FakeBlobRepository()


@pytest.fixture
def data_store() -> FakeBlobDataStore:
    """Provide a fake blob data store."""
    return FakeBlobDataStore()


@pytest.fixture
def service(
    repository: FakeBlobRepository, data_store: FakeBlobDataStore
) -> BlobService:
    """Provide a blob service backed by the fake repository, capped at 16 bytes."""
    return BlobService(
        repository=repository,
        data_stores=BlobDataStores(
            {BlobStorageBackend.DATABASE: data_store}, BlobStorageBackend.DATABASE
        ),
        max_size_bytes=16,
    )


async def test_upload_blob(service: BlobService) -> None:
    """Upload new content and mark it as created."""
    blob, created = await service.upload_blob(
        _chunks(b"hello "), media_type="text/plain", actor=ACTOR
    )
    assert created is True
    assert blob.owner_id == ACTOR.account.id
    assert blob.media_type == "text/plain"
    assert blob.size == len(b"hello ")
    assert blob.sha256 == hashlib.sha256(b"hello ").hexdigest()
    assert blob.stored_in == BlobStorageBackend.DATABASE
    assert blob.created is not None


async def test_upload_blob_default_media_type(service: BlobService) -> None:
    """Default the media type when the caller omits it."""
    blob, _ = await service.upload_blob(
        _chunks(b"x"), media_type="application/octet-stream", actor=ACTOR
    )
    assert blob.media_type == "application/octet-stream"


async def test_upload_blob_dedup(
    service: BlobService, data_store: FakeBlobDataStore
) -> None:
    """Return the stored blob without writing the same bytes again."""
    first, created_first = await service.upload_blob(
        _chunks(b"same"), media_type="text/plain", actor=ACTOR
    )
    assert created_first is True
    with patch.object(data_store, "put", wraps=data_store.put) as put:
        second, created_second = await service.upload_blob(
            _chunks(b"same"), media_type="text/plain", actor=ACTOR
        )
        put.assert_not_awaited()
    assert created_second is False
    assert second.id == first.id
    assert second.sha256 == first.sha256


async def test_upload_reuses_content_only_on_the_write_backend(
    service: BlobService, repository: FakeBlobRepository
) -> None:
    """Write to a new backend once, sharing bytes across distinct media types."""
    first, _ = await service.upload_blob(_chunks(b"42"), "text/plain", ACTOR)
    s3 = FakeBlobDataStore()
    uploader = BlobService(
        repository,
        BlobDataStores({BlobStorageBackend.S3: s3}, BlobStorageBackend.S3),
        16,
    )
    with patch.object(s3, "put", wraps=s3.put) as put:
        same, created = await uploader.upload_blob(_chunks(b"42"), "text/plain", ACTOR)
        assert not created and same.id == first.id
        put.assert_not_awaited()
        second, created = await uploader.upload_blob(
            _chunks(b"42"), "application/json", ACTOR
        )
        assert created and second.stored_in == BlobStorageBackend.S3
        assert await s3.get(first.sha256) == b"42"
        third, created = await uploader.upload_blob(
            _chunks(b"42"), "application/octet-stream", ACTOR
        )
        assert created and third.id != second.id
        assert third.media_type == "application/octet-stream"
        put.assert_awaited_once_with(first.sha256, b"42")


async def test_upload_blob_streams_in_chunks(
    service: BlobService, data_store: FakeBlobDataStore
) -> None:
    """Assemble content spread across multiple chunks."""
    blob, _ = await service.upload_blob(
        _chunks(b"ab", b"cd", b"ef"), media_type="text/plain", actor=ACTOR
    )
    assert await data_store.get(blob.sha256) == b"abcdef"
    assert blob.sha256 == hashlib.sha256(b"abcdef").hexdigest()


async def test_large_upload_hashes_off_the_event_loop(
    repository: FakeBlobRepository,
    data_store: FakeBlobDataStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = b"a" * 100 + b"b" * (2 * 1024 * 1024)
    service = BlobService(
        repository,
        BlobDataStores(
            {BlobStorageBackend.DATABASE: data_store}, BlobStorageBackend.DATABASE
        ),
        len(data),
    )
    loop_thread = threading.get_ident()
    threads: list[int] = []

    def sha256(content: bytes = b"") -> object:
        threads.append(threading.get_ident())
        return hashlib.sha256(content)

    monkeypatch.setattr(
        "kitaru.server.application.services.blob_service.hashlib",
        SimpleNamespace(sha256=sha256),
    )
    blob, _ = await service.upload_blob(
        _chunks(data[:100], data[100:]), "application/octet-stream", ACTOR
    )
    assert threads and loop_thread not in threads
    assert blob.sha256 == hashlib.sha256(data).hexdigest()
    assert await data_store.get(blob.sha256) == data


async def test_upload_blob_too_large(service: BlobService) -> None:
    """Reject an upload exceeding the size cap."""
    with pytest.raises(BlobTooLarge, match="Blob exceeds 16 bytes"):
        await service.upload_blob(
            _chunks(b"x" * 17), media_type="text/plain", actor=ACTOR
        )


async def test_upload_blob_too_large_across_chunks(service: BlobService) -> None:
    """Reject an upload whose cumulative chunks exceed the size cap."""
    with pytest.raises(BlobTooLarge):
        await service.upload_blob(
            _chunks(b"x" * 10, b"y" * 10), media_type="text/plain", actor=ACTOR
        )


async def test_get_blob(service: BlobService) -> None:
    """Get a blob's metadata by id."""
    created, _ = await service.upload_blob(
        _chunks(b"content"), media_type="text/plain", actor=ACTOR
    )
    loaded = await service.get_blob(created.id, actor=ACTOR)
    assert loaded == created


async def test_get_blob_not_found(service: BlobService) -> None:
    """Raise for an unknown blob id."""
    missing_id = uuid.uuid4()
    with pytest.raises(BlobNotFound, match=f"Blob {missing_id} was not found"):
        await service.get_blob(missing_id, actor=ACTOR)


async def test_download_blob(service: BlobService) -> None:
    """Get a blob's content by id."""
    created, _ = await service.upload_blob(
        _chunks(b"content"), media_type="text/plain", actor=ACTOR
    )
    downloaded, data = await service.download_blob(created.id, actor=ACTOR)
    assert downloaded.id == created.id
    assert data == b"content"


async def test_download_blob_not_found(service: BlobService) -> None:
    """Raise for an unknown blob id."""
    missing_id = uuid.uuid4()
    with pytest.raises(BlobNotFound, match=f"Blob {missing_id} was not found"):
        await service.download_blob(missing_id, actor=ACTOR)


async def test_delete_blob(service: BlobService) -> None:
    """Delete a stored blob."""
    created, _ = await service.upload_blob(
        _chunks(b"content"), media_type="text/plain", actor=ACTOR
    )
    await service.delete_blob(created.id, actor=ACTOR)
    with pytest.raises(BlobNotFound):
        await service.get_blob(created.id, actor=ACTOR)


async def test_delete_blob_not_found(service: BlobService) -> None:
    """Raise for an unknown blob id."""
    with pytest.raises(BlobNotFound):
        await service.delete_blob(uuid.uuid4(), actor=ACTOR)


async def test_delete_blob_in_use(
    service: BlobService, repository: FakeBlobRepository
) -> None:
    """Raise when a blob is referenced by a plugin version."""
    blob = await create_blob(repository, ACTOR.account.id)
    repository.mark_referenced(blob.id)
    with pytest.raises(BlobInUse, match=f"Blob {blob.id} is in use"):
        await service.delete_blob(blob.id, actor=ACTOR)


def _task_actor(granted_blob_id: uuid.UUID | None = None) -> AuthContext:
    """Build an auth context for a task principal holding the given blob grant."""
    grants: dict[GrantKind, frozenset[uuid.UUID]] = {}
    if granted_blob_id is not None:
        grants[GrantKind.BLOB] = frozenset({granted_blob_id})
    return AuthContext(
        account=ACTOR.account,
        principal=TaskPrincipal(
            task_id=uuid.uuid4(),
            attempt=1,
            worker_id=uuid.uuid4(),
            job_id=uuid.uuid4(),
            grants=grants,
        ),
    )


async def test_get_blob_denies_a_task_principal_without_a_grant(
    service: BlobService, repository: FakeBlobRepository
) -> None:
    """Raise when a task principal reads metadata of a blob it was not granted."""
    blob = await create_blob(repository, ACTOR.account.id)
    with pytest.raises(BlobAccessDenied, match=f"Blob {blob.id} is not accessible"):
        await service.get_blob(blob.id, actor=_task_actor())


async def test_download_blob_denies_a_task_principal_without_a_grant(
    service: BlobService, repository: FakeBlobRepository
) -> None:
    """Raise when a task principal downloads a blob it was not granted."""
    blob = await create_blob(repository, ACTOR.account.id)
    with pytest.raises(BlobAccessDenied):
        await service.download_blob(blob.id, actor=_task_actor())


async def test_download_blob_allows_a_task_principal_holding_the_grant(
    service: BlobService,
    repository: FakeBlobRepository,
    data_store: FakeBlobDataStore,
) -> None:
    """Download a blob the task principal's spec granted it."""
    blob = await create_blob(repository, ACTOR.account.id, data_store=data_store)
    stored, _ = await service.download_blob(blob.id, actor=_task_actor(blob.id))
    assert stored.id == blob.id
