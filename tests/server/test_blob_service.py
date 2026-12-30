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
import uuid
from collections.abc import AsyncIterator, Sequence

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
    Blob,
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


async def test_upload_blob_dedup(service: BlobService) -> None:
    """Return the stored blob unmarked as created on a dedup hit."""
    first, created_first = await service.upload_blob(
        _chunks(b"same"), media_type="text/plain", actor=ACTOR
    )
    assert created_first is True
    second, created_second = await service.upload_blob(
        _chunks(b"same"), media_type="text/plain", actor=ACTOR
    )
    assert created_second is False
    assert second.id == first.id
    assert second.sha256 == first.sha256


async def test_upload_blob_dedup_skips_data_store_put(
    service: BlobService, data_store: FakeBlobDataStore
) -> None:
    """Skip writing bytes to the data store when (sha256, media_type) already exists."""
    put_calls: list[str] = []
    original_put = data_store.put

    async def recording_put(sha256: str, data: bytes) -> None:
        put_calls.append(sha256)
        await original_put(sha256, data)

    data_store.put = recording_put  # type: ignore[method-assign]

    first, created_first = await service.upload_blob(
        _chunks(b"same-bytes"), media_type="text/plain", actor=ACTOR
    )
    second, created_second = await service.upload_blob(
        _chunks(b"same-bytes"), media_type="text/plain", actor=ACTOR
    )
    third, created_third = await service.upload_blob(
        _chunks(b"same-bytes"), media_type="application/json", actor=ACTOR
    )

    assert created_first is True
    assert created_second is False
    assert second.id == first.id
    assert created_third is True
    assert third.id != first.id
    assert put_calls == [first.sha256, third.sha256]


async def test_upload_blob_repairs_missing_database_content(
    service: BlobService, data_store: FakeBlobDataStore
) -> None:
    """Re-uploading an existing database blob repairs missing backing content."""
    first, created_first = await service.upload_blob(
        _chunks(b"repair-me"), media_type="text/plain", actor=ACTOR
    )
    assert created_first is True
    await data_store.delete(first.sha256)
    assert await data_store.exists(first.sha256) is False

    repaired, created_second = await service.upload_blob(
        _chunks(b"repair-me"), media_type="text/plain", actor=ACTOR
    )
    assert created_second is False
    assert repaired.id == first.id
    _, downloaded = await service.download_blob(repaired.id, actor=ACTOR)
    assert downloaded == b"repair-me"


async def test_upload_blob_s3_dedup_and_off_db_upload_ordering(
    repository: FakeBlobRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S3 uploads check/put S3 before touching the DB and skip put on S3 hits."""
    db_store = FakeBlobDataStore()
    s3_store = FakeBlobDataStore()
    s3_service = BlobService(
        repository=repository,
        data_stores=BlobDataStores(
            {
                BlobStorageBackend.DATABASE: db_store,
                BlobStorageBackend.S3: s3_store,
            },
            BlobStorageBackend.S3,
        ),
        max_size_bytes=64,
    )

    events: list[str] = []
    original_s3_exists = s3_store.exists
    original_s3_put = s3_store.put
    original_repo_get_many = repository.get_many_by_sha256s
    original_repo_create = repository.create

    async def recording_s3_exists(sha256: str) -> bool:
        events.append("s3.exists")
        return await original_s3_exists(sha256)

    async def recording_s3_put(sha256: str, data: bytes) -> None:
        events.append("s3.put")
        await original_s3_put(sha256, data)

    async def recording_repo_get_many(
        sha256s: Sequence[str],
    ) -> dict[tuple[str, str], Blob]:
        events.append("repo.get_many_by_sha256s")
        return await original_repo_get_many(sha256s)

    async def recording_repo_create(blob: Blob) -> tuple[Blob, bool]:
        events.append("repo.create")
        return await original_repo_create(blob)

    monkeypatch.setattr(s3_store, "exists", recording_s3_exists)
    monkeypatch.setattr(s3_store, "put", recording_s3_put)
    monkeypatch.setattr(repository, "get_many_by_sha256s", recording_repo_get_many)
    monkeypatch.setattr(repository, "create", recording_repo_create)

    # S3 miss: exists -> put -> repo.create (no DB query before S3 upload).
    first, created_first = await s3_service.upload_blob(
        _chunks(b"s3-payload"), media_type="text/plain", actor=ACTOR
    )
    assert created_first is True
    assert first.stored_in is BlobStorageBackend.S3
    assert events == ["s3.exists", "s3.put", "repo.create"]

    # S3 hit: exists -> repo.create (skips S3 put completely).
    events.clear()
    second, created_second = await s3_service.upload_blob(
        _chunks(b"s3-payload"), media_type="text/plain", actor=ACTOR
    )
    assert created_second is False
    assert second.id == first.id
    assert events == ["s3.exists", "repo.create"]

    # Missing S3 object repair on re-upload.
    await s3_store.delete(first.sha256)
    events.clear()
    repaired, created_repaired = await s3_service.upload_blob(
        _chunks(b"s3-payload"), media_type="text/plain", actor=ACTOR
    )
    assert created_repaired is False
    assert repaired.id == first.id
    assert events == ["s3.exists", "s3.put", "repo.create"]
    _, downloaded = await s3_service.download_blob(repaired.id, actor=ACTOR)
    assert downloaded == b"s3-payload"

    # Existing row pointing to DATABASE with missing DB bytes is also repaired.
    legacy_blob = await create_blob(
        repository,
        ACTOR.account.id,
        content=b"legacy-db-bytes",
        media_type="text/plain",
        data_store=None,
    )
    assert await db_store.exists(legacy_blob.sha256) is False
    repaired_legacy, created_legacy = await s3_service.upload_blob(
        _chunks(b"legacy-db-bytes"), media_type="text/plain", actor=ACTOR
    )
    assert created_legacy is False
    assert repaired_legacy.id == legacy_blob.id
    assert repaired_legacy.stored_in is BlobStorageBackend.DATABASE
    _, legacy_downloaded = await s3_service.download_blob(
        repaired_legacy.id, actor=ACTOR
    )
    assert legacy_downloaded == b"legacy-db-bytes"


async def test_upload_blob_streams_in_chunks(
    service: BlobService, data_store: FakeBlobDataStore
) -> None:
    """Assemble content spread across multiple chunks."""
    blob, _ = await service.upload_blob(
        _chunks(b"ab", b"cd", b"ef"), media_type="text/plain", actor=ACTOR
    )
    assert await data_store.get(blob.sha256) == b"abcdef"
    assert blob.sha256 == hashlib.sha256(b"abcdef").hexdigest()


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
