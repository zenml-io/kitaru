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
"""Contract tests for blob data stores."""

import hashlib
import uuid
from collections.abc import AsyncGenerator, Iterator
from typing import Any
from unittest.mock import patch

import boto3
import pytest
from moto.server import ThreadedMotoServer
from pydantic import SecretStr

from conftest import db_settings, lifespan_client, pg_session, postgres_available
from kitaru.server.adapters.db.blob_data_store import DatabaseBlobDataStore
from kitaru.server.application.interfaces.blob_data_store import BlobDataStore
from kitaru.server.blob_storage_settings import S3BlobStorageSettings
from kitaru.server.domain.blob import BlobContentNotFound
from kitaru_test_support import FakeBlobDataStore


@pytest.fixture(scope="module")
def s3_endpoint() -> Iterator[str]:
    """Run an in-process moto S3 server and yield its endpoint URL."""
    pytest.importorskip("obstore")
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


def _create_s3_client(endpoint: str) -> Any:
    """Create a boto3 S3 client for the moto server.

    Args:
        endpoint: Moto server endpoint URL.

    Returns:
        S3 client.
    """
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


def _create_s3_settings(
    endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> S3BlobStorageSettings:
    """Create a fresh bucket on the moto server.

    Args:
        endpoint: Moto server endpoint URL.
        monkeypatch: Pytest monkeypatch fixture.

    Returns:
        Settings for the new bucket.
    """
    # obstore rejects plain-HTTP endpoints unless this is set.
    monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
    bucket = f"kitaru-{uuid.uuid4().hex}"
    _create_s3_client(endpoint).create_bucket(Bucket=bucket)
    return S3BlobStorageSettings(
        bucket=bucket,
        region="us-east-1",
        endpoint_url=endpoint,
        access_key_id="test",
        secret_access_key=SecretStr("test"),
    )


def _create_s3_store(
    endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[BlobDataStore, str]:
    from kitaru.server.adapters.blobstore.s3 import S3BlobDataStore

    settings = _create_s3_settings(endpoint, monkeypatch)
    return S3BlobDataStore(settings), settings.bucket


@pytest.fixture(params=["fake", "postgres", "s3"])
async def store(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[BlobDataStore, None]:
    """Provide each blob data store implementation."""
    if request.param == "fake":
        yield FakeBlobDataStore()
        return
    if request.param == "s3":
        yield _create_s3_store(request.getfixturevalue("s3_endpoint"), monkeypatch)[0]
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session() as session:
        yield DatabaseBlobDataStore(session)


async def test_put_and_get(store: BlobDataStore) -> None:
    """Store content and load it back by hash."""
    await store.put("a" * 64, b"content")
    assert await store.get("a" * 64) == b"content"


async def test_put_is_idempotent(store: BlobDataStore) -> None:
    """Keep the first write on a repeat put of the same hash."""
    await store.put("a" * 64, b"first")
    await store.put("a" * 64, b"first")
    assert await store.get("a" * 64) == b"first"


async def test_get_not_found(store: BlobDataStore) -> None:
    """Raise for a hash with no stored content."""
    with pytest.raises(
        BlobContentNotFound, match=f"Blob content for sha256 {'a' * 64} was not found"
    ):
        await store.get("a" * 64)


async def test_delete(store: BlobDataStore) -> None:
    """Delete stored content."""
    await store.put("a" * 64, b"content")
    await store.delete("a" * 64)
    with pytest.raises(BlobContentNotFound):
        await store.get("a" * 64)


async def test_delete_missing_is_idempotent(store: BlobDataStore) -> None:
    """Delete a hash with no stored content without raising."""
    await store.delete("a" * 64)


async def test_put_many_and_get_many(store: BlobDataStore) -> None:
    """Store multiple contents and load them back by hash in one call."""
    await store.put_many({"a" * 64: b"first", "b" * 64: b"second"})
    assert await store.get_many(["a" * 64, "b" * 64]) == {
        "a" * 64: b"first",
        "b" * 64: b"second",
    }


async def test_put_many_is_idempotent_on_repeat_hashes(store: BlobDataStore) -> None:
    """Keep the first write on a repeat put_many of the same hashes."""
    await store.put_many({"a" * 64: b"first"})
    await store.put_many({"a" * 64: b"first"})
    assert await store.get_many(["a" * 64]) == {"a" * 64: b"first"}


async def test_put_many_empty_is_a_no_op(store: BlobDataStore) -> None:
    """Accept an empty put_many without raising."""
    await store.put_many({})


async def test_get_many_missing_hash_raises(store: BlobDataStore) -> None:
    """Raise for a hash with no stored content among the requested hashes."""
    await store.put_many({"a" * 64: b"content"})
    with pytest.raises(
        BlobContentNotFound, match=f"Blob content for sha256 {'b' * 64} was not found"
    ):
        await store.get_many(["a" * 64, "b" * 64])


async def test_get_many_empty_is_a_no_op(store: BlobDataStore) -> None:
    """Return an empty mapping for an empty get_many."""
    assert await store.get_many([]) == {}


async def test_s3_stores_objects_under_prefix(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Store S3 content under the default key prefix."""
    store, bucket = _create_s3_store(s3_endpoint, monkeypatch)
    await store.put("a" * 64, b"content")
    listed = _create_s3_client(s3_endpoint).list_objects_v2(Bucket=bucket)
    assert [obj["Key"] for obj in listed["Contents"]] == [f"blobs/{'a' * 64}"]


async def test_s3_get_many_fetches_distinct_hashes_once(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fetch each object once and reuse the bytes across single and batch reads."""
    import obstore

    store, _ = _create_s3_store(s3_endpoint, monkeypatch)
    first = hashlib.sha256(b"first").hexdigest()
    second = hashlib.sha256(b"second").hexdigest()
    await store.put_many({first: b"first", second: b"second"})
    with patch.object(obstore, "get_async", wraps=obstore.get_async) as get:
        result = await store.get_many([second, first, second, first])
        assert list(result.items()) == [(second, b"second"), (first, b"first")]
        assert get.call_count == 2
        assert await store.get(first) == b"first"
        assert await store.get_many([second, first]) == result
        assert get.call_count == 2
    other, _ = _create_s3_store(s3_endpoint, monkeypatch)
    with pytest.raises(BlobContentNotFound):
        await other.get(first)


@pytest.mark.parametrize(("byte_limit", "entry_limit"), [(3, 10), (10, 2)])
async def test_s3_cache_evicts_least_recently_used_content(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch, byte_limit: int, entry_limit: int
) -> None:
    """Enforce both bounds, including empty blobs, and bypass oversized blobs."""
    from kitaru.server.adapters.blobstore import s3

    store, _ = _create_s3_store(s3_endpoint, monkeypatch)
    monkeypatch.setattr(s3, "_CACHE_MAX_BYTES", byte_limit)
    monkeypatch.setattr(s3, "_CACHE_MAX_ENTRIES", entry_limit)
    monkeypatch.setattr(s3, "_CACHE_MAX_BLOB_BYTES", 2)
    content = {
        hashlib.sha256(data).hexdigest(): data for data in (b"", b"aa", b"bb", b"big")
    }
    empty, older, newer, large = content
    await store.put_many(content)
    with patch.object(s3.obstore, "get_async", wraps=s3.obstore.get_async) as get:
        for key in (empty, older, empty, newer, large, large, empty, newer, older):
            assert await store.get(key) == content[key]
        assert [call.args[1] for call in get.call_args_list] == [
            f"blobs/{key}" for key in (empty, older, newer, large, large, older)
        ]


async def test_s3_cache_only_keeps_matching_content_until_delete(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing or mismatched object must not poison later reads."""
    store, bucket = _create_s3_store(s3_endpoint, monkeypatch)
    key = hashlib.sha256(b"correct").hexdigest()
    with pytest.raises(BlobContentNotFound):
        await store.get(key)
    await store.put(key, b"wrong")
    await store.get(key)
    _create_s3_client(s3_endpoint).put_object(
        Bucket=bucket, Key=f"blobs/{key}", Body=b"correct"
    )
    assert await store.get(key) == b"correct"
    await store.delete(key)
    with pytest.raises(BlobContentNotFound):
        await store.get(key)


async def test_s3_failed_delete_invalidates_cached_content(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lost delete response does not imply the object still exists."""
    import obstore

    store, _ = _create_s3_store(s3_endpoint, monkeypatch)
    key = hashlib.sha256(b"content").hexdigest()
    await store.put(key, b"content")
    assert await store.get(key) == b"content"
    delete = obstore.delete_async

    async def lose_response(bucket: Any, path: str) -> None:
        await delete(bucket, path)
        raise TimeoutError

    with (
        patch.object(obstore, "delete_async", lose_response),
        pytest.raises(TimeoutError),
    ):
        await store.delete(key)
    with pytest.raises(BlobContentNotFound):
        await store.get(key)


async def test_s3_in_flight_read_cannot_repopulate_a_deleted_key(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finish a read after deletion without making the object available again."""
    import obstore

    store, _ = _create_s3_store(s3_endpoint, monkeypatch)
    key = hashlib.sha256(b"content").hexdigest()
    await store.put(key, b"content")
    get = obstore.get_async

    async def get_then_delete(bucket: Any, path: str) -> Any:
        result = await get(bucket, path)
        await store.delete(key)
        return result

    with patch.object(obstore, "get_async", get_then_delete):
        assert await store.get(key) == b"content"
    with pytest.raises(BlobContentNotFound):
        await store.get(key)


async def test_s3_cache_requires_a_live_registry_row_across_requests(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reuse S3 content across requests only while the registry row exists."""
    import obstore

    settings = _create_s3_settings(s3_endpoint, monkeypatch)
    api_settings = db_settings(BLOB_STORAGE={"backend": "s3", "s3": settings})
    async with lifespan_client(api_settings) as client:
        files = {"file": ("file.txt", b"content", "text/plain")}
        with patch.object(obstore, "put_async", wraps=obstore.put_async) as put:
            created = await client.post("/api/v1/blobs", files=files)
            duplicate = await client.post("/api/v1/blobs", files=files)
            assert created.status_code == 201 and duplicate.status_code == 200
            assert created.json() == duplicate.json()
            assert put.call_count == 1
        url = f"/api/v1/blobs/{created.json()['id']}"
        with patch.object(obstore, "get_async", wraps=obstore.get_async) as get:
            assert (await client.get(f"{url}/content")).content == b"content"
            assert (await client.get(f"{url}/content")).content == b"content"
            assert get.call_count == 1
        assert (await client.delete(url)).status_code == 204
        assert (await client.get(f"{url}/content")).status_code == 404
