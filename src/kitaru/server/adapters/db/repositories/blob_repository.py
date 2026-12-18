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
"""SQL blob repository."""

import uuid
from collections.abc import Sequence

from sqlalchemy import select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError

from kitaru.server.adapters.db.errors import violated_constraint
from kitaru.server.adapters.db.orm.blob import (
    BLOB_SHA256_MEDIA_TYPE_UNIQUE_CONSTRAINT,
    BlobORM,
)
from kitaru.server.adapters.db.orm.imports import IMPORT_PAYLOAD_BLOB_ID_FOREIGN_KEY
from kitaru.server.adapters.db.orm.plugin import PLUGIN_VERSION_BLOB_ID_FOREIGN_KEY
from kitaru.server.adapters.db.orm.session import (
    SESSION_INPUTS_BLOB_ID_FOREIGN_KEY,
    SESSION_OUTPUTS_BLOB_ID_FOREIGN_KEY,
)
from kitaru.server.adapters.db.orm.session_node import (
    SESSION_NODE_ATTRIBUTES_BLOB_ID_FOREIGN_KEY,
    SESSION_NODE_INPUTS_BLOB_ID_FOREIGN_KEY,
    SESSION_NODE_OUTPUTS_BLOB_ID_FOREIGN_KEY,
)
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.blob import Blob, BlobInUse, BlobNotFound

_CREATE_MANY_CHUNK_SIZE = 2_000
_LOOKUP_CHUNK_SIZE = 10_000


class SQLBlobRepository(BaseSQLRepository[BlobORM]):
    """Blob repository backed by the application database."""

    orm_class = BlobORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return BlobNotFound(entity_id)

    async def create(self, blob: Blob) -> tuple[Blob, bool]:
        """Persist a new blob, deduping a concurrent identical upload.

        Args:
            blob: Blob to store.

        Returns:
            Stored blob and whether this call created it.
        """
        row = BlobORM.from_domain(blob)
        try:
            async with self._session.begin_nested():
                self._session.add(row)
                await self._session.flush()
        except IntegrityError as exc:
            if violated_constraint(exc) == BLOB_SHA256_MEDIA_TYPE_UNIQUE_CONSTRAINT:
                return await self._get_by_sha256_and_media_type(
                    blob.sha256, blob.media_type
                ), False
            raise
        return row.to_domain(), True

    async def create_many(self, blobs: Sequence[Blob]) -> dict[tuple[str, str], Blob]:
        """Persist many new blobs, deduping concurrent identical uploads.

        A blob whose (sha256, media_type) is already stored, including by a
        concurrent writer that committed first, is not stored again.

        Args:
            blobs: Blobs to store, at most one per (sha256, media_type).

        Returns:
            Stored blobs keyed by (sha256, media_type), the already-stored
            row in place of each blob that was not stored again.
        """
        if not blobs:
            return {}
        # Insert in key order, since two multi-row inserts taking the same
        # unique keys in different orders can deadlock.
        ordered = sorted(blobs, key=lambda blob: (blob.sha256, blob.media_type))
        statement = (
            insert(BlobORM)
            .on_conflict_do_nothing(constraint=BLOB_SHA256_MEDIA_TYPE_UNIQUE_CONSTRAINT)
            .returning(BlobORM)
        )
        # ON CONFLICT covers only the content key, so a savepoint keeps the
        # surrounding transaction usable when another constraint, such as the
        # owner foreign key, rejects the batch. Passing the rows as parameters
        # rather than through values() lets SQLAlchemy reuse one cached
        # single-row compile and send the rows as one multi-row insert.
        stored: dict[tuple[str, str], Blob] = {}
        async with self._session.begin_nested():
            for start in range(0, len(ordered), _CREATE_MANY_CHUNK_SIZE):
                chunk = ordered[start : start + _CREATE_MANY_CHUNK_SIZE]
                rows = (
                    await self._session.scalars(
                        statement, [BlobORM.column_values(blob) for blob in chunk]
                    )
                ).all()
                stored.update(
                    {(row.sha256, row.media_type): row.to_domain() for row in rows}
                )
        conflicted = [
            (blob.sha256, blob.media_type)
            for blob in ordered
            if (blob.sha256, blob.media_type) not in stored
        ]
        if conflicted:
            # Each statement reads a fresh READ COMMITTED snapshot, so this
            # read sees a row a concurrent writer committed while the insert
            # waited on it.
            existing = await self._get_many_by_sha256_and_media_type(conflicted)
            stored.update({key: existing[key] for key in conflicted})
        return stored

    async def _get_by_sha256_and_media_type(self, sha256: str, media_type: str) -> Blob:
        """Load a blob by sha256 and media type.

        Args:
            sha256: Content hash.
            media_type: Content media type.

        Returns:
            Stored blob.
        """
        statement = select(BlobORM).where(
            BlobORM.sha256 == sha256, BlobORM.media_type == media_type
        )
        row = (await self._session.execute(statement)).scalar_one()
        return row.to_domain()

    async def _get_many_by_sha256_and_media_type(
        self, keys: Sequence[tuple[str, str]]
    ) -> dict[tuple[str, str], Blob]:
        """Bulk-load blobs by (sha256, media_type), keyed by it.

        Args:
            keys: (sha256, media_type) pairs to look up.

        Returns:
            Stored blobs keyed by (sha256, media_type), keys with no matching
            row omitted.
        """
        stored: dict[tuple[str, str], Blob] = {}
        for start in range(0, len(keys), _LOOKUP_CHUNK_SIZE):
            chunk = keys[start : start + _LOOKUP_CHUNK_SIZE]
            statement = select(BlobORM).where(
                tuple_(BlobORM.sha256, BlobORM.media_type).in_(chunk)
            )
            rows = (await self._session.scalars(statement)).all()
            stored.update(
                {(row.sha256, row.media_type): row.to_domain() for row in rows}
            )
        return stored

    async def get(self, blob_id: uuid.UUID) -> Blob:
        """Load a blob by id.

        Args:
            blob_id: Id of the blob.

        Raises:
            BlobNotFound: No blob has this id.

        Returns:
            Stored blob.
        """
        row = await self._get_row(blob_id)
        return row.to_domain()

    async def get_many(self, blob_ids: Sequence[uuid.UUID]) -> dict[uuid.UUID, Blob]:
        """Bulk-load blobs by id, keyed by id, missing ids omitted.

        Args:
            blob_ids: Ids of the blobs to load.

        Returns:
            Stored blobs keyed by id.
        """
        rows = await self._load_by_ids(list(blob_ids))
        return {blob_id: row.to_domain() for blob_id, row in rows.items()}

    async def get_many_by_sha256s(
        self, sha256s: Sequence[str]
    ) -> dict[tuple[str, str], Blob]:
        """Bulk-load blobs by content hash, keyed by (sha256, media_type).

        Args:
            sha256s: Content hashes to look up.

        Returns:
            Stored blobs keyed by (sha256, media_type), hashes with no
            matching row omitted.
        """
        if not sha256s:
            return {}
        stored: dict[tuple[str, str], Blob] = {}
        unique_sha256s = list(dict.fromkeys(sha256s))
        for start in range(0, len(unique_sha256s), _LOOKUP_CHUNK_SIZE):
            chunk = unique_sha256s[start : start + _LOOKUP_CHUNK_SIZE]
            statement = select(BlobORM).where(BlobORM.sha256.in_(chunk))
            rows = (await self._session.scalars(statement)).all()
            stored.update(
                {(row.sha256, row.media_type): row.to_domain() for row in rows}
            )
        return stored

    async def delete(self, blob_id: uuid.UUID) -> None:
        """Delete a blob by id.

        Args:
            blob_id: Id of the blob.

        Raises:
            BlobNotFound: No blob has this id.
            BlobInUse: The blob is referenced by a plugin version, an
                import, a session, or a session node.
        """
        await self._delete_row(
            blob_id,
            {
                PLUGIN_VERSION_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                IMPORT_PAYLOAD_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                SESSION_INPUTS_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                SESSION_OUTPUTS_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                SESSION_NODE_INPUTS_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                SESSION_NODE_OUTPUTS_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
                SESSION_NODE_ATTRIBUTES_BLOB_ID_FOREIGN_KEY: lambda: BlobInUse(blob_id),
            },
        )
