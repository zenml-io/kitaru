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
"""Alembic wrapper configured for the Kitaru PostgreSQL database."""

import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import sqlalchemy
from alembic.config import Config
from alembic.runtime.environment import EnvironmentContext, NameFilterType
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql.schema import MetaData, SchemaItem

# Register all ORM tables on Base.metadata for autogenerate.
import kitaru.server.adapters.db.orm  # noqa: F401
from kitaru.server.adapters.db.orm.base import Base

logger = logging.getLogger(__name__)

# Fixed int64 key for PostgreSQL pg_advisory_lock serializing concurrent startups.
_MIGRATION_ADVISORY_LOCK_KEY = 0x6B69746172750001

exclude_tables: list[str] = []

_RevIdType = str | Sequence[str]


def include_object(
    schema: SchemaItem,
    name: str | None,
    type_: NameFilterType,
    *args: Any,
    **kwargs: Any,
) -> bool:
    """Decide whether schema autogenerate should consider a database object.

    Tables listed in ``exclude_tables`` are omitted from autogenerate output.

    Args:
        schema: Candidate schema object.
        name: Object name when applicable.
        type_: Object kind label (for example ``table``).
        *args: Additional positional arguments from Alembic.
        **kwargs: Additional keyword arguments from Alembic.

    Returns:
        ``False`` when the object is excluded, otherwise ``True``.
    """
    return not (type_ == "table" and name in exclude_tables)


class Alembic:
    """Run Alembic migrations against the service async database engine.

    Callers use this wrapper for startup migration, CLI upgrades, and revision
    inspection. The default metadata is the declarative base's registered
    table set.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        metadata: MetaData = Base.metadata,
        context: EnvironmentContext | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Alembic wrapper.

        Args:
            engine: The SQLAlchemy engine to use.
            metadata: The SQLAlchemy metadata to use.
            context: The Alembic environment context to use. If not set, a new
                context is created pointing to the Kitaru migrations
                directory.
            **kwargs: Additional keyword arguments to pass to the Alembic
                environment context.
        """
        self.engine = engine
        self.metadata = metadata
        self.context_kwargs = kwargs

        migrations_dir = Path(__file__).parent
        self.config = Config()
        self.config.set_main_option("path_separator", "os")
        self.config.set_main_option("script_location", str(migrations_dir))
        self.config.set_main_option(
            "version_locations", str(migrations_dir / "versions")
        )

        self.script_directory = ScriptDirectory.from_config(self.config)
        if context is None:
            self.environment_context = EnvironmentContext(
                self.config, self.script_directory
            )
        else:
            self.environment_context = context

    async def db_is_empty(self, *, connection: AsyncConnection | None = None) -> bool:
        """Report whether the database has never been migrated by Alembic.

        Args:
            connection: Optional existing async connection to reuse.

        Returns:
            ``True`` when no tables besides ``alembic_version`` exist.
        """
        # Reading the current revisions already creates an empty
        # alembic_version table, so it does not count as application schema.
        if connection is not None:
            table_names = await connection.run_sync(
                lambda conn: sqlalchemy.inspect(conn).get_table_names()
            )
            if connection.in_transaction():
                await connection.commit()
        else:
            async with self.engine.connect() as owned_connection:
                table_names = await owned_connection.run_sync(
                    lambda conn: sqlalchemy.inspect(conn).get_table_names()
                )
        return set(table_names) <= {"alembic_version"}

    async def run_migrations(
        self,
        fn: Callable[[_RevIdType, MigrationContext], list[Any]] | None,
        *,
        connection: AsyncConnection | None = None,
    ) -> None:
        """Execute migrations online using the bound engine.

        Args:
            fn: Optional Alembic callback for stamp, upgrade, or revision queries.
            connection: Optional existing async connection to reuse.
        """
        fn_context_args: dict[Any, Any] = {}
        if fn is not None:
            fn_context_args["fn"] = fn

        def do_run_migrations(conn: Connection) -> None:
            self.environment_context.configure(
                connection=conn,
                target_metadata=self.metadata,
                include_object=include_object,
                compare_type=True,
                render_as_batch=True,
                **fn_context_args,
                **self.context_kwargs,
            )
            with self.environment_context.begin_transaction():
                self.environment_context.run_migrations()

        if connection is not None:
            async with connection.begin():
                await connection.run_sync(do_run_migrations)
        else:
            async with self.engine.begin() as owned_connection:
                await owned_connection.run_sync(do_run_migrations)

    async def current_revisions(
        self, *, connection: AsyncConnection | None = None
    ) -> list[str]:
        """Return revision ids currently recorded in the database.

        Args:
            connection: Optional existing async connection to reuse.

        Returns:
            Revision strings stamped on the database (empty when never migrated).
        """
        current_revisions: list[str] = []

        def do_get_current_rev(rev: _RevIdType, context: Any) -> list[Any]:
            nonlocal current_revisions
            for revision in self.script_directory.get_all_current(rev):  # ty: ignore[invalid-argument-type]
                if revision is None:
                    continue
                current_revisions.append(revision.revision)
            return []

        await self.run_migrations(do_get_current_rev, connection=connection)
        return current_revisions

    async def stamp(self, revision: str) -> None:
        """Record a revision on the database without running upgrade scripts.

        Args:
            revision: Target revision id (for example ``head``).
        """

        def do_stamp(rev: _RevIdType, context: Any) -> list[Any]:
            # alembic.command drives migrations through the same private step.
            return self.script_directory._stamp_revs(  # noqa: SLF001
                revision,
                rev,  # ty: ignore[invalid-argument-type]
            )

        await self.run_migrations(do_stamp)

    async def upgrade(
        self,
        revision: str = "heads",
        *,
        connection: AsyncConnection | None = None,
    ) -> None:
        """Apply pending upgrade scripts up to the target revision.

        Args:
            revision: Target revision id or ``heads`` for the latest scripts.
            connection: Optional existing async connection to reuse.
        """

        def do_upgrade(rev: _RevIdType, context: Any) -> list[Any]:
            # alembic.command drives migrations through the same private step.
            return self.script_directory._upgrade_revs(  # noqa: SLF001
                revision,
                rev,  # ty: ignore[invalid-argument-type]
            )

        await self.run_migrations(do_upgrade, connection=connection)

    async def downgrade(self, revision: str) -> None:
        """Revert the database to a previous version.

        Args:
            revision: String revision target.
        """

        def do_downgrade(rev: _RevIdType, context: Any) -> list[Any]:
            # alembic.command drives migrations through the same private step.
            return self.script_directory._downgrade_revs(  # noqa: SLF001
                revision,
                rev,  # ty: ignore[invalid-argument-type]
            )

        await self.run_migrations(do_downgrade)

    async def migrate_database(self) -> None:
        """Bring the database schema to the latest revision.

        Serializes concurrent callers via a PostgreSQL advisory lock on a single
        reused connection so two starting replicas cannot race during bootstrap
        and single-connection pools cannot deadlock.

        Raises:
            RuntimeError: More than one revision is stamped, or the database
                is non-empty without an Alembic revision stamp.
        """
        async with self.engine.connect() as lock_conn:
            await lock_conn.execute(
                sqlalchemy.text("SELECT pg_advisory_lock(:key)"),
                {"key": _MIGRATION_ADVISORY_LOCK_KEY},
            )
            await lock_conn.commit()
            try:
                await self._migrate_database_unlocked(lock_conn)
            finally:
                if lock_conn.in_transaction():
                    await lock_conn.rollback()
                await lock_conn.execute(
                    sqlalchemy.text("SELECT pg_advisory_unlock(:key)"),
                    {"key": _MIGRATION_ADVISORY_LOCK_KEY},
                )
                await lock_conn.commit()

    async def _migrate_database_unlocked(self, connection: AsyncConnection) -> None:
        """Inspect and migrate the schema while holding the migration lock."""
        revisions = await self.current_revisions(connection=connection)
        if len(revisions) >= 1:
            if len(revisions) > 1:
                raise RuntimeError(
                    "The database has multiple migration revisions present."
                )
            logger.info(
                f"Migrating database from revision {revisions[0]} to head revision"
            )
            await self.upgrade(connection=connection)
        elif await self.db_is_empty(connection=connection):
            logger.info("Creating database tables")

            def do_bootstrap(conn: Connection) -> None:
                self.metadata.create_all(conn)

                def do_stamp(rev: _RevIdType, context: Any) -> list[Any]:
                    # alembic.command drives migrations through the same private step.
                    return self.script_directory._stamp_revs(  # noqa: SLF001
                        "head",
                        rev,  # ty: ignore[invalid-argument-type]
                    )

                self.environment_context.configure(
                    connection=conn,
                    target_metadata=self.metadata,
                    include_object=include_object,
                    compare_type=True,
                    render_as_batch=True,
                    fn=do_stamp,
                    **self.context_kwargs,
                )
                with self.environment_context.begin_transaction():
                    self.environment_context.run_migrations()

            async with connection.begin():
                await connection.run_sync(do_bootstrap)
        else:
            raise RuntimeError(
                "The database is not empty and has no Alembic revision stamp. "
                "Resolve the schema state or stamp the database before starting."
            )
