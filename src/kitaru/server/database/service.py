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
"""Database service and migration bootstrap."""

import logging
import ssl
from collections.abc import AsyncGenerator

import sqlalchemy
from sqlalchemy.exc import IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.sql import text

from kitaru.server.adapters.db.analytics import register_analytics_listeners
from kitaru.server.adapters.db.pagination import LIST_QUERY_TIMEOUT_INFO_KEY
from kitaru.server.config import DatabaseSSLMode, Settings, get_settings

logger = logging.getLogger(__name__)

# Maintenance database used for CREATE and DROP DATABASE statements.
_DEFAULT_DATABASE = "postgres"

# Async PostgreSQL driver used for all engines.
_DRIVER = "postgresql+asyncpg"

# Query parameters that configure SSL directly on a database URL.
_SSL_QUERY_KEYS = {"ssl", "sslmode", "sslcert", "sslkey", "sslrootcert"}


class DatabaseService:
    """Manage the Kitaru database engine and schema lifecycle."""

    def __init__(self, settings: Settings | None = None) -> None:
        """Create a database service and initialize its async engine.

        Args:
            settings: Optional settings override for database connections.
        """
        self.settings = settings or get_settings()
        logger.info("Initializing async database engine.")
        self.engine = self.create_async_engine(self.settings)
        self.auxiliary_engine = self.create_auxiliary_async_engine(self.settings)
        self.read_engine = self.create_read_async_engine(self.settings) or self.engine
        self._session_factory = self._build_session_factory(self.engine)
        self._read_session_factory = (
            self._session_factory
            if self.read_engine is self.engine
            else self._build_session_factory(self.read_engine)
        )
        register_analytics_listeners()

    async def cleanup(self) -> None:
        """Release database engine resources."""
        engines = [self.engine, self.auxiliary_engine]
        if self.read_engine is not self.engine:
            engines.append(self.read_engine)
        first_error: BaseException | None = None
        for engine in engines:
            try:
                await engine.dispose()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                else:
                    logger.exception("Failed to dispose database engine.")
        if first_error is not None:
            raise first_error

    def _build_session_factory(
        self, engine: AsyncEngine
    ) -> async_sessionmaker[AsyncSession]:
        """Build a session factory bound to the given engine.

        Args:
            engine: Engine sessions from the factory bind to.

        Returns:
            Session factory sharing the service's list-query timeout.
        """
        return async_sessionmaker(
            bind=engine,
            class_=AsyncSession,
            expire_on_commit=False,
            info={
                LIST_QUERY_TIMEOUT_INFO_KEY: self.settings.LIST_QUERY_TIMEOUT_SECONDS
            },
        )

    async def get_async_session(
        self, read_only: bool = False
    ) -> AsyncGenerator[AsyncSession, None]:
        """Provide one async database session for the current scope.

        Args:
            read_only: Bind the session to the read-replica engine.

        Yields:
            Request- or task-scoped session bound to the service engine.
        """
        session_factory = (
            self._read_session_factory if read_only else self._session_factory
        )
        async with session_factory() as session:
            yield session

    async def create_db_and_tables(self) -> None:
        """Prepare the application database and schema for process startup."""
        from kitaru.server.database.migrations.alembic import Alembic

        await self.create_db(self.settings)
        await Alembic(self.engine).migrate_database()

    @classmethod
    async def create_db(
        cls, settings: Settings | None = None, force_drop: bool = False
    ) -> None:
        """Ensure the PostgreSQL database exists.

        Args:
            settings: Optional settings override for host and database name.
            force_drop: Drop and recreate the database when true.
        """
        resolved = settings or get_settings()
        database_name = cls.application_database_name(resolved)
        engine = cls.create_async_engine(resolved, use_default_db=True)
        try:
            async with engine.execution_options(
                isolation_level="AUTOCOMMIT"
            ).begin() as conn:
                if force_drop:
                    logger.info(
                        "Force dropping database %s if it exists.",
                        database_name,
                    )
                    await conn.execute(
                        text(f'DROP DATABASE IF EXISTS "{database_name}" WITH (FORCE)')
                    )
                try:
                    await conn.execute(text(f'CREATE DATABASE "{database_name}"'))
                except (IntegrityError, ProgrammingError):
                    # Postgres reports a losing concurrent CREATE as a unique
                    # violation on pg_database rather than a duplicate database.
                    logger.info(
                        "Database %s already exists, skipping creation.",
                        database_name,
                    )
        finally:
            await engine.dispose()

    @staticmethod
    def application_database_name(settings: Settings) -> str:
        """Return the PostgreSQL database name used for application data.

        Args:
            settings: Service settings supplying connection parameters.

        Returns:
            Database name for DDL and application connections.
        """
        if settings.DATABASE_URL:
            database = sqlalchemy.engine.url.make_url(settings.DATABASE_URL).database
            if database:
                return database
        return settings.DB_NAME

    @staticmethod
    def _build_ssl_context(settings: Settings) -> ssl.SSLContext | bool:
        """Build the asyncpg SSL connection argument.

        Args:
            settings: Database connection settings.

        Returns:
            False when SSL is disabled, otherwise a configured SSL context.
        """
        if settings.DB_SSL_MODE is DatabaseSSLMode.DISABLE:
            return False

        if settings.DB_SSL_MODE is DatabaseSSLMode.REQUIRE:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        else:
            context = ssl.create_default_context(
                purpose=ssl.Purpose.SERVER_AUTH,
                cafile=settings.DB_SSL_CA,
            )
            context.check_hostname = settings.DB_SSL_MODE is DatabaseSSLMode.VERIFY_FULL

        if settings.DB_SSL_CERT and settings.DB_SSL_KEY:
            context.load_cert_chain(
                certfile=settings.DB_SSL_CERT,
                keyfile=settings.DB_SSL_KEY,
            )

        return context

    @classmethod
    def create_async_engine(
        cls,
        settings: Settings,
        *,
        use_default_db: bool = False,
    ) -> AsyncEngine:
        """Create a configured asynchronous database engine.

        Args:
            settings: Database connection settings.
            use_default_db: Connect to the PostgreSQL maintenance database.

        Returns:
            Configured asynchronous database engine.
        """
        return cls._create_engine_for_uri(
            cls.generate_database_uri(settings, use_default_db=use_default_db),
            settings,
        )

    @classmethod
    def create_auxiliary_async_engine(cls, settings: Settings) -> AsyncEngine:
        """Create the dedicated engine for out-of-band auxiliary transactions.

        Args:
            settings: Database connection settings.

        Returns:
            Configured asynchronous database engine with its own small pool.
        """
        return cls._create_engine_for_uri(
            cls.generate_database_uri(settings),
            settings,
            pool_size=settings.DB_AUXILIARY_POOL_SIZE,
            max_overflow=settings.DB_AUXILIARY_MAX_OVERFLOW,
        )

    @classmethod
    def create_read_async_engine(cls, settings: Settings) -> AsyncEngine | None:
        """Create the read-replica database engine when one is configured.

        Args:
            settings: Database connection settings.

        Returns:
            Configured asynchronous database engine, or None when no read
            replica is configured.
        """
        uri = cls.generate_read_database_uri(settings)
        if uri is None:
            return None
        return cls._create_engine_for_uri(uri, settings, read_only=True)

    @classmethod
    def _create_engine_for_uri(
        cls,
        uri: sqlalchemy.engine.url.URL,
        settings: Settings,
        read_only: bool = False,
        pool_size: int | None = None,
        max_overflow: int | None = None,
    ) -> AsyncEngine:
        """Create an async engine bound to the given connection URL.

        Args:
            uri: SQLAlchemy connection URL.
            settings: Database connection settings supplying pool and SSL
                options.
            read_only: Reject data-changing statements on every connection.
            pool_size: Override the base connection pool size.
            max_overflow: Override the overflow connection pool size.

        Returns:
            Configured asynchronous database engine.
        """
        return create_async_engine(
            uri,
            connect_args={"ssl": cls._build_ssl_context(settings)},
            pool_size=settings.DB_POOL_SIZE if pool_size is None else pool_size,
            max_overflow=(
                settings.DB_MAX_OVERFLOW if max_overflow is None else max_overflow
            ),
            pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
            # Liveness-check a pooled connection on checkout so a connection the
            # database dropped while idle is transparently replaced rather than
            # failing the next request.
            pool_pre_ping=True,
            echo=False,
            execution_options={"postgresql_readonly": True} if read_only else {},
        )

    @staticmethod
    def _reject_ssl_query_params(
        url: sqlalchemy.engine.url.URL, setting_name: str
    ) -> None:
        """Reject a database URL that configures SSL via query parameters.

        Args:
            url: Parsed database connection URL.
            setting_name: Environment variable name to reference in the error.

        Raises:
            ValueError: The URL configures SSL through query parameters.
        """
        configured_ssl_keys = _SSL_QUERY_KEYS.intersection(url.query)
        if configured_ssl_keys:
            keys = ", ".join(sorted(configured_ssl_keys))
            raise ValueError(
                "Configure PostgreSQL SSL with KITARU_SERVER_DB_SSL_* "
                f"settings, not {setting_name} query parameters: {keys}"
            )

    @classmethod
    def generate_database_uri(
        cls, settings: Settings, use_default_db: bool = False
    ) -> sqlalchemy.engine.url.URL:
        """Build the PostgreSQL connection URL used by the service.

        Args:
            settings: Service settings supplying connection parameters.
            use_default_db: Connect to the maintenance database instead of the
                application database.

        Raises:
            RuntimeError: Neither host nor full database URL is configured.

        Returns:
            SQLAlchemy URL using the ``postgresql+asyncpg`` driver.
        """
        db_name = (
            _DEFAULT_DATABASE
            if use_default_db
            else cls.application_database_name(settings)
        )

        if settings.DATABASE_URL:
            url = sqlalchemy.engine.url.make_url(settings.DATABASE_URL)
            cls._reject_ssl_query_params(url, "DATABASE_URL")
            if use_default_db:
                url = url.set(database=_DEFAULT_DATABASE)
            return url

        if settings.DB_HOST:
            return sqlalchemy.engine.url.URL.create(
                drivername=_DRIVER,
                username=settings.DB_USER,
                password=settings.DB_PWD,
                database=db_name,
                host=settings.DB_HOST,
                port=settings.DB_PORT,
            )

        raise RuntimeError(
            "Either KITARU_SERVER_DB_HOST or KITARU_SERVER_DATABASE_URL must be set."
        )

    @classmethod
    def generate_read_database_uri(
        cls, settings: Settings
    ) -> sqlalchemy.engine.url.URL | None:
        """Build the read-replica PostgreSQL connection URL used by the service.

        Args:
            settings: Service settings supplying connection parameters.

        Returns:
            SQLAlchemy URL using the ``postgresql+asyncpg`` driver, or None
            when no read replica is configured.
        """
        if settings.READ_DATABASE_URL:
            url = sqlalchemy.engine.url.make_url(settings.READ_DATABASE_URL)
            cls._reject_ssl_query_params(url, "READ_DATABASE_URL")
            return url

        if settings.DB_READ_HOST:
            return sqlalchemy.engine.url.URL.create(
                drivername=_DRIVER,
                username=settings.DB_USER,
                password=settings.DB_PWD,
                database=cls.application_database_name(settings),
                host=settings.DB_READ_HOST,
                port=settings.DB_PORT,
            )

        return None
