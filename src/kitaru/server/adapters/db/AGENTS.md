# DB adapter rules

This file covers repository, ORM, and transaction mechanics.

- ORM classes live one module per resource under `orm/`, extend `Base` plus `UUIDPrimaryKeyMixin` and `TimestampMixin`, and are exported from `orm/__init__.py`.
- Columns are declared with `Mapped[...]` annotations. Use a bare annotation when the column needs no arguments and `mapped_column(...)` only when it does. Nullability follows the annotation (`Mapped[str | None]` is nullable).
- ORM classes are named with an `ORM` suffix (`AccountORM`, `SecretORM`). Never use a `Schema` or `Table` suffix. "Schema" refers to API models in the FastAPI ecosystem and to the database schema in the DDL sense, so it stays out of class and module names here.
- Table names are singular (`__tablename__ = "agent"`, not `"agents"`).
- Enforce uniqueness with a named `UniqueConstraint` in `__table_args__`, or a named partial unique `Index` for conditional uniqueness. A `UniqueConstraint` is backed by its own index, so do not also index the same column separately.
- Declare every other index as a named `Index` in `__table_args__`, with a module-level constant for migrations and repositories to reference.
- Sortable fields are declared via the `sortable_fields` ClassVar on the filter model (`server/base.py`), defaulting to `created`, which rides the UUIDv7 primary key and needs no index of its own. A field added beyond that default needs a matching `(field, id)` composite `Index` in `__table_args__`, an Alembic revision, and `paginate()` support.
- Declare foreign keys as a named `ForeignKeyConstraint` in `__table_args__` so `violated_constraint` can match the name.
- Store each generated index or constraint name as the module-level constant the repository compares against, so the ORM class and the `violated_constraint` check share one source of truth. `tests/server/test_orm_conventions.py` fails for a name the `orm/orm_utils.py` helpers did not produce.
- String columns that back a name or other bounded identifier declare an explicit length via `String(...)`.
- `from_domain` passes the id and never timestamps. `to_domain` passes both timestamps. Immutable resources whose domain model has no `updated` field pass only `created`.
- Repositories live one module per resource under `repositories/`, implement the application-layer Protocol, and take the session in the constructor.
- Repository and ORM syntax gates run in `just python-standards-check`. Import-linter allows ORM imports only inside the DB adapter and migrations.
- Write methods end with `flush()` so the SQL runs and constraint violations surface inside the repository method. The request session commits at the REST boundary, through `KitaruAPIRoute` (`adapters/rest/route.py`) after the route handler succeeds and before the response is returned. Any exception skips the commit and pending writes roll back when the session closes.
- Session-number allocation deliberately uses an independent `engine.begin()` transaction. It commits the counter before session creation and releases the agent lock; a failed creation leaves a gap.
- `query` methods build a filtered, unordered `Select` and pass it to the shared `paginate()` helper along with the filter and the id column. `paginate()` decodes the incoming cursor, applies the keyset `WHERE`/`ORDER BY` for the requested sort direction, fetches one row beyond the requested size to detect a next page, and returns the matching rows plus the next cursor.
- One-row queries expose unexpected multiplicity; intentional top-one queries need `LIMIT 1`.
- Bulk id lookups go through `_load_by_ids` on `BaseSQLRepository`, which returns rows keyed by id with missing ids omitted. `get_many` methods wrap repository-specific conversion (`to_domain`, decryption, hydration) around it instead of hand-rolling `id.in_(...)` selects.
- Translate `IntegrityError` by constraint name via `errors.violated_constraint`, comparing against a module-level constant. Never assume which constraint fired. Re-raise when the name does not match a known constraint.
- Constraint-risky writes run inside `session.begin_nested()` (a savepoint). The savepoint keeps the surrounding transaction usable after the translated failure.
- `get(..., exclusive=True)` on a repository emits `SELECT ... FOR UPDATE`. Queue-style claim methods lock internally with `FOR UPDATE SKIP LOCKED` instead of exposing a flag. Every task status write must hold `FOR UPDATE` (never `FOR NO KEY UPDATE` or an unlocked `UPDATE`), because `TaskRepository.lock_shared` holds `FOR KEY SHARE` to fence task-principal writes and relies on that conflict; only non-status heartbeat stamps use `FOR NO KEY UPDATE SKIP LOCKED`.
- Ids and timestamps are client-side defaults (`default`, `onupdate`), so flush sets them on the row and `TimestampMixin.updated` renews on every UPDATE.
- A column the database itself generates (`server_default`, trigger) must be fetched in the flush via `eager_defaults` RETURNING. A post-flush attribute access on an expired column raises `MissingGreenlet` on async sessions.
- Every schema change ships a matching Alembic revision under `database/migrations/versions/`. CI runs `scripts/check_migrations.py`, which fails when the migrated schema differs from the ORM; run it locally with `just migration-check` after `docker compose up -d db`.
