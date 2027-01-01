# Kitaru package rules

The import-linter contract covers five shared/runtime parts. `client` and `server` never import each other and both sit on `api_models`, `analytics`, and `transport`. Import-linter enforces this, along with the server layering (adapters above application above domain).

- `analytics/`: Async analytics client and event source tracking.
- `api_models/`: Versioned request and response DTOs shared by server and SDK.
- `transport.py`: Retrying HTTP transport shared by the SDK and control-plane client.
- `client/`: Async SDK making REST calls.
- `server/`: FastAPI server in layers (API, application, domain, infrastructure adapters).

The package also has four first-class delivery surfaces outside that five-part contract:

- `cli/`: Optional Cyclopts CLI and structured output rendering.
- `mcp/`: Optional native MCP server and capability-filtered tool registry.
- `task/`: Analyzer, evaluator, and importer task subprocess entrypoints.
- `worker/`: Worker lifecycle, task dispatch, and task handlers.

Module naming: modules that define per-entity types are singular (`domain/order.py`, `orm/order.py`, `application/models/order.py`, `api_models/v1/order.py`). Routers and client resources are named after the URL segment they serve (`/api/v1/orders` → `orders.py`), and mapping modules follow their router.

## New persistent public API resource checklist

Adding a new persistent public API resource named `Order` touches these places. Walk the whole list so the resource works through persistence, REST, and the SDK. Changes to existing resources apply only the relevant steps. For UI-only read responses, follow the `kitaru-ui-api-development` skill; do not add storage or SDK, CLI, or MCP parity solely to satisfy this checklist.

1. `server/domain/order.py`: entity plus domain errors.
2. `server/application/interfaces/order_repository.py`: repository Protocol.
3. `server/application/models/order.py`: filter model.
4. `server/application/services/order_service.py`: use cases.
5. `server/adapters/db/orm/order.py`: `OrderORM` class, exported from `server/adapters/db/orm/__init__.py`.
6. New Alembic revision under `server/database/migrations/versions/`.
7. `server/adapters/db/repositories/order_repository.py`: SQL repository.
8. `server/adapters/rest/mapping/orders.py`: DTO and filter conversions.
9. `server/adapters/rest/routers/orders.py`: routes, registered in `server/api/app.py`, service dependency added to the `server/adapters/rest/dependencies` package as `rest/AGENTS.md` describes.
10. `api_models/v1/order.py`: request, list params, and response DTOs.
11. `client/resources/orders.py`: SDK resource, registered in `client/api_client.py`.
12. Regenerate `openapi/openapi.json` via `scripts/generate_openapi.py`, then the generated TypeScript types via `pnpm run generate`.
13. Tests for all surfaces listed in `tests/AGENTS.md`, plus a fake repository in `tests/kitaru_test_support/`.
