# Pinned ZenML server image version — bump here when upgrading.
# Must match pyproject.toml, uv.lock, the server Dockerfiles, CI/release
# workflow pins, and helm/Chart.yaml; contract tests enforce alignment.
ZENML_SERVER_TAG := "0.96.1"
DOCKER_REPO := "zenmldocker/kitaru-server"
DOCKER_TAG := "latest"
UI_TAG := "latest"

# List available recipes
default:
    @just --list

# Run root and plugin static checks, contracts, and repository checks
check:
    @printf '─── Lock Files ─────────────────────────────────\n'
    @just lock-check
    @just python-check-env
    @printf '─── Format Check ───────────────────────────────\n'
    @UV_NO_SYNC=1 just format-check
    @printf '\n─── Lint ───────────────────────────────────────\n'
    @UV_NO_SYNC=1 just lint
    @printf '\n─── Import Architecture ────────────────────────\n'
    @UV_NO_SYNC=1 just import-check
    @printf '\n─── Python Standards ───────────────────────────\n'
    @UV_NO_SYNC=1 just python-standards-check
    @printf '\n─── File Sizes ─────────────────────────────────\n'
    @UV_NO_SYNC=1 just file-size-check
    @printf '\n─── Release Units ──────────────────────────────\n'
    @just release-units-check
    @printf '\n─── Markdown ───────────────────────────────────\n'
    @UV_NO_SYNC=1 just markdown-check
    @printf '\n─── MCP Schema ─────────────────────────────────\n'
    @UV_NO_SYNC=1 just mcp-schema-check
    @printf '\n─── Example Coverage ───────────────────────────\n'
    @UV_NO_SYNC=1 just example-coverage-audit
    @printf '\n─── OpenAPI ────────────────────────────────────\n'
    @UV_NO_SYNC=1 just openapi-check
    @printf '\n─── Changelog ──────────────────────────────────\n'
    @UV_NO_SYNC=1 just changelog-check
    @printf '\n─── Type Check ─────────────────────────────────\n'
    @just _typecheck
    @printf '\n─── Plugin Static Checks ───────────────────────\n'
    @just plugin-check
    @printf '\n─── Typos ──────────────────────────────────────\n'
    @just typos
    @printf '\n─── YAML Check ─────────────────────────────────\n'
    @UV_NO_SYNC=1 just yaml-check
    @printf '\n─── Actions Lint ───────────────────────────────\n'
    @just actions-lint
    @printf '\n─── Links ──────────────────────────────────────\n'
    @just links
    @printf '\n─── MCP Docs Index ─────────────────────────────\n'
    @just mcp-docs-index-check
    @printf '\n─────────────────────────────────────────────────\n'
    @printf 'All checks passed!\n'

# Verify both lock files match their pyproject.toml, because the --frozen syncs below install a stale lock without complaint
lock-check:
    uv lock --check
    uv lock --project plugins --check

# Check code formatting without modifying files
format-check:
    uv run ruff format --check .

# Run linter
lint:
    uv run ruff check .

# Verify the Python import architecture contracts
import-check:
    uv run lint-imports

# Verify package syntax standards (KIT codes)
python-standards-check:
    uv run python scripts/check_python_standards.py

# Keep code files under 1000 lines; files in scripts/file_size_baseline.json may shrink but not grow
file-size-check:
    uv run python scripts/check_file_sizes.py

# Validate the release-unit inventory against package manifests and default plugins, as CI does
release-units-check:
    uv run --no-project --with packaging==26.2 python scripts/release_units.py validate

# Check Markdown wrapping and GitBook page rules (KMD codes)
markdown-check:
    uv run python scripts/check_markdown.py

# Check plugin formatting, lint, and types in the frozen plugin workspace
plugin-check:
    uv sync --project plugins --frozen --all-packages
    uv run --project plugins --no-sync ruff format --config plugins/pyproject.toml --check plugins
    uv run --project plugins --no-sync ruff check --config plugins/pyproject.toml plugins
    uv run --project plugins --no-sync ty check --project plugins

# Verify the committed OpenAPI specification matches the application schema
openapi-check:
    uv run bash scripts/check_openapi.sh

# Validate the changelog fragments under changelog.d
changelog-check:
    uv run python scripts/changelog_fragments.py check

# Prepare the frozen root environment used by Python static checks
python-check-env:
    uv sync --frozen --extra server --extra otel --extra mcp --extra cli --extra worker --extra s3 --extra modal --group fuzz

_typecheck:
    uv run --no-sync ty check

# Run type checker
typecheck: python-check-env
    @just _typecheck

# Check for typos in source code
typos:
    uvx typos

# Check YAML formatting (skips dependabot.yml — yamlfix unquotes its `time:` value, which Dependabot then rejects as an integer)
yaml-check:
    find .github -type f \( -name '*.yml' -o -name '*.yaml' \) ! -name dependabot.yml -print0 | xargs -0 uv run yamlfix --check

# Lint GitHub Actions workflows (requires actionlint: brew install actionlint)
actions-lint:
    actionlint

# Audit GitHub Actions workflows with zizmor. For richer online checks, run:
#   GH_TOKEN=$(gh auth token) just zizmor
zizmor:
    uvx zizmor --config=.github/zizmor.yml .github/workflows/ .github/dependabot.yml

# Audit Python dependencies for known vulnerabilities (honors .github/pip-audit-ignored.txt)
# Command substitution instead of xargs: BSD xargs skips the command entirely
# on empty input, which would turn an empty ignore list into a no-op audit.
audit:
    uv run pip-audit $(awk '/^(CVE|GHSA|PYSEC)-/ {printf "--ignore-vuln %s ", $1}' .github/pip-audit-ignored.txt)

# Check raw Markdown links — offline only (requires lychee: brew install lychee).
# Source MDX uses docs-app-root routes such as /guides/...; site-build validates
# those after materializing public /docs/... links, where lychee can resolve them.
links:
    lychee --offline --root-dir . './**/*.md'

# Check raw Markdown links including external URLs (slow, used in CI)
links-external:
    lychee --root-dir . './**/*.md'

# Auto-fix formatting, lint issues, and YAML
fix:
    uv run ruff format .
    uv run ruff check . --fix
    find .github -type f \( -name '*.yml' -o -name '*.yaml' \) ! -name dependabot.yml -print0 | xargs -0 uv run yamlfix
    uv run python scripts/check_markdown.py --fix

# Run tests (no args: 4 workers, skips slow mcp_fuzz; with args: forwards directly to pytest)
[positional-arguments]
test *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ "$#" -eq 0 ]; then
        exec uv run pytest -n 4 --dist loadfile -m 'not mcp_fuzz'
    fi
    exec uv run pytest "$@"

# Run the entire pytest suite including slow mcp_fuzz properties on 4 workers
test-all:
    uv run pytest -n 4 --dist loadfile

# Run tests with coverage and print the least-covered files (e.g., `just coverage tests/cli`)
coverage *ARGS:
    uv run coverage erase
    uv run coverage run -m pytest {{ ARGS }}
    uv run coverage combine -q
    uv run coverage report --skip-covered --sort=cover

# Run all property tests with the heavy nightly profile
fuzz: fuzz-importers fuzz-evaluators fuzz-api-models fuzz-mcp fuzz-adapters fuzz-filters fuzz-api

# Heavy property-test run for importer parse() and normalization contracts
fuzz-importers:
    HYPOTHESIS_PROFILE=nightly uv run --project plugins pytest -c plugins/pyproject.toml plugins/tests/importers/test_fuzz_parse.py plugins/tests/importers/test_normalization_properties.py --hypothesis-show-statistics

# Heavy property-test run for deterministic evaluator pointer, arithmetic, and budget contracts
fuzz-evaluators:
    HYPOTHESIS_PROFILE=nightly uv run --project plugins pytest -c plugins/pyproject.toml plugins/tests/evaluators/test_deterministic_properties.py plugins/tests/evaluators/test_numeric_properties.py --hypothesis-show-statistics

# Heavy property-test run for selected API model wire contracts
fuzz-api-models:
    HYPOTHESIS_PROFILE=nightly uv run --extra server pytest tests/api_models/test_wire_properties.py --hypothesis-show-statistics

# Heavy property-test run for the core tree (MCP tool boundary, credential redaction)
fuzz-mcp:
    HYPOTHESIS_PROFILE=nightly PYTHONUNBUFFERED=1 uv run --extra server --extra cli --extra mcp pytest tests/mcp/test_fuzz_tools.py tests/cli/test_redaction_properties.py -vv -s --durations=20 --hypothesis-show-statistics

# Heavy property-test run for MCP request and response boundaries
fuzz-mcp-boundary:
    HYPOTHESIS_PROFILE=nightly PYTHONUNBUFFERED=1 uv run --extra server --extra cli --extra mcp pytest tests/mcp/test_fuzz_tools.py -k 'not test_schema_valid_request_with_marker_never_leaks' -vv -s --durations=20 --hypothesis-show-statistics

# Heavy property-test run for MCP and CLI credential redaction
fuzz-mcp-redaction:
    HYPOTHESIS_PROFILE=nightly PYTHONUNBUFFERED=1 uv run --extra server --extra cli --extra mcp pytest tests/mcp/test_fuzz_tools.py::test_schema_valid_request_with_marker_never_leaks tests/cli/test_redaction_properties.py -vv -s --durations=20 --hypothesis-show-statistics

# Heavy property-test run for adapter capture, codec, and record/replay contracts
fuzz-adapters:
    HYPOTHESIS_PROFILE=nightly uv run --project plugins pytest -c plugins/pyproject.toml plugins/tests/adapters/langgraph/test_capture_properties.py plugins/tests/adapters/langgraph/test_codec.py plugins/tests/adapters/claude_agent_sdk/test_codec.py plugins/tests/adapters/pydantic_ai/test_record_replay_properties.py plugins/tests/adapters/openai_agents/test_record_replay_properties.py --hypothesis-show-statistics

# Heavy grammar-aware property tests for recursive JSON list filters
fuzz-filters:
    HYPOTHESIS_PROFILE=nightly uv run --extra server pytest tests/server/test_fuzz_filters.py --hypothesis-show-statistics

# Compare generated filter results with PostgreSQL in isolated databases
fuzz-filters-pg MAX_EXAMPLES="25":
    KITARU_FUZZ_POSTGRES=1 KITARU_TEST_REQUIRE_POSTGRES=1 KITARU_FUZZ_PG_MAX_EXAMPLES={{ MAX_EXAMPLES }} uv run --extra server pytest tests/server/test_fuzz_filters_pg.py --hypothesis-show-statistics

# Heavy API fuzzing run against a live server (requires docker compose up -d db)
fuzz-api:
    HYPOTHESIS_PROFILE=nightly KITARU_FUZZ=1 KITARU_FUZZ_RANDOM=1 KITARU_FUZZ_MAX_EXAMPLES=400 uv run --extra server --group fuzz pytest tests/server/test_fuzz_api.py -p no:randomly --hypothesis-show-statistics

# Run isolated successful agent/version API sequences against PostgreSQL
fuzz-api-sequences MAX_EXAMPLES="25" MAX_ACTIONS="15":
    KITARU_FUZZ_API_SEQUENCES=1 KITARU_TEST_REQUIRE_POSTGRES=1 KITARU_FUZZ_API_SEQUENCE_MAX_EXAMPLES={{ MAX_EXAMPLES }} KITARU_FUZZ_API_SEQUENCE_MAX_ACTIONS={{ MAX_ACTIONS }} uv run --extra server --group fuzz pytest tests/server/test_fuzz_api_sequences.py -p no:randomly --hypothesis-show-statistics

# Run authenticated task-attempt lifecycle sequences against PostgreSQL
fuzz-task-lifecycle MAX_EXAMPLES="25" MAX_ACTIONS="10":
    KITARU_FUZZ_TASK_LIFECYCLE=1 KITARU_TEST_REQUIRE_POSTGRES=1 KITARU_FUZZ_TASK_LIFECYCLE_MAX_EXAMPLES={{ MAX_EXAMPLES }} KITARU_FUZZ_TASK_LIFECYCLE_MAX_ACTIONS={{ MAX_ACTIONS }} uv run --extra server --group fuzz pytest tests/server/test_fuzz_task_lifecycle.py -p no:randomly --hypothesis-show-statistics

# Check Alembic migrations against the ORM schema (requires docker compose up -d db)
migration-check:
    uv run python scripts/check_migrations.py

# Build the package locally (does not publish)
build:
    uv build

# Verify CLI optional dependencies from isolated wheel and sdist installations
cli-artifact-smoke:
    uv run --no-sync python scripts/smoke_cli_artifacts.py

# Verify default plugin discovery and registration from isolated wheels
plugin-artifact-smoke:
    uv run --no-sync python scripts/smoke_plugin_artifacts.py

# Verify the measured MCP schemas and committed snapshots
mcp-schema-check:
    uv run --extra mcp python scripts/report_mcp_schema.py --check

# Validate that the MCP docs search index builds cleanly from the GitBook sources.
mcp-docs-index-check:
    uv run --no-sync python scripts/build_mcp_docs_index.py --check

# Verify clean base and MCP installations from the single wheel under dist/
mcp-wheel-smoke:
    uv run --no-sync python scripts/smoke_mcp_wheel.py dist

# Download/extract the Kitaru UI bundle into the packaged location the server serves.
# Defaults to the latest stable kitaru-ui-v* release.
# Pass UI_TAG=kitaru-ui-v0.2.0 to pin a stable release.
ui-bundle:
    @set -e; \
    if [ "{{ UI_TAG }}" = "latest" ]; then \
        printf 'Downloading latest stable Kitaru UI bundle into src/kitaru/_ui/dist\n'; \
        bash scripts/download-ui.sh; \
    else \
        printf 'Downloading Kitaru UI bundle {{ UI_TAG }} into src/kitaru/_ui/dist\n'; \
        TAG="{{ UI_TAG }}" bash scripts/download-ui.sh; \
    fi; \
    printf '\nThe server serves this bundle from src/kitaru/_ui/dist. Next: just ui-serve\n'

# Download/extract an explicit prerelease Kitaru UI bundle for local testing.
ui-bundle-prerelease:
    @set -e; \
    if [ "{{ UI_TAG }}" = "latest" ]; then \
        printf 'Error: pass an explicit prerelease tag, e.g. UI_TAG=kitaru-ui-v0.3.0-rc.1\n' >&2; \
        exit 1; \
    fi; \
    printf 'Downloading prerelease Kitaru UI bundle {{ UI_TAG }} into src/kitaru/_ui/dist\n'; \
    KITARU_UI_ALLOW_PRERELEASE=true TAG="{{ UI_TAG }}" bash scripts/download-ui.sh; \
    printf '\nThe server serves this bundle from src/kitaru/_ui/dist. Next: just ui-serve\n'

# Run the API server from source, serving the downloaded UI bundle. Requires docker compose up -d db.
ui-serve:
    @test -f src/kitaru/_ui/dist/index.html || { printf 'Error: src/kitaru/_ui/dist/index.html not found. Run just ui-bundle first.\n' >&2; exit 1; }
    KITARU_SERVER_DB_HOST=localhost KITARU_SERVER_DB_PORT=5433 KITARU_SERVER_DB_NAME=kitaru_ui \
    KITARU_SERVER_JWT_SIGNING_KEY=dev KITARU_SERVER_SECRET_ENCRYPTION_KEY=dev KITARU_SERVER_ANALYTICS_OPT_IN=false \
    exec uv run uvicorn kitaru.server.api.main:app --factory --port 8000

# Audit the public example coverage manifest without running examples or providers.
example-coverage-audit:
    uv run --with pyyaml python scripts/audit-example-coverage.py

# Build and push the dev base image for remote stack testing (K8s, etc.).
# The image bakes in kitaru from local source + ZenML from PyPI.
# Remote-smoke operators must pass their own target registry/image.
dev-image REPO="":
    @test -n "{{ REPO }}" || { printf 'Error: pass REPO=<operator-image-repo> for the remote smoke flow image.\n' >&2; exit 1; }
    docker build -f docker/Dockerfile.dev -t kitaru-dev .
    docker tag kitaru-dev {{ REPO }}:latest
    docker push {{ REPO }}:latest
    @printf 'Dev image pushed to {{ REPO }}:latest\n'

# Build production server image (ZenML server base + Kitaru + packaged Kitaru UI).
# Override variables on the command line:
#   just server-image                                  # bundle latest stable UI
#   just UI_TAG=kitaru-ui-v0.2.0 server-image          # bundle specific stable UI
#   just DOCKER_TAG=v0.2.0 server-image                # specific image tag
server-image:
    @set -e; \
    if [ "{{ UI_TAG }}" = "latest" ]; then \
        bash scripts/download-ui.sh; \
    else \
        TAG="{{ UI_TAG }}" bash scripts/download-ui.sh; \
    fi
    docker build -f docker/Dockerfile --target server \
        --build-arg ZENML_SERVER_TAG={{ ZENML_SERVER_TAG }} \
        -t kitaru-server .
    docker tag kitaru-server {{ DOCKER_REPO }}:{{ DOCKER_TAG }}
    @printf 'Server image built: {{ DOCKER_REPO }}:{{ DOCKER_TAG }}\n'

# Build and push production server image
server-image-push: server-image
    docker push {{ DOCKER_REPO }}:{{ DOCKER_TAG }}
    @printf 'Server image pushed: {{ DOCKER_REPO }}:{{ DOCKER_TAG }}\n'

# Build dev server image for local UI testing.
# Requires docker/kitaru-ui-dist/ to exist (copy from kitaru-ui/dist/).
server-dev-image:
    @test -f docker/kitaru-ui-dist/index.html || { printf 'Error: docker/kitaru-ui-dist/index.html not found.\nBuild kitaru-ui first: cd kitaru-ui && pnpm build\nThen: cp -r dist/ /path/to/kitaru/docker/kitaru-ui-dist/\n' >&2; exit 1; }
    docker build -f docker/Dockerfile.server-dev --target server \
        --build-arg ZENML_SERVER_TAG={{ ZENML_SERVER_TAG }} \
        -t kitaru-server-dev .
    @printf 'Server dev image built: kitaru-server-dev\n'

# Generate changelog and SDK reference content from Python source
generate-docs:
    uv run python scripts/generate_changelog_docs.py
    uv run python scripts/generate_cli_docs.py
    @# fumapy is bundled in the fumadocs-python npm package, not on PyPI.
    @# Auto-install it if docs/node_modules exists (requires prior pnpm install in docs/).
    @test -d docs/node_modules/fumadocs-python && uv pip install -q docs/node_modules/fumadocs-python || true
    uv run python scripts/generate_sdk_docs.py
    cd docs && node scripts/convert-sdk-docs.mjs

# Preview docs locally (run generate-docs first if CLI pages needed)
docs:
    cd docs && pnpm run dev

# Build docs (full static export)
docs-build:
    cd docs && pnpm run build

# Lint and format-check the docs app (Biome); CI runs this in docs.yml
docs-lint:
    cd docs && pnpm run lint

# Validate the docs static export as it will be served under /docs
docs-validate:
    cd docs && pnpm run validate:export
