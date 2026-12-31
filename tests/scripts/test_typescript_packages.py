import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "typescript-packages.mjs"
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"
TYPESCRIPT_CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci-typescript.yml"
TYPESCRIPT_BRIDGE_WORKFLOW_PATH = (
    REPO_ROOT / ".github" / "workflows" / "ci-typescript-bridge.yml"
)
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "release-typescript.yml"

PACKAGE_PATHS = (
    "packages/core",
    "packages/mastra",
    "packages/vercel-ai",
)
TYPESCRIPT_MANIFEST_PATHS = (
    "package.json",
    *PACKAGE_PATHS,
    "examples/typescript/mastra_adaptive_conversation",
    "examples/typescript/mastra_support_triage",
    "examples/typescript/vercel_ai_support_triage",
    "examples/typescript/vercel_ai_ticket_resolver",
)


@pytest.fixture
def typescript_repo(tmp_path: Path) -> Path:
    for manifest_path in TYPESCRIPT_MANIFEST_PATHS:
        relative_path = (
            manifest_path
            if manifest_path == "package.json"
            else f"{manifest_path}/package.json"
        )
        source = REPO_ROOT / relative_path
        destination = tmp_path / relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
    return tmp_path


def run_metadata(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["node", str(SCRIPT_PATH), *args],
        check=False,
        capture_output=True,
        text=True,
    )


def get_package_version(repository_root: Path = REPO_ROOT) -> str:
    manifest = json.loads((repository_root / "packages/core/package.json").read_text())
    return manifest["version"]


def test_typescript_release_metadata_describes_the_lockstep_package_set() -> None:
    version = get_package_version()
    tag = f"typescript/kitaru/v{version}"
    result = run_metadata("--tag", tag)

    assert result.returncode == 0, result.stderr
    metadata = json.loads(result.stdout)
    assert metadata == {
        "version": version,
        "tag": tag,
        "npm_tag": "rc" if "-rc." in version else "latest",
        "prerelease": "-rc." in version,
        "packages": [
            {
                "name": "@zenml-io/kitaru",
                "path": "packages/core",
                "tarball": f"zenml-io-kitaru-{version}.tgz",
            },
            {
                "name": "@zenml-io/kitaru-mastra",
                "path": "packages/mastra",
                "tarball": f"zenml-io-kitaru-mastra-{version}.tgz",
            },
            {
                "name": "@zenml-io/kitaru-vercel-ai",
                "path": "packages/vercel-ai",
                "tarball": f"zenml-io-kitaru-vercel-ai-{version}.tgz",
            },
        ],
    }


def test_typescript_release_metadata_rejects_a_mismatched_tag() -> None:
    version = get_package_version()
    result = run_metadata("--tag", "typescript/kitaru/v999.0.0")

    assert result.returncode == 1
    assert f"does not match package version {version}" in result.stderr


def test_typescript_release_metadata_rejects_version_drift(
    typescript_repo: Path,
) -> None:
    version = get_package_version(typescript_repo)
    manifest_path = typescript_repo / "packages/mastra/package.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["version"] = "999.0.0"
    manifest_path.write_text(json.dumps(manifest))

    result = run_metadata("--repo-root", str(typescript_repo))

    assert result.returncode == 1
    assert f"must share version {version}" in result.stderr


def test_typescript_release_metadata_rejects_adapter_dependency_drift(
    typescript_repo: Path,
) -> None:
    version = get_package_version(typescript_repo)
    manifest_path = typescript_repo / "packages/vercel-ai/package.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["dependencies"]["@zenml-io/kitaru"] = "workspace:^"
    manifest_path.write_text(json.dumps(manifest))

    result = run_metadata("--repo-root", str(typescript_repo))

    assert result.returncode == 1
    assert f"must depend on @zenml-io/kitaru as workspace:{version}" in result.stderr


@pytest.mark.parametrize(
    ("relative_path", "label"),
    (
        ("packages/mastra/package.json", "packages/mastra"),
        (
            "examples/typescript/mastra_support_triage/package.json",
            "examples/typescript/mastra_support_triage",
        ),
    ),
)
def test_typescript_release_metadata_rejects_node_engine_drift(
    typescript_repo: Path, relative_path: str, label: str
) -> None:
    manifest_path = typescript_repo / relative_path
    manifest = json.loads(manifest_path.read_text())
    manifest["engines"]["node"] = ">=26 <27"
    manifest_path.write_text(json.dumps(manifest))

    result = run_metadata("--repo-root", str(typescript_repo))

    assert result.returncode == 1
    assert f"{label} engines.node must match the root package" in result.stderr


def test_typescript_package_metadata_supports_node_24() -> None:
    expected = ">=22.22.0 <23 || >=24 <25 || >=26 <27"

    for manifest_path in TYPESCRIPT_MANIFEST_PATHS:
        relative_path = (
            manifest_path
            if manifest_path == "package.json"
            else f"{manifest_path}/package.json"
        )
        manifest = json.loads((REPO_ROOT / relative_path).read_text())
        assert manifest["engines"]["node"] == expected, relative_path


def test_typescript_release_metadata_classifies_stable_versions(
    typescript_repo: Path,
) -> None:
    stable_version = "1.2.3"
    for package_path in PACKAGE_PATHS:
        manifest_path = typescript_repo / package_path / "package.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["version"] = stable_version
        dependency = manifest.get("dependencies", {}).get("@zenml-io/kitaru")
        if dependency is not None:
            manifest["dependencies"]["@zenml-io/kitaru"] = f"workspace:{stable_version}"
        manifest_path.write_text(json.dumps(manifest))
    result = run_metadata("--repo-root", str(typescript_repo))

    assert result.returncode == 0, result.stderr
    metadata = json.loads(result.stdout)
    assert metadata["version"] == stable_version
    assert metadata["npm_tag"] == "latest"
    assert metadata["prerelease"] is False


def test_typescript_release_workflow_contract() -> None:
    workflow_source = WORKFLOW_PATH.read_text()
    build_source, remaining = workflow_source.split("\n  publish:\n", maxsplit=1)
    publish_source, verify_source = remaining.split(
        "\n  verify-and-release:\n", maxsplit=1
    )

    assert "typescript/kitaru/v*" in workflow_source
    assert "if: github.event_name == 'push'" in publish_source
    assert "needs: build" in publish_source
    assert "needs: [build, publish]" in verify_source
    assert "node scripts/typescript-packages.mjs --tag" in workflow_source
    assert "run: pnpm run generate:check" in build_source
    assert "run: pnpm run test:built" in build_source
    assert "run: pnpm run pack:release:built" in build_source
    assert "uv sync --frozen --extra server --extra cli --extra worker" in build_source
    assert "run: uv run pytest -q tests/typescript" in build_source
    assert "environment: npm-publish" in publish_source
    assert "contents: read\n      id-token: write" in publish_source
    assert "permissions:\n      contents: write" in verify_source
    assert "--provenance" in publish_source
    assert "preflight_package" in publish_source
    assert publish_source.count('"./typescript-dist/zenml-io-kitaru') == 3
    assert "NPM_CONFIG_USERCONFIG" in publish_source
    assert "else\n                view_status=$?" in publish_source
    assert "fi\n              view_status=$?" not in publish_source
    assert "Verify registry installation" in verify_source
    assert "for attempt in $(seq 1 60)" in verify_source
    assert 'npm view "@zenml-io/kitaru@$VERSION" version' in verify_source
    assert 'npm view "@zenml-io/kitaru-mastra@$VERSION" version' in verify_source
    assert 'npm view "@zenml-io/kitaru-vercel-ai@$VERSION" version' in verify_source
    assert 'echo "Waiting for npm publish-time scanning' in verify_source
    assert "sleep 20" in verify_source
    assert verify_source.count("npm install --ignore-scripts") == 1
    oldest_mastra = json.loads(
        (REPO_ROOT / "packages/mastra-compat/oldest/package.json").read_text()
    )["devDependencies"]["@mastra/core"]
    assert f'"@mastra/core@{oldest_mastra}"' in verify_source
    assert 'gh release view "$PACKAGE_TAG"' in verify_source
    assert "gh release upload" in verify_source
    assert "--clobber" in verify_source
    assert publish_source.index(
        "zenml-io-kitaru-${VERSION}.tgz"
    ) < publish_source.index("zenml-io-kitaru-mastra-${VERSION}.tgz")
    assert publish_source.index(
        "zenml-io-kitaru-mastra-${VERSION}.tgz"
    ) < publish_source.index("zenml-io-kitaru-vercel-ai-${VERSION}.tgz")
    assert "name: typescript-distributions" in publish_source
    assert "name: typescript-distributions" in verify_source
    assert publish_source.count("node-version: 22.22.3") == 1
    assert verify_source.count("node-version: 22.22.3") == 1


def test_typescript_ci_owns_cross_language_tests() -> None:
    ci_source = CI_WORKFLOW_PATH.read_text()
    ts_workflow_source = TYPESCRIPT_CI_WORKFLOW_PATH.read_text()
    bridge_source = TYPESCRIPT_BRIDGE_WORKFLOW_PATH.read_text()
    typescript_job = ts_workflow_source.split("\n  typescript:\n", maxsplit=1)[1].split(
        "\n  typescript-node-24:\n", maxsplit=1
    )[0]
    bridge_job = bridge_source.split("\n  typescript-cross-language:\n", maxsplit=1)[1]
    base_matrix = ci_source.split("\n          - name: py311-base\n", maxsplit=1)[
        1
    ].split("\n          - name: py311-cli\n", maxsplit=1)[0]

    base_commands = base_matrix.split("pytest-command:")[1:]
    assert base_commands
    assert all("--ignore=tests/typescript" in command for command in base_commands)
    assert "\n  typescript:\n" not in ci_source
    assert "\n  typescript-node-24:\n" not in ci_source
    assert "\n  typescript-node-26:\n" not in ci_source
    assert "run: pnpm run pack:check:built" in typescript_job
    assert typescript_job.count("pnpm install --frozen-lockfile") == 1
    assert "setup-uv" not in typescript_job
    assert "uv sync" not in typescript_job
    assert "pytest" not in typescript_job
    assert "\n  typescript-ticket-resolver:\n" not in ts_workflow_source
    assert "run: pnpm run build:packages" in bridge_job
    assert "run: uv run pytest -q tests/typescript" in bridge_job
    assert "uv sync --frozen --extra server --extra cli --extra worker" in bridge_job
    assert bridge_job.count("pnpm install --frozen-lockfile") == 1


def test_typescript_ci_filters_pull_requests() -> None:
    workflow_source = TYPESCRIPT_CI_WORKFLOW_PATH.read_text()
    push_block, pr_block = workflow_source.split("\n  pull_request:\n", maxsplit=1)
    pr_header = pr_block.split("\nconcurrency:\n", maxsplit=1)[0]
    typescript_job = workflow_source.split("\n  typescript:\n", maxsplit=1)[1].split(
        "\n  typescript-node-24:\n", maxsplit=1
    )[0]

    assert "branches: [develop]" in push_block
    assert "paths:" not in push_block
    assert (
        "cancel-in-progress: ${{ github.event_name == 'pull_request' }}"
        in workflow_source
    )
    assert "- .github/workflows/ci.yml" not in pr_header
    for expected_path in (
        "- .github/workflows/ci-typescript.yml",
        "- packages/**",
        "- examples/typescript/**",
        "- openapi/**",
        "- docs/book/adapters/mastra.md",
        "- package.json",
        "- pnpm-lock.yaml",
    ):
        assert expected_path in pr_header
    assert "node scripts/benchmark-typescript-ci.mjs" in typescript_job


def test_typescript_bridge_ci_covers_python_and_ticket_resolver() -> None:
    workflow_source = TYPESCRIPT_BRIDGE_WORKFLOW_PATH.read_text()
    push_block, pr_block = workflow_source.split("\n  pull_request:\n", maxsplit=1)
    pr_header = pr_block.split("\nconcurrency:\n", maxsplit=1)[0]
    job = workflow_source.split("\n  typescript-cross-language:\n", maxsplit=1)[1]

    assert "branches: [develop]" in push_block
    assert "paths:" not in push_block
    assert (
        "cancel-in-progress: ${{ github.event_name == 'pull_request' }}"
        in workflow_source
    )
    for expected_path in (
        "- .github/workflows/ci-typescript-bridge.yml",
        "- src/kitaru/api_models/**",
        "- src/kitaru/client/**",
        "- src/kitaru/server/**",
        "- src/kitaru/task/**",
        "- src/kitaru/worker/**",
        "- pyproject.toml",
        "- uv.lock",
        "- tests/conftest.py",
        "- tests/typescript/**",
        "- packages/**",
        "- examples/typescript/**",
        "- openapi/**",
    ):
        assert expected_path in pr_header
    assert "image: postgres:16-alpine" in job
    assert "run: pnpm install --frozen-lockfile" in job
    assert "run: pnpm run build:packages" in job
    for command in (
        "pnpm build",
        "pnpm test",
        "pnpm test:evaluator",
        "pnpm typecheck",
        "pnpm lint",
        "pnpm test:e2e",
    ):
        assert command in job


def test_typescript_ci_validates_node_26_without_services_or_mastra_compat() -> None:
    workflow_source = TYPESCRIPT_CI_WORKFLOW_PATH.read_text()
    job = workflow_source.split("\n  typescript-node-26:\n", maxsplit=1)[1]

    assert (
        "if: ${{ github.event_name != 'pull_request' || "
        "github.event.pull_request.draft == false }}" in job
    )
    assert "fromJSON('[\"26.x\"]')" in job
    assert 'fromJSON(\'["26.0.0", "26.x"]\')' in job
    assert "node-version: ${{ matrix.node-version }}" in job
    assert "name: TypeScript (Node ${{ matrix.node-version }})" not in job
    assert "run: pnpm install --frozen-lockfile" in job
    for command in (
        "pnpm run build:packages",
        "pnpm run test:core:built",
        "pnpm run pack:check:built",
    ):
        assert command in job
    for excluded in (
        "pnpm run generate:check",
        "pnpm run lint",
        "pnpm run typecheck",
        "pnpm run test:built",
        "services:",
        "postgres",
        "setup-uv",
        "uv sync",
        "pytest",
        "test:e2e",
    ):
        assert excluded not in job


def test_typescript_ci_validates_node_24_without_services_or_mastra_compat() -> None:
    workflow_source = TYPESCRIPT_CI_WORKFLOW_PATH.read_text()
    job = workflow_source.split("\n  typescript-node-24:\n", maxsplit=1)[1].split(
        "\n  typescript-node-26:\n", maxsplit=1
    )[0]

    assert (
        "if: ${{ github.event_name != 'pull_request' || "
        "github.event.pull_request.draft == false }}" in job
    )
    assert "fromJSON('[\"24.x\"]')" in job
    assert 'fromJSON(\'["24.0.0", "24.x"]\')' in job
    assert "node-version: ${{ matrix.node-version }}" in job
    assert "run: pnpm install --frozen-lockfile" in job
    for command in (
        "pnpm run build:packages",
        "pnpm run test:core:built",
        "pnpm run pack:check:built",
    ):
        assert command in job
    for excluded in (
        "pnpm run generate:check",
        "pnpm run lint",
        "pnpm run typecheck",
        "pnpm run test:built",
        "services:",
        "postgres",
        "setup-uv",
        "uv sync",
        "pytest",
        "test:e2e",
    ):
        assert excluded not in job
