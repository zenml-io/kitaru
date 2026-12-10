#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
"""Shared asset registration, upload, and exact-resolution helpers."""

import ast
import inspect
import json
import re
import shlex
import uuid
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from packaging.requirements import InvalidRequirement, Requirement
from pydantic import ValidationError

from kitaru.api_models.v1.agent import AgentCreateRequest
from kitaru.api_models.v1.agent_version import AgentVersionCreateRequest
from kitaru.api_models.v1.analyzer import (
    AnalyzerCreateRequest,
    AnalyzerUpdateRequest,
    AnalyzerVersionCreateRequest,
    AnalyzerVersionUpdateRequest,
)
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec
from kitaru.api_models.v1.importer import (
    ImporterCreateRequest,
    ImporterUpdateRequest,
    ImporterVersionCreateRequest,
    ImporterVersionUpdateRequest,
)
from kitaru.api_models.v1.plugin import (
    AnalyzerConfig,
    EvaluatorConfig,
    PackagePluginSource,
    ScriptPluginSource,
)
from kitaru.api_models.v1.replay_config import (
    ReplayOverride,
    ToolPolicy,
)
from kitaru.cli.config import build_api_client, resolve_credential
from kitaru.cli.filters import (
    build_list_params as build_list_params,
)
from kitaru.cli.filters import (
    list_params as list_params,
)
from kitaru.cli.filters import (
    list_validation_error as list_validation_error,
)
from kitaru.cli.filters import (
    parse_filter_option as parse_filter_option,
)
from kitaru.cli.filters import (
    version_list_params as version_list_params,
)
from kitaru.cli.output import CLIError, CommandResult
from kitaru.cli.references import (
    ParentKind,
    ReferenceResolutionError,
    resolve_parent_resource,
)
from kitaru.cli.registration_receipts import build_registration_result
from kitaru.cli.registration_spec import AgentParentSpec as AgentParentSpec
from kitaru.cli.registration_spec import AgentRegistrationSpec as AgentRegistrationSpec
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.credential_store import CredentialStore

_MAX_REQUIREMENT_LENGTH = 255
_RESERVED_PLUGIN_NAMESPACE_PREFIX = "kitaru/"
_MODULE_RE = re.compile(r"^[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*$")
_ATTRIBUTE_RE = re.compile(r"^[A-Za-z_]\w*$")
_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True, slots=True)
class ScriptSource:
    """Validated script bytes read exactly once."""

    path: Path
    content: bytes
    entrypoint: str
    description: str | None = None
    spec: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class PackageSource:
    """Validated pinned package source."""

    requirement: str
    entrypoint: str


PluginSourceInput = ScriptSource | PackageSource


@asynccontextmanager
async def open_client(
    server_url: str,
    credential_store: CredentialStore,
    timeout: float,
) -> AsyncGenerator[KitaruAPIClient]:
    """Open one SDK client using the established credential precedence."""
    credential = resolve_credential(server_url, credential_store)
    client = build_api_client(server_url, credential, credential_store, timeout)
    try:
        yield client
    finally:
        await client.close()


def page_result(page: Page[Any], *, size: int) -> CommandResult:
    """Project an SDK page into the shared CLI list envelope."""
    return CommandResult(
        items=[item.model_dump(mode="json") for item in page.items],
        page={
            "limit": size,
            "next_cursor": page.next_cursor,
            "truncated": page.next_cursor is not None,
        },
    )


async def resolve_asset(resource: Any, reference: str, label: str) -> Any:
    """Resolve one parent through the shared bounded reference helper."""
    try:
        kind = ParentKind(label.lower())
    except ValueError as error:
        raise CLIError(
            "internal_error", f"Unsupported asset kind {label!r}."
        ) from error
    try:
        return await resolve_parent_resource(resource, kind, reference)
    except ReferenceResolutionError as error:
        raise CLIError(
            error.code,
            error.message,
            details=error.details,
        ) from error


def parse_version_reference(reference: str, label: str) -> tuple[str, int | str]:
    """Parse ``PARENT@VERSION`` with optional ``latest`` reads."""
    parent, separator, version = reference.rpartition("@")
    if not separator or not parent or not version:
        raise CLIError(
            "invalid_arguments",
            f"{label} version reference must be PARENT@VERSION.",
        )
    if version == "latest":
        return parent, version
    try:
        number = int(version)
    except ValueError as error:
        raise CLIError(
            "invalid_arguments",
            f"{label} version must be a positive integer or 'latest'.",
        ) from error
    if number < 1 or str(number) != version:
        raise CLIError(
            "invalid_arguments",
            f"{label} version must be a canonical positive integer or 'latest'.",
        )
    return parent, number


async def get_agent_version(client: Any, reference: str) -> tuple[Any, Any]:
    """Resolve an agent and one exact server-assigned version."""
    parent_reference, requested = parse_version_reference(reference, "Agent")
    agent = await resolve_asset(client.agents, parent_reference, "Agent")
    version = agent.latest_version if requested == "latest" else requested
    matches = [
        item
        async for item in client.agents.iter_versions(agent.id)
        if item.version == version
    ]
    if not matches:
        raise CLIError("not_found", f"Agent {agent.name!r} has no version {version}.")
    if len(matches) > 1:
        raise CLIError(
            "conflict",
            f"Agent {agent.name!r} has multiple records for version {version}.",
            details={"ids": [str(item.id) for item in matches]},
        )
    return agent, matches[0]


async def get_plugin_version(
    resource: Any, reference: str, label: str
) -> tuple[Any, Any]:
    """Resolve an importer/evaluator and one exact server-assigned version."""
    parent_reference, requested = parse_version_reference(reference, label)
    parent = await resolve_asset(resource, parent_reference, label)
    version = parent.latest_version if requested == "latest" else requested
    item = await resource.get_version(parent.id, version)
    return parent, item


def parse_env(values: list[str]) -> dict[str, str]:
    """Parse repeatable ``KEY=VALUE`` environment options."""
    result: dict[str, str] = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not separator or not _ENV_RE.fullmatch(key):
            raise CLIError(
                "invalid_arguments",
                f"Invalid environment value {value!r}; use KEY=VALUE.",
            )
        if key in result:
            raise CLIError(
                "invalid_arguments", f"Environment key {key!r} was repeated."
            )
        result[key] = item
    return result


def prepare_plugin_source(
    *, script: Path | None, package: str | None, entrypoint: str | None
) -> PluginSourceInput:
    """Validate exactly one script or package plugin source locally."""
    if (script is None) == (package is None):
        raise CLIError(
            "invalid_arguments", "Exactly one of --script or --package is required."
        )
    if entrypoint is None or not entrypoint.strip():
        raise CLIError("invalid_arguments", "--entrypoint is required.")
    if script is not None:
        return validate_script_source(script, entrypoint)
    assert package is not None
    return validate_package_source(package, entrypoint)


def validate_script_source(path: Path, entrypoint: str) -> ScriptSource:
    """Read and validate a Python script without executing it."""
    if not path.exists() or not path.is_file():
        raise CLIError(
            "invalid_arguments", f"Script {str(path)!r} is not a regular file."
        )
    if not _ATTRIBUTE_RE.fullmatch(entrypoint):
        raise CLIError(
            "invalid_arguments",
            "Script entrypoint must be one top-level attribute name.",
        )
    try:
        content = path.read_bytes()
        text = content.decode("utf-8")
        tree = ast.parse(text, filename=str(path))
    except (OSError, UnicodeError, SyntaxError) as error:
        raise CLIError(
            "invalid_arguments", f"Invalid script {str(path)!r}: {error}"
        ) from error
    names = _top_level_names(tree)
    if entrypoint not in names:
        raise CLIError(
            "invalid_arguments",
            f"Script {str(path)!r} has no top-level attribute {entrypoint!r}.",
        )
    return ScriptSource(
        path=path,
        content=content,
        entrypoint=entrypoint,
        description=_extract_script_description(tree),
        spec=_extract_script_spec(tree, path),
    )


def validate_package_source(requirement: str, entrypoint: str) -> PackageSource:
    """Validate one pinned PEP 508 requirement without importing it."""
    validate_module_entrypoint(entrypoint)
    if len(requirement) > _MAX_REQUIREMENT_LENGTH:
        raise CLIError(
            "invalid_arguments",
            f"Package requirement exceeds {_MAX_REQUIREMENT_LENGTH} characters.",
        )
    try:
        parsed = Requirement(requirement)
    except InvalidRequirement as error:
        raise CLIError(
            "invalid_arguments", f"Invalid package requirement: {error}"
        ) from error
    specifiers = list(parsed.specifier)
    pinned = (
        parsed.url is None
        and parsed.marker is None
        and len(specifiers) == 1
        and specifiers[0].operator == "=="
        and "*" not in specifiers[0].version
    )
    if not pinned:
        raise CLIError(
            "invalid_arguments",
            "--package must have one exact == version without a marker or URL.",
        )
    return PackageSource(requirement=str(parsed), entrypoint=entrypoint)


def validate_module_entrypoint(reference: str) -> tuple[str, str]:
    """Validate a top-level ``MODULE:ATTRIBUTE`` reference."""
    module, separator, attribute = reference.partition(":")
    if (
        not separator
        or ":" in attribute
        or not _MODULE_RE.fullmatch(module)
        or not _ATTRIBUTE_RE.fullmatch(attribute)
    ):
        raise CLIError(
            "invalid_arguments",
            f"Invalid entrypoint {reference!r}; expected MODULE:ATTRIBUTE.",
        )
    return module, attribute


def parse_json_object(value: str | None, *, option: str) -> dict[str, Any]:
    """Parse a JSON object option."""
    if value is None:
        return {}
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise CLIError(
            "invalid_arguments", f"{option} is not valid JSON: {error}"
        ) from error
    if not isinstance(parsed, dict):
        raise CLIError("invalid_arguments", f"{option} must contain a JSON object.")
    return parsed


def read_json_object(path: Path | None, *, option: str) -> dict[str, Any] | None:
    """Read a JSON object from a local file."""
    if path is None:
        return None
    return load_spec_document(path, label=option)


def parse_replay_override(value: str, *, option: str) -> ReplayOverride:
    """Parse an inline replay override using the existing API model."""
    return ReplayOverride.model_validate(parse_json_object(value, option=option))


def parse_tool_policy(value: str, *, option: str) -> ToolPolicy:
    """Parse an inline tool policy using the existing API model."""
    return ToolPolicy.model_validate(parse_json_object(value, option=option))


async def resolve_evaluator_configs(
    client: Any,
    evaluator_tokens: Sequence[str],
    parameter_entries: Sequence[str],
    connection_entries: Sequence[str] = (),
) -> tuple[list[EvaluatorConfig], list[dict[str, Any]], list[uuid.UUID]]:
    """Resolve exact evaluator configurations and bounded identities."""
    if not evaluator_tokens:
        raise CLIError("invalid_arguments", "Provide at least one --evaluator.")
    if len(set(evaluator_tokens)) != len(evaluator_tokens):
        raise CLIError("invalid_arguments", "Each --evaluator token must be unique.")

    selected = set(evaluator_tokens)
    params_by_token: dict[str, dict[str, Any]] = {}
    for entry in parameter_entries:
        token, separator, value = entry.partition("=")
        if not separator or not token:
            raise CLIError(
                "invalid_arguments",
                "--evaluator-params must be EVALUATOR@VERSION=JSON_OBJECT.",
            )
        if token not in selected:
            raise CLIError(
                "invalid_arguments",
                f"--evaluator-params token {token!r} is not a selected evaluator.",
            )
        if token in params_by_token:
            raise CLIError(
                "invalid_arguments",
                f"Parameters for evaluator token {token!r} were provided "
                "more than once.",
            )
        params_by_token[token] = parse_json_object(value, option="--evaluator-params")

    connections_by_token: dict[str, Any] = {}
    for entry in connection_entries:
        token, separator, reference = entry.partition("=")
        if not separator or not token or not reference:
            raise CLIError(
                "invalid_arguments",
                "--evaluator-connection must be EVALUATOR@VERSION=CONNECTION.",
            )
        if token not in selected:
            raise CLIError(
                "invalid_arguments",
                f"--evaluator-connection token {token!r} is not a selected evaluator.",
            )
        if token in connections_by_token:
            raise CLIError(
                "invalid_arguments",
                f"Connection for evaluator token {token!r} was provided more than "
                "once.",
            )
        connections_by_token[token] = await resolve_asset(
            client.connections, reference, "Connection"
        )

    configs: list[EvaluatorConfig] = []
    identities: list[dict[str, Any]] = []
    version_ids: list[uuid.UUID] = []
    seen_versions: set[uuid.UUID] = set()
    for token in evaluator_tokens:
        parent, version = await get_plugin_version(
            client.evaluators, token, "Evaluator"
        )
        if version.id in seen_versions:
            raise CLIError(
                "invalid_arguments",
                "Different evaluator tokens resolved to the same evaluator version.",
            )
        seen_versions.add(version.id)
        version_ids.append(version.id)
        connection = connections_by_token.get(token)
        configs.append(
            EvaluatorConfig(
                evaluator=parent.name,
                version=version.version,
                params=params_by_token.get(token, {}),
                connection_id=None if connection is None else connection.id,
            )
        )
        identity = {
            "id": str(parent.id),
            "name": parent.name,
            "version_id": str(version.id),
            "version": version.version,
        }
        if connection is not None:
            identity["connection"] = {
                "id": str(connection.id),
                "name": connection.name,
            }
        identities.append(identity)
    return configs, identities, version_ids


async def resolve_analyzer_configs(
    client: Any,
    analyzer_tokens: Sequence[str],
    parameter_entries: Sequence[str],
    connection_entries: Sequence[str] = (),
) -> tuple[list[AnalyzerConfig], list[dict[str, Any]], list[uuid.UUID]]:
    """Resolve exact analyzer configurations and bounded identities."""
    if not analyzer_tokens:
        raise CLIError("invalid_arguments", "Provide at least one --analyzer.")
    if len(set(analyzer_tokens)) != len(analyzer_tokens):
        raise CLIError("invalid_arguments", "Each --analyzer token must be unique.")

    selected = set(analyzer_tokens)
    params_by_token: dict[str, dict[str, Any]] = {}
    for entry in parameter_entries:
        token, separator, value = entry.partition("=")
        if not separator or not token:
            raise CLIError(
                "invalid_arguments",
                "--analyzer-params must be ANALYZER@VERSION=JSON_OBJECT.",
            )
        if token not in selected:
            raise CLIError(
                "invalid_arguments",
                f"--analyzer-params token {token!r} is not a selected analyzer.",
            )
        if token in params_by_token:
            raise CLIError(
                "invalid_arguments",
                f"Parameters for analyzer token {token!r} were provided more than "
                "once.",
            )
        params_by_token[token] = parse_json_object(value, option="--analyzer-params")

    connections_by_token: dict[str, Any] = {}
    for entry in connection_entries:
        token, separator, reference = entry.partition("=")
        if not separator or not token or not reference:
            raise CLIError(
                "invalid_arguments",
                "--analyzer-connection must be ANALYZER@VERSION=CONNECTION.",
            )
        if token not in selected:
            raise CLIError(
                "invalid_arguments",
                f"--analyzer-connection token {token!r} is not a selected analyzer.",
            )
        if token in connections_by_token:
            raise CLIError(
                "invalid_arguments",
                f"Connection for analyzer token {token!r} was provided more than once.",
            )
        connections_by_token[token] = await resolve_asset(
            client.connections, reference, "Connection"
        )

    configs: list[AnalyzerConfig] = []
    identities: list[dict[str, Any]] = []
    version_ids: list[uuid.UUID] = []
    seen_versions: set[uuid.UUID] = set()
    for token in analyzer_tokens:
        parent, version = await get_plugin_version(client.analyzers, token, "Analyzer")
        if version.id in seen_versions:
            raise CLIError(
                "invalid_arguments",
                "Different analyzer tokens resolved to the same analyzer version.",
            )
        seen_versions.add(version.id)
        version_ids.append(version.id)
        connection = connections_by_token.get(token)
        configs.append(
            AnalyzerConfig(
                analyzer=parent.name,
                version=version.version,
                params=params_by_token.get(token, {}),
                connection_id=None if connection is None else connection.id,
            )
        )
        identity = {
            "id": str(parent.id),
            "name": parent.name,
            "version_id": str(version.id),
            "version": version.version,
        }
        if connection is not None:
            identity["connection"] = {
                "id": str(connection.id),
                "name": connection.name,
            }
        identities.append(identity)
    return configs, identities, version_ids


async def upload_plugin_source(
    client: Any, source: PluginSourceInput
) -> tuple[ScriptPluginSource | PackagePluginSource, Any | None]:
    """Upload script bytes when needed and build an API plugin source."""
    if isinstance(source, PackageSource):
        return (
            PackagePluginSource(
                requirement=source.requirement, entrypoint=source.entrypoint
            ),
            None,
        )
    blob = await client.blobs.upload(
        source.content,
        media_type="text/x-python",
        filename=source.path.name,
    )
    return ScriptPluginSource(blob_id=blob.id, entrypoint=source.entrypoint), blob


async def register_agent(
    client: Any,
    parent_request: AgentCreateRequest,
    version_request: AgentVersionCreateRequest,
) -> CommandResult:
    """Create an agent parent followed by its initial version."""
    parent = await client.agents.create(parent_request)
    try:
        version = await client.agents.create_version(parent.id, version_request)
    except Exception as error:
        raise _partial_failure(
            "agent",
            parent,
            error,
            hint=(
                f"The agent exists. Retry with `kitaru agent version register "
                f"{shlex.quote(str(parent.id))} ...`."
            ),
        ) from error
    return await build_registration_result("agent", client.agents, parent, version)


async def register_agent_version(
    client: Any,
    reference: str,
    request: AgentVersionCreateRequest,
    idempotency_key: str | None = None,
) -> CommandResult:
    """Resolve an agent and create its next server-assigned version."""
    parent = await resolve_asset(client.agents, reference, "Agent")
    version = await client.agents.create_version(
        parent.id, request, idempotency_key=idempotency_key
    )
    return await build_registration_result("agent", client.agents, parent, version)


async def register_plugin(
    client: Any,
    *,
    kind: str,
    parent_request: ImporterCreateRequest
    | EvaluatorCreateRequest
    | AnalyzerCreateRequest,
    source: PluginSourceInput,
    display_version: str | None,
    spec: EvaluatorSpec | None = None,
    version_description: str | None = None,
) -> CommandResult:
    """Create a plugin parent, upload if needed, then create a version."""
    resource = get_plugin_resource(client, kind)
    parent = await resource.create(parent_request)
    blob = None
    try:
        plugin_source, blob = await upload_plugin_source(client, source)
        version = await resource.create_version(
            parent.id,
            build_plugin_version_request(
                kind,
                plugin_source,
                display_version=display_version,
                spec=spec,
                description=version_description,
            ),
        )
    except Exception as error:
        raise _partial_failure(
            kind,
            parent,
            error,
            blob=blob,
            hint=(
                f"The {kind} exists. Retry with `kitaru {kind} version register "
                f"{shlex.quote(str(parent.id))} ...`."
            ),
        ) from error
    return await build_registration_result(kind, resource, parent, version, blob=blob)


async def register_plugin_version(
    client: Any,
    *,
    kind: str,
    reference: str,
    source: PluginSourceInput,
    display_version: str | None,
    description: str | None = None,
    idempotency_key: str | None = None,
    spec: EvaluatorSpec | None = None,
    version_description: str | None = None,
) -> CommandResult:
    """Resolve a plugin parent, upload if needed, and create a version."""
    resource = get_plugin_resource(client, kind)
    parent = await resolve_asset(resource, reference, kind.title())
    reject_builtin_plugin(parent, kind)
    plugin_source, blob = await upload_plugin_source(client, source)
    try:
        version = await resource.create_version(
            parent.id,
            build_plugin_version_request(
                kind,
                plugin_source,
                display_version=display_version,
                spec=spec,
                description=version_description,
            ),
            idempotency_key=idempotency_key,
        )
    except Exception as error:
        if blob is None:
            raise
        raise _partial_failure(
            kind,
            parent,
            error,
            blob=blob,
            hint="The blob is stored and may be reused; no version was created.",
            parent_created=False,
        ) from error
    if description is not None:
        update_request = get_plugin_update_request_type(kind)(description=description)
        try:
            parent = await resource.update(parent.id, update_request)
        except Exception as error:
            details: dict[str, Any] = {
                "asset_type": kind,
                "parent": {"id": str(parent.id)},
                "version": {
                    "completed": True,
                    "id": str(version.id),
                    "version": version.version,
                },
                "parent_update": {"completed": False},
                "cause": str(error),
            }
            if blob is not None:
                details["blob"] = {"completed": True, "id": str(blob.id)}
            raise CLIError(
                "partial_failure",
                f"Created {kind} version {version.version} but failed to update "
                "the parent description.",
                details=details,
                hint=(
                    f"Version {version.version} exists. Retry the description update "
                    f"with `kitaru {kind} update {shlex.quote(str(parent.id))} "
                    "--description ...`."
                ),
            ) from error
    return await build_registration_result(kind, resource, parent, version, blob=blob)


def plugin_parent_request(
    kind: str,
    name: str,
    *,
    description: str | None,
    provider: str | None,
    metadata: str | None,
    agent_id: uuid.UUID | None,
    connection_schema: Path | None = None,
) -> ImporterCreateRequest | EvaluatorCreateRequest | AnalyzerCreateRequest:
    """Build one kind-specific plugin parent request."""
    if agent_id is not None and kind != "evaluator":
        raise CLIError(
            "invalid_arguments", "--agent/--agent-id is only valid for evaluators."
        )
    kwargs: dict[str, Any] = {
        "name": name,
        "description": description,
        "provider": provider,
        "metadata": parse_json_object(metadata, option="--metadata"),
        "connection_schema": read_json_object(
            connection_schema, option="--connection-schema"
        ),
    }
    if kind == "importer":
        return ImporterCreateRequest(**kwargs)
    if kind == "analyzer":
        return AnalyzerCreateRequest(**kwargs)
    return EvaluatorCreateRequest(**kwargs, agent_id=agent_id)


def load_spec_document(path: Path, label: str = "Spec") -> dict[str, Any]:
    """Read one YAML or JSON mapping."""
    if not path.exists() or not path.is_file():
        raise CLIError(
            "invalid_arguments", f"{label} {str(path)!r} is not a regular file."
        )
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError) as error:
        raise CLIError(
            "invalid_arguments", f"Could not read {label} {str(path)!r}: {error}"
        ) from error
    if not isinstance(data, dict):
        raise CLIError(
            "invalid_arguments", f"{label} must contain one mapping document."
        )
    return data


def resolve_evaluator_spec(
    source: PluginSourceInput, spec_file: Path | None
) -> EvaluatorSpec:
    """Read an evaluator version's spec from --spec or the script's SPEC literal.

    Args:
        source: Validated plugin source.
        spec_file: YAML or JSON spec file passed with --spec.

    Raises:
        CLIError: No spec is given, or the spec is invalid.

    Returns:
        Validated evaluator spec.
    """
    if spec_file is not None:
        document = load_spec_document(spec_file, "Spec file")
    elif isinstance(source, ScriptSource) and source.spec is not None:
        document = source.spec
    else:
        hint = (
            "add a top-level SPEC = {...} literal to the script or pass --spec FILE"
            if isinstance(source, ScriptSource)
            else "pass --spec FILE"
        )
        raise CLIError(
            "invalid_arguments",
            f"Evaluator versions must declare the results they return: {hint}.",
        )
    try:
        return EvaluatorSpec.model_validate(document)
    except ValidationError as error:
        raise CLIError(
            "invalid_arguments", f"Invalid evaluator spec: {error}"
        ) from error


def build_plugin_version_request(
    kind: str,
    source: ScriptPluginSource | PackagePluginSource,
    *,
    display_version: str | None,
    spec: EvaluatorSpec | None,
    description: str | None = None,
) -> (
    ImporterVersionCreateRequest
    | EvaluatorVersionCreateRequest
    | AnalyzerVersionCreateRequest
):
    """Build the version create request for one plugin kind."""
    if kind == "evaluator":
        assert spec is not None
        return EvaluatorVersionCreateRequest(
            source=source,
            display_version=display_version,
            spec=spec,
            description=description,
        )
    if kind == "importer":
        return ImporterVersionCreateRequest(
            source=source, display_version=display_version, description=description
        )
    if kind == "analyzer":
        return AnalyzerVersionCreateRequest(
            source=source, display_version=display_version, description=description
        )
    raise ValueError(f"Unsupported plugin kind {kind!r}")


def _extract_script_spec(tree: ast.Module, path: Path) -> dict[str, Any] | None:
    """Read a top-level SPEC literal from a script without executing it.

    Args:
        tree: Parsed script.
        path: Script path, for messages.

    Raises:
        CLIError: SPEC is not a literal mapping.

    Returns:
        The SPEC mapping, None when the script defines none.
    """
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names = [node.target.id]
        else:
            continue
        if "SPEC" not in names or node.value is None:
            continue
        try:
            value = ast.literal_eval(node.value)
        except (ValueError, SyntaxError) as error:
            raise CLIError(
                "invalid_arguments",
                f"SPEC in {str(path)!r} must be a literal mapping: {error}",
            ) from error
        if not isinstance(value, dict):
            raise CLIError(
                "invalid_arguments", f"SPEC in {str(path)!r} must be a mapping."
            )
        return value
    return None


def _extract_script_description(tree: ast.Module) -> str | None:
    """Extract a static DESCRIPTION string or module docstring from an AST."""
    description_attr: str | None = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            if any(
                isinstance(target, ast.Name) and target.id == "DESCRIPTION"
                for target in node.targets
            ):
                description_attr = _extract_string_constant(node.value)
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "DESCRIPTION"
            and node.value is not None
        ):
            description_attr = _extract_string_constant(node.value)
    if description_attr is not None:
        return description_attr
    docstring = ast.get_docstring(tree, clean=True)
    if docstring is None:
        return None
    cleaned = docstring.strip()
    return cleaned or None


def _extract_string_constant(node: ast.expr) -> str | None:
    """Return a cleaned nonblank string when an AST node is a string literal."""
    if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
        return None
    cleaned = inspect.cleandoc(node.value).strip()
    return cleaned or None


def reject_builtin_plugin(parent: Any, kind: str) -> None:
    """Raise a forbidden CLI error when targeting a built-in kitaru/ plugin."""
    if isinstance(parent.name, str) and parent.name.startswith(
        _RESERVED_PLUGIN_NAMESPACE_PREFIX
    ):
        raise CLIError(
            "forbidden",
            f"{parent.name} is a built-in {kind} and is read-only. "
            f"Register your own {kind} under a new name with "
            f"`kitaru {kind} register`.",
        )


def get_plugin_update_request_type(
    kind: str,
) -> type[ImporterUpdateRequest | EvaluatorUpdateRequest | AnalyzerUpdateRequest]:
    """Return the update request type for one plugin kind."""
    if kind == "importer":
        return ImporterUpdateRequest
    if kind == "evaluator":
        return EvaluatorUpdateRequest
    if kind == "analyzer":
        return AnalyzerUpdateRequest
    raise ValueError(f"Unsupported plugin kind {kind!r}")


def get_plugin_version_update_request_type(
    kind: str,
) -> type[
    ImporterVersionUpdateRequest
    | EvaluatorVersionUpdateRequest
    | AnalyzerVersionUpdateRequest
]:
    """Return the version update request type for one plugin kind."""
    if kind == "importer":
        return ImporterVersionUpdateRequest
    if kind == "evaluator":
        return EvaluatorVersionUpdateRequest
    if kind == "analyzer":
        return AnalyzerVersionUpdateRequest
    raise ValueError(f"Unsupported plugin kind {kind!r}")


def _top_level_names(tree: ast.Module) -> set[str]:
    """Return names bound by top-level statements without executing them."""
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
    return names


def get_plugin_resource(client: Any, kind: str) -> Any:
    """Return the SDK resource for one plugin kind."""
    if kind == "importer":
        return client.importers
    if kind == "evaluator":
        return client.evaluators
    if kind == "analyzer":
        return client.analyzers
    raise ValueError(f"Unsupported plugin kind {kind!r}")


def _partial_failure(
    kind: str,
    parent: Any,
    error: Exception,
    *,
    blob: Any | None = None,
    hint: str,
    parent_created: bool = True,
) -> CLIError:
    """Describe completed registration phases without deleting remote state."""
    details: dict[str, Any] = {
        "asset_type": kind,
        "parent": {"completed": True, "id": str(parent.id)}
        if parent_created
        else {"id": str(parent.id)},
        "version": {"completed": False},
        "cause": str(error),
    }
    if blob is not None:
        details["blob"] = {"completed": True, "id": str(blob.id)}
    message = (
        f"Created the {kind} parent but did not complete registration."
        if parent_created
        else f"Uploaded the {kind} script blob but could not create the version."
    )
    return CLIError("partial_failure", message, details=details, hint=hint)
