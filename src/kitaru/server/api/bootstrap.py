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
"""Default account, default plugin, and server id bootstrap at server startup."""

import logging
import uuid

from pydantic import BaseModel, Field, SecretStr

from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.base import FrozenModel
from kitaru.server.adapters.auth.passwords import BcryptPasswordHasher
from kitaru.server.adapters.permissions.admin_flag import AdminFlagPermissionProvider
from kitaru.server.api.default_evaluator_specs import DEFAULT_EVALUATOR_SPECS
from kitaru.server.application.interfaces.account_repository import AccountRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.server_settings_repository import (
    ServerSettingsRepository,
)
from kitaru.server.application.services.account_service import AccountService
from kitaru.server.application.services.permission_service import PermissionService
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.names import RESERVED_NAMESPACE
from kitaru.server.domain.plugin import (
    DuplicatePluginName,
    DuplicatePluginVersion,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginNotFound,
    PluginVersion,
)

logger = logging.getLogger(__name__)


async def ensure_server_id(
    repository: ServerSettingsRepository, configured_id: uuid.UUID | None
) -> uuid.UUID:
    """Persist the server id on first startup and load it after.

    Args:
        repository: Server settings repository.
        configured_id: Configured server id, None generates one.

    Returns:
        Stored server id.
    """
    return await repository.ensure_server_id(configured_id or uuid.uuid4())


async def ensure_default_account(
    repository: AccountRepository,
    name: str,
    password: str | None,
    analytics: ServerAnalytics | None = None,
) -> None:
    """Create the default account when it does not exist.

    Args:
        repository: Account repository.
        name: Account name.
        password: Login password, hashed before storage.
        analytics: Analytics tracker, None skips tracking.
    """
    account_service = AccountService(
        repository=repository,
        password_hasher=BcryptPasswordHasher(),
        permission_service=PermissionService(AdminFlagPermissionProvider()),
        analytics=analytics,
    )
    await account_service.ensure_account(name, password)


class LangfuseConnection(BaseModel):
    """Langfuse connection."""

    LANGFUSE_PUBLIC_KEY: SecretStr
    LANGFUSE_SECRET_KEY: SecretStr
    LANGFUSE_BASE_URL: str = Field(
        default="https://cloud.langfuse.com", description="Langfuse host."
    )


class LangsmithConnection(BaseModel):
    """LangSmith connection."""

    LANGSMITH_API_KEY: SecretStr
    LANGSMITH_ENDPOINT: str = Field(
        default="https://api.smith.langchain.com", description="LangSmith host."
    )
    LANGSMITH_PROJECT: str | None = Field(
        default=None, description="LangSmith project the runs belong to."
    )


class BraintrustConnection(BaseModel):
    """Braintrust connection."""

    BRAINTRUST_API_KEY: SecretStr
    BRAINTRUST_API_URL: str = Field(
        default="https://api.braintrust.dev", description="Braintrust host."
    )


class LogfireConnection(BaseModel):
    """Logfire connection."""

    LOGFIRE_READ_TOKEN: SecretStr


class MlflowConnection(BaseModel):
    """MLflow connection."""

    MLFLOW_TRACKING_URI: str = Field(description="MLflow tracking server URL.")
    # An optional secret gets writeOnly only inside its anyOf branch, so the
    # property repeats it for clients that read secrecy from the property.
    MLFLOW_TRACKING_TOKEN: SecretStr | None = Field(
        default=None,
        description="Bearer token for an authenticated tracking server.",
        json_schema_extra={"writeOnly": True, "format": "password"},
    )
    MLFLOW_TRACKING_USERNAME: str | None = Field(
        default=None, description="Username for a basic-auth tracking server."
    )
    MLFLOW_TRACKING_PASSWORD: SecretStr | None = Field(
        default=None,
        description="Password for a basic-auth tracking server.",
        json_schema_extra={"writeOnly": True, "format": "password"},
    )
    MLFLOW_EXPERIMENT_ID: str | None = Field(
        default=None, description="Experiment searched by time-window imports."
    )


class PhoenixConnection(BaseModel):
    """Phoenix connection."""

    PHOENIX_API_KEY: SecretStr
    PHOENIX_COLLECTOR_ENDPOINT: str = Field(description="Phoenix collector host.")
    PHOENIX_PROJECT: str | None = Field(
        default=None, description="Phoenix project the traces belong to."
    )


class OpenAIConnection(BaseModel):
    """OpenAI connection."""

    OPENAI_API_KEY: SecretStr


class DefaultPluginDefinition(FrozenModel):
    """Default plugin definition."""

    kind: PluginKind
    name: str
    description: str
    provider: str | None
    logo_url: str | None = None
    entrypoint: str
    requirement: str
    display_version: str
    connection_schema: type[BaseModel] | None = None


DEFAULT_PLUGIN_DEFINITIONS: tuple[DefaultPluginDefinition, ...] = (
    DefaultPluginDefinition(
        kind=PluginKind.ANALYZER,
        name="kitaru/post-import-insights",
        description="Generate deterministic insights from imported sessions.",
        provider=None,
        entrypoint="kitaru_post_import_insights.analyzer:analyze_post_import_sessions",
        requirement="kitaru-post-import-insights==0.6.0",
        display_version="0.6.0",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.ANALYZER,
        name="kitaru/openai-post-import-insights",
        description=(
            "Generate insights selected and edited by OpenAI from imported sessions."
        ),
        provider="openai",
        entrypoint="kitaru_post_import_insights.analyzer:analyze_openai_post_import_sessions",
        requirement="kitaru-post-import-insights[openai]==0.6.0",
        display_version="0.6.0",
        connection_schema=OpenAIConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.ANALYZER,
        name="kitaru/openai-session-findings",
        description=(
            "Find problems in imported sessions with OpenAI and verify each one "
            "on every session."
        ),
        provider="openai",
        entrypoint=(
            "kitaru_post_import_insights.session_findings:analyze_session_findings"
        ),
        requirement="kitaru-post-import-insights[openai]==0.6.0",
        display_version="0.6.0",
        connection_schema=OpenAIConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/braintrust",
        description="Import Braintrust project-log and UI exports.",
        provider="braintrust",
        entrypoint="kitaru_braintrust_importer.importer:importer",
        requirement="kitaru-braintrust-importer==0.5.0",
        display_version="0.5.0",
        connection_schema=BraintrustConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/kitaru-jsonl",
        description="Import sessions matching the Kitaru JSONL contract.",
        provider="kitaru-jsonl",
        entrypoint="kitaru_jsonl_importer.importer:parse",
        requirement="kitaru-jsonl-importer==0.2.0",
        display_version="0.2.0",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/langfuse",
        description="Import Langfuse JSON and JSONL trace exports.",
        provider="langfuse",
        entrypoint="kitaru_langfuse_importer.importer:importer",
        requirement="kitaru-langfuse-importer==0.6.0",
        display_version="0.6.0",
        connection_schema=LangfuseConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/logfire",
        description="Import Logfire records-query JSON and NDJSON exports.",
        provider="logfire",
        entrypoint="kitaru_logfire_importer.importer:importer",
        requirement="kitaru-logfire-importer==0.5.1",
        display_version="0.5.1",
        connection_schema=LogfireConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/langsmith",
        description="Import LangSmith run-query and bulk-export records.",
        provider="langsmith",
        entrypoint="kitaru_langsmith_importer.importer:importer",
        requirement="kitaru-langsmith-importer==0.6.0",
        display_version="0.6.0",
        connection_schema=LangsmithConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/mlflow",
        description="Import MLflow trace exports and tracking server traces.",
        provider="mlflow",
        entrypoint="kitaru_mlflow_importer.importer:importer",
        requirement="kitaru-mlflow-importer==0.2.0",
        display_version="0.2.0",
        connection_schema=MlflowConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.IMPORTER,
        name=f"{RESERVED_NAMESPACE}/phoenix",
        description="Import Arize Phoenix JSON and JSONL trace exports.",
        provider="phoenix",
        entrypoint="kitaru_phoenix_importer.importer:importer",
        requirement="kitaru-phoenix-importer==0.5.0",
        display_version="0.5.0",
        connection_schema=PhoenixConnection,
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/cost",
        description="Report the total recorded session cost.",
        provider=None,
        entrypoint="kitaru_evaluator.basic:cost",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/latency",
        description="Measure session wall-clock duration.",
        provider=None,
        entrypoint="kitaru_evaluator.basic:latency",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/tool-call-patterns",
        description="Count repeated calls to the same tool.",
        provider=None,
        entrypoint="kitaru_evaluator.basic:tool_call_patterns",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/session-diagnostics",
        description="Check session completeness and internal consistency.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:session_diagnostics",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/output-contract",
        description="Check output against exact and structural rules.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:output_contract",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/trajectory-signals",
        description="Report repetition, failed retries, and short tool cycles.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:trajectory_signals",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/tool-health",
        description="Report recorded tool failures and result anomalies.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:tool_health",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/timing-profile",
        description="Report recorded wall-clock and node timing.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:timing_profile",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/resource-budget",
        description="Apply configured ceilings to recorded resource use.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:resource_budget",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/tool-policy",
        description="Apply exact tool requirements, prohibitions, and limits.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:tool_policy",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/llm-call-signals",
        description="Report LLM failures, repetition, and metadata coverage.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:llm_call_signals",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/model-policy",
        description="Apply exact model and provider rules.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:model_policy",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
    DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/workflow-conformance",
        description="Compare recorded tool order with a configured workflow.",
        provider=None,
        entrypoint="kitaru_evaluator.deterministic:workflow_conformance",
        requirement="kitaru-evaluator==0.3.1",
        display_version="0.3.1",
    ),
)


async def _get_or_create_plugin(
    repository: PluginRepository, definition: DefaultPluginDefinition
) -> Plugin:
    """Load a default plugin, creating it ownerless on first startup.

    Args:
        repository: Plugin repository.
        definition: Default plugin definition.

    Returns:
        Stored plugin.
    """
    connection_schema = (
        None
        if definition.connection_schema is None
        else definition.connection_schema.model_json_schema()
    )
    try:
        plugin = await repository.get_by_name(definition.kind, definition.name)
    except PluginNotFound:
        pass
    else:
        if plugin.connection_schema != connection_schema:
            plugin.update_connection_schema(connection_schema)
            plugin = await repository.update(plugin)
            logger.info(
                "Updated the connection schema of default plugin %s.", definition.name
            )
        return plugin
    try:
        plugin = await repository.create(
            Plugin(
                owner_id=None,
                kind=definition.kind,
                name=definition.name,
                description=definition.description,
                provider=definition.provider,
                logo_url=definition.logo_url,
                metadata={},
                connection_schema=connection_schema,
            )
        )
        logger.info("Created default plugin %s.", definition.name)
        return plugin
    except DuplicatePluginName:
        return await repository.get_by_name(definition.kind, definition.name)


async def register_default_plugins(repository: PluginRepository) -> None:
    """Create the configured default plugins.

    Args:
        repository: Plugin repository.
    """
    for definition in DEFAULT_PLUGIN_DEFINITIONS:
        plugin = await _get_or_create_plugin(repository, definition)
        source = PackagePluginSource(
            requirement=definition.requirement,
            entrypoint=definition.entrypoint,
        )
        spec = DEFAULT_EVALUATOR_SPECS.get(definition.name)
        if plugin.latest_version:
            latest = await repository.get_version(plugin.id, plugin.latest_version)
            if latest.source == source:
                await _sync_default_spec(repository, latest, spec)
                logger.debug("Default plugin %s is already current.", definition.name)
                continue
        try:
            await repository.create_version(
                plugin.id,
                source,
                definition.display_version,
                spec=spec,
            )
            logger.info("Created a new version for default plugin %s.", definition.name)
        except DuplicatePluginVersion:
            continue


async def _sync_default_spec(
    repository: PluginRepository, version: PluginVersion, spec: EvaluatorSpec | None
) -> None:
    """Replace the spec of a current default version when it has changed.

    A built-in version created before specs existed carries an inferred spec
    from the migration; its declared spec replaces it in place because the
    package and therefore the results are unchanged.

    Args:
        repository: Plugin repository.
        version: Latest version of the default plugin.
        spec: Declared spec of the default plugin, None for non-evaluators.
    """
    if spec is None:
        return
    if version.spec == spec and version.spec_origin is EvaluatorSpecOrigin.DECLARED:
        return
    version.update_spec(spec)
    await repository.update_version(version)
    logger.info("Updated the spec of default plugin version %s.", version.id)
