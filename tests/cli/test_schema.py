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
"""Offline command discovery metadata."""

import inspect
import json
import re

import pytest
from rich.console import Console

from kitaru.cli import app as _registered_app
from kitaru.cli import app as app_module
from kitaru.cli import command_registry, invocation_context
from kitaru.cli.schema import ParameterSpec, describe_schema


def _normalize_parameter_name(parameter: ParameterSpec) -> str:
    """Normalize a public schema parameter to its handler parameter name."""
    name = parameter.name
    if parameter.kind == "option":
        name = next(part for part in name.split("/") if part.startswith("--"))
        name = name.removeprefix("--")
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def test_handler_parameters_match_command_schema() -> None:
    """Every command-local handler parameter has exactly one schema entry."""
    for function, spec in command_registry.FUNCTION_SPECS.items():
        local_parameters = spec.parameters[len(command_registry.GLOBAL_PARAMETERS) :]
        schema_names = [_normalize_parameter_name(item) for item in local_parameters]
        handler_names = list(inspect.signature(function).parameters)
        if "all_sessions" in handler_names:
            schema_names = [
                "all_sessions" if name == "all" else name for name in schema_names
            ]
        if spec.path == ("worker", "start"):
            # The singular public --claim and --selector options intentionally
            # map to the plural handler parameters that receive their
            # repeatable values.
            plural = {"claim": "claims", "selector": "selectors"}
            schema_names = [plural.get(name, name) for name in schema_names]
        assert len(schema_names) == len(set(schema_names)), spec.command
        assert set(schema_names) == set(handler_names), spec.command


def test_top_level_schema_includes_completed_stage_one_slices() -> None:
    """Discovery exposes every completed Stage 1 command group."""
    _ = _registered_app
    roots = {item["name"] for item in describe_schema()}
    assert roots == {
        "agent",
        "analyzer",
        "annotation",
        "cohort",
        "config",
        "connection",
        "doctor",
        "evaluation",
        "evaluator",
        "experiment",
        "feedback",
        "import",
        "importer",
        "info",
        "insight",
        "investigation",
        "job",
        "login",
        "local",
        "logout",
        "replay",
        "schema",
        "session",
        "setup",
        "status",
        "version",
        "worker",
        "workspace",
    }
    descriptions = {item["name"]: item["description"] for item in describe_schema()}
    assert descriptions["agent"] == "Register and inspect agents."
    assert descriptions["analyzer"] == "Register and inspect analyzers."
    assert descriptions["annotation"] == "Create and manage session annotations."
    assert (
        descriptions["cohort"]
        == "Manage cohort namespaces and immutable membership versions."
    )
    assert descriptions["connection"] == "Create and manage provider connections."
    assert descriptions["evaluation"] == "Inspect stored evaluations."
    assert (
        descriptions["experiment"]
        == "Configure experiments and manage asynchronous runs."
    )
    assert descriptions["import"] == "Inspect imports and rerun analyzers over them."
    assert descriptions["importer"] == "Develop, register, and inspect importers."
    assert descriptions["insight"] == "Create and inspect agent insights."
    assert descriptions["investigation"] == (
        "Create investigations and review their linked sessions."
    )
    assert descriptions["evaluator"] == "Develop, register, and inspect evaluators."
    assert descriptions["session"] == "Import and inspect sessions and their nodes."
    assert descriptions["replay"] == "Create and inspect standalone replays."


def test_command_schema_contains_behavior_and_error_contracts() -> None:
    """Leaf descriptions include parameters, side effects, and stable exits."""
    [login] = describe_schema(("login",))
    assert login["command"] == "login"
    assert login["mutating"] is True
    assert login["streams"] is False
    assert login["offline"] is False
    assert login["side_effects"]["writes_local_config"] is True
    assert {error["kind"]: error["exit_code"] for error in login["errors"]}[
        "authentication_failed"
    ] == 3
    assert {error["kind"]: error["exit_code"] for error in login["errors"]}[
        "timeout"
    ] == 7
    assert any(
        parameter["name"] == "--api-key-stdin" for parameter in login["parameters"]
    )
    assert any(parameter["name"] == "--upgrade" for parameter in login["parameters"])
    assert any(parameter["name"] == "--port" for parameter in login["parameters"])

    [local_logs] = describe_schema(("local", "logs"))
    assert local_logs["streams"] is True
    assert local_logs["side_effects"]["executes_local_code"] is True

    [agent_register] = describe_schema(("agent", "register"))
    assert agent_register["mutating"] is True
    assert agent_register["side_effects"]["creates_remote_state"] is True
    names = {parameter["name"] for parameter in agent_register["parameters"]}
    assert "--command" in names
    assert "--entrypoint" not in names
    spec_param = next(
        parameter
        for parameter in agent_register["parameters"]
        if parameter["name"] == "--spec"
    )
    assert "cannot combine" in spec_param["description"].lower()

    [agent_version_update] = describe_schema(("agent", "version", "update"))
    assert agent_version_update["read_only"] is False
    assert agent_version_update["side_effects"]["mutates_remote_state"] is True
    assert "replays" in agent_version_update["description"]

    [agent_delete] = describe_schema(("agent", "delete"))
    assert "retaining" in agent_delete["description"]

    [importer_scaffold] = describe_schema(("importer", "scaffold"))
    assert importer_scaffold["side_effects"]["writes_local_file"] is True
    assert importer_scaffold["side_effects"]["creates_remote_state"] is False

    [analyzer_register] = describe_schema(("analyzer", "register"))
    analyzer_register_names = {
        parameter["name"] for parameter in analyzer_register["parameters"]
    }
    assert {"--provider", "--connection-schema"} <= analyzer_register_names

    [evaluator_register] = describe_schema(("evaluator", "register"))
    evaluator_register_params = {
        parameter["name"]: parameter for parameter in evaluator_register["parameters"]
    }
    assert {"--provider", "--connection-schema", "--agent/--agent-id"} <= set(
        evaluator_register_params
    )
    assert evaluator_register_params["--agent/--agent-id"]["type"] == "reference"

    for plugin_kind in ("importer", "evaluator", "analyzer"):
        [plugin_update] = describe_schema((plugin_kind, "update"))
        assert plugin_update["read_only"] is False
        assert plugin_update["side_effects"]["mutates_remote_state"] is True
        assert plugin_update["idempotency"] == "idempotent replacement"
        plugin_update_names = {
            parameter["name"] for parameter in plugin_update["parameters"]
        }
        assert {
            "--description",
            "--clear-description",
            "--logo-url",
            "--clear-logo-url",
            "--metadata",
            "--connection-schema",
            "--clear-connection-schema",
        } <= plugin_update_names

        [plugin_version_register] = describe_schema(
            (plugin_kind, "version", "register")
        )
        plugin_version_names = {
            parameter["name"] for parameter in plugin_version_register["parameters"]
        }
        assert "--description" in plugin_version_names

    [connection_create] = describe_schema(("connection", "create"))
    connection_create_names = {
        parameter["name"] for parameter in connection_create["parameters"]
    }
    assert {"--analyzer", "--evaluator"} <= connection_create_names

    [session_import] = describe_schema(("session", "import"))
    session_import_names = {
        parameter["name"] for parameter in session_import["parameters"]
    }
    assert "--analyzer-connection" in session_import_names
    assert "--evaluator-connection" in session_import_names
    assert "--max-upload-mib" in session_import_names

    [version] = describe_schema(("version",))
    assert version["offline"] is True

    [worker_start] = describe_schema(("worker", "start"))
    assert worker_start["streams"] is True
    assert worker_start["output_modes"] == ["auto", "text", "json", "jsonl"]
    assert worker_start["side_effects"]["executes_local_code"] is True

    replay_commands = {item["command"]: item for item in describe_schema(("replay",))}
    assert set(replay_commands) == {"replay.create", "replay.get", "replay.list"}
    replay_create = replay_commands["replay.create"]
    assert replay_create["read_only"] is False
    assert replay_create["side_effects"]["creates_remote_state"] is True
    assert replay_create["idempotency"] == "non_idempotent_replay_created_per_request"
    replay_create_names = {
        parameter["name"] for parameter in replay_create["parameters"]
    }
    assert "--evaluator-connection" in replay_create_names
    policy = next(
        parameter
        for parameter in replay_create["parameters"]
        if parameter["name"] == "--tool-policy"
    )
    assert "server default" in policy["description"]
    assert "live tools" in policy["description"]

    [annotation_create] = describe_schema(("annotation", "create"))
    selector = next(
        parameter
        for parameter in annotation_create["parameters"]
        if parameter["name"] == "--selector"
    )
    assert selector["description"] == "Optional node, JSON Pointer, or span selector."

    [job_watch] = describe_schema(("job", "watch"))
    assert job_watch["streams"] is True
    assert job_watch["output_modes"] == ["auto", "text", "json", "jsonl"]
    assert {error["kind"]: error["exit_code"] for error in job_watch["errors"]}[
        "remote_canceled"
    ] == 9

    session_commands = {item["command"]: item for item in describe_schema(("session",))}
    assert set(session_commands) == {
        "session.analyze",
        "session.delete",
        "session.evaluate",
        "session.get",
        "session.import",
        "session.list",
        "session.nodes",
        "session.read",
    }
    assert all(
        command["read_only"]
        for name, command in session_commands.items()
        if name
        not in {
            "session.analyze",
            "session.delete",
            "session.evaluate",
            "session.import",
        }
    )
    session_delete = session_commands["session.delete"]
    assert session_delete["read_only"] is False
    assert session_delete["side_effects"]["deletes_remote_state"] is True
    assert session_delete["side_effects"]["mutates_remote_state"] is True
    session_import = session_commands["session.import"]
    assert session_import["read_only"] is False
    assert session_import["streams"] is True
    assert session_import["output_modes"] == ["auto", "text", "json", "jsonl"]
    assert session_import["side_effects"]["reads_local_file"] is True
    assert session_import["side_effects"]["uploads_data"] is True
    assert session_import["side_effects"]["creates_remote_state"] is True
    import_parameters = {
        parameter["name"]: parameter for parameter in session_import["parameters"]
    }
    assert import_parameters["FILE"]["required"] is False
    assert import_parameters["--importer"]["required"] is True
    assert import_parameters["--agent"]["required"] is True
    assert {
        "--params",
        "--media-type",
        "--since",
        "--until",
        "--trace-id",
        "--query",
        "--wait",
        "--interval",
        "--timeout",
        "--fail-on-failures",
    } <= set(import_parameters)
    import_errors = {error["kind"] for error in session_import["errors"]}
    assert {
        "partial_failure",
        "timeout",
        "remote_failed",
        "remote_canceled",
    } <= import_errors
    session_evaluate = session_commands["session.evaluate"]
    assert session_evaluate["read_only"] is False
    assert session_evaluate["streams"] is True
    assert session_evaluate["output_modes"] == ["auto", "text", "json", "jsonl"]
    assert session_evaluate["side_effects"]["reads_local_file"] is True
    assert session_evaluate["side_effects"]["uploads_data"] is False
    assert session_evaluate["side_effects"]["creates_remote_state"] is True
    evaluate_parameters = {
        parameter["name"]: parameter for parameter in session_evaluate["parameters"]
    }
    assert evaluate_parameters["SESSION"]["required"] is False
    assert evaluate_parameters["--sessions-file"]["required"] is False
    assert evaluate_parameters["--evaluator"]["required"] is True
    assert {
        "--evaluator-params",
        "--evaluator-connection",
        "--wait",
        "--interval",
        "--timeout",
    } <= set(evaluate_parameters)
    evaluate_errors = {error["kind"] for error in session_evaluate["errors"]}
    assert {
        "partial_failure",
        "timeout",
        "remote_failed",
        "remote_canceled",
    } <= evaluate_errors

    node_parameters = {
        parameter["name"]
        for parameter in session_commands["session.nodes"]["parameters"]
    }
    assert "--include-payloads" in node_parameters
    assert "--filter" in node_parameters
    assert "--sort" not in node_parameters
    session_list_errors = {
        error["kind"] for error in session_commands["session.list"]["errors"]
    }
    session_get_errors = {
        error["kind"] for error in session_commands["session.get"]["errors"]
    }
    assert "not_found" not in session_list_errors
    assert "not_found" in session_get_errors
    assert "conflict" not in session_list_errors | session_get_errors

    [experiment_export] = describe_schema(("experiment", "export"))
    export_parameters = {
        parameter["name"] for parameter in experiment_export["parameters"]
    }
    assert {
        "--omit-content",
        "--environment-mode",
        "--include-source",
        "--exclude-source",
    } <= export_parameters
    assert not any(
        component in parameter
        for parameter in export_parameters
        for component in ("taskset-only", "harness-only", "evaluator-only", "append")
    )

    evaluation_commands = {
        item["command"]: item for item in describe_schema(("evaluation",))
    }
    assert set(evaluation_commands) == {"evaluation.get", "evaluation.list"}
    assert all(command["read_only"] for command in evaluation_commands.values())
    assert all(
        not command["side_effects"]["mutates_remote_state"]
        for command in evaluation_commands.values()
    )


def test_cohort_schema_describes_exact_and_destructive_commands() -> None:
    """Cohort discovery exposes only the implemented SDK-backed surface."""
    commands = {item["command"]: item for item in describe_schema(("cohort",))}
    assert set(commands) == {
        "cohort.create",
        "cohort.delete",
        "cohort.get",
        "cohort.list",
        "cohort.update",
        "cohort.version.create",
        "cohort.version.delete",
        "cohort.version.get",
        "cohort.version.list",
        "cohort.version.update",
    }

    assert commands["cohort.create"]["idempotency"] == ("non_idempotent_remote_create")
    assert commands["cohort.version.create"]["idempotency"] == (
        "non_idempotent_server_assigned_version"
    )
    parameters = {
        parameter["name"]: parameter
        for parameter in commands["cohort.version.create"]["parameters"]
    }
    assert parameters["--baseline"]["type"] == "UUID"
    assert parameters["--baseline"]["required"] is False
    assert parameters["--add-sessions-file"]["type"] == "path"
    assert parameters["--remove-sessions-file"]["type"] == "path"
    assert "repeat" in parameters["--add-session"]["description"].lower()
    assert "repeat" in parameters["--remove-session"]["description"].lower()
    assert commands["cohort.update"]["idempotency"] == "idempotent replacement"
    assert commands["cohort.version.update"]["idempotency"] == (
        "idempotent replacement"
    )
    for command_name in ("cohort.delete", "cohort.version.delete"):
        command = commands[command_name]
        assert command["read_only"] is False
        assert command["side_effects"]["deletes_remote_state"] is True
        assert command["side_effects"]["mutates_remote_state"] is True
        assert command["idempotency"] == "not_found after first removal"
        force = {parameter["name"]: parameter for parameter in command["parameters"]}[
            "--force"
        ]
        assert force["type"] == "boolean"

    cohort_delete = commands["cohort.delete"]
    assert "all of its versions" in cohort_delete["description"]
    version_list_parameters = {
        parameter["name"] for parameter in commands["cohort.version.list"]["parameters"]
    }
    assert "--filter" not in version_list_parameters
    assert {"--size/--limit", "--cursor", "--sort"} <= version_list_parameters
    version_reference = {
        parameter["name"]: parameter
        for parameter in commands["cohort.version.get"]["parameters"]
    }["VERSION"]
    assert version_reference["type"] == "UUID|COHORT@VERSION"
    assert all(command["streams"] is False for command in commands.values())
    assert all(
        command["output_modes"] == ["auto", "text", "json"]
        for command in commands.values()
    )
    assert not any(
        deferred in command_name
        for command_name in commands
        for deferred in ("members", "membership", "open", "experiment", "run")
    )


def test_experiment_schema_describes_crud_and_run_lifecycle() -> None:
    """Experiment discovery exposes exact CRUD and SDK-backed run commands."""
    commands = {item["command"]: item for item in describe_schema(("experiment",))}
    assert set(commands) == {
        "experiment.create",
        "experiment.delete",
        "experiment.export",
        "experiment.get",
        "experiment.list",
        "experiment.run.cancel",
        "experiment.run.delete",
        "experiment.run.get",
        "experiment.run.jobs",
        "experiment.run.list",
        "experiment.run.start",
        "experiment.run.watch",
        "experiment.update",
    }

    create = commands["experiment.create"]
    assert create["read_only"] is False
    assert create["side_effects"]["creates_remote_state"] is True
    assert create["idempotency"] == "non_idempotent_remote_create"
    create_parameters = {
        parameter["name"]: parameter for parameter in create["parameters"]
    }
    assert create_parameters["--evaluator"]["required"] is True
    assert create_parameters["--evaluator"]["type"] == "reference[]"
    assert create_parameters["--evaluator-params"]["required"] is False
    assert "--evaluator-connection" in create_parameters
    assert {"--override", "--tool-policy"} <= set(create_parameters)

    update = commands["experiment.update"]
    assert update["read_only"] is False
    assert update["side_effects"]["mutates_remote_state"] is True
    assert update["idempotency"] == "idempotent replacement"
    update_parameters = {
        parameter["name"]: parameter for parameter in update["parameters"]
    }
    assert {
        "--clear-description",
        "--clear-override",
        "--evaluator",
        "--evaluator-params",
        "--evaluator-connection",
        "--tool-policy",
    } <= set(update_parameters)
    assert "--clear-tool-policy" not in update_parameters
    assert update_parameters["--evaluator"]["required"] is False

    delete = commands["experiment.delete"]
    assert delete["read_only"] is False
    assert delete["side_effects"]["mutates_remote_state"] is True
    assert delete["side_effects"]["deletes_remote_state"] is True
    assert delete["idempotency"] == "not_found after first removal"
    force = {parameter["name"]: parameter for parameter in delete["parameters"]}[
        "--force"
    ]
    assert force["type"] == "boolean"

    export = commands["experiment.export"]
    assert export["side_effects"]["reads_local_file"] is True
    assert export["side_effects"]["writes_local_file"] is True
    export_parameters = {
        parameter["name"]: parameter for parameter in export["parameters"]
    }
    assert export_parameters["--primary-reward"]["required"] is True
    assert export_parameters["--dry-run"]["required"] is False

    start = commands["experiment.run.start"]
    assert start["read_only"] is False
    assert start["streams"] is True
    assert start["side_effects"]["creates_remote_state"] is True
    assert start["idempotency"] == "non_idempotent_run_created_per_request"
    assert start["output_modes"] == ["auto", "text", "json", "jsonl"]
    start_parameters = {
        parameter["name"]: parameter for parameter in start["parameters"]
    }
    assert start_parameters["--cohort-version"]["required"] is True
    assert start_parameters["--agent"]["required"] is True
    assert (
        start_parameters["--wait"]["description"] == "Wait for remote work settlement."
    )
    start_errors = {error["kind"]: error["exit_code"] for error in start["errors"]}
    assert start_errors["timeout"] == 7
    assert start_errors["remote_failed"] == 8
    assert start_errors["remote_canceled"] == 9

    run_list = commands["experiment.run.list"]
    run_list_params = {
        parameter["name"]: parameter for parameter in run_list["parameters"]
    }
    assert run_list_params["EXPERIMENT"]["kind"] == "argument"
    assert run_list_params["EXPERIMENT"]["required"] is False
    assert run_list_params["EXPERIMENT"]["type"] == "reference"

    watch = commands["experiment.run.watch"]
    assert watch["read_only"] is True
    assert watch["streams"] is True
    assert watch["output_modes"] == ["auto", "text", "json", "jsonl"]

    run_get = commands["experiment.run.get"]
    assert run_get["read_only"] is True
    get_parameters = {
        parameter["name"]: parameter for parameter in run_get["parameters"]
    }
    assert get_parameters["--aggregate"]["type"] == "boolean"
    assert get_parameters["--aggregate"]["required"] is False

    cancel = commands["experiment.run.cancel"]
    assert cancel["idempotency"] == "server_rejects_settled_runs"
    assert cancel["side_effects"]["mutates_remote_state"] is True

    run_delete = commands["experiment.run.delete"]
    assert run_delete["side_effects"]["deletes_remote_state"] is True
    assert "jobs and tasks" in run_delete["description"]
    assert run_delete["idempotency"] == "not_found after first removal"

    finite_commands = set(commands) - {
        "experiment.run.start",
        "experiment.run.watch",
    }
    assert all(commands[name]["streams"] is False for name in finite_commands)
    assert all(
        commands[name]["output_modes"] == ["auto", "text", "json"]
        for name in finite_commands
    )
    assert not any(
        deferred in command_name
        for command_name in commands
        for deferred in ("compare", "ci", "review", "open")
    )


def test_help_exposes_only_the_schema_command_surface(capsys) -> None:
    """Cyclopts does not invent option aliases omitted from command metadata."""
    assert app_module.main(["agent", "register", "--help"]) == 0
    help_text = capsys.readouterr().out
    assert "NAME --name" not in help_text
    assert "--empty-env" not in help_text
    assert "JSONL is streaming-only" in help_text

    assert app_module.main(["session", "list", "--help"]) == 0
    help_text = _normalize_help_text(capsys.readouterr().out)
    assert "Items per page" in help_text
    assert "Cursor from the previous page (page.next_cursor in CLI JSON output)." in (
        help_text
    )
    assert "created, started_at, or number" in help_text
    assert ":asc or :desc" in help_text
    assert "JSON filter expression" in help_text

    assert app_module.main(["agent", "list", "--help"]) == 0
    agent_help_text = _normalize_help_text(capsys.readouterr().out)
    assert "created:asc or created:desc" in agent_help_text

    assert app_module.main(["session", "nodes", "--help"]) == 0
    nodes_help = _normalize_help_text(capsys.readouterr().out)
    assert "page.next_cursor in CLI JSON output" in nodes_help

    assert app_module.main(["experiment", "update", "--help"]) == 0
    exp_help = _normalize_help_text(capsys.readouterr().out)
    assert (
        "Fixed once the experiment has runs; create a new experiment with the new "
        "settings."
    ) in exp_help

    assert app_module.main(["worker", "start", "--help"]) == 0
    worker_help = _normalize_help_text(capsys.readouterr().out)
    assert (
        "Defaults to evaluator, importer, and analyzer (agent tasks are opt-in "
        "so local workers do not claim another machine's replays). Any --claim "
        "replaces the defaults. agent=ID serves only that version."
    ) in worker_help

    assert app_module.main(["evaluator", "register", "--help"]) == 0
    evaluator_help = _normalize_help_text(capsys.readouterr().out)
    assert "--agent --agent-id" in evaluator_help

    assert app_module.main(["experiment", "run", "list", "--help"]) == 0
    run_list_help = _normalize_help_text(capsys.readouterr().out)
    assert "EXPERIMENT" in run_list_help
    assert "--sort FIELD:DIRECTION" in run_list_help

    assert app_module.main(["investigation", "create", "--help"]) == 0
    investigation_help = _normalize_help_text(capsys.readouterr().out)
    assert "--session-question" in investigation_help
    assert "SESSION:KEY=QUESTION..." in investigation_help
    assert 'SESSION:verdict="Was the answer grounded?"' in investigation_help
    assert "--session-highlights" in investigation_help
    assert "SESSION:KEY=JSON_ARRAY..." in investigation_help
    assert 'SESSION:verdict=\'[{"selector": {"node_id": "NODE_ID"},' in (
        investigation_help
    )
    assert '"description": "..."}]\'' in investigation_help

    assert app_module.main(["experiment", "create", "--help"]) == 0
    exp_create_help_80 = _normalize_help_text(capsys.readouterr().out)
    assert "EVALUATOR@VERSION=JSON_OBJECT parameters;" in exp_create_help_80
    assert "EVALUATOR@VERSION=CONNECTION binding;" in exp_create_help_80

    wide_console = Console(width=140, record=True)
    command_registry.app.help_print(["experiment", "create"], console=wide_console)
    exp_create_help = _normalize_help_text(wide_console.export_text())
    assert "EVALUATOR@VERSION=JSON_OBJECT..." in exp_create_help
    assert "EVALUATOR@VERSION=CONNECTION..." in exp_create_help

    assert app_module.main(["agent", "register", "--help"]) == 0
    agent_register_help = _normalize_help_text(capsys.readouterr().out)
    assert "--env KEY=VALUE..." in agent_register_help

    [job_get] = describe_schema(("job", "get"))
    assert job_get["side_effects"]["reads_local_file"] is True


def _normalize_help_text(output: str) -> str:
    """Strip Rich table borders and collapse line wraps in rendered CLI help."""
    return " ".join(output.replace("│", " ").split())


def test_run_aggregate_help_and_schema_skip_configuration(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Aggregate discovery is available without configuration or API clients."""

    def fail_bootstrap(*args, **kwargs):
        raise AssertionError("offline discovery attempted bootstrap")

    monkeypatch.setattr(app_module, "read_config", fail_bootstrap)
    monkeypatch.setattr(invocation_context, "open_asset_client", fail_bootstrap)

    assert app_module.main(["experiment", "run", "get", "--help"]) == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    assert "--aggregate" in captured.out
    assert "pinned baseline and result" in captured.out

    assert (
        app_module.main(["schema", "experiment", "run", "get", "--output", "json"]) == 0
    )
    captured = capsys.readouterr()
    assert captured.err == ""
    [command] = json.loads(captured.out)["items"]
    assert command["command"] == "experiment.run.get"
    parameters = {item["name"]: item for item in command["parameters"]}
    assert parameters["--aggregate"]["type"] == "boolean"
    assert parameters["--aggregate"]["required"] is False
    assert parameters["--aggregate"]["description"] == (
        "Include pinned baseline and result evaluation aggregates."
    )


def test_idempotency_key_option_covers_only_single_create_commands() -> None:
    """--idempotency-key is offered on every command backed by one create call."""
    covered_paths = (
        ("cohort", "create"),
        ("cohort", "version", "create"),
        ("insight", "create"),
        ("investigation", "create"),
        ("annotation", "create"),
        ("experiment", "create"),
        ("replay", "create"),
        ("experiment", "run", "start"),
        ("session", "import"),
        ("session", "evaluate"),
        ("agent", "version", "register"),
        ("importer", "version", "register"),
        ("evaluator", "version", "register"),
        ("analyzer", "version", "register"),
    )
    for path in covered_paths:
        [command] = describe_schema(path)
        names = {parameter["name"] for parameter in command["parameters"]}
        assert "--idempotency-key" in names, path

    # These register both a parent and its initial version in one invocation, so
    # a single user-supplied key cannot be forwarded to both without one of the
    # two creates failing with a fingerprint conflict on retry.
    uncovered_paths = (
        ("agent", "register"),
        ("importer", "register"),
        ("evaluator", "register"),
        ("analyzer", "register"),
    )
    for path in uncovered_paths:
        [command] = describe_schema(path)
        names = {parameter["name"] for parameter in command["parameters"]}
        assert "--idempotency-key" not in names, path


def test_derived_metavars_cover_only_expected_structured_option_types() -> None:
    """Automatic Cyclopts metavars apply only to the expected custom-syntax types."""
    from typing import Annotated, get_args, get_origin

    from cyclopts import Parameter

    matched_types: dict[str, set[str]] = {}
    for function, spec in command_registry.FUNCTION_SPECS.items():
        local_parameters = spec.parameters[len(command_registry.GLOBAL_PARAMETERS) :]
        option_specs = {
            _normalize_parameter_name(parameter): parameter
            for parameter in local_parameters
            if parameter.kind == "option"
        }
        for param_name, annotation in function.__annotations__.items():
            if get_origin(annotation) is not Annotated:
                continue
            spec_param = option_specs.get(param_name)
            if spec_param is None:
                continue
            for meta in get_args(annotation)[1:]:
                if isinstance(meta, Parameter) and meta.metavar is not None:
                    matched_types.setdefault(spec_param.type, set()).add(meta.metavar)

    assert matched_types == {
        "AGENT@VERSION": {"AGENT@VERSION"},
        "ANALYZER@VERSION[]": {"ANALYZER@VERSION..."},
        "ANALYZER@VERSION=CONNECTION[]": {"ANALYZER@VERSION=CONNECTION..."},
        "ANALYZER@VERSION=JSON_OBJECT[]": {"ANALYZER@VERSION=JSON_OBJECT..."},
        "EVALUATOR@VERSION[]": {"EVALUATOR@VERSION..."},
        "EVALUATOR@VERSION=CONNECTION[]": {"EVALUATOR@VERSION=CONNECTION..."},
        "EVALUATOR@VERSION=JSON_OBJECT[]": {"EVALUATOR@VERSION=JSON_OBJECT..."},
        "KEY=VALUE[]": {"KEY=VALUE..."},
        "SESSION:KEY=JSON_ARRAY[]": {"SESSION:KEY=JSON_ARRAY..."},
        "SESSION:KEY=QUESTION[]": {"SESSION:KEY=QUESTION..."},
        "field:direction": {"FIELD:DIRECTION"},
    }
