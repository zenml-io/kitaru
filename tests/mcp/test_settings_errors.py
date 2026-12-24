#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Settings precedence, stable error mapping, and redaction tests."""

import json
import logging
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from mcp.types import TextContent
from pydantic import ValidationError

from kitaru.analytics.source import AnalyticsSource
from kitaru.client.exceptions import APIError, TokenGrantError, raise_for_response
from kitaru.mcp import connection as mcp_connection
from kitaru.mcp import server as mcp_server
from kitaru.mcp.connection import ConnectionConfigurationError, MCPConnection
from kitaru.mcp.errors import (
    MCPOutputValidationError,
    MCPToolError,
    error_result,
    map_exception,
    protocol_result,
)
from kitaru.mcp.models.common import ToolResult
from kitaru.mcp.settings import CapabilityMode, MCPSettings


def test_protocol_preserves_model_mapping_keys() -> None:
    """Model conversion must not erase distinct keys before redaction."""

    class MappingResult(ToolResult):
        data: Any = None

    result = protocol_result(MappingResult(ok=True, data={1: "first", "1": "second"}))
    structured = result.structured_content
    assert structured is not None
    assert len(structured["data"]) == 2
    assert set(structured["data"].values()) == {"first", "second"}
    content = result.content[0]
    assert isinstance(content, TextContent)
    assert json.loads(content.text) == structured


def test_protocol_contains_model_serialization_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed model conversion returns a safe MCP error, never a raw cause."""

    def fail_dump(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise ValueError("Bearer raw-secret")

    monkeypatch.setattr(ToolResult, "model_dump", fail_dump)
    result = protocol_result(ToolResult(ok=True, data={"value": "raw-secret"}))
    assert result.is_error is True
    structured = result.structured_content
    assert structured is not None
    assert structured["ok"] is False
    assert structured["error"]["code"] == "internal_error"
    assert "raw-secret" not in json.dumps(structured)
    content = result.content[0]
    assert isinstance(content, TextContent)
    assert json.loads(content.text) == structured


def test_protocol_contains_deep_model_data() -> None:
    """Model serialization and JSON encoding both stay within safe bounds."""
    value: Any = {"password": "deep-secret"}
    for _ in range(3000):
        value = {"nested": value}
    envelope = ToolResult.model_construct(ok=True, data=value)
    result = protocol_result(envelope)
    assert result.structured_content is not None
    content = result.content[0]
    assert isinstance(content, TextContent)
    assert json.loads(content.text) == result.structured_content
    assert "deep-secret" not in content.text


def test_settings_default_and_explicit_over_environment_precedence() -> None:
    assert MCPSettings().mode is CapabilityMode.READ_ONLY
    settings = MCPSettings.from_environment(
        {
            "KITARU_MCP_MODE": "standard",
            "KITARU_MCP_TIMEOUT": "10",
            "KITARU_MCP_DEBUG": "true",
        },
        mode="destructive",
        timeout=20,
    )
    assert settings.mode is CapabilityMode.DESTRUCTIVE
    assert settings.timeout == 20
    assert settings.debug is True
    assert (
        MCPSettings.from_environment(
            {"KITARU_API_URL": "https://api.example"}
        ).server_url
        == "https://api.example"
    )
    assert (
        MCPSettings.from_environment(
            {
                "KITARU_API_URL": "https://api.example",
                "KITARU_MCP_SERVER": "https://mcp.example",
            }
        ).server_url
        == "https://mcp.example"
    )


def test_hosting_settings_come_from_the_environment() -> None:
    key = "k" * 32
    settings = MCPSettings.from_environment(
        {
            "KITARU_MCP_STATELESS": "true",
            "KITARU_MCP_LABEL_KEY": key,
            "KITARU_MCP_CUSTOM_VIEWERS": "false",
            "KITARU_MCP_PREVIOUS_LABEL_KEYS": json.dumps(["a" * 32, "b" * 32]),
        }
    )

    assert settings.stateless is True
    assert settings.custom_viewers is False
    assert [key.get_secret_value() for key in settings.previous_label_keys] == [
        "a" * 32,
        "b" * 32,
    ]
    assert settings.label_key is not None
    assert settings.label_key.get_secret_value() == key
    with pytest.raises(ValueError, match="at least 32"):
        MCPSettings.from_environment({"KITARU_MCP_LABEL_KEY": "short"})


@pytest.mark.parametrize(
    "active", ["k" * 32 + "\n", "k" * 16 + ", " + "k" * 16, " " + "k" * 32]
)
def test_any_active_label_key_can_be_retired_byte_for_byte(active: str) -> None:
    before = MCPSettings.from_environment({"KITARU_MCP_LABEL_KEY": active})
    after = MCPSettings.from_environment(
        {
            "KITARU_MCP_LABEL_KEY": "n" * 32,
            "KITARU_MCP_PREVIOUS_LABEL_KEYS": json.dumps([active]),
        }
    )

    assert before.label_key is not None
    assert [key.get_secret_value() for key in after.previous_label_keys] == [
        before.label_key.get_secret_value()
    ]


@pytest.mark.parametrize(
    "environment",
    [
        {"KITARU_MCP_LABEL_KEY": "short-label-key"},
        {"KITARU_MCP_LABEL_KEY": "k" * 32 + "-valid-tail", "KITARU_MCP_TIMEOUT": "inf"},
        {
            "KITARU_MCP_PREVIOUS_LABEL_KEYS": json.dumps(
                ["k" * 32 + "-valid-tail", "short-label-key"]
            )
        },
        {"KITARU_MCP_PREVIOUS_LABEL_KEYS": "k" * 32 + "-valid-tail"},
    ],
    ids=["short-key", "valid-key-other-failure", "short-previous-key", "not-json"],
)
def test_settings_errors_never_show_the_label_key(environment: dict[str, str]) -> None:
    with pytest.raises(ValidationError) as refused:
        MCPSettings.from_environment(environment)

    assert "label-key" not in str(refused.value)
    assert "valid-tail" not in str(refused.value)


def test_settings_reject_nonfinite_and_invalid_bounds() -> None:
    with pytest.raises(ValueError, match="must not be blank"):
        MCPSettings(server_url="  \t")
    with pytest.raises(ValueError, match="must not be blank"):
        MCPSettings.from_environment({"KITARU_MCP_SERVER": ""})
    with pytest.raises(ValueError, match="must not be blank"):
        MCPSettings.from_environment(
            {"KITARU_MCP_SERVER": "https://valid.example"}, server_url=""
        )
    with pytest.raises(ValueError, match="finite"):
        MCPSettings(timeout=float("inf"))
    with pytest.raises(ValueError):
        MCPSettings(max_concurrency=0)


@pytest.mark.parametrize(
    ("error", "code", "retryable"),
    [
        (APIError(400, "bad"), "invalid_arguments", False),
        (APIError(401, "bad"), "authentication_failed", False),
        (APIError(403, "bad"), "permission_denied", False),
        (APIError(404, "bad"), "not_found", False),
        (APIError(409, "conflict"), "conflict", False),
        (APIError(429, "slow down"), "rate_limited", True),
        (APIError(500, "failed"), "remote_failed", True),
        (httpx.ConnectError("offline"), "network_error", True),
        (httpx.ReadTimeout("slow"), "timeout", True),
        (RuntimeError("secret"), "internal_error", False),
    ],
)
def test_complete_expected_error_categories(
    error: BaseException, code: str, retryable: bool
) -> None:
    mapped = map_exception(error)
    assert mapped.code == code
    assert mapped.retryable is retryable


def test_input_and_output_validation_map_to_distinct_contracts() -> None:
    validation_error = _get_validation_error()
    caller_input = map_exception(validation_error)
    remote_output = map_exception(MCPOutputValidationError(validation_error))
    assert caller_input.code == "invalid_arguments"
    assert caller_input.message == "Tool arguments are invalid."
    assert remote_output.code == "internal_error"
    assert remote_output.message == "The Kitaru response failed MCP output validation."


def test_remote_error_body_is_not_returned_to_the_model() -> None:
    mapped = map_exception(
        APIError(
            500,
            "Bearer top-secret arbitrary response",
            code="internal_crash",
            details={"trace": "top-secret"},
        )
    )
    assert "top-secret" not in mapped.message
    assert mapped.message == "The Kitaru server failed the request."
    assert mapped.details is None


@pytest.mark.parametrize("status_code", [401, 403, 429, 500, 503])
def test_opaque_statuses_drop_remote_code_and_details(status_code: int) -> None:
    mapped = map_exception(
        APIError(
            status_code,
            "sensitive detail",
            code="server_internal",
            details={"field": "secret"},
        )
    )
    assert mapped.details is None


def test_structured_422_and_404_details_are_preserved_and_redacted() -> None:
    unknown_field = map_exception(
        APIError(
            422,
            "Field 'no_such_field' is not filterable",
            code="unknown_filter_field",
            details={
                "argument": "filter",
                "field": "no_such_field",
                "allowed_fields": ["created", "status"],
            },
        )
    )
    assert unknown_field.code == "invalid_arguments"
    assert unknown_field.details == {
        "reason": "unknown_filter_field",
        "argument": "filter",
        "field": "no_such_field",
        "allowed_fields": ["created", "status"],
    }

    not_found = map_exception(
        APIError(
            404,
            "Session abc was not found",
            details={"resource": "session", "id": "abc"},
        )
    )
    assert not_found.code == "not_found"
    assert not_found.details == {"resource": "session", "id": "abc"}

    # Unstructured legacy 422/404 responses still do not echo arbitrary prose.
    assert map_exception(APIError(422, "Bearer raw-secret")).details is None
    assert map_exception(APIError(404, "Bearer raw-secret")).details is None

    # OAuth 400 errors stay opaque.
    oauth = map_exception(
        TokenGrantError(
            400,
            "Denied",
            "access_denied",
            code="oauth_denied",
            details={"token": "raw-secret"},
        )
    )
    assert oauth.details is None


def test_structured_remote_details_are_sanitized_and_credential_redacted() -> None:
    mapped = map_exception(
        APIError(
            422,
            "bad",
            code="invalid_filter_value",
            details={
                "api_key": "should-be-masked",
                "user_password": "hunter2-real-password",
                "field": "Bearer top-secret-token invalid",
                "surrogate": "bad-\ud800-text",
                "nan_value": float("nan"),
                "inf_value": float("inf"),
            },
        )
    )
    assert mapped.details == {
        "reason": "invalid_filter_value",
        "api_key": "***",
        "user_password": "***",
        "field": "Bearer *** invalid",
        "surrogate": "bad-?-text",
        "nan_value": "nan",
        "inf_value": "inf",
    }

    # Envelope containing sanitized remote surrogates must serialize cleanly.
    rendered = protocol_result(
        error_result(
            ToolResult,
            APIError(
                422,
                "bad",
                code="invalid_filter_value",
                details={"field": "bad-\ud800-text"},
            ),
        )
    )
    dumped = rendered.model_dump_json()
    assert "bad-?-text" in dumped


def test_structured_remote_details_enforce_ascii_escaped_byte_budget() -> None:
    oversized = map_exception(
        APIError(
            422,
            "bad",
            code="unknown_filter_field",
            details={
                "argument": "filter",
                "field": "x" * 5000,
                "allowed_fields": ["created", "status"],
            },
        )
    )
    assert oversized.details == {
        "reason": "unknown_filter_field",
        "argument": "filter",
        "allowed_fields": ["created", "status"],
        "truncated": True,
    }
    assert len(json.dumps(oversized.details, separators=(",", ":"))) <= 4096

    # Non-ASCII text under 4,096 UTF-8 bytes expands 3x under ASCII escaping in
    # protocol_result (`é` -> `\u00e9`) and must still respect the 4,096-byte cap.
    non_ascii = map_exception(
        APIError(
            422,
            "bad",
            code="invalid_filter_value",
            details={"argument": "filter", "field": "é" * 1500},
        )
    )
    assert non_ascii.details == {
        "reason": "invalid_filter_value",
        "argument": "filter",
        "truncated": True,
    }
    assert len(json.dumps(non_ascii.details, separators=(",", ":"))) <= 4096


def test_fastapi_422_detail_list_extracts_bounded_issues_without_input() -> None:
    response = httpx.Response(
        422,
        json={
            "code": "invalid_request",
            "detail": [
                {
                    "type": "string_pattern_mismatch",
                    "loc": ["query", "sort"],
                    "msg": "String should match pattern",
                    "input": "Bearer super-secret-value",
                    "ctx": {"pattern": "^[a-z]+:(asc|desc)$"},
                }
            ],
        },
    )
    with pytest.raises(APIError) as raised:
        raise_for_response(response)
    mapped = map_exception(raised.value)
    assert mapped.code == "invalid_arguments"
    assert mapped.details == {
        "reason": "invalid_request",
        "issues": [
            {
                "type": "string_pattern_mismatch",
                "location": ["query", "sort"],
                "message": "String should match pattern",
            }
        ],
    }
    assert "super-secret-value" not in json.dumps(mapped.details)

    # A plain string detail containing JSON is not promoted into issues.
    prose_response = httpx.Response(
        422,
        json={"detail": '{"detail":[{"loc":["query","x"],"msg":"injected"}]}'},
    )
    with pytest.raises(APIError) as prose_raised:
        raise_for_response(prose_response)
    assert map_exception(prose_raised.value).details is None

    # MCP caps remote FastAPI 422 issues to 10 even though the SDK retains all of them.
    many_response = httpx.Response(
        422,
        json={
            "detail": [
                {
                    "type": "missing",
                    "loc": ["body", f"field_{i}"],
                    "msg": "Field required",
                }
                for i in range(15)
            ]
        },
    )
    with pytest.raises(APIError) as many_raised:
        raise_for_response(many_response)
    assert many_raised.value.details is not None
    sdk_issues = many_raised.value.details["issues"]
    assert isinstance(sdk_issues, list)
    assert len(sdk_issues) == 15
    many_mapped = map_exception(many_raised.value)
    assert many_mapped.details is not None
    mcp_issues = many_mapped.details["issues"]
    assert isinstance(mcp_issues, list)
    assert len(mcp_issues) == 10


def _get_validation_error() -> ValidationError:
    with pytest.raises(ValidationError) as error:
        MCPSettings.model_validate({"max_concurrency": 0})
    return error.value


def test_tool_error_keeps_bounded_recovery_contract() -> None:
    mapped = map_exception(
        MCPToolError(
            "partial_failure",
            "One step failed",
            details={"completed": 1},
            recovery="Inspect the returned receipt.",
        )
    )
    assert mapped.details == {"completed": 1}
    assert mapped.recovery == "Inspect the returned receipt."


def test_connection_requires_explicit_url_and_prefers_environment_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ConnectionConfigurationError, match="No Kitaru server"):
        mcp_server.resolve_connection(MCPSettings())
    monkeypatch.setenv("KITARU_API_KEY", "KITKEY_secret")
    connection = mcp_server.resolve_connection(
        MCPSettings(server_url="https://example.test/root/")
    )
    assert connection.server_url == "https://example.test/root"
    assert connection.credential_source == "environment"
    assert connection.api_key == "KITKEY_secret"
    assert connection.credential_store is None


def test_connection_uses_store_keyed_by_fixed_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requested: list[str] = []
    stored = object()

    class FakeStore:
        def get(self, url: str) -> object:
            requested.append(url)
            return stored

    fake_store = FakeStore()
    monkeypatch.delenv("KITARU_API_KEY", raising=False)
    monkeypatch.setattr(mcp_connection, "CredentialStore", lambda: fake_store)
    connection = mcp_connection.resolve_connection("https://example.test/root/")
    assert requested == ["https://example.test/root"]
    assert connection.credential_source == "stored"
    assert connection.api_key is None
    assert connection.credential_store is fake_store


def test_connection_rejects_malformed_port() -> None:
    with pytest.raises(ConnectionConfigurationError, match="invalid port"):
        mcp_connection.resolve_connection("https://example.test:not-a-port")


@pytest.mark.parametrize("option", ["--context", "--retries"])
def test_removed_connection_options_are_rejected(option: str) -> None:
    with pytest.raises(SystemExit):
        mcp_server._parse_arguments([option, "value"])


def test_process_client_disables_transport_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def fake_client(**kwargs: object) -> object:
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(mcp_server, "KitaruAPIClient", fake_client)
    connection = MCPConnection(
        server_url="https://example.test",
        credential_source="environment",
        api_key="KITKEY_secret",
        credential_store=None,
    )
    mcp_server._build_client(MCPSettings(), connection)
    assert captured == {
        "base_url": "https://example.test",
        "api_key": "KITKEY_secret",
        "credential_store": None,
        "timeout": 30.0,
        "retries": 0,
        "pool_size": 20,
        "analytics_source": AnalyticsSource.MCP,
    }


@pytest.fixture
def _restore_root_logging() -> Iterator[None]:
    # `main` reconfigures the root logger with `force=True`, which would leave a
    # handler bound to this test's captured stderr for every later test.
    handlers, level = logging.root.handlers[:], logging.root.level
    yield
    logging.root.handlers[:] = handlers
    logging.root.setLevel(level)


@pytest.mark.usefixtures("_restore_root_logging")
def test_main_maps_command_line_options_onto_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started: list[MCPSettings] = []

    async def fake_run_stdio(settings: MCPSettings) -> None:
        started.append(settings)

    monkeypatch.setattr(mcp_server, "run_stdio", fake_run_stdio)
    exit_code = mcp_server.main(
        [
            "--mode",
            "standard",
            "--server",
            "https://example.test",
            "--timeout",
            "5",
            "--handler-timeout",
            "7",
            "--pool-size",
            "3",
            "--max-concurrency",
            "2",
            "--debug",
        ]
    )
    assert exit_code == 0
    [settings] = started
    assert settings.mode is CapabilityMode.STANDARD
    assert settings.server_url == "https://example.test"
    assert (settings.timeout, settings.handler_timeout) == (5, 7)
    assert (settings.pool_size, settings.max_concurrency) == (3, 2)
    assert settings.debug is True


@pytest.mark.usefixtures("_restore_root_logging")
@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--mode", "admin"], "invalid choice: 'admin'"),
        (["--server", "https://example.test", "--max-concurrency", "0"], "greater"),
        ([], "No Kitaru server URL is configured"),
        (["--server", "ftp://example.test"], "must be an HTTP(S) URL"),
    ],
)
def test_main_startup_failures_exit_two_with_a_readable_error(
    argv: list[str],
    message: str,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("KITARU_MCP_SERVER", "KITARU_API_URL", "KITARU_MCP_MODE"):
        monkeypatch.delenv(name, raising=False)
    assert mcp_server.main(argv) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert message in captured.err
    assert "Traceback" not in captured.err


@pytest.mark.usefixtures("_restore_root_logging")
def test_main_exits_cleanly_on_keyboard_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def interrupted(settings: MCPSettings) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(mcp_server, "run_stdio", interrupted)
    assert mcp_server.main(["--server", "https://example.test"]) == 0
