#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""The calibration page in a chat app: its tools, its requests, and its page."""

import json
import re
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from mcp.server import ServerRequestContext
from mcp.server.apps import APP_MIME_TYPE, EXTENSION_ID
from mcp.server.mcpserver import Context
from mcp.types import CallToolResult, ClientCapabilities

from kitaru.api_models.v1.evaluator import EvaluatorResponse
from kitaru.client.exceptions import NotFoundError
from kitaru.mcp import calibration_page
from kitaru.mcp.calibration_page import (
    READ_PATHS,
    WRITE_PATHS,
    find_refused_requests,
    is_allowed_request,
    load_calibration_page_html,
    read_calibration_page,
)
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.calibration import (
    CalibrationPageRead,
    CalibrationPageWrite,
)
from kitaru.mcp.server import create_server
from kitaru.mcp.settings import CapabilityMode, MCPSettings
from kitaru.mcp.tools.calibration import (
    handle_calibration_read,
    handle_calibration_write,
)

# Fixed, since test names are made from it and have to match between workers.
LABEL_ID = "018f4d5c-0000-7000-8000-000000000002"
EVALUATOR = "/api/v1/evaluators/018f4d5c-0000-7000-8000-000000000001"
APPS_CLIENT = ClientCapabilities(
    extensions={EXTENSION_ID: {"mimeTypes": [APP_MIME_TYPE]}}
)


class _Api:
    """Records requests and gives a fixed answer."""

    def __init__(self, answer: httpx.Response | Exception) -> None:
        self.calls: list[tuple[str, str, object]] = []
        self._answer = answer

    async def request(
        self, method: str, path: str, json: object = None
    ) -> httpx.Response:
        self.calls.append((method, path, json))
        if isinstance(self._answer, Exception):
            raise self._answer
        return self._answer


def _get_state(
    client: object, mode: CapabilityMode = CapabilityMode.STANDARD
) -> MCPServerState:
    return MCPServerState(MCPSettings(mode=mode), cast(Any, client))


async def _call(
    client: object,
    name: str,
    request: dict[str, object],
    capabilities: ClientCapabilities | None = APPS_CLIENT,
) -> CallToolResult:
    server = create_server(MCPSettings(mode=CapabilityMode.STANDARD))
    context = Context(
        request_context=ServerRequestContext(
            session=cast(Any, SimpleNamespace(client_capabilities=capabilities)),
            lifespan_context=_get_state(client),
            protocol_version="2026-07-28",
            method="tools/call",
        ),
        mcp_server=server,
    )
    result = await server.call_tool(name, {"request": request}, context)
    assert isinstance(result, CallToolResult)
    return result


def test_every_allowed_request_is_an_api_route() -> None:
    schema = json.loads(
        (Path(__file__).parents[2] / "openapi" / "openapi.json").read_text()
    )
    routes = {
        (method.upper(), re.sub(r"\{\w+\}", "{}", path))
        for path, methods in schema["paths"].items()
        for method in methods
    }
    allowed = {("GET", path) for path in READ_PATHS} | set(WRITE_PATHS)
    assert {
        (method, path)
        for method, path in allowed
        if (method, re.sub(r"\{\w+\}", "{}", path)) not in routes
    } == set()


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", f"{EVALUATOR}/expectations?size=100&status=confirmed"),
        ("GET", "/api/v1/ui/evaluators/calibration-status?ids=1"),
        ("POST", f"{EVALUATOR}/versions/2/accept"),
        ("DELETE", f"{EVALUATOR}/expectations/{LABEL_ID}"),
    ],
)
def test_page_requests_are_allowed(method: str, path: str) -> None:
    assert is_allowed_request(method, path)


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("DELETE", EVALUATOR),
        ("GET", "/api/v1/connections"),
        ("POST", "/api/v1/api-keys"),
        ("GET", f"{EVALUATOR}/../../connections"),
        ("GET", "/api/v1/evaluators/%2e%2e%2fconnections"),
        ("GET", "/api/v1/evaluators/../connections"),
        ("GET", "https://example.com/api/v1/evaluators"),
        ("GET", "//example.com/api/v1/evaluators"),
        ("GET", f"{EVALUATOR}\n"),
        ("PUT", f"{EVALUATOR}/expectations"),
    ],
)
async def test_other_requests_never_reach_the_server(method: str, path: str) -> None:
    assert not is_allowed_request(method, path)
    api = _Api(httpx.Response(200, json={}))
    if method == "GET":
        with pytest.raises(MCPToolError):
            await handle_calibration_read(
                _get_state(api), CalibrationPageRead(path=path)
            )
    elif method != "PUT":
        with pytest.raises(MCPToolError):
            await handle_calibration_write(
                _get_state(api),
                CalibrationPageWrite(method=cast(Any, method), path=path),
            )
    assert api.calls == []


async def test_write_passes_the_body_and_the_answer() -> None:
    api = _Api(httpx.Response(201, json={"id": "1"}))
    path = f"{EVALUATOR}/expectations"
    result = await _call(
        api,
        "kitaru_calibration_write",
        {"method": "POST", "path": path, "body": {"passed": True}},
    )
    assert api.calls == [("POST", path, {"passed": True})]
    assert result.structured_content is not None
    assert result.structured_content["data"] == {
        "status": 201,
        "content_type": "application/json",
        "body": {"id": "1"},
    }


async def test_empty_and_text_answers_keep_their_shape() -> None:
    script = "def evaluate():\n    return True\n"
    text = await _call(
        _Api(httpx.Response(200, text=script)),
        "kitaru_calibration_read",
        {"path": f"/api/v1/blobs/{uuid.uuid4()}/content"},
    )
    assert text.structured_content is not None
    assert text.structured_content["data"]["body"] == script
    empty = await _call(
        _Api(httpx.Response(204)),
        "kitaru_calibration_write",
        {"method": "DELETE", "path": f"{EVALUATOR}/expectations/{LABEL_ID}"},
    )
    assert empty.structured_content is not None
    assert empty.structured_content["data"]["status"] == 204


async def test_server_refusal_reaches_the_page_with_its_status() -> None:
    result = await _call(
        _Api(NotFoundError(404, "Evaluator not found")),
        "kitaru_calibration_read",
        {"path": EVALUATOR},
    )
    assert not result.is_error
    assert result.structured_content is not None
    assert result.structured_content["data"]["status"] == 404
    assert result.structured_content["data"]["body"]["detail"] == "Evaluator not found"


@pytest.mark.parametrize(
    "name", ["kitaru_calibration_read", "kitaru_calibration_write"]
)
async def test_client_without_views_cannot_send_page_requests(name: str) -> None:
    api = _Api(httpx.Response(200, json={}))
    request: dict[str, object] = {"path": f"{EVALUATOR}/expectations"}
    if name.endswith("write"):
        request["method"] = "POST"
    result = await _call(api, name, request, ClientCapabilities())
    assert result.is_error
    assert api.calls == []


def _get_window_client(evaluator_id: uuid.UUID) -> object:
    evaluator = EvaluatorResponse.model_construct(
        id=evaluator_id, name="refund-review", agent_id=None
    )

    async def get(_id: uuid.UUID) -> object:
        return evaluator

    async def get_info() -> object:
        return SimpleNamespace(
            dashboard_url="https://kitaru.example.com", ui_version=None
        )

    return SimpleNamespace(
        evaluators=SimpleNamespace(get=get),
        info=SimpleNamespace(get=get_info),
        base_url="https://api.example.com",
    )


async def test_window_opens_on_the_evaluator(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "kitaru.mcp.tools.calibration.read_calibration_page", lambda: "<html></html>"
    )
    evaluator_id = uuid.uuid4()
    result = await _call(
        _get_window_client(evaluator_id),
        "kitaru_calibration_window",
        {"evaluator": str(evaluator_id), "calibrate": True},
    )
    assert result.structured_content is not None
    assert result.structured_content["data"] == {
        "evaluator_id": str(evaluator_id),
        "evaluator_name": "refund-review",
        "agent_id": None,
        "calibrate": True,
        "can_write": True,
        "session_url": "https://kitaru.example.com/sessions/{session_id}",
    }


async def test_window_says_when_the_page_is_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "kitaru.mcp.tools.calibration.read_calibration_page", lambda: None
    )
    result = await _call(
        SimpleNamespace(), "kitaru_calibration_window", {"evaluator": "refund-review"}
    )
    assert result.is_error
    assert "does not include" in str(result.structured_content)


def test_missing_page_still_has_a_view(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(calibration_page, "read_calibration_page", lambda: None)
    load_calibration_page_html.cache_clear()
    try:
        assert "does not include" in load_calibration_page_html()
    finally:
        load_calibration_page_html.cache_clear()


def test_refused_requests_of_a_page_are_found() -> None:
    page = 'a.GET(`/api/v1/evaluators`,{});b.POST("/api/v1/secrets",{body:c})'
    assert find_refused_requests(page) == ["POST /api/v1/secrets"]
    with pytest.raises(ValueError, match="no API request"):
        find_refused_requests("<html></html>")


def test_bundled_page_sends_only_allowed_requests() -> None:
    page = read_calibration_page()
    if page is None:
        pytest.skip("The Kitaru UI is not bundled in this checkout.")
    assert find_refused_requests(page) == []
