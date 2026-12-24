"""Bounded, credential-first ElevenLabs import preflights."""

from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from typing import Any

import httpx
import pytest

import kitaru_elevenlabs_importer.api as api_module
from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.preflight import EstimatingImporter
from kitaru_elevenlabs_importer.importer import importer
from kitaru_elevenlabs_importer.preflight import ElevenLabsPreflightAdapter

WINDOW = ImportQuery.model_validate(
    {"since": "2026-07-24T00:00:00Z", "until": "2026-07-24T12:00:00Z"}
)
_WINDOW_END = datetime(2026, 7, 24, 12, tzinfo=UTC).timestamp()


def _mock_api(
    monkeypatch: pytest.MonkeyPatch,
    handler: Callable[[httpx.Request], httpx.Response],
) -> list[httpx.Request]:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    monkeypatch.setattr(
        api_module.httpx,
        "AsyncClient",
        partial(httpx.AsyncClient, transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setenv("ELEVENLABS_API_KEY", "elevenlabs-fixture-secret")
    return requests


def _row(index: int, status: str = "done") -> dict[str, Any]:
    return {
        "conversation_id": f"conv_{index}",
        "status": status,
        "start_time_unix_secs": int(_WINDOW_END) - 60 * (index + 1),
    }


def _detail(request: httpx.Request) -> httpx.Response:
    identifier = request.url.path.rsplit("/", 1)[-1]
    return httpx.Response(
        200,
        json={
            "conversation_id": identifier,
            "status": "done",
            "metadata": {"start_time_unix_secs": int(_WINDOW_END) - 60},
        },
    )


def _is_listing(request: httpx.Request) -> bool:
    return request.url.path.endswith("/conversations")


def _listing(
    rows: list[dict[str, Any]], *, has_more: bool = False
) -> Callable[[httpx.Request], httpx.Response]:
    def respond(request: httpx.Request) -> httpx.Response:
        if _is_listing(request):
            return httpx.Response(
                200,
                json={
                    "conversations": rows,
                    "has_more": has_more,
                    "next_cursor": "next" if has_more else None,
                },
            )
        return _detail(request)

    return respond


def test_importer_supports_estimates() -> None:
    assert isinstance(importer, EstimatingImporter)


@pytest.mark.parametrize(
    ("code", "status"),
    [
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (500, "error"),
    ],
)
async def test_access_failure_stops_after_first_call(
    monkeypatch: pytest.MonkeyPatch, code: int, status: str
) -> None:
    requests = _mock_api(
        monkeypatch,
        lambda _: httpx.Response(
            code, headers={"retry-after": "8"}, json={"detail": "sensitive"}
        ),
    )
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == status
    assert result.windows == []
    assert len(requests) == 1
    assert "sensitive" not in result.model_dump_json()
    assert (result.rate_limited_until is not None) == (code == 429)


async def test_missing_key_is_invalid_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_api(monkeypatch, _listing([]))
    monkeypatch.delenv("ELEVENLABS_API_KEY")
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "invalid_credentials"
    assert requests == []


async def test_network_failure_is_unreachable(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("offline", request=request)

    _mock_api(monkeypatch, fail)
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "unreachable"


async def test_one_listing_checks_access_without_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_row(0), _row(1), _row(2, status="processing"), {"status": "done"}]
    requests = _mock_api(monkeypatch, _listing(rows, has_more=True))
    query = ImportQuery.model_validate(
        {**WINDOW.model_dump(), "agent_id": "agent_1", "page_size": 50}
    )
    result = await importer.estimate(query, ImportPreflightBudget())
    assert result.access_check.status == "ok"
    # ElevenLabs has no count API, so the window holds no numbers.
    assert result.count_status == "unsupported"
    (window,) = result.windows
    assert window.sessions is None and window.duration_seconds is None
    assert result.suggestion is None
    (listing,) = requests
    assert listing.url.params["sort_direction"] == "desc"
    assert listing.url.params["page_size"] == "50"
    assert listing.url.params["agent_id"] == "agent_1"
    assert listing.url.params.get_list("exclude_statuses") == [
        "initiated",
        "in-progress",
        "processing",
    ]


async def test_exact_ids_check_access_with_one_detail_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_api(monkeypatch, _detail)
    query = ImportQuery.model_validate({"trace_ids": ["conv_a", "conv_missing"]})
    result = await importer.estimate(query, ImportPreflightBudget())
    assert result.access_check.status == "ok"
    assert result.windows == []
    (detail,) = requests
    assert detail.url.path.endswith("/conv_a")


async def test_adapter_mirrors_import_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    _mock_api(monkeypatch, _listing([_row(0)], has_more=True))
    query = api_module.ElevenLabsImportQuery.model_validate(
        {**WINDOW.model_dump(), "page_size": 25}
    )
    adapter = ElevenLabsPreflightAdapter(query)
    try:
        assert adapter.page_size == 25
        page = await adapter.list_window(*WINDOW.get_window())
        assert page.records[0].session_key is None
        assert await adapter.count_window(*WINDOW.get_window()) is None
        assert adapter.get_plan_limits() == ()
        assert adapter.classify_error(ValueError("other")) is None
    finally:
        await adapter.aclose()
