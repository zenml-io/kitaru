#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Tests for the lazy OpenAI insight generator adapter."""

import uuid
from functools import partial
from types import SimpleNamespace

import httpx2
import openai
import pytest

from kitaru.api_models.v1.insight import StatGridArtifact, StatItem
from kitaru_post_import_insights.generation import (
    AnalystPlan,
    AnalystProjection,
    CandidateProjection,
    ModelGenerationConfig,
)
from kitaru_post_import_insights.models import EvidenceLocator
from kitaru_post_import_insights.openai_generator import (
    MissingOpenAICredential,
    OpenAIInsightGenerator,
)


class FakeResponses:
    def __init__(
        self,
        parsed: AnalystPlan,
        *,
        response_id: str = "resp_1",
        response_model: str = "returned-model",
    ) -> None:
        self.parsed = parsed
        self.response_id = response_id
        self.response_model = response_model
        self.has_usage = True
        self.kwargs: dict[str, object] | None = None

    async def parse(self, **kwargs):
        self.kwargs = kwargs
        return SimpleNamespace(
            id=self.response_id,
            model=self.response_model,
            usage=SimpleNamespace(input_tokens=10, output_tokens=5)
            if self.has_usage
            else None,
            output_parsed=self.parsed,
        )


def _projection() -> AnalystProjection:
    return AnalystProjection(
        content_hash="a" * 64,
        candidates=[
            CandidateProjection(
                id="candidate",
                family="tools",
                rank=0,
                deterministic_title="A tool repeats",
                deterministic_description="The same call appears again.",
                detector_description="Repeated calls",
                caveat=None,
                facts=[],
                chart_data=StatGridArtifact(
                    items=[StatItem(label="Observed", value=1)]
                ),
                evidence_locators=[
                    EvidenceLocator(
                        session_id=uuid.UUID("01990000-0000-7000-8000-000000000001"),
                        signal="test",
                    )
                ],
                contributing_session_count=1,
            )
        ],
    )


def test_missing_credential_fails_closed(monkeypatch) -> None:
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(MissingOpenAICredential, match="Set OPENAI_API_KEY") as caught:
        OpenAIInsightGenerator()
    assert str(caught.value) == (
        "Insights need an OpenAI key. Set OPENAI_API_KEY in your OpenAI "
        "connection or the worker's environment, then run the analysis again."
    )


@pytest.mark.parametrize("missing_module", ["openai", "openai_dependency"])
def test_missing_dependency_reports_install_extra_only_for_openai(
    monkeypatch: pytest.MonkeyPatch, missing_module: str
) -> None:
    error = ModuleNotFoundError("missing module", name=missing_module)

    def fail_import(name: str) -> None:
        raise error

    monkeypatch.setattr(
        "kitaru_post_import_insights.openai_generator.importlib.import_module",
        fail_import,
    )
    with pytest.raises(ModuleNotFoundError) as caught:
        OpenAIInsightGenerator(api_key="test-secret")

    assert caught.value.name == missing_module
    if missing_module == "openai":
        assert "kitaru-post-import-insights[openai]" in str(caught.value)
    else:
        assert caught.value is error


async def test_rate_limit_retries_within_the_analyst_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Let the real SDK retry a transient 429 without sending a live request."""
    plan = AnalystPlan(
        selected_candidate_ids=["candidate"],
        recommended_candidate_id="candidate",
        rationale="Useful.",
    )
    requests: list[httpx2.Request] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx2.Response(429, headers={"retry-after-ms": "1"}, json={})
        return httpx2.Response(
            200,
            json={
                "id": "resp_1",
                "model": "gpt-test",
                "output": [
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [
                            {"type": "output_text", "text": plan.model_dump_json()}
                        ],
                    }
                ],
            },
        )

    config = ModelGenerationConfig(model="gpt-test")
    async with httpx2.AsyncClient(transport=httpx2.MockTransport(respond)) as http:
        monkeypatch.setattr(
            openai, "AsyncOpenAI", partial(openai.AsyncOpenAI, http_client=http)
        )
        result = await OpenAIInsightGenerator(api_key="test-key").analyze(
            projection=_projection(),
            config=config,
            timeout_seconds=config.analyst_timeout_seconds,
        )
    assert result.value == plan
    assert len(requests) == 2
    for request in requests:
        assert request.extensions["timeout"]["connect"] == 5
        assert request.extensions["timeout"]["read"] == 60
    assert config.analyst_timeout_seconds == config.editor_timeout_seconds == 120
    assert config.total_timeout_seconds == 180


@pytest.mark.parametrize("has_usage", [False, True])
async def test_openai_request_is_bounded_and_not_stored(monkeypatch, has_usage) -> None:
    plan = AnalystPlan(
        selected_candidate_ids=["candidate"],
        recommended_candidate_id="candidate",
        rationale="Useful.",
    )
    responses = FakeResponses(plan)
    responses.has_usage = has_usage
    constructed = {}

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs) -> None:
            constructed.update(kwargs)
            self.responses = responses

    monkeypatch.setattr(openai, "AsyncOpenAI", FakeAsyncOpenAI)
    generator = OpenAIInsightGenerator(api_key="test-secret")
    result = await generator.analyze(
        projection=_projection(),
        config=ModelGenerationConfig(model="gpt-test"),
        timeout_seconds=4.0,
    )

    assert constructed == {"api_key": "test-secret", "max_retries": 2}
    assert responses.kwargs is not None
    assert responses.kwargs["store"] is False
    assert responses.kwargs["model"] == "gpt-test"
    assert responses.kwargs["max_output_tokens"] == 1000
    assert responses.kwargs["timeout"] == openai.Timeout(4.0)
    assert responses.kwargs["text_format"] is AnalystPlan
    assert "reasoning" not in responses.kwargs
    assert "test-secret" not in repr(generator)
    assert result.receipt.request_id == "resp_1"
    assert result.receipt.input_tokens == (10 if has_usage else None)
    assert result.receipt.output_tokens == (5 if has_usage else None)


async def test_openai_request_uses_configured_reasoning_effort(monkeypatch) -> None:
    """Pass an explicitly configured reasoning effort to OpenAI."""
    plan = AnalystPlan(
        selected_candidate_ids=["candidate"],
        recommended_candidate_id="candidate",
        rationale="Useful.",
    )
    responses = FakeResponses(plan)

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs) -> None:
            self.responses = responses

    monkeypatch.setattr(openai, "AsyncOpenAI", FakeAsyncOpenAI)
    generator = OpenAIInsightGenerator(api_key="test-secret")

    await generator.analyze(
        projection=_projection(),
        config=ModelGenerationConfig(model="gpt-test", reasoning_effort="low"),
        timeout_seconds=4.0,
    )

    assert responses.kwargs is not None
    assert responses.kwargs["reasoning"] == {"effort": "low"}


@pytest.mark.parametrize(
    ("response_id", "response_model", "expected_id", "expected_model"),
    [
        ("broken-\ud800-id", "valid-model", None, "valid-model"),
        ("valid-id", "broken-\udfff-model", "valid-id", None),
        ("broken-\ud800-id", "broken-\udfff-model", None, None),
    ],
)
async def test_malformed_provider_receipt_strings_are_omitted(
    monkeypatch,
    response_id: str,
    response_model: str,
    expected_id: str | None,
    expected_model: str | None,
) -> None:
    plan = AnalystPlan(
        selected_candidate_ids=["candidate"],
        recommended_candidate_id="candidate",
        rationale="Useful.",
    )
    responses = FakeResponses(
        plan,
        response_id=response_id,
        response_model=response_model,
    )

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs) -> None:
            self.responses = responses

    monkeypatch.setattr(openai, "AsyncOpenAI", FakeAsyncOpenAI)
    generator = OpenAIInsightGenerator(api_key="test-secret")

    result = await generator.analyze(
        projection=_projection(),
        config=ModelGenerationConfig(model="gpt-test"),
        timeout_seconds=4.0,
    )

    assert result.value == plan
    assert result.receipt.request_id == expected_id
    assert result.receipt.model == expected_model
    result.receipt.model_dump_json().encode("utf-8")


async def test_valid_unicode_provider_receipt_strings_are_preserved(
    monkeypatch,
) -> None:
    plan = AnalystPlan(
        selected_candidate_ids=["candidate"],
        recommended_candidate_id="candidate",
        rationale="Useful.",
    )
    responses = FakeResponses(
        plan,
        response_id="résp-🤖",
        response_model="modèle-λ",
    )

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs) -> None:
            self.responses = responses

    monkeypatch.setattr(openai, "AsyncOpenAI", FakeAsyncOpenAI)
    generator = OpenAIInsightGenerator(api_key="test-secret")

    result = await generator.analyze(
        projection=_projection(),
        config=ModelGenerationConfig(model="gpt-test"),
        timeout_seconds=4.0,
    )

    assert result.receipt.request_id == "résp-🤖"
    assert result.receipt.model == "modèle-λ"
    result.receipt.model_dump_json().encode("utf-8")


async def test_openai_sdk_timeout_remains_a_timeout(monkeypatch) -> None:
    class FakeAPITimeoutError(Exception):
        pass

    class TimeoutResponses:
        async def parse(self, **kwargs):
            raise FakeAPITimeoutError("provider detail")

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs) -> None:
            self.responses = TimeoutResponses()

    monkeypatch.setattr(openai, "APITimeoutError", FakeAPITimeoutError)
    monkeypatch.setattr(openai, "AsyncOpenAI", FakeAsyncOpenAI)
    generator = OpenAIInsightGenerator(api_key="test-secret")

    with pytest.raises(TimeoutError, match="analyst request timed out") as captured:
        await generator.analyze(
            projection=_projection(),
            config=ModelGenerationConfig(model="gpt-test"),
            timeout_seconds=4.0,
        )

    assert "provider detail" not in str(captured.value)
