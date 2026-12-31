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
"""Shared LangSmith SDK fakes for the LangSmith adapter."""

import asyncio
import re
import uuid
from collections.abc import AsyncIterator, Callable, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest
from langsmith.types.run import Run
from langsmith.types.run_type import RunType

import kitaru_langsmith_importer.adapter as adapter_module
import kitaru_langsmith_importer.api as api_module

RunsBuilder = Callable[[str], list[Run]]

PROJECT_ID = "11111111-1111-4111-8111-111111111111"

_RANGE_FILTER_RE = re.compile(r'lt\(start_time, "(?P<until>[^"]+)"\)')


def build_run(
    run_id: str,
    trace_id: str,
    *,
    parent_run_id: str | None = None,
    parent_run_ids: list[str] | None = None,
    name: str = "kitaru-run",
    run_type: str = "chain",
    status: Literal["SUCCESS", "ERROR", "PENDING"] = "SUCCESS",
    start_time: datetime = datetime(2026, 7, 24, 10, 0, tzinfo=UTC),
    end_time: datetime | None = datetime(2026, 7, 24, 10, 1, tzinfo=UTC),
    **extra: Any,
) -> Run:
    """Build one LangSmith v2 run."""
    resolved_parents = (
        parent_run_ids
        if parent_run_ids is not None
        else ([parent_run_id] if parent_run_id else [])
    )
    return Run(
        id=run_id,
        trace_id=trace_id,
        parent_run_ids=resolved_parents,
        is_root=not resolved_parents,
        project_id=PROJECT_ID,
        name=name,
        run_type=cast(RunType, run_type.upper()),
        status=status,
        start_time=start_time,
        end_time=end_time,
        inputs={"messages": [{"role": "user", "content": "Weather?"}]},
        outputs={"role": "assistant", "content": "Sunny."},
        **extra,
    )


def build_complete_runs(trace_id: str) -> list[Run]:
    """Build finished runs with a root run and a nested LLM run."""
    return [
        build_run(trace_id, trace_id),
        build_run(
            str(uuid.uuid5(uuid.NAMESPACE_OID, f"{trace_id}-llm")),
            trace_id,
            parent_run_id=trace_id,
            name="llm-call",
            run_type="llm",
            start_time=datetime(2026, 7, 24, 10, 0, 1, tzinfo=UTC),
            extra={"metadata": {"ls_model_name": "gpt-5-nano"}},
        ),
    ]


def build_root_run(
    trace_id: str,
    *,
    start_time: datetime,
    end_time: datetime | None = None,
    thread_id: str | None = None,
) -> Run:
    """Build one root run, its id and trace id equal to trace_id."""
    kwargs: dict[str, Any] = (
        {"extra": {"metadata": {"thread_id": thread_id}}} if thread_id else {}
    )
    return build_run(
        trace_id,
        trace_id,
        start_time=start_time,
        end_time=end_time or start_time + timedelta(seconds=2),
        **kwargs,
    )


def build_child_run(
    trace_id: str,
    *,
    start_time: datetime,
    end_time: datetime | None = None,
    name: str = "llm-call",
) -> Run:
    """Build one non-root run of a trace."""
    run_id = str(
        uuid.uuid5(uuid.NAMESPACE_OID, f"{trace_id}-{name}-{start_time.isoformat()}")
    )
    return build_run(
        run_id,
        trace_id,
        parent_run_id=trace_id,
        name=name,
        run_type="llm",
        start_time=start_time,
        end_time=end_time or start_time + timedelta(minutes=1),
    )


def seed_range_runs(fake: "FakeLangSmith", roots: list[Run]) -> None:
    """Populate the fake's range listing pool with each root and a matching child.

    Args:
        fake: Fake LangSmith SDK to populate.
        roots: Root runs to seed, each paired with one child run starting
            one second later.
    """
    for root in roots:
        assert root.start_time is not None
        assert root.trace_id is not None
        fake.range_runs.append(root)
        fake.range_runs.append(
            build_child_run(
                str(root.trace_id), start_time=root.start_time + timedelta(seconds=1)
            )
        )


class FakeRunTree:
    """Run tree fake carrying only the client the adapter reads."""

    def __init__(self, client: "FakeLangSmithClient") -> None:
        self.client = client


class _FakeRunsResource:
    """Fake LangSmith v2 runs resource routing async queries to scripted runs."""

    def __init__(self, fake: "FakeLangSmith") -> None:
        self._fake = fake

    def query(
        self,
        *,
        project_ids: list[str] | None = None,
        trace_id: str | None = None,
        is_root: bool | None = None,
        min_start_time: datetime | None = None,
        max_start_time: datetime | None = None,
        filter: str | None = None,
        selects: list[str] | None = None,
    ) -> AsyncIterator[Run]:
        assert selects is not None and "ID" in selects, "selects must include ID"
        assert project_ids == [PROJECT_ID], f"unexpected project_ids {project_ids!r}"
        return self._iter_query(
            project_ids=project_ids,
            trace_id=trace_id,
            is_root=is_root,
            min_start_time=min_start_time,
            max_start_time=max_start_time,
            filter=filter,
            selects=selects,
        )

    async def _iter_query(
        self,
        *,
        project_ids: list[str],
        trace_id: str | None,
        is_root: bool | None,
        min_start_time: datetime | None,
        max_start_time: datetime | None,
        filter: str | None,
        selects: list[str],
    ) -> AsyncIterator[Run]:
        if trace_id is not None:
            self._fake.in_flight += 1
            self._fake.peak_in_flight = max(
                self._fake.peak_in_flight, self._fake.in_flight
            )
            delay = self._fake.fetch_delays.pop(0) if self._fake.fetch_delays else 0.0
            try:
                if delay:
                    await asyncio.sleep(delay)
                if self._fake.raise_once is not None:
                    error = self._fake.raise_once
                    self._fake.raise_once = None
                    raise error
                self._fake.requested.append(trace_id)
                self._fake.trace_calls.append(
                    {
                        "project_ids": project_ids,
                        "trace_id": trace_id,
                        "min_start_time": min_start_time,
                        "selects": selects,
                    }
                )
                self._fake.events.append("poll")
                assert self._fake.runs_builders, "unexpected run query poll"
                builder = self._fake.runs_builders.pop(0)
                for run in builder(trace_id):
                    yield run
            finally:
                self._fake.in_flight -= 1
            return

        if is_root:
            self._fake.root_listing_calls.append(
                {
                    "project_ids": project_ids,
                    "is_root": is_root,
                    "min_start_time": min_start_time,
                    "max_start_time": max_start_time,
                    "filter": filter,
                    "selects": selects,
                }
            )
            assert self._fake.root_run_listings, "unexpected root run listing"
            for run in self._fake.root_run_listings.pop(0):
                yield run
            return

        assert min_start_time is not None and filter is not None
        match = _RANGE_FILTER_RE.fullmatch(filter)
        assert match is not None, f"unexpected range filter {filter!r}"
        until = datetime.fromisoformat(match["until"])
        self._fake.range_in_flight += 1
        self._fake.range_peak_in_flight = max(
            self._fake.range_peak_in_flight, self._fake.range_in_flight
        )
        delay = self._fake.range_delays.pop(0) if self._fake.range_delays else 0.0
        try:
            if delay:
                await asyncio.sleep(delay)
            self._fake.range_calls.append(
                {
                    "project_ids": project_ids,
                    "min_start_time": min_start_time,
                    "max_start_time": max_start_time,
                    "filter": filter,
                    "selects": selects,
                }
            )
            for run in self._fake.range_runs:
                if (
                    run.start_time is not None
                    and min_start_time <= run.start_time < until
                ):
                    yield run
        finally:
            self._fake.range_in_flight -= 1


class FakeLangSmithClient:
    """LangSmith client fake routing v2 run queries and project lookups."""

    def __init__(self, fake: "FakeLangSmith") -> None:
        self._fake = fake
        self.runs = _FakeRunsResource(fake)

    def flush(self) -> None:
        self._fake.events.append("flush")

    async def aread_project(
        self,
        *,
        project_id: str | None = None,
        project_name: str | None = None,
        include_stats: bool = False,
    ) -> SimpleNamespace:
        del include_stats
        if self._fake.raise_project_once is not None:
            error = self._fake.raise_project_once
            self._fake.raise_project_once = None
            raise error
        self._fake.project_lookup_calls.append(
            {"project_id": project_id, "project_name": project_name}
        )
        return SimpleNamespace(id=uuid.UUID(PROJECT_ID), name=project_name)


class FakeLangSmith:
    """LangSmith SDK fake with scripted trace runs."""

    def __init__(self) -> None:
        self.runs_builders: list[RunsBuilder] = []
        self.requested: list[str] = []
        self.trace_calls: list[dict[str, Any]] = []
        self.events: list[str] = []
        self.pinned_run_ids: list[uuid.UUID] = []
        self.project_lookup_calls: list[dict[str, Any]] = []
        self.root_run_listings: list[list[Run]] = []
        self.root_listing_calls: list[dict[str, Any]] = []
        self.range_runs: list[Run] = []
        self.range_calls: list[dict[str, Any]] = []
        self.range_delays: list[float] = []
        self.range_in_flight = 0
        self.range_peak_in_flight = 0
        self.default_project_name = "fake-default-project"
        self.fetch_delays: list[float] = []
        self.in_flight = 0
        self.peak_in_flight = 0
        self.raise_once: Exception | None = None
        self.raise_project_once: Exception | None = None
        self.client = FakeLangSmithClient(self)

    @contextmanager
    def tracing_context(self, *, enabled: bool) -> Generator[None, None, None]:
        assert enabled is True
        self.events.append("tracing-enter")
        yield
        self.events.append("tracing-exit")

    @contextmanager
    def trace(
        self, *, name: str, run_id: uuid.UUID, parent: str
    ) -> Generator[FakeRunTree, None, None]:
        assert name == "kitaru-run"
        assert parent == "ignore"
        self.pinned_run_ids.append(run_id)
        self.events.append("trace-enter")
        yield FakeRunTree(self.client)
        self.events.append("trace-exit")

    def get_cached_client(self) -> FakeLangSmithClient:
        return self.client


@pytest.fixture(autouse=True)
def _fast_polling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api_module, "_POLL_INTERVAL", 0.0)


@pytest.fixture
def fake_langsmith(monkeypatch: pytest.MonkeyPatch) -> FakeLangSmith:
    """Create a fake LangSmith SDK and route the adapter to it."""
    fake = FakeLangSmith()
    monkeypatch.setattr(adapter_module, "tracing_context", fake.tracing_context)
    monkeypatch.setattr(adapter_module, "trace", fake.trace)
    monkeypatch.setattr(adapter_module, "get_cached_client", fake.get_cached_client)
    monkeypatch.setattr(
        api_module, "get_tracer_project", lambda: fake.default_project_name
    )
    return fake


@pytest.fixture
def fake_langsmith_api(monkeypatch: pytest.MonkeyPatch) -> FakeLangSmith:
    """Create a fake LangSmith SDK and route the fetch entrypoint to it."""
    fake = FakeLangSmith()
    monkeypatch.setattr(api_module, "RateLimitAwareClient", lambda: fake.client)
    monkeypatch.setattr(
        api_module, "get_tracer_project", lambda: fake.default_project_name
    )
    return fake
