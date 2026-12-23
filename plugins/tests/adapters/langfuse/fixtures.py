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
"""Shared Langfuse SDK fakes for the Langfuse adapter."""

import asyncio
import json
from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest
from langfuse.api import (
    MetricsV2Response,
    ObservationsV2Meta,
    ObservationsV2Response,
    ObservationV2,
)
from langfuse.api.core import ApiError
from langfuse.types import TraceContext

import kitaru_langfuse_importer.adapter as adapter_module
import kitaru_langfuse_importer.api as api_module

TraceBuilder = Callable[[str], api_module.FetchedTrace]


def build_observation(
    observation_id: str,
    trace_id: str,
    *,
    parent_id: str | None = None,
    observation_type: str = "SPAN",
    end_time: str | None = "2026-07-24T10:00:01Z",
    **extra: Any,
) -> dict[str, Any]:
    """Build one Langfuse API observation record."""
    return build_observation_v2(
        observation_id,
        trace_id,
        parent_id=parent_id,
        observation_type=observation_type,
        end_time=end_time,
        **extra,
    ).model_dump()


def build_observation_v2(
    observation_id: str,
    trace_id: str,
    *,
    parent_id: str | None = None,
    observation_type: str = "SPAN",
    end_time: str | None = "2026-07-24T10:00:01Z",
    project_id: str = "project-1",
    **extra: Any,
) -> ObservationV2:
    """Build one bulk-listed Langfuse v2 observation."""
    fields: dict[str, Any] = {
        "id": observation_id,
        "trace_id": trace_id,
        "project_id": project_id,
        "type": observation_type,
        "name": observation_id,
        "start_time": "2026-07-24T10:00:00Z",
        "level": "DEFAULT",
        "environment": "default",
        "usage_details": {"input": 3, "output": 5},
        "cost_details": {"total": 0.001},
        "input": None,
        "output": None,
        "metadata": None,
        "model_parameters": None,
        **extra,
    }
    fields["end_time"] = end_time
    if parent_id is not None:
        fields["parent_observation_id"] = parent_id
    return ObservationV2.model_validate(fields)


def build_observations_page(
    observations: list[ObservationV2], *, cursor: str | None = None
) -> ObservationsV2Response:
    """Build one page of the Langfuse bulk observations listing response."""
    return ObservationsV2Response(
        data=observations, meta=ObservationsV2Meta(cursor=cursor)
    )


def build_trace(
    trace_id: str,
    observations: list[dict[str, Any]],
    *,
    session_id: str | None = None,
) -> api_module.FetchedTrace:
    """Build a project trace snapshot from real SDK observation models."""
    return api_module.FetchedTrace(
        id=trace_id,
        observations=[
            ObservationV2.model_validate({**row, "session_id": session_id})
            for row in observations
        ],
    )


def build_complete_trace(
    trace_id: str, *, session_id: str | None = None
) -> api_module.FetchedTrace:
    """Build one finished trace with a root span and a nested generation."""
    return build_trace(
        trace_id,
        [
            build_observation("obs-root", trace_id),
            build_observation(
                "obs-llm",
                trace_id,
                parent_id="obs-root",
                observation_type="GENERATION",
                model="gpt-5-nano",
            ),
        ],
        session_id=session_id,
    )


class FakeLangfuseClient:
    """Langfuse client fake with only the observations read API."""

    def __init__(self) -> None:
        self.trace_builders: list[TraceBuilder | Exception] = []
        self.observation_pages: dict[str, list[ObservationsV2Response]] = {}
        self.window_errors: list[Exception] = []
        self.observations: list[ObservationV2] = []
        self.observation_page_size: int | None = None
        self.observation_calls: list[dict[str, Any]] = []
        self.requested: list[str] = []
        # Trace ids of every batched full read, one list per read.
        self.batches: list[list[str]] = []
        self.events: list[str] = []
        self.trace_contexts: list[TraceContext] = []
        self.observation_delays: list[float] = []
        self.observation_in_flight = 0
        self.observation_peak_in_flight = 0
        # Metrics rows to answer with; None answers like a server without metrics.
        self.metrics_rows: list[dict[str, Any]] | None = None
        self.metrics_queries: list[dict[str, Any]] = []
        # Error every metrics query raises, such as a spent daily quota.
        self.metrics_error: ApiError | None = None
        # Headers on every observations response, such as a rate limit.
        self.response_headers: dict[str, str] = {}
        # Observation reads allowed before each further read answers 429.
        self.reads_before_rate_limit: int | None = None
        self.async_api = SimpleNamespace(
            observations=SimpleNamespace(
                get_many=self._get_many,
                with_raw_response=SimpleNamespace(get_many=self._get_many_raw),
            ),
            metrics=SimpleNamespace(metrics=self._get_metrics),
        )

    async def _get_many_raw(self, **kwargs: Any) -> SimpleNamespace:
        """Answer like the raw client, with the response headers."""
        data = await self._get_many(**kwargs)
        return SimpleNamespace(data=data, headers=self.response_headers)

    def _check_rate_limit(self) -> None:
        if self.reads_before_rate_limit is None:
            return
        if self.reads_before_rate_limit <= 0:
            raise ApiError(
                status_code=429,
                headers={"retry-after": "30", **self.response_headers},
                body={},
            )
        self.reads_before_rate_limit -= 1

    async def _get_metrics(self, *, query: str, **_: Any) -> MetricsV2Response:
        parsed = json.loads(query)
        self.metrics_queries.append(parsed)
        if self.metrics_error is not None:
            raise self.metrics_error
        if self.metrics_rows is None:
            raise ApiError(status_code=404, headers={}, body={})
        since = datetime.fromisoformat(parsed["fromTimestamp"]).timestamp()
        until = datetime.fromisoformat(parsed["toTimestamp"]).timestamp()
        rows = []
        # Like Langfuse, rows outside the range are left out and an hourly
        # query adds up the per-minute rows of each hour.
        totals: dict[tuple[str, Any], float] = {}
        for row in self.metrics_rows:
            if "time_dimension" not in row:
                rows.append(row)
                continue
            moment = datetime.fromisoformat(row["time_dimension"])
            if not since <= moment.timestamp() < until:
                continue
            if parsed["timeDimension"]["granularity"] != "hour" or moment.minute == 0:
                rows.append(row)
                continue
            hour = moment.replace(minute=0, second=0, microsecond=0).isoformat()
            key = (hour, row.get("isRootObservation"))
            totals[key] = totals.get(key, 0) + float(row["count_count"])
        rows.extend(
            {"time_dimension": hour, "isRootObservation": root, "count_count": count}
            for (hour, root), count in totals.items()
        )
        return MetricsV2Response(data=rows)

    async def _get_many(self, **kwargs: Any) -> ObservationsV2Response:
        self._check_rate_limit()
        self.observation_calls.append(dict(kwargs))
        self.observation_in_flight += 1
        self.observation_peak_in_flight = max(
            self.observation_peak_in_flight, self.observation_in_flight
        )
        try:
            if self.observation_delays:
                await asyncio.sleep(self.observation_delays.pop(0))
            trace_id = kwargs.get("trace_id")
            if trace_id is not None:
                if kwargs["fields"] == "core,basic":
                    return self._page(
                        [row for row in self.observations if row.trace_id == trace_id],
                        kwargs,
                    )
                if kwargs.get("cursor") is None:
                    self.requested.append(trace_id)
                    self.events.append("poll")
                    if self.trace_builders:
                        builder = self.trace_builders.pop(0)
                        if isinstance(builder, Exception):
                            raise builder
                        trace = builder(trace_id)
                        self.observation_pages[trace_id] = [
                            build_observations_page(trace.observations)
                        ]
                pages = self.observation_pages.get(trace_id)
                if pages:
                    return pages.pop(0)
                return self._page(
                    [row for row in self.observations if row.trace_id == trace_id],
                    kwargs,
                )
            if "filter" in kwargs:
                return self._list_traces(kwargs)
            return self._list_window(kwargs)
        finally:
            self.observation_in_flight -= 1

    def _list_traces(self, kwargs: dict[str, Any]) -> ObservationsV2Response:
        """Answer a trace id filter read from the observation pool, paged.

        A full read records its traces as requested and, like a per-trace
        read, takes the next trace builder error, failing the whole read.
        """
        [condition] = json.loads(kwargs["filter"])
        assert condition == {
            "type": "stringOptions",
            "column": "traceId",
            "operator": "any of",
            "value": condition["value"],
        }
        trace_ids = condition["value"]
        if kwargs["fields"] != "core,basic" and kwargs.get("cursor") is None:
            self.batches.append(trace_ids)
            self.requested.extend(trace_ids)
            self.events.extend("poll" for _ in trace_ids)
            builder = self.trace_builders[0] if self.trace_builders else None
            if isinstance(builder, Exception):
                self.trace_builders.pop(0)
                raise builder
        return self._page(
            [row for row in self.observations if row.trace_id in trace_ids], kwargs
        )

    def _list_window(self, kwargs: dict[str, Any]) -> ObservationsV2Response:
        """Answer a start time range listing from the observation pool, paged."""
        if self.window_errors:
            raise self.window_errors.pop(0)
        since = kwargs["from_start_time"]
        until = kwargs["to_start_time"]
        matching = [
            observation
            for observation in self.observations
            if since <= observation.start_time < until
        ]
        return self._page(matching, kwargs)

    def _page(
        self, observations: list[ObservationV2], kwargs: dict[str, Any]
    ) -> ObservationsV2Response:
        """Return newest-first cursor pages, like the real endpoint."""
        matching = sorted(
            observations, key=lambda row: (row.start_time, row.id), reverse=True
        )
        page_size = self.observation_page_size or kwargs["limit"]
        cursor = kwargs.get("cursor")
        offset = int(cursor.removeprefix("offset-")) if cursor else 0
        page = matching[offset : offset + page_size]
        next_offset = offset + page_size
        next_cursor = f"offset-{next_offset}" if next_offset < len(matching) else None
        return build_observations_page(page, cursor=next_cursor)

    @contextmanager
    def start_as_current_observation(
        self, *, name: str, trace_context: TraceContext
    ) -> Generator[None, None, None]:
        self.trace_contexts.append(trace_context)
        self.events.append("span-enter")
        yield
        self.events.append("span-exit")

    def flush(self) -> None:
        self.events.append("flush")


def seed_default_observations(
    fake: FakeLangfuseClient,
    trace_ids: list[str],
    *,
    start_times: dict[str, str] | None = None,
) -> None:
    """Populate the fake's bulk observations listing for the default trace shape.

    Args:
        fake: Fake Langfuse client to populate.
        trace_ids: Trace ids to seed, each with a root span and a nested
            generation matching `build_complete_trace`'s observations.
        start_times: Observation start time per trace id, for time range
            listings.
    """
    start_times = start_times or {}
    for trace_id in trace_ids:
        start_time = start_times.get(trace_id, "2026-07-24T10:00:00Z")
        observations = [
            build_observation_v2("obs-root", trace_id, start_time=start_time),
            build_observation_v2(
                "obs-llm",
                trace_id,
                parent_id="obs-root",
                observation_type="GENERATION",
                model="gpt-5-nano",
                start_time=start_time,
            ),
        ]
        fake.observations.extend(observations)


@pytest.fixture(autouse=True)
def _fast_polling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api_module, "_POLL_INTERVAL", 0.0)


@pytest.fixture
def fake_langfuse(monkeypatch: pytest.MonkeyPatch) -> FakeLangfuseClient:
    """Create a fake Langfuse client and route the adapter to it."""
    fake = FakeLangfuseClient()
    monkeypatch.setenv("LANGFUSE_BASE_URL", "http://langfuse.test")
    monkeypatch.setattr(adapter_module, "get_client", lambda: fake)
    monkeypatch.setattr(api_module, "get_client", lambda: fake)
    return fake
