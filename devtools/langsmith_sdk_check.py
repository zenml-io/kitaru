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
"""LangSmith SDK smoke check used by devtools/check_importer_sdks.py."""

import importlib.metadata
import json
import os
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


async def check_langsmith(
    *,
    require_live: bool = False,
    import_plugin_module: Callable[[str], Any],
    start_stub_server: Callable[
        [type[BaseHTTPRequestHandler]], tuple[ThreadingHTTPServer, str]
    ],
    restore_env: Callable[[dict[str, str | None]], None],
    summarize_parsed_items: Callable[[list[Any]], dict[str, int]],
) -> dict[str, Any]:
    """Run a read-only LangSmith API probe when credentials exist, or a local stub."""
    langsmith = import_plugin_module("langsmith")
    langsmith_run_trees = import_plugin_module("langsmith.run_trees")
    langsmith_utils = import_plugin_module("langsmith.utils")
    ls_api = import_plugin_module("kitaru_langsmith_importer.api")
    ls_importer = import_plugin_module("kitaru_langsmith_importer.importer")
    import_plugin_module("kitaru_langsmith_importer.adapter")

    version = importlib.metadata.version("langsmith")
    client_cls = langsmith.Client
    if not (
        callable(langsmith.trace)
        and callable(langsmith.tracing_context)
        and callable(langsmith_run_trees.get_cached_client)
        and callable(langsmith_utils.get_tracer_project)
        and callable(client_cls.aread_project)
        and isinstance(client_cls.runs, property)
        and langsmith.RateLimitError is not None
        and langsmith_utils.LangSmithRateLimitError is not None
    ):
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "contract_error",
            "error": "Expected langsmith SDK symbols drifted.",
            "ok": False,
        }

    api_key = (
        os.environ.get("LANGSMITH_API_KEY", "").strip()
        or os.environ.get("LANGCHAIN_API_KEY", "").strip()
    )
    if api_key:
        until = datetime.now(UTC)
        since = until - timedelta(minutes=1)
        query: dict[str, Any] = {
            "since": since.isoformat(),
            "until": until.isoformat(),
        }
        project_name = (
            os.environ.get("LANGSMITH_PROJECT", "").strip()
            or os.environ.get("LANGCHAIN_PROJECT", "").strip()
        )
        if project_name:
            query["project_name"] = project_name
        payloads = [payload async for payload in ls_api.fetch(query)]
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "live_cloud_readonly",
            "window_payloads": len(payloads),
            "ok": True,
        }

    if require_live:
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "missing_credentials",
            "error": "Set LANGSMITH_API_KEY (or LANGCHAIN_API_KEY) for live mode.",
            "ok": False,
        }

    now = datetime.now(UTC).replace(microsecond=0)
    project_id = "11111111-1111-4111-8111-111111111111"
    tenant_id = "22222222-2222-4222-8222-222222222222"
    trace_id = str(uuid.uuid4())
    tool_run_id = str(uuid.uuid4())
    llm_run_id = str(uuid.uuid4())
    start_iso = now.isoformat().replace("+00:00", "Z")
    ts_prefix = now.strftime("%Y%m%dT%H%M%S")
    tool_start_iso = (
        (now + timedelta(milliseconds=100)).isoformat().replace("+00:00", "Z")
    )
    tool_end_iso = (
        (now + timedelta(milliseconds=300)).isoformat().replace("+00:00", "Z")
    )
    llm_start_iso = (
        (now + timedelta(milliseconds=400)).isoformat().replace("+00:00", "Z")
    )
    llm_end_iso = (now + timedelta(milliseconds=800)).isoformat().replace("+00:00", "Z")
    end_iso = (now + timedelta(seconds=1)).isoformat().replace("+00:00", "Z")

    v1_runs = [
        {
            "id": trace_id,
            "trace_id": trace_id,
            "session_id": project_id,
            "parent_run_id": None,
            "name": "kitaru-run",
            "run_type": "chain",
            "status": "success",
            "start_time": start_iso,
            "end_time": end_iso,
            "dotted_order": f"{ts_prefix}000000Z{trace_id}",
            "inputs": {"messages": [{"role": "user", "content": "Order ORD-1007?"}]},
            "outputs": {"role": "assistant", "content": "Refund queued."},
            "extra": {"metadata": {"thread_id": "ls-smoke-1"}},
        },
        {
            "id": tool_run_id,
            "trace_id": trace_id,
            "session_id": project_id,
            "parent_run_id": trace_id,
            "name": "lookup_order",
            "run_type": "tool",
            "status": "success",
            "start_time": tool_start_iso,
            "end_time": tool_end_iso,
            "dotted_order": (
                f"{ts_prefix}000000Z{trace_id}.{ts_prefix}100000Z{tool_run_id}"
            ),
            "inputs": {"order_id": "ORD-1007"},
            "outputs": {"status": "damaged"},
        },
        {
            "id": llm_run_id,
            "trace_id": trace_id,
            "session_id": project_id,
            "parent_run_id": trace_id,
            "name": "chat",
            "run_type": "llm",
            "status": "success",
            "start_time": llm_start_iso,
            "end_time": llm_end_iso,
            "dotted_order": (
                f"{ts_prefix}000000Z{trace_id}.{ts_prefix}400000Z{llm_run_id}"
            ),
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "inputs": {"messages": [{"role": "user", "content": "Order ORD-1007?"}]},
            "outputs": {"role": "assistant", "content": "Refund queued."},
            "extra": {"metadata": {"ls_model_name": "gpt-5-mini"}},
        },
    ]
    v2_runs = [
        {
            "id": trace_id,
            "trace_id": trace_id,
            "project_id": project_id,
            "is_root": True,
            "parent_run_ids": [],
            "name": "kitaru-run",
            "run_type": "CHAIN",
            "status": "SUCCESS",
            "start_time": start_iso,
            "end_time": end_iso,
            "dotted_order": f"{ts_prefix}000000Z{trace_id}",
            "thread_id": "ls-smoke-1",
            "inputs": {"messages": [{"role": "user", "content": "Order ORD-1007?"}]},
            "outputs": {"role": "assistant", "content": "Refund queued."},
            "extra": {"metadata": {"thread_id": "ls-smoke-1"}},
        },
        {
            "id": tool_run_id,
            "trace_id": trace_id,
            "project_id": project_id,
            "is_root": False,
            "parent_run_ids": [trace_id],
            "name": "lookup_order",
            "run_type": "TOOL",
            "status": "SUCCESS",
            "start_time": tool_start_iso,
            "end_time": tool_end_iso,
            "dotted_order": (
                f"{ts_prefix}000000Z{trace_id}.{ts_prefix}100000Z{tool_run_id}"
            ),
            "inputs": {"order_id": "ORD-1007"},
            "outputs": {"status": "damaged"},
        },
        {
            "id": llm_run_id,
            "trace_id": trace_id,
            "project_id": project_id,
            "is_root": False,
            "parent_run_ids": [trace_id],
            "name": "chat",
            "run_type": "LLM",
            "status": "SUCCESS",
            "start_time": llm_start_iso,
            "end_time": llm_end_iso,
            "dotted_order": (
                f"{ts_prefix}000000Z{trace_id}.{ts_prefix}400000Z{llm_run_id}"
            ),
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "inputs": {"messages": [{"role": "user", "content": "Order ORD-1007?"}]},
            "outputs": {"role": "assistant", "content": "Refund queued."},
            "extra": {"metadata": {"ls_model_name": "gpt-5-mini"}},
        },
    ]

    class _LangSmithStubHandler(BaseHTTPRequestHandler):
        def _send_json(self, payload: Any) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path.startswith("/info"):
                self._send_json({"version": "0.16.0"})
                return
            if self.path.startswith("/sessions"):
                self._send_json(
                    [
                        {
                            "id": project_id,
                            "name": "kitaru-smoke",
                            "start_time": (now - timedelta(hours=1))
                            .isoformat()
                            .replace("+00:00", "Z"),
                            "tenant_id": tenant_id,
                            "reference_dataset_id": None,
                        }
                    ]
                )
                return
            self.send_response(404)
            self.end_headers()

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            request_body = json.loads(raw.decode("utf-8"))
            is_root = request_body.get("is_root") is True
            if self.path == "/api/v2/runs/query":
                items = [v2_runs[0]] if is_root else v2_runs
                self._send_json({"items": items, "next_cursor": None})
                return
            if self.path == "/runs/query":
                runs = [v1_runs[0]] if is_root else v1_runs
                self._send_json({"runs": runs})
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            del format, args

    server, base_url = start_stub_server(_LangSmithStubHandler)
    saved_env = {
        "LANGSMITH_ENDPOINT": os.environ.get("LANGSMITH_ENDPOINT"),
        "LANGCHAIN_ENDPOINT": os.environ.get("LANGCHAIN_ENDPOINT"),
        "LANGSMITH_API_KEY": os.environ.get("LANGSMITH_API_KEY"),
        "LANGCHAIN_API_KEY": os.environ.get("LANGCHAIN_API_KEY"),
        "LANGSMITH_PROJECT": os.environ.get("LANGSMITH_PROJECT"),
        "LANGCHAIN_PROJECT": os.environ.get("LANGCHAIN_PROJECT"),
    }
    try:
        os.environ["LANGSMITH_ENDPOINT"] = base_url
        os.environ["LANGCHAIN_ENDPOINT"] = base_url
        os.environ["LANGSMITH_API_KEY"] = "lsv2_pt_smoketest"
        os.environ["LANGCHAIN_API_KEY"] = "lsv2_pt_smoketest"
        os.environ["LANGSMITH_PROJECT"] = "kitaru-smoke"
        os.environ["LANGCHAIN_PROJECT"] = "kitaru-smoke"
        payloads = [
            payload
            async for payload in ls_api.fetch(
                {
                    "project_name": "kitaru-smoke",
                    "since": (now - timedelta(seconds=5)).isoformat(),
                    "until": (now + timedelta(seconds=5)).isoformat(),
                }
            )
        ]
        parsed = [
            item for payload in payloads for item in ls_importer.parse(payload, {})
        ]
        summary = summarize_parsed_items(parsed)
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "local_stub",
            "payloads": len(payloads),
            **summary,
            "ok": (
                summary["sessions"] >= 1
                and summary["failures"] == 0
                and summary["llm_nodes"] >= 1
                and summary["tool_nodes"] >= 1
            ),
        }
    finally:
        server.shutdown()
        server.server_close()
        restore_env(saved_env)
