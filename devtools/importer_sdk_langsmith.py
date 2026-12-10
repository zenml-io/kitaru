#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""LangSmith v2 SDK smoke check."""

import importlib.metadata
import json
import os
import warnings
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler
from typing import Any

from importer_sdk_common import (
    import_plugin_module,
    restore_env,
    start_stub_server,
    summarize_parsed_items,
)


async def check_langsmith(*, require_live: bool = False) -> dict[str, Any]:
    """Run a read-only LangSmith v2 query probe or local stub."""
    langsmith = import_plugin_module("langsmith")
    ls_api = import_plugin_module("kitaru_langsmith_importer.api")
    ls_importer = import_plugin_module("kitaru_langsmith_importer.importer")
    import_plugin_module("kitaru_langsmith_importer.adapter")

    version = importlib.metadata.version("langsmith")
    client_cls = langsmith.Client
    if not (
        callable(client_cls)
        and callable(langsmith.trace)
        and callable(langsmith.tracing_context)
        and callable(client_cls.aread_project)
        and isinstance(client_cls.runs, property)
    ):
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "contract_error",
            "error": "Expected langsmith SDK symbols drifted.",
            "ok": False,
        }

    api_key = os.environ.get("LANGSMITH_API_KEY", "").strip()
    if api_key:
        until = datetime.now(UTC)
        since = until - timedelta(minutes=1)
        query: dict[str, Any] = {
            "since": since.isoformat(),
            "until": until.isoformat(),
        }
        project_name = os.environ.get("LANGSMITH_PROJECT", "").strip()
        if project_name:
            query["project_name"] = project_name
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            payloads = [payload async for payload in ls_api.fetch(query)]
        deprecations = [
            str(item.message) for item in caught if "list_runs" in str(item.message)
        ]
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "live_cloud_readonly",
            "window_payloads": len(payloads),
            "deprecations": deprecations,
            "ok": len(deprecations) == 0,
        }

    if require_live:
        return {
            "provider": "langsmith",
            "version": version,
            "mode": "missing_credentials",
            "error": "Set LANGSMITH_API_KEY for live mode.",
            "ok": False,
        }

    now = datetime.now(UTC).replace(microsecond=0)
    project_id = "11111111-1111-4111-8111-111111111111"
    tenant_id = "22222222-2222-4222-8222-222222222222"
    root_id = "33333333-3333-4333-8333-333333333333"
    tool_id = "44444444-4444-4444-8444-444444444444"
    llm_id = "55555555-5555-4555-8555-555555555555"
    start_iso = now.isoformat().replace("+00:00", "Z")
    end_iso = (now + timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
    runs = [
        {
            "id": root_id,
            "trace_id": root_id,
            "project_id": project_id,
            "is_root": True,
            "parent_run_ids": [],
            "name": "support_agent",
            "run_type": "CHAIN",
            "status": "SUCCESS",
            "dotted_order": f"20261208T100000000000Z{root_id}",
            "start_time": start_iso,
            "end_time": end_iso,
            "inputs": {"input": "Order ORD-1007 arrived damaged."},
            "outputs": {"output": "Refund queued."},
            "thread_id": "ls-smoke-1",
            "metadata": {"thread_id": "ls-smoke-1"},
        },
        {
            "id": tool_id,
            "trace_id": root_id,
            "project_id": project_id,
            "is_root": False,
            "parent_run_ids": [root_id],
            "name": "lookup_order",
            "run_type": "TOOL",
            "status": "SUCCESS",
            "dotted_order": (
                f"20261208T100000000000Z{root_id}.20261208T100000100000Z{tool_id}"
            ),
            "start_time": start_iso,
            "end_time": end_iso,
            "inputs": {"order_id": "ORD-1007"},
            "outputs": {"status": "damaged"},
        },
        {
            "id": llm_id,
            "trace_id": root_id,
            "project_id": project_id,
            "is_root": False,
            "parent_run_ids": [root_id],
            "name": "chat",
            "run_type": "LLM",
            "status": "SUCCESS",
            "dotted_order": (
                f"20261208T100000000000Z{root_id}.20261208T100000200000Z{llm_id}"
            ),
            "start_time": start_iso,
            "end_time": end_iso,
            "inputs": {"messages": [[{"role": "user", "content": "Order ORD-1007"}]]},
            "outputs": {
                "generations": [
                    [
                        {
                            "text": "Refund queued.",
                            "message": {
                                "role": "assistant",
                                "content": "Refund queued.",
                            },
                        }
                    ]
                ]
            },
            "extra": {"invocation_params": {"model": "gpt-5-mini"}},
            "prompt_tokens": 10,
            "completion_tokens": 5,
        },
    ]

    class _LangSmithStubHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path.startswith("/info"):
                body = json.dumps({"version": version}).encode("utf-8")
            elif "/sessions" in self.path:
                body = json.dumps(
                    [
                        {
                            "id": project_id,
                            "name": "kitaru-smoke",
                            "tenant_id": tenant_id,
                            "reference_dataset_id": None,
                        }
                    ]
                ).encode("utf-8")
            else:
                body = json.dumps({"ok": True}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            request_body = json.loads(raw.decode("utf-8"))
            if self.path.startswith("/api/v2/runs/query"):
                items = [runs[0]] if request_body.get("is_root") else runs
                body = json.dumps({"items": items, "next_cursor": None}).encode("utf-8")
                self.send_response(200)
            else:
                body = json.dumps({"detail": f"Unexpected path {self.path}"}).encode(
                    "utf-8"
                )
                self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            del format, args

    server, base_url = start_stub_server(_LangSmithStubHandler)
    saved_env = {
        "LANGSMITH_ENDPOINT": os.environ.get("LANGSMITH_ENDPOINT"),
        "LANGSMITH_API_KEY": os.environ.get("LANGSMITH_API_KEY"),
    }
    try:
        os.environ["LANGSMITH_ENDPOINT"] = base_url
        os.environ["LANGSMITH_API_KEY"] = "ls-smoke-key"
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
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
        deprecations = [
            str(item.message) for item in caught if "list_runs" in str(item.message)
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
            "deprecations": deprecations,
            **summary,
            "ok": (
                len(deprecations) == 0
                and summary["sessions"] >= 1
                and summary["failures"] == 0
                and summary["llm_nodes"] >= 1
                and summary["tool_nodes"] >= 1
            ),
        }
    finally:
        server.shutdown()
        server.server_close()
        restore_env(saved_env)
