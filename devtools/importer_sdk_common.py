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
"""Shared helpers for importer SDK smoke checks."""

import importlib
import os
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from kitaru.api_models.v1.session_node import NodeType
from kitaru.task.importer import ImportedNode, ImportedSession


def import_plugin_module(name: str) -> Any:
    """Import a plugin workspace module, raising a clear hint when absent."""
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            f"Could not import {name!r}. Run this script from the plugins workspace "
            "environment: uv run --project plugins --no-sync python "
            "devtools/check_importer_sdks.py"
        ) from exc


def get_free_port() -> int:
    """Reserve and return an unused localhost TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def flatten_nodes(nodes: list[ImportedNode]) -> list[ImportedNode]:
    """Flatten imported session nodes depth-first."""
    return [node for root in nodes for node in (root, *flatten_nodes(root.children))]


def summarize_parsed_items(items: list[Any]) -> dict[str, int]:
    """Summarize parsed importer items into session, failure, and node counts."""
    sessions = [item for item in items if isinstance(item, ImportedSession)]
    failures = [item for item in items if not isinstance(item, ImportedSession)]
    all_nodes = [node for session in sessions for node in flatten_nodes(session.nodes)]
    return {
        "sessions": len(sessions),
        "failures": len(failures),
        "nodes": len(all_nodes),
        "llm_nodes": sum(
            1 for node in all_nodes if node.node_type is NodeType.LLM_CALL
        ),
        "tool_nodes": sum(
            1 for node in all_nodes if node.node_type is NodeType.TOOL_CALL
        ),
    }


def start_stub_server(
    handler_cls: type[BaseHTTPRequestHandler],
) -> tuple[ThreadingHTTPServer, str]:
    """Start a localhost HTTP server on an ephemeral port in a daemon thread."""
    port = get_free_port()
    server = ThreadingHTTPServer(("127.0.0.1", port), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}"


def restore_env(previous: dict[str, str | None]) -> None:
    """Restore environment variables to their captured values."""
    for key, value in previous.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value
