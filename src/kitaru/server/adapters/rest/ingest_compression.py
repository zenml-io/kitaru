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
"""Decode gzip trace uploads before JSON validation and idempotency checks."""

import asyncio
import re
import zlib
from io import BytesIO

from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from kitaru.transport import MAX_GZIP_BYTES

_TRACE_PATH = re.compile(r"/api/v1/sessions/(?:ingest|[^/]+/nodes)")


def _decompress(content: bytes) -> bytes:
    """Decode exactly one complete member without inflating past the limit."""
    decoder = zlib.decompressobj(wbits=16 + zlib.MAX_WBITS)
    data = decoder.decompress(content, MAX_GZIP_BYTES + 1)
    if len(data) > MAX_GZIP_BYTES:
        return data
    # eof includes verification of the gzip checksum and uncompressed size.
    # Never flush an unfinished stream or follow a second member.
    if not decoder.eof or decoder.unused_data:
        raise zlib.error("Expected one complete gzip member")
    return data


class IngestCompressionMiddleware:
    """Accept bounded gzip bodies on the two JSON trace write endpoints."""

    def __init__(self, app: ASGIApp) -> None:
        """Initialize the middleware.

        Args:
            app: Application receiving the decoded request.
        """
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Dispatch a plain request or decode its gzip body.

        Args:
            scope: ASGI connection scope.
            receive: Incoming request messages.
            send: Outgoing response messages.
        """
        if (
            scope["type"] != "http"
            or scope["method"] != "POST"
            or not _TRACE_PATH.fullmatch(
                scope["path"].removeprefix(scope.get("root_path", ""))
            )
        ):
            await self.app(scope, receive, send)
            return
        encodings = Headers(scope=scope).getlist("content-encoding")
        if not encodings or encodings == ["identity"]:
            await self.app(scope, receive, send)
            return
        if len(encodings) != 1 or encodings[0].strip().lower() != "gzip":
            await JSONResponse({"detail": "Unsupported content encoding."}, 415)(
                scope, receive, send
            )
            return

        too_large = JSONResponse({"detail": "Gzip upload exceeds the size limit."}, 413)
        try:
            with BytesIO() as buffer:
                async for chunk in Request(scope, receive).stream():
                    if buffer.tell() + len(chunk) > MAX_GZIP_BYTES:
                        await too_large(scope, receive, send)
                        return
                    buffer.write(chunk)
                body = await asyncio.to_thread(_decompress, buffer.getvalue())
        except ClientDisconnect:
            return
        except zlib.error:
            await JSONResponse({"detail": "Invalid gzip request body."}, 400)(
                scope, receive, send
            )
            return
        if len(body) > MAX_GZIP_BYTES:
            await too_large(scope, receive, send)
            return

        decoded = dict(scope)
        headers = MutableHeaders(scope=decoded)
        del headers["content-encoding"]
        del headers["transfer-encoding"]
        headers["content-length"] = str(len(body))
        sent = False

        async def receive_body() -> Message:
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        await self.app(decoded, receive_body, send)
