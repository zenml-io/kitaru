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
import zlib
from contextlib import AsyncExitStack
from io import BytesIO

from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from kitaru.transport import MAX_GZIP_BYTES, is_trace_upload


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
        # FastAPI reads JSON before auth. Bound the number of decoded bodies
        # through parsing and validation, not just during inflation.
        self._uploads = asyncio.Semaphore(4)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Dispatch a plain request or decode its gzip body.

        Args:
            scope: ASGI connection scope.
            receive: Incoming request messages.
            send: Outgoing response messages.
        """
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope["path"]
        root = scope.get("root_path", "").rstrip("/")
        if root and path.startswith(f"{root}/"):
            path = path[len(root) :]
        if not is_trace_upload(scope["method"], path):
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        encodings = [
            coding.strip().lower() for coding in headers.getlist("content-encoding")
        ]
        if not encodings or encodings == ["identity"]:
            await self.app(scope, receive, send)
            return
        if encodings != ["gzip"]:
            await JSONResponse({"detail": "Unsupported content encoding."}, 415)(
                scope, receive, send
            )
            return

        length = headers.get("content-length", "0")
        too_large = JSONResponse({"detail": "Gzip upload exceeds the size limit."}, 413)
        try:
            if not length.isdecimal():
                raise ValueError
            if int(length) > MAX_GZIP_BYTES:
                await too_large(scope, receive, send)
                return
        except ValueError:
            await JSONResponse({"detail": "Invalid Content-Length."}, 400)(
                scope, receive, send
            )
            return
        try:
            with BytesIO() as buffer:
                async for chunk in Request(scope, receive).stream():
                    if buffer.tell() + len(chunk) > MAX_GZIP_BYTES:
                        await too_large(scope, receive, send)
                        return
                    buffer.write(chunk)
                packed = buffer.getvalue()
        except ClientDisconnect:
            await JSONResponse({"detail": "Incomplete gzip request body."}, 400)(
                scope, receive, send
            )
            return

        # A slow client must finish sending its bounded wire body before it
        # can take a slot from an upload that's ready to decode.
        async with AsyncExitStack() as slot:
            await slot.enter_async_context(self._uploads)

            async def send_response(message: Message) -> None:
                # Parsing is done. A slow reader should not hold a decode slot.
                if message["type"] == "http.response.start":
                    await slot.aclose()
                await send(message)

            try:
                body = await asyncio.to_thread(_decompress, packed)
                del packed
            except zlib.error:
                await JSONResponse({"detail": "Invalid gzip request body."}, 400)(
                    scope, receive, send_response
                )
                return
            if len(body) > MAX_GZIP_BYTES:
                await too_large(scope, receive, send_response)
                return
            await self._dispatch(scope, receive, send_response, body)

    async def _dispatch(
        self, scope: Scope, receive: Receive, send: Send, body: bytes
    ) -> None:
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
