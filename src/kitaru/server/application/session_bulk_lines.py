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
"""Bounded decoding of bulk session ingest NDJSON payloads."""

import zlib
from collections.abc import Iterator

from kitaru.server.domain.session import (
    BulkIngestPayloadTooLarge,
    InvalidBulkIngestPayload,
)

GZIP_MEDIA_TYPE = "application/gzip"
NDJSON_MEDIA_TYPE = "application/x-ndjson"
MAX_COMPRESSED_BYTES = 16 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 32 * 1024 * 1024
MAX_BULK_LINES = 2_000
READ_PIECE_BYTES = 64 * 1024
DECOMPRESS_PIECE_BYTES = 1024 * 1024


def decode_bulk_lines(
    data: bytes,
    *,
    gzipped: bool,
    max_decompressed_bytes: int | None = None,
    max_lines: int | None = None,
) -> list[bytes]:
    """Decode non-empty NDJSON lines from a raw or gzipped bulk payload.

    Enforces hard caps on total decompressed bytes and total line count so a
    compressed payload cannot expand unboundedly in memory or in the
    idempotency table.

    Args:
        data: Raw HTTP request body bytes.
        gzipped: Whether the payload is gzip compressed.
        max_decompressed_bytes: Maximum allowed uncompressed bytes, defaulting
            to ``MAX_DECOMPRESSED_BYTES``.
        max_lines: Maximum allowed non-empty lines, defaulting to
            ``MAX_BULK_LINES``.

    Raises:
        BulkIngestPayloadTooLarge: Decompressed size or line count exceeds cap.
        InvalidBulkIngestPayload: Gzip stream is corrupt or truncated.

    Returns:
        Non-empty raw JSON lines in payload order.
    """
    byte_cap = (
        MAX_DECOMPRESSED_BYTES
        if max_decompressed_bytes is None
        else max_decompressed_bytes
    )
    line_cap = MAX_BULK_LINES if max_lines is None else max_lines
    pieces = (
        _iter_decompressed(data, max_decompressed_bytes=byte_cap)
        if gzipped
        else _iter_raw(data, max_decompressed_bytes=byte_cap)
    )
    lines: list[bytes] = []
    tail = b""
    for piece in pieces:
        parts = (tail + piece).split(b"\n")
        tail = parts.pop()
        for part in parts:
            if not part:
                continue
            if len(lines) >= line_cap:
                raise BulkIngestPayloadTooLarge(f"exceeds {line_cap} sessions")
            lines.append(part)
    if tail:
        if len(lines) >= line_cap:
            raise BulkIngestPayloadTooLarge(f"exceeds {line_cap} sessions")
        lines.append(tail)
    return lines


def _iter_raw(data: bytes, *, max_decompressed_bytes: int) -> Iterator[bytes]:
    """Yield an uncompressed payload after checking the size cap."""
    if len(data) > max_decompressed_bytes:
        raise BulkIngestPayloadTooLarge(f"exceeds {max_decompressed_bytes} bytes")
    if data:
        yield data


def _iter_decompressed(data: bytes, *, max_decompressed_bytes: int) -> Iterator[bytes]:
    """Yield bounded decompressed slices of a gzip stream.

    Args:
        data: Gzip compressed payload, possibly with multiple members.
        max_decompressed_bytes: Maximum allowed total decompressed bytes.

    Raises:
        BulkIngestPayloadTooLarge: Decompressed output exceeds the byte cap.
        InvalidBulkIngestPayload: The stream is corrupt or truncated.

    Yields:
        Decompressed byte slices.
    """
    if not data:
        return
    view = memoryview(data)
    decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
    in_member = False
    total_bytes = 0
    try:
        for offset in range(0, len(view), READ_PIECE_BYTES):
            pending = bytes(view[offset : offset + READ_PIECE_BYTES])
            while pending:
                in_member = True
                remaining = max_decompressed_bytes - total_bytes + 1
                piece = decompressor.decompress(
                    pending, min(DECOMPRESS_PIECE_BYTES, remaining)
                )
                if piece:
                    total_bytes += len(piece)
                    if total_bytes > max_decompressed_bytes:
                        raise BulkIngestPayloadTooLarge(
                            f"exceeds {max_decompressed_bytes} decompressed bytes"
                        )
                    yield piece
                if decompressor.eof:
                    pending = decompressor.unused_data
                    decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
                    in_member = False
                else:
                    pending = decompressor.unconsumed_tail
    except zlib.error as exc:
        raise InvalidBulkIngestPayload("not a valid gzip stream") from exc
    if in_member:
        raise InvalidBulkIngestPayload("gzip stream ends early")
