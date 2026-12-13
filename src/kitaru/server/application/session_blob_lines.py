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
"""Line streaming of normalized session blobs."""

import zlib
from collections.abc import Iterator

from kitaru.server.domain.blob import InvalidBlobContent

GZIP_MEDIA_TYPE = "application/gzip"
MAX_LINE_BYTES = 16 * 1024 * 1024
SUB_CHUNK_MAX_SESSIONS = 1000
SUB_CHUNK_MAX_BYTES = 2 * 1024 * 1024
READ_PIECE_BYTES = 64 * 1024
DECOMPRESS_PIECE_BYTES = 1024 * 1024


def iter_lines(data: bytes, gzipped: bool) -> Iterator[bytes | None]:
    """Yield the non-empty lines of a blob, decompressing it incrementally.

    Args:
        data: Stored blob content.
        gzipped: Whether the content is gzip compressed.

    Yields:
        Lines without their newline, None for a line over the size cap.
    """
    pieces = _iter_decompressed(data) if gzipped else iter((data,))
    tail = b""
    skipping = False
    for piece in pieces:
        if skipping:
            _, newline, piece = piece.partition(b"\n")
            if not newline:
                continue
            skipping = False
            yield None
        parts = (tail + piece).split(b"\n")
        tail = parts.pop()
        for part in parts:
            if len(part) > MAX_LINE_BYTES:
                yield None
            elif part:
                yield part
        # Drop the bytes of an oversized line as they arrive, so memory stays
        # bounded by the cap.
        if len(tail) > MAX_LINE_BYTES:
            tail = b""
            skipping = True
    if skipping:
        yield None
    elif tail:
        yield tail


def pull_sub_chunk(lines: Iterator[bytes | None]) -> list[bytes | None]:
    """Read the next sub-chunk of lines, bounded by count and size.

    Args:
        lines: Lines of the blob.

    Returns:
        Lines of the sub-chunk, empty at the end of the blob.
    """
    chunk: list[bytes | None] = []
    size = 0
    for line in lines:
        chunk.append(line)
        size += len(line) if line is not None else 0
        if len(chunk) >= SUB_CHUNK_MAX_SESSIONS or size >= SUB_CHUNK_MAX_BYTES:
            break
    return chunk


def _iter_decompressed(data: bytes) -> Iterator[bytes]:
    """Yield bounded pieces of the decompressed content of a gzip blob.

    Args:
        data: Gzip compressed content, possibly several members.

    Raises:
        InvalidBlobContent: The content is not a complete gzip stream.

    Yields:
        Decompressed pieces.
    """
    view = memoryview(data)
    decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
    in_member = False
    try:
        for offset in range(0, len(view), READ_PIECE_BYTES):
            pending = bytes(view[offset : offset + READ_PIECE_BYTES])
            while pending:
                in_member = True
                piece = decompressor.decompress(pending, DECOMPRESS_PIECE_BYTES)
                if piece:
                    yield piece
                if decompressor.eof:
                    pending = decompressor.unused_data
                    decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
                    in_member = False
                else:
                    pending = decompressor.unconsumed_tail
    except zlib.error as exc:
        raise InvalidBlobContent("not a valid gzip stream") from exc
    if in_member:
        raise InvalidBlobContent("gzip stream ends early")
