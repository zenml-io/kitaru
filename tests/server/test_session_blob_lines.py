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
"""Tests for bounded decoding of bulk session ingest payloads."""

import gzip

import pytest

from kitaru.server.application import session_bulk_lines
from kitaru.server.application.session_bulk_lines import decode_bulk_lines
from kitaru.server.domain.session import (
    BulkIngestPayloadTooLarge,
    InvalidBulkIngestPayload,
)


def test_decode_bulk_lines_reads_multi_member_gzip_across_small_pieces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Decompress multi-member gzip across piece boundaries and drop empty lines."""
    monkeypatch.setattr(session_bulk_lines, "READ_PIECE_BYTES", 5)
    monkeypatch.setattr(session_bulk_lines, "DECOMPRESS_PIECE_BYTES", 7)
    data = gzip.compress(b'{"a":1}\n\n{"b":2}\n') + gzip.compress(b'{"c":3}')
    assert decode_bulk_lines(data, gzipped=True) == [b'{"a":1}', b'{"b":2}', b'{"c":3}']


def test_decode_bulk_lines_reads_uncompressed_ndjson() -> None:
    """Split raw NDJSON bytes and ignore blank lines."""
    assert decode_bulk_lines(b'{"a":1}\n\n{"b":2}\n', gzipped=False) == [
        b'{"a":1}',
        b'{"b":2}',
    ]
    assert decode_bulk_lines(b"", gzipped=False) == []
    assert decode_bulk_lines(b"", gzipped=True) == []


def test_decode_bulk_lines_rejects_gzip_bomb_over_decompressed_cap() -> None:
    """Reject a compressed payload whose expanded size exceeds the byte cap."""
    bomb = gzip.compress(b'{"x":"' + (b"a" * 50_000) + b'"}\n')
    assert len(bomb) < 1_000
    with pytest.raises(BulkIngestPayloadTooLarge, match="decompressed bytes"):
        decode_bulk_lines(bomb, gzipped=True, max_decompressed_bytes=4_096)


def test_decode_bulk_lines_rejects_payload_over_line_count_cap() -> None:
    """Reject a payload with more non-empty lines than allowed."""
    payload = gzip.compress(b"{}\n" * 11)
    with pytest.raises(BulkIngestPayloadTooLarge, match="10 sessions"):
        decode_bulk_lines(payload, gzipped=True, max_lines=10)


def test_decode_bulk_lines_rejects_corrupt_and_truncated_gzip() -> None:
    """Reject invalid or truncated gzip streams."""
    with pytest.raises(InvalidBulkIngestPayload, match="gzip"):
        decode_bulk_lines(b"not gzip", gzipped=True)
    compressed = gzip.compress(b'{"a":1}\n' * 50)
    with pytest.raises(InvalidBulkIngestPayload, match="ends early"):
        decode_bulk_lines(compressed[: len(compressed) // 2], gzipped=True)
