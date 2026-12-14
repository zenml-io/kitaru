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
"""Tests for the line streaming of normalized session blobs."""

import gzip

import pytest

from kitaru.server.application import session_blob_lines
from kitaru.server.application.session_blob_lines import iter_lines, pull_sub_chunk
from kitaru.server.domain.blob import InvalidBlobContent


@pytest.fixture
def small_pieces(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read and decompress in tiny pieces so lines span many of them."""
    monkeypatch.setattr(session_blob_lines, "READ_PIECE_BYTES", 5)
    monkeypatch.setattr(session_blob_lines, "DECOMPRESS_PIECE_BYTES", 7)


@pytest.mark.parametrize("gzipped", [True, False])
@pytest.mark.usefixtures("small_pieces")
def test_iter_lines_splits_and_skips_empty_lines(gzipped: bool) -> None:
    """Yield each non-empty line, with or without a final newline."""
    raw = b'{"a": 1}\n\n{"b": "two"}\n\n{"c": 3}'
    data = gzip.compress(raw) if gzipped else raw
    assert list(iter_lines(data, gzipped)) == [
        b'{"a": 1}',
        b'{"b": "two"}',
        b'{"c": 3}',
    ]


@pytest.mark.usefixtures("small_pieces")
def test_iter_lines_reads_several_gzip_members() -> None:
    """Continue with the next member after one ends."""
    data = gzip.compress(b"one\ntw") + gzip.compress(b"o\nthree\n")
    assert list(iter_lines(data, True)) == [b"one", b"two", b"three"]


def test_iter_lines_yields_nothing_for_an_empty_blob() -> None:
    """Yield no lines for empty content."""
    assert list(iter_lines(b"", False)) == []
    assert list(iter_lines(gzip.compress(b""), True)) == []


@pytest.mark.parametrize("gzipped", [True, False])
@pytest.mark.usefixtures("small_pieces")
def test_iter_lines_marks_an_oversized_line(
    gzipped: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Yield None for each line over the cap and keep the lines around it."""
    monkeypatch.setattr(session_blob_lines, "MAX_LINE_BYTES", 20)
    raw = b"short\n" + b"x" * 200 + b"\nmiddle\n" + b"y" * 21 + b"\nlast"
    data = gzip.compress(raw) if gzipped else raw
    assert list(iter_lines(data, gzipped)) == [b"short", None, b"middle", None, b"last"]


@pytest.mark.parametrize("gzipped", [True, False])
@pytest.mark.usefixtures("small_pieces")
def test_iter_lines_marks_an_oversized_last_line_without_newline(
    gzipped: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Yield None for an oversized line that ends the blob."""
    monkeypatch.setattr(session_blob_lines, "MAX_LINE_BYTES", 20)
    raw = b"short\n" + b"x" * 200
    data = gzip.compress(raw) if gzipped else raw
    assert list(iter_lines(data, gzipped)) == [b"short", None]


def test_iter_lines_keeps_a_line_at_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Yield a line of exactly the cap."""
    monkeypatch.setattr(session_blob_lines, "MAX_LINE_BYTES", 20)
    line = b"x" * 20
    assert list(iter_lines(line + b"\n" + line, False)) == [line, line]


def test_iter_lines_rejects_a_stream_that_is_not_gzip() -> None:
    """Raise for content that is not a gzip stream."""
    with pytest.raises(InvalidBlobContent, match="not a valid gzip stream"):
        list(iter_lines(b"plain text, not gzip", True))


def test_iter_lines_rejects_corrupt_gzip() -> None:
    """Raise for a gzip stream with damaged content."""
    data = bytearray(gzip.compress(b"line\n" * 1000))
    data[len(data) // 2] ^= 0xFF
    with pytest.raises(InvalidBlobContent):
        list(iter_lines(bytes(data), True))


def test_iter_lines_rejects_a_truncated_gzip_stream() -> None:
    """Raise for a gzip stream that ends early."""
    data = gzip.compress(b"line\n" * 1000)
    with pytest.raises(InvalidBlobContent, match="ends early"):
        list(iter_lines(data[:-10], True))


def test_iter_lines_rejects_trailing_bytes_after_a_member() -> None:
    """Raise for bytes after a complete member that are not another member."""
    with pytest.raises(InvalidBlobContent):
        list(iter_lines(gzip.compress(b"line\n") + b"junk", True))


def test_pull_sub_chunk_stops_at_the_session_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read at most the session limit of lines per sub-chunk."""
    monkeypatch.setattr(session_blob_lines, "SUB_CHUNK_MAX_SESSIONS", 2)
    lines = iter([b"a", b"b", b"c"])
    assert pull_sub_chunk(lines) == [b"a", b"b"]
    assert pull_sub_chunk(lines) == [b"c"]
    assert pull_sub_chunk(lines) == []


def test_pull_sub_chunk_stops_at_the_size_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close a sub-chunk once its lines reach the size limit."""
    monkeypatch.setattr(session_blob_lines, "SUB_CHUNK_MAX_BYTES", 5)
    lines = iter([b"aaa", None, b"bbb", b"c"])
    assert pull_sub_chunk(lines) == [b"aaa", None, b"bbb"]
    assert pull_sub_chunk(lines) == [b"c"]
