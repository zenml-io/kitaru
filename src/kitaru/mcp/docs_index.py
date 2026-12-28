#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Build the offline MCP documentation search index from GitBook sources.

Keep imports limited to the Python standard library because Hatchling runs this
module inside an isolated build environment when packaging wheels and sdists.
"""

import hashlib
import json
import re
from html import unescape
from pathlib import Path
from urllib.parse import urlsplit

BOOK_RELATIVE_PATH = Path("docs/book")
TOC_RELATIVE_PATH = BOOK_RELATIVE_PATH / "toc.md"
URL_MAP_RELATIVE_PATH = Path("scripts/mcp_docs_urls.json")
PACKAGED_INDEX_WHEEL_PATH = "kitaru/mcp/data/docs_index.json"
MODULE_RELATIVE_PATH = Path("src/kitaru/mcp/docs_index.py")

TOC_LINK = re.compile(r"^\s*- \[([^]]+)\]\(([^)]+\.md)\)$", re.MULTILINE)
HEADING = re.compile(r"^(#{1,4})\s+(.+)$", re.MULTILINE)
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
FENCE_CLOSE = re.compile(r"^ {0,3}(`{3,}|~{3,})[ \t]*$")
HTML_TAG = re.compile(
    r"</?(?:a|figcaption|figure|img|strong|table|tbody|td|th|thead|tr)"
    r"(?:\s[^>]*|/?)>",
    re.IGNORECASE,
)


def has_docs_sources(root: Path) -> bool:
    """Return whether a directory contains the GitBook docs and URL map."""
    return (root / TOC_RELATIVE_PATH).is_file() and (
        root / URL_MAP_RELATIVE_PATH
    ).is_file()


def find_repo_root(module_file: Path | None = None) -> Path | None:
    """Return the repository root when running from a source checkout."""
    resolved = (Path(__file__) if module_file is None else module_file).resolve()
    parents = resolved.parents
    if len(parents) <= 3:
        return None
    candidate = parents[3]
    if resolved != (candidate / MODULE_RELATIVE_PATH).resolve():
        return None
    return candidate if has_docs_sources(candidate) else None


def _get_pages(root: Path) -> list[tuple[str, str, Path, str]]:
    """Read ordered TOC entries and their verified published destinations."""
    root = root.resolve()
    book = (root / BOOK_RELATIVE_PATH).resolve()
    toc = root / TOC_RELATIVE_PATH
    url_map = root / URL_MAP_RELATIVE_PATH
    links = TOC_LINK.findall(toc.read_text(encoding="utf-8"))
    urls: dict[str, str] = json.loads(url_map.read_text(encoding="utf-8"))
    paths = [path for _, path in links]
    if len(paths) != len(set(paths)) or set(urls) != set(paths):
        raise ValueError("Published URL map must match unique TOC pages exactly")
    pages: list[tuple[str, str, Path, str]] = []
    for title, source in links:
        path = (book / source).resolve()
        if not path.is_relative_to(book) or not path.is_file():
            raise ValueError(f"TOC page is missing or outside docs/book: {source}")
        url = urls[source]
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or parsed.netloc != "docs.zenml.io"
            or not (parsed.path == "/kitaru" or parsed.path.startswith("/kitaru/"))
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(f"Invalid published Kitaru URL for {source}: {url}")
        pages.append((title, source, path, url))
    return pages


def _get_revision(root: Path, pages: list[tuple[str, str, Path, str]]) -> str:
    """Hash every input that changes the generated index."""
    root = root.resolve()
    digest = hashlib.sha256()
    for path in [
        root / TOC_RELATIVE_PATH,
        root / URL_MAP_RELATIVE_PATH,
        *(page[2] for page in pages),
    ]:
        digest.update(path.relative_to(root).as_posix().encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _clean_markdown(value: str) -> str:
    """Remove GitBook and Markdown presentation syntax from a short excerpt."""
    value = unescape(value)
    value = re.sub(r"\{%[^%]*%\}", " ", value)
    value = HTML_TAG.sub(" ", value)
    value = re.sub(r"!\[[^]]*\]\([^)]+\)", " ", value)
    value = re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", value)
    value = re.sub(r"(?<!\|)\|(?!\|)", " ", value)
    value = re.sub(r"[`*#]", " ", value)
    return " ".join(value.split())


def _get_sections(markdown: str) -> list[tuple[str, str]]:
    """Split a page into sections headed by H1-H4."""
    markdown = re.sub(r"\A---\n.*?\n---\n", "", markdown, flags=re.DOTALL)
    markdown = re.sub(r"<!--.*?-->", " ", markdown, flags=re.DOTALL)
    headings: list[tuple[int, int, str]] = []
    fence = ""
    offset = 0
    for line in markdown.splitlines(keepends=True):
        content = line.rstrip("\r\n")
        marker = FENCE.match(content)
        if fence:
            closing = FENCE_CLOSE.match(content)
            if (
                closing
                and closing.group(1)[0] == fence[0]
                and len(closing.group(1)) >= len(fence)
            ):
                fence = ""
        elif marker:
            fence = marker.group(1)
        else:
            heading = HEADING.match(content)
            if heading:
                headings.append((offset, offset + heading.end(), heading.group(2)))
        offset += len(line)
    sections: list[tuple[str, str]] = []
    for position, (_, body_start, title) in enumerate(headings):
        end = len(markdown)
        if position + 1 < len(headings):
            end = headings[position + 1][0]
        sections.append((_clean_markdown(title), markdown[body_start:end]))
    return sections


def _get_excerpts(body: str) -> list[str]:
    """Keep bounded, readable section excerpts, including useful code examples."""
    paragraphs = [_clean_markdown(part) for part in re.split(r"\n\s*\n", body)]
    paragraphs = [part for part in paragraphs if part]
    excerpts: list[str] = []
    current = ""
    for paragraph in paragraphs:
        while len(paragraph) > 900:
            if current:
                excerpts.append(current)
                current = ""
            split_at = paragraph.rfind(" ", 0, 901)
            if split_at < 1:
                split_at = 900
            excerpts.append(paragraph[:split_at].rstrip())
            paragraph = paragraph[split_at:].lstrip()
        if current and len(current) + len(paragraph) + 1 > 900:
            excerpts.append(current)
            current = ""
        current = f"{current} {paragraph}".strip()
    if current:
        excerpts.append(current)
    return excerpts


def build_index(root: Path) -> bytes:
    """Generate the deterministic packaged index as UTF-8 JSON."""
    pages = _get_pages(root)
    entries = []
    for title, source, path, url in pages:
        for heading, body in _get_sections(path.read_text(encoding="utf-8")):
            for excerpt in _get_excerpts(body):
                entries.append(
                    {
                        "title": title,
                        "heading": heading,
                        "excerpt": excerpt,
                        "url": url,
                        "source": source,
                    }
                )
    if not entries:
        raise ValueError("Documentation index would be empty")
    document = {"source_revision": _get_revision(root, pages), "entries": entries}
    return (
        json.dumps(document, ensure_ascii=False, separators=(",", ":")) + "\n"
    ).encode()
