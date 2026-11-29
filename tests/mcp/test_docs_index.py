# Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Source and package contracts for the offline MCP documentation index."""

import json
import zipfile
from pathlib import Path

import pytest

from kitaru.mcp import docs_index
from kitaru.mcp.tools import docs as docs_tool
from scripts import build_mcp_docs_index

ROOT = build_mcp_docs_index.ROOT


def test_load_index_builds_from_checkout() -> None:
    """In a checkout, `_load_index()` builds directly from GitBook sources."""
    docs_tool._load_index.cache_clear()
    try:
        loaded = docs_tool._load_index()
        expected = json.loads(docs_index.build_index(ROOT))
        assert loaded.source_revision == expected["source_revision"]
        assert len(loaded.entries) == len(expected["entries"])
    finally:
        docs_tool._load_index.cache_clear()


def test_find_repo_root_rejects_vendored_install_inside_checkout() -> None:
    """A wheel installed under `<checkout>/vendor` does not read checkout docs."""
    vendored = ROOT / "vendor/kitaru/mcp/docs_index.py"
    assert docs_index.find_repo_root(vendored) is None
    assert docs_index.find_repo_root(ROOT / docs_index.MODULE_RELATIVE_PATH) == ROOT


def test_load_index_reads_packaged_resource_outside_checkout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Outside a checkout, `_load_index()` loads the packaged wheel artifact."""
    payload = json.dumps(
        {
            "source_revision": "a" * 64,
            "entries": [
                {
                    "title": "Packaged",
                    "heading": "Packaged",
                    "excerpt": "Loaded from wheel resource.",
                    "url": "https://docs.zenml.io/kitaru",
                    "source": "README.md",
                }
            ],
        }
    ).encode()
    (tmp_path / "docs_index.json").write_bytes(payload)
    monkeypatch.setattr(docs_tool, "find_repo_root", lambda: None)
    monkeypatch.setattr(docs_tool, "files", lambda _package: tmp_path)
    docs_tool._load_index.cache_clear()
    try:
        loaded = docs_tool._load_index()
        assert loaded.source_revision == "a" * 64
        assert [entry.excerpt for entry in loaded.entries] == [
            "Loaded from wheel resource."
        ]
    finally:
        docs_tool._load_index.cache_clear()


def test_check_wheel_verifies_single_matching_docs_index(tmp_path: Path) -> None:
    """`--check-wheel` accepts a single current entry and rejects bad archives."""
    expected = docs_index.build_index(ROOT)

    valid_wheel = tmp_path / "kitaru-valid.whl"
    with zipfile.ZipFile(valid_wheel, "w") as archive:
        archive.writestr(docs_index.PACKAGED_INDEX_WHEEL_PATH, expected)
    build_mcp_docs_index.main(["--check-wheel", str(valid_wheel)])

    missing_wheel = tmp_path / "kitaru-missing.whl"
    with zipfile.ZipFile(missing_wheel, "w") as archive:
        archive.writestr("kitaru/__init__.py", "")
    with pytest.raises(SystemExit) as missing_exit:
        build_mcp_docs_index.main(["--check-wheel", str(missing_wheel)])
    assert missing_exit.value.code == 2

    stale_wheel = tmp_path / "kitaru-stale.whl"
    with zipfile.ZipFile(stale_wheel, "w") as archive:
        archive.writestr(docs_index.PACKAGED_INDEX_WHEEL_PATH, b"{}\n")
    with pytest.raises(SystemExit) as stale_exit:
        build_mcp_docs_index.main(["--check-wheel", str(stale_wheel)])
    assert stale_exit.value.code == 2

    duplicate_wheel = tmp_path / "kitaru-duplicate.whl"
    with zipfile.ZipFile(duplicate_wheel, "w") as archive:
        archive.writestr(docs_index.PACKAGED_INDEX_WHEEL_PATH, b"{}\n")
        archive.writestr(docs_index.PACKAGED_INDEX_WHEEL_PATH, expected)
    with pytest.raises(SystemExit) as duplicate_exit:
        build_mcp_docs_index.main(["--check-wheel", str(duplicate_wheel)])
    assert duplicate_exit.value.code == 2


def test_pages_outside_docs_book_are_rejected(tmp_path: Path) -> None:
    """Parent-relative TOC entries cannot pull Markdown outside `docs/book`."""
    (tmp_path / "docs/book").mkdir(parents=True)
    (tmp_path / "scripts").mkdir(parents=True)
    (tmp_path / "docs/secret.md").write_text("# Secret\n", encoding="utf-8")
    (tmp_path / "docs/book/toc.md").write_text(
        "- [Secret](../secret.md)\n", encoding="utf-8"
    )
    (tmp_path / "scripts/mcp_docs_urls.json").write_text(
        json.dumps({"../secret.md": "https://docs.zenml.io/kitaru/secret"}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="outside docs/book"):
        docs_index.build_index(tmp_path)


def test_index_covers_toc_with_published_urls() -> None:
    """Every TOC page has an absolute published URL and searchable excerpt."""
    index = json.loads(docs_index.build_index(ROOT))
    pages = docs_index._get_pages(ROOT)
    assert len(pages) >= 50
    assert {entry[1] for entry in pages} == {
        entry["source"] for entry in index["entries"]
    }
    assert len(index["source_revision"]) == 64
    assert all(
        entry["title"]
        and entry["heading"]
        and entry["excerpt"]
        and entry["url"].startswith("https://docs.zenml.io/kitaru")
        and len(entry["excerpt"]) <= 900
        for entry in index["entries"]
    )
    assert any(
        "on_miss" in entry["excerpt"] and entry["source"] == "guides/tool-policies.md"
        for entry in index["entries"]
    )
    assert all(
        "<!--" not in entry["excerpt"] and "TODO(v2-launch)" not in entry["excerpt"]
        for entry in index["entries"]
    )
    assert all("x26;" not in entry["excerpt"] for entry in index["entries"])
    assert any("Agents & Sessions" in entry["excerpt"] for entry in index["entries"])
    for identifier in ("KITARU_SERVER_LOG_LEVEL", "exact_set"):
        assert any(identifier in entry["excerpt"] for entry in index["entries"])


def test_source_change_invalidates_index(monkeypatch: pytest.MonkeyPatch) -> None:
    """A docs edit changes index provenance."""
    toc = (ROOT / docs_index.TOC_RELATIVE_PATH).resolve()
    original = docs_index.build_index(ROOT)
    original_read_bytes = Path.read_bytes

    def changed_read_bytes(path: Path) -> bytes:
        content = original_read_bytes(path)
        return content + b"\n" if path.resolve() == toc else content

    monkeypatch.setattr(Path, "read_bytes", changed_read_bytes)
    assert docs_index.build_index(ROOT) != original


def test_fenced_code_comments_do_not_split_sections() -> None:
    """Shell comments inside fenced examples remain in their parent section."""
    for fence in ("```", "~~~"):
        markdown = (
            "# Page\n"
            "## Setup\n"
            f"{fence}bash\n"
            "# install the agent\n"
            "kitaru agent register\n"
            f"{fence}\n"
            "## Next step\n"
            "Continue here.\n"
        )
        sections = docs_index._get_sections(markdown)
        assert [heading for heading, _ in sections] == ["Page", "Setup", "Next step"]
        assert "# install the agent" in sections[1][1]


def test_clean_markdown_preserves_literal_angle_brackets() -> None:
    """Compatibility ranges and command placeholders survive HTML cleanup."""
    markdown = (
        "Node `>=22.22.0 <23 || >=26 <27`; "
        "run `kitaru login <server-url>` then `kitaru job watch <job-id>`. "
        '<a href="/docs">Read <strong>more</strong></a>.'
    )
    assert docs_index._clean_markdown(markdown) == (
        "Node >=22.22.0 <23 || >=26 <27 ; "
        "run kitaru login <server-url> then kitaru job watch <job-id> . "
        "Read more ."
    )


def test_multiline_html_comment_does_not_enter_sections() -> None:
    """Hidden maintainer notes do not become headings or excerpts."""
    markdown = (
        "# Page\n"
        "## Visible\n"
        "Published guidance.\n"
        "<!-- TODO(v2-launch): internal note\n"
        "## Hidden heading\n"
        "Do not show this. -->\n"
        "## Next\n"
        "More published guidance.\n"
    )
    sections = docs_index._get_sections(markdown)
    assert [heading for heading, _ in sections] == ["Page", "Visible", "Next"]
    assert "TODO" not in sections[1][1]
    assert "Do not show this" not in sections[1][1]


def test_long_excerpt_keeps_identifiers_together() -> None:
    """A long paragraph splits before configuration terms, not inside them."""
    body = "word " * 178 + "KITARU_SERVER_LOG_LEVEL exact_set"
    excerpts = docs_index._get_excerpts(body)
    assert len(excerpts) == 2
    assert all(0 < len(excerpt) <= 900 for excerpt in excerpts)
    assert "KITARU_SERVER_LOG_LEVEL exact_set" in excerpts[1]


def test_clean_markdown_decodes_html_entities() -> None:
    """GitBook card labels keep their visible ampersands."""
    assert docs_index._clean_markdown("Agents &#x26; Sessions") == "Agents & Sessions"
