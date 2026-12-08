# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Bundle the viewers and fixture sessions into one offline preview page.

The real preview (`python -m kitaru.mcp.viewer_preview`) needs a running Kitaru
server. This page needs nothing: it plays the chat host's part itself, shows
Kitaru's own session viewer page in a sandboxed frame, and answers the frame's
read and write tool calls from `fixtures.json`. Notes are kept in the browser.

Run: `uv run advent/build_preview.py` (writes `advent/preview.html`), then open
that file in a browser.
"""

import base64
import json
from pathlib import Path

HERE = Path(__file__).parent
UI = HERE.parent / "src" / "kitaru" / "mcp" / "ui"
# The MCP Apps default policy, as `kitaru.mcp.viewer_preview` applies it.
CSP = (
    "default-src 'none'; script-src 'self' 'unsafe-inline'; "
    "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
    "media-src 'self' data:; connect-src 'none'"
)


def load_session_viewer_page() -> str:
    """Assemble Kitaru's session viewer page the way the MCP server serves it."""
    logo = base64.b64encode((UI / "kitaru-logo.svg").read_bytes()).decode()
    page = (UI / "session_viewer.html").read_text(encoding="utf-8")
    runtime = (UI / "kitaru-viewer.js").read_text(encoding="utf-8")
    page = page.replace("{{KITARU_LOGO}}", f"data:image/svg+xml;base64,{logo}").replace(
        "/*{{KITARU_VIEWER_RUNTIME}}*/", runtime
    )
    return page.replace(
        "<head>",
        f'<head>\n<meta http-equiv="Content-Security-Policy" content="{CSP}">',
        1,
    )


def load_viewers() -> dict[str, str]:
    """Read every viewer in `advent/viewers`, plus Kitaru's built-in default."""
    viewers = {
        path.stem: path.read_text(encoding="utf-8")
        for path in sorted((HERE / "viewers").glob("*.html"))
    }
    return viewers | {
        "default": (UI / "viewers" / "default.html").read_text(encoding="utf-8")
    }


def main() -> None:
    """Write the preview page next to this file."""
    fixtures = json.loads((HERE / "fixtures.json").read_text(encoding="utf-8"))
    data = {
        "page": load_session_viewer_page(),
        "viewers": load_viewers(),
        "fixtures": fixtures,
    }
    # "</" inside a script block would end it early, so it is escaped.
    payload = json.dumps(data, ensure_ascii=False).replace("</", "<\\/")
    host = (HERE / "preview_host.html").read_text(encoding="utf-8")
    target = HERE / "preview.html"
    target.write_text(host.replace("/*{{PREVIEW_DATA}}*/", payload), encoding="utf-8")
    size_kb = target.stat().st_size // 1024
    print(f"Wrote {target} ({size_kb} KB) with viewers: {', '.join(data['viewers'])}")


if __name__ == "__main__":
    main()
