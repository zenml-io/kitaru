# Trace viewer advent

Twenty-five custom trace viewers, one per door, for a content series on ways to look at agent traces. This folder lives on a content branch and is not meant to merge.

Each viewer is one HTML file in `viewers/` that follows the [trace viewer reference](../docs/book/guides/trace-viewer-reference.md), so it also opens in a real MCP Apps host through `kitaru_session_view`.

## Preview without a server

```bash
uv run advent/fixtures.py        # writes advent/fixtures.json
uv run advent/build_preview.py   # writes advent/preview.html
```

Open `advent/preview.html` in a browser. The page plays the chat host: it shows Kitaru's own session viewer page in a sandboxed frame and answers its read and write calls from `fixtures.json`. Notes and verdicts are kept in the browser's local storage, and **Reset notes** clears them. **Hide log** removes the side panel for recording.

Rebuild after editing a viewer. The offline page does not run the server's anchor check, so before calling a viewer finished, also run it through `python -m kitaru.mcp.viewer_preview --check` against a real Kitaru server.

## Fixtures

`fixtures.py` holds twelve hand-authored tickets modelled on the BrightCart returns agent: the same six tools, the same structured resolution, the same category policies. Each ticket's `planted` field names what a reviewer should notice in it.

## Doors

| Door | Viewer | What it shows |
| --- | --- | --- |
| 1 | `customers-chair` | The email and the reply as the customer saw them. Rate the reply with a face, paint phrases that grate or land well, and after five ratings see what the low ones have in common. |
