# Changelog

## Unreleased

### Added

- Import ATIF v2.0 consolidated NDJSON trajectories (`.atif.jsonl`), ATIF v1.0–v1.8 JSON trajectories, and Harbor rollout outputs (v1 and v2) through the Kitaru importer contract.

### Fixed

- Bound Harbor `steps/` parent-directory detection to directories inside the collected root so trials placed under an external `steps/` folder retain their `result.json` metadata and trial-prefixed source IDs (re-importing such previously affected trials uses the corrected trial-prefixed external ID).

### Release context

- This distribution is released independently and remains outside the server-default catalog. It requires Kitaru 0.27.7 or later for reasoning selectors, cache-write token usage, and external node IDs. The companion core change adds `kitaru-atif-importer` to the worker first-party package inventory so package installation can bypass a stale dependency cutoff.
