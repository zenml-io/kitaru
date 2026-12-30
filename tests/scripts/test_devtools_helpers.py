"""Regression tests for devtools and example verification helpers."""

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_module(name: str, path: Path, extra_sys_path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    inserted = str(extra_sys_path) not in sys.path
    existing_modules = set(sys.modules)
    if inserted:
        sys.path.insert(0, str(extra_sys_path))
    try:
        spec.loader.exec_module(module)
    finally:
        if inserted and str(extra_sys_path) in sys.path:
            sys.path.remove(str(extra_sys_path))
        for loaded_name in set(sys.modules) - existing_modules:
            if loaded_name in {"demo", "stack"}:
                sys.modules.pop(loaded_name, None)
    return module


def test_dbstats_is_noise_filters_pg_stat_select_queries() -> None:
    """Filter dbstats.py's own SELECT ... pg_stat* queries as noise."""
    dbstats = _load_module(
        "devtools_dbstats_test",
        REPO_ROOT / "devtools" / "dbstats.py",
        REPO_ROOT / "devtools",
    )

    assert dbstats._is_noise("SELECT pg_stat_reset()")
    assert dbstats._is_noise(
        "SELECT s.query, s.calls FROM pg_stat_statements s WHERE s.calls > 5"
    )
    assert dbstats._is_noise("SELECT count(*) FROM pg_stat_activity")
    assert dbstats._is_noise("SET statement_timeout = '5s'")
    assert not dbstats._is_noise("SELECT id, status FROM sessions WHERE id = $1")


def test_adaptive_check_scorers_checks_dist_before_reading_wrapper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail with a clear build message instead of FileNotFoundError when unbuilt."""
    example_dir = REPO_ROOT / "examples" / "typescript" / "mastra_adaptive_conversation"
    check_scorers = _load_module(
        "mastra_adaptive_check_scorers_test",
        example_dir / "check_scorers.py",
        example_dir,
    )
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setattr(check_scorers, "EXAMPLE_DIR", tmp_path)

    with pytest.raises(RuntimeError, match="Build the adaptive conversation example"):
        asyncio.run(check_scorers.main())
