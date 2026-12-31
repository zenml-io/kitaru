#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Local login must finish both pulls before starting Compose or releasing the lock."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from tests.cli.test_local_runtime import FakeDockerRunner

from kitaru.cli import local_runtime
from kitaru.cli.local_runtime import POSTGRES_IMAGE, ProcessResult
from kitaru.cli.output import CLIError


@pytest.mark.parametrize("outcome", ["succeed", "fail", "cancel"])
@pytest.mark.parametrize("interactive", [True, False])
async def test_local_image_pulls_overlap_and_settle_before_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str, interactive: bool
) -> None:
    monkeypatch.delenv(local_runtime.LOCAL_IMAGE_ENV, raising=False)
    monkeypatch.setattr(local_runtime, "get_config_directory", lambda: tmp_path)
    monkeypatch.setattr(local_runtime, "_reject_occupied_port", lambda _: None)
    monkeypatch.setattr(local_runtime, "_wait_for_health", AsyncMock())
    server = "zenmldocker/kitaru-server:0.21.0"
    started: list[str] = []
    finished: list[str] = []
    overlap = False
    pulling = asyncio.Event()
    progress: list[str] = []

    class Runner(FakeDockerRunner):
        async def stream(self, *arguments: str, failure_message: str = "failed"):
            if arguments[0] == "pull":
                yield "pulling"
                result = await self.run(*arguments)
                if result.returncode:
                    raise CLIError("operation_failed", failure_message)
                return
            async for line in super().stream(
                *arguments, failure_message=failure_message
            ):
                yield line

        async def run(self, *arguments: str, timeout: float = 120) -> ProcessResult:
            nonlocal overlap
            if arguments[:2] == ("image", "inspect"):
                return ProcessResult(1, "", "")
            if arguments[0] == "pull":
                image = arguments[-1]
                started.append(image)
                try:
                    await asyncio.sleep(0)
                    overlap |= len(started) == 2 and not finished
                    if outcome == "cancel":
                        pulling.set()
                        await asyncio.Event().wait()
                    if outcome == "fail":
                        if image == POSTGRES_IMAGE:
                            await asyncio.Event().wait()
                        return ProcessResult(1, "", "pull failed")
                    return ProcessResult(0, "", "")
                finally:
                    if image == POSTGRES_IMAGE:
                        # Reaping a canceled child process can take several turns.
                        for _ in range(4):
                            await asyncio.sleep(0)
                    finished.append(image)
            if "up" in arguments:
                assert set(finished) == {server, POSTGRES_IMAGE}
            return await super().run(*arguments, timeout=timeout)

    runner = Runner()
    async with asyncio.timeout(2):
        start = local_runtime.start_local_runtime(
            package_version="0.21.0",
            upgrade=False,
            timeout=30,
            runner=runner,
            progress=progress.append if interactive else None,
        )
        if outcome == "cancel":
            task = asyncio.create_task(start)
            await pulling.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        elif outcome == "fail":
            with pytest.raises(CLIError, match="could not pull"):
                await start
        else:
            await start

    assert overlap
    assert sorted(finished) == sorted([server, POSTGRES_IMAGE])
    assert any("up" in call for call in runner.calls) == (outcome == "succeed")
    if interactive:
        assert set(progress[:2]) == {
            f"[{server}] pulling",
            f"[{POSTGRES_IMAGE}] pulling",
        }
