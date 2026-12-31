#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Page boundaries and deleted versions in CLI reference resolution."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from kitaru.cli.output import CLIError
from kitaru.cli.registration import get_agent_version
from kitaru.cli.session_selection import get_cohort_version
from kitaru.client.api_client import KitaruAPIClient


@pytest.mark.parametrize("kind", ["agent", "cohort"])
@pytest.mark.parametrize("deleted", [False, True])
async def test_latest_checks_the_assigned_number_before_fetching_history(
    kind: str, deleted: bool
) -> None:
    parent = SimpleNamespace(id=uuid.uuid4(), name="demo", latest_version=1200)
    version = SimpleNamespace(id=uuid.uuid4(), version=1200)
    other = SimpleNamespace(id=uuid.uuid4(), version=1180)
    older = SimpleNamespace(id=uuid.uuid4(), version=1100)
    pages = [
        SimpleNamespace(
            items=[older, other if deleted else version], next_cursor="older"
        ),
        SimpleNamespace(
            items=[SimpleNamespace(id=uuid.uuid4(), version=1198)], next_cursor=None
        ),
    ]
    async with KitaruAPIClient(base_url="http://test", api_key="test") as client:
        if kind == "agent":
            resource, resolve = client.agents, get_agent_version
        else:
            resource, resolve = client.cohorts, get_cohort_version
        resource.get = AsyncMock(return_value=parent)
        listing = AsyncMock(side_effect=pages)
        resource.list_versions = listing
        reference = f"{parent.id}@latest"
        if deleted and kind == "agent":
            with pytest.raises(CLIError, match="has no version 1200"):
                await resolve(client, reference)
        else:
            _, result = await resolve(client, reference)
            assert result.version == (1198 if deleted else 1200)

    requests = [call.args[1] for call in listing.await_args_list]
    assert [(params.size, params.cursor) for params in requests] == (
        [(2, None), (1000, "older")] if deleted else [(2, None)]
    )
