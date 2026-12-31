#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Polling intervals for client and CLI waits."""

from collections.abc import Iterator
from itertools import repeat


def iter_poll_intervals(interval: float | None) -> Iterator[float]:
    """Start default waits quickly and honor explicit fixed intervals."""
    if interval is None:
        yield from (0.25, 0.5, 1.0)
        interval = 2.0
    yield from repeat(interval)
