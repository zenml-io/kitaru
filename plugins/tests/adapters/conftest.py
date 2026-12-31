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
"""Fixtures shared by plugin adapter tests."""

import itertools
from types import SimpleNamespace

import pytest

from kitaru.task import preflight_engine


@pytest.fixture(autouse=True)
def listing_seconds(monkeypatch: pytest.MonkeyPatch) -> float:
    """Make every timed preflight listing take half a second.

    Returns:
        The seconds each timed listing takes.
    """
    seconds = 0.5
    ticks = itertools.count(step=seconds)
    monkeypatch.setattr(
        preflight_engine, "time", SimpleNamespace(perf_counter=lambda: next(ticks))
    )
    return seconds
