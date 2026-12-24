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
"""Import preflight hook that loads the LangSmith API dependencies lazily."""

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery

__all__ = ["LangSmithEstimator"]


class LangSmithEstimator:
    """Estimate LangSmith imports before running them."""

    async def estimate(
        self, query: ImportQuery, budget: ImportPreflightBudget
    ) -> ImportPreflightResult:
        """Sample run metadata with the optional API dependencies.

        Args:
            query: Provider selection.
            budget: Page, trace read, and target session limits.

        Returns:
            Access status with observed or projected volume and duration.
        """
        from .preflight import estimate

        return await estimate(query, budget)
