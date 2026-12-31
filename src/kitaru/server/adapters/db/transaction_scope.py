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
"""SQL transaction scope."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession


class SQLTransactionScope:
    """Transaction scope backed by the request database session."""

    def __init__(self, session: AsyncSession) -> None:
        """Initialize the scope.

        Args:
            session: Request database session.
        """
        self._session = session

    @asynccontextmanager
    async def savepoint(self) -> AsyncGenerator[None]:
        """Open a savepoint that rolls back its writes when the block raises.

        Yields:
            Nothing, for the duration of the savepoint.
        """
        async with self._session.begin_nested():
            yield
