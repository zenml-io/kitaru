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
"""ORM naming and column-mapping helpers."""

import uuid
from typing import Any

from kitaru.api_models.v1.session import TokenUsage
from kitaru.server.domain.payload import Payload, PayloadMediaType

# Postgres truncates identifiers to 63 bytes.
_MAX_IDENTIFIER_LENGTH = 63


def index_name(table: str, columns: list[str]) -> str:
    """Build the name for an index.

    Args:
        table: Table the index belongs to.
        columns: Columns the index covers, in order.

    Returns:
        Index name of the form ``ix_<table>_<columns>``.
    """
    return f"ix_{table}_{'_'.join(columns)}"[:_MAX_IDENTIFIER_LENGTH]


def unique_constraint_name(table: str, columns: list[str]) -> str:
    """Build the name for a unique constraint.

    Args:
        table: Table the constraint belongs to.
        columns: Columns the constraint spans, in order.

    Returns:
        Constraint name of the form ``uq_<table>_<columns>``.
    """
    return f"uq_{table}_{'_'.join(columns)}"[:_MAX_IDENTIFIER_LENGTH]


def foreign_key_name(table: str, columns: list[str]) -> str:
    """Build the name for a foreign key constraint.

    Args:
        table: Table the constraint belongs to.
        columns: Columns the constraint spans, in order.

    Returns:
        Constraint name of the form ``fk_<table>_<columns>``.
    """
    return f"fk_{table}_{'_'.join(columns)}"[:_MAX_IDENTIFIER_LENGTH]


def check_constraint_name(table: str, columns: list[str]) -> str:
    """Build the name for a check constraint.

    Args:
        table: Table the constraint belongs to.
        columns: Columns the constraint references, in order.

    Returns:
        Constraint name of the form ``ck_<table>_<columns>``.
    """
    return f"ck_{table}_{'_'.join(columns)}"[:_MAX_IDENTIFIER_LENGTH]


def split_payload(payload: Payload | None) -> tuple[Any | None, uuid.UUID | None]:
    """Split a payload into its inline value and blob ref columns.

    Returns:
        Inline value and blob ref, both ``None`` when ``payload`` is ``None``.
    """
    if payload is None:
        return None, None
    if payload.blob_id is not None:
        return None, payload.blob_id
    return payload.value, None


def payload_from_columns(
    inline: Any | None, blob_id: uuid.UUID | None, media_type: PayloadMediaType
) -> Payload | None:
    """Rebuild a payload from its inline value and blob ref columns.

    Args:
        inline: Inline value column.
        blob_id: Blob ref column.
        media_type: Media type of the inline value.

    Returns:
        Payload built from whichever column is set, ``None`` when both are
        null.
    """
    if blob_id is not None:
        return Payload.from_ref(blob_id)
    if inline is not None:
        match media_type:
            case PayloadMediaType.TEXT:
                return Payload.from_text(inline)
            case PayloadMediaType.JSON:
                return Payload.from_json(inline)
    return None


def split_token_usage(
    tokens: TokenUsage | None,
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    """Flatten token usage into its five nullable column values.

    Args:
        tokens: Token usage to store, or ``None``.

    Returns:
        Input, output, cached input, cache write input, and reasoning token
        counts, all ``None`` when ``tokens`` is ``None``.
    """
    if tokens is None:
        return None, None, None, None, None
    return (
        tokens.input_tokens,
        tokens.output_tokens,
        tokens.cached_input_tokens,
        tokens.cache_write_input_tokens,
        tokens.reasoning_tokens,
    )


def token_usage_from_columns(
    input_tokens: int | None,
    output_tokens: int | None,
    cached_input_tokens: int | None,
    cache_write_input_tokens: int | None,
    reasoning_tokens: int | None,
) -> TokenUsage | None:
    """Rebuild token usage from its five nullable token columns.

    Args:
        input_tokens: Input token count column.
        output_tokens: Output token count column.
        cached_input_tokens: Cached input token count column.
        cache_write_input_tokens: Cache write input token count column.
        reasoning_tokens: Reasoning token count column.

    Returns:
        Token usage when any column is set, ``None`` when all five are null.
    """
    if all(
        value is None
        for value in (
            input_tokens,
            output_tokens,
            cached_input_tokens,
            cache_write_input_tokens,
            reasoning_tokens,
        )
    ):
        return None
    return TokenUsage(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_input_tokens,
        cache_write_input_tokens=cache_write_input_tokens,
        reasoning_tokens=reasoning_tokens,
    )
