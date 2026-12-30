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
"""Redact recognizable credentials from structured output and diagnostics."""

import json
import re
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from kitaru.api_models.v1.session import TokenUsage

# A name holds a credential when the noun it ends in names one, as in
# `OPENAI_API_KEY`, `HFToken`, or `PGPASSWORD`. The last word decides what the
# value is, so `credential_status`, `secret_keys`, and
# `AWS_WEB_IDENTITY_TOKEN_FILE` hold none. Two-word nouns are matched glued.
_CREDENTIAL_NOUNS = frozenset(
    {
        "accesskey",
        "accesskeys",
        "accesstokens",
        "apikey",
        "apikeys",
        "apitokens",
        "authkey",
        "authkeys",
        "authorization",
        "authtokens",
        "credential",
        "credentials",
        "devicecode",
        "devicecodes",
        "encryptionkey",
        "encryptionkeys",
        "privatekey",
        "privatekeys",
        "pwd",
        "refreshtokens",
        "secretenv",
        "secretkey",
        "signingkey",
        "signingkeys",
    }
)
_CREDENTIAL_ENDINGS = (
    "passphrase",
    "passphrases",
    "passwd",
    "password",
    "passwords",
    "secret",
    "secrets",
    "token",
)
# Explicit credential qualifiers before `token`/`tokens` always mask regardless
# of value type, taking precedence over numeric token-count exemptions.
_CREDENTIAL_TOKEN_WORDS = frozenset(
    {
        "access",
        "api",
        "auth",
        "authentication",
        "authorization",
        "bearer",
        "credential",
        "credentials",
        "csrf",
        "device",
        "id",
        "identity",
        "invitation",
        "invite",
        "jwt",
        "key",
        "login",
        "mfa",
        "oauth",
        "otp",
        "password",
        "passwords",
        "pat",
        "private",
        "recovery",
        "refresh",
        "reset",
        "secret",
        "secrets",
        "security",
        "session",
        "signing",
        "sso",
        "totp",
        "verification",
        "webhook",
        "xsrf",
    }
)
# A name ending in `tokens` counts tokens when any earlier word is one of
# these, as in `MAX_TOKENS`, `max_new_tokens`, or `prompt_tokens`; otherwise it
# holds them, as in `GITHUB_TOKENS` or `new_tokens`.
_TOKEN_COUNT_WORDS = frozenset(
    {
        "budget",
        "cache",
        "cached",
        "completion",
        "context",
        "input",
        "max",
        "min",
        "num",
        "output",
        "prompt",
        "reasoning",
        "remaining",
        "total",
        "used",
    }
)
_PLURAL_TOKEN_KEY = re.compile(r"[a-z0-9][_-]tokens$", re.IGNORECASE)
_SECRET_VALUE = re.compile(r"(?i)(bearer\s+|KITKEY_|ZENPROKEY_)[^\s,;\]\}\"']+")
_ACRONYM_BOUNDARY = re.compile(r"([A-Z])([A-Z][a-z])")
_CAMEL_BOUNDARY = re.compile(r"([a-z0-9])([A-Z])")
_ALPHA_WORDS = re.compile(r"[a-z]+")
_JSON_ESCAPE_CHARS = re.compile(r'[\x00-\x1f"\\]')
_JSON_OTHER_C0_CHARS = re.compile(r"[\x00-\x07\x0b\x0e-\x1f]")

MASKED = "***"
"""The text that stands in for a masked value."""

_TOKEN_USAGE_KEYS = frozenset(TokenUsage.model_fields)
_DIGITS = re.compile(r"[0-9]+")
_MAX_DEPTH = 64
_MASKED_JSON_LENGTH = len(json.dumps(MASKED))
_DEPTH_LIMIT_JSON_LENGTH = len('"[depth limit]"')
_CYCLE_JSON_LENGTH = len('"[cycle]"')
_UNAVAILABLE_JSON_LENGTH = len('"[unavailable]"')


class _KeyMaskPolicy(Enum):
    """Per-key masking decision independent of the associated value."""

    NEVER = 0
    ALWAYS = 1
    USAGE_FIELD = 2
    TOKENS_CONTAINER = 3
    TOKEN_COUNT = 4
    PLURAL_TOKEN = 5


def _split_name_words(name: str) -> list[str]:
    """Split a setting or field name into lowercase alphabetic words."""
    # One capital before the word, not `[A-Z]+`: the same split, without
    # backtracking that grows with the square of a long all-caps name.
    spaced = _ACRONYM_BOUNDARY.sub(r"\1_\2", name)
    spaced = _CAMEL_BOUNDARY.sub(r"\1_\2", spaced)
    # Digits drop out, so `API_KEY1` and `TOKEN2` end in their nouns.
    return _ALPHA_WORDS.findall(spaced.lower())


def _is_explicit_credential_token_name(words: list[str]) -> bool:
    """Return whether parsed name words name an explicit credential token."""
    return (
        len(words) >= 2
        and words[-1] in {"token", "tokens"}
        and words[-2] in _CREDENTIAL_TOKEN_WORDS
    )


def _is_token_count_name(words: list[str]) -> bool:
    """Return whether parsed name words describe a plural token-count field."""
    return (
        len(words) >= 2
        and words[-1] == "tokens"
        and not _is_explicit_credential_token_name(words)
        and not _TOKEN_COUNT_WORDS.isdisjoint(words[:-1])
    )


def _is_credential_words(words: list[str]) -> bool:
    """Return whether parsed name words say a value is a credential."""
    if not words:
        return False
    if _is_explicit_credential_token_name(words):
        return True
    if words[-1] == "tokens":
        return not _is_token_count_name(words)
    tails = (words[-1], "".join(words[-2:]))
    return any(
        tail in _CREDENTIAL_NOUNS or tail.endswith(_CREDENTIAL_ENDINGS)
        for tail in tails
    )


def is_credential_name(name: str) -> bool:
    """Return whether a setting or field name says its value is a credential."""
    return _is_credential_words(_split_name_words(name))


def redact(value: str) -> str:
    """Mask recognizable credentials in a string."""
    if len(value) < 8:
        return value
    lowered = value.lower()
    if (
        "bearer" not in lowered
        and "kitkey_" not in lowered
        and "zenprokey_" not in lowered
        and "\u0130" not in value
        and "\u0131" not in value
    ):
        return value
    return _SECRET_VALUE.sub(r"\1***", value)


def redact_data(value: Any, *, key: str | None = None) -> Any:
    """Return bounded JSON-safe output with recognizable credentials masked."""
    try:
        return _redact_data(value, key=key, depth=0, active_ids=set(), mask=True)
    except Exception:
        # Normalization errors can include credentials in their messages.
        return "[unavailable]"


def redacted_json_length(value: Any) -> int:
    """Return the compact JSON length of ``redact_data(value)`` without copying."""
    try:
        return _get_redacted_json_length(value, key=None, depth=0, active_ids=set())
    except Exception:
        return _UNAVAILABLE_JSON_LENGTH


def to_json_data(value: Any) -> Any:
    """Return bounded JSON-safe output, normalized as `redact_data` does, unmasked."""
    try:
        return _redact_data(value, key=None, depth=0, active_ids=set(), mask=False)
    except Exception:
        return "[unavailable]"


def _redact_data(
    value: Any, *, key: str | None, depth: int, active_ids: set[int], mask: bool
) -> Any:
    """Normalize one value while retaining key context and active ancestors."""
    if mask and key is not None and _should_mask_key(key, value):
        return MASKED
    if depth >= _MAX_DEPTH:
        return "[depth limit]"
    value_type = type(value)
    if value_type is str:
        return redact(value) if mask else value
    if value is None or value_type is bool or value_type is int or value_type is float:
        return value
    if (
        value_type is not dict
        and value_type is not list
        and isinstance(value, BaseModel)
    ):
        # JSON-mode dumping collapses mixed keys before we can disambiguate them.
        value = value.model_dump(mode="python")
        value_type = type(value)
    if (
        value_type is dict
        or value_type is list
        or isinstance(value, (dict, list, tuple, set))
    ):
        identity = id(value)
        if identity in active_ids:
            return "[cycle]"
        active_ids.add(identity)
        try:
            next_depth = depth + 1
            if value_type is dict or isinstance(value, dict):
                if mask and key == "value_counts":
                    return _redact_value_counts(
                        value, depth=depth, active_ids=active_ids
                    )
                reserved: set[str] | None = None
                result: dict[str, Any] = {}
                for item_key, item in value.items():
                    if type(item_key) is str:
                        original_key = item_key
                        output_key = item_key
                    elif isinstance(item_key, str):
                        original_key = str(item_key)
                        output_key = original_key
                    else:
                        if reserved is None:
                            reserved = {
                                existing_key
                                for existing_key in value
                                if isinstance(existing_key, str)
                            }
                        original_key = str(item_key)
                        output_key = original_key
                        suffix = 2
                        while output_key in reserved or output_key in result:
                            output_key = f"{original_key} [{suffix}]"
                            suffix += 1
                    result[output_key] = _redact_data(
                        item,
                        key=original_key,
                        depth=next_depth,
                        active_ids=active_ids,
                        mask=mask,
                    )
                return result
            return [
                _redact_data(
                    item, key=None, depth=next_depth, active_ids=active_ids, mask=mask
                )
                for item in value
            ]
        finally:
            active_ids.remove(identity)
    if isinstance(value, Enum):
        return _redact_data(
            value.value, key=key, depth=depth + 1, active_ids=active_ids, mask=mask
        )
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (UUID, Path)):
        return redact(str(value)) if mask else str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, str):
        return redact(value) if mask else value
    if isinstance(value, (bool, int, float)):
        return value
    return "[unavailable]"


@lru_cache(maxsize=4096)
def _get_json_key_length(key: str) -> int:
    """Return the cached JSON string length of one mapping key."""
    return _get_json_string_length(key)


def _get_json_string_length(value: str) -> int:
    """Return ``len(json.dumps(value, ensure_ascii=False))`` without copying."""
    if _JSON_ESCAPE_CHARS.search(value) is None:
        return len(value) + 2
    if _JSON_OTHER_C0_CHARS.search(value) is None:
        return (
            len(value)
            + 2
            + value.count('"')
            + value.count("\\")
            + value.count("\n")
            + value.count("\r")
            + value.count("\t")
            + value.count("\b")
            + value.count("\f")
        )
    return len(json.dumps(value, ensure_ascii=False))


def _get_redacted_json_length(
    value: Any, *, key: str | None, depth: int, active_ids: set[int]
) -> int:
    """Measure the compact JSON length of one redacted value in place."""
    if key is not None and _should_mask_key(key, value):
        return _MASKED_JSON_LENGTH
    if depth >= _MAX_DEPTH:
        return _DEPTH_LIMIT_JSON_LENGTH
    value_type = type(value)
    if value_type is str:
        return _get_json_string_length(redact(value))
    if value is None:
        return 4
    if value_type is bool:
        return 4 if value else 5
    if value_type is int:
        return len(str(value))
    if value_type is float:
        return len(json.dumps(value))
    if (
        value_type is not dict
        and value_type is not list
        and isinstance(value, BaseModel)
    ):
        value = value.model_dump(mode="python")
        value_type = type(value)
    if (
        value_type is dict
        or value_type is list
        or isinstance(value, (dict, list, tuple, set))
    ):
        identity = id(value)
        if identity in active_ids:
            return _CYCLE_JSON_LENGTH
        active_ids.add(identity)
        try:
            next_depth = depth + 1
            if value_type is dict or isinstance(value, dict):
                if key == "value_counts":
                    redacted = _redact_value_counts(
                        value, depth=depth, active_ids=active_ids
                    )
                    return len(
                        json.dumps(
                            redacted,
                            default=str,
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                    )
                if not value:
                    return 2
                total = 2 + (len(value) - 1)
                for item_key, item in value.items():
                    if type(item_key) is not str:
                        if not isinstance(item_key, str):
                            redacted = _redact_data(
                                value,
                                key=None,
                                depth=depth,
                                active_ids=active_ids - {identity},
                                mask=True,
                            )
                            return len(
                                json.dumps(
                                    redacted,
                                    default=str,
                                    ensure_ascii=False,
                                    separators=(",", ":"),
                                )
                            )
                        item_key = str(item_key)
                    total += (
                        _get_json_key_length(item_key)
                        + 1
                        + _get_redacted_json_length(
                            item,
                            key=item_key,
                            depth=next_depth,
                            active_ids=active_ids,
                        )
                    )
                return total
            if not value:
                return 2
            total = 2 + (len(value) - 1)
            for item in value:
                total += _get_redacted_json_length(
                    item, key=None, depth=next_depth, active_ids=active_ids
                )
            return total
        finally:
            active_ids.remove(identity)
    if isinstance(value, Enum):
        return _get_redacted_json_length(
            value.value, key=key, depth=depth + 1, active_ids=active_ids
        )
    if isinstance(value, (datetime, date)):
        return _get_json_string_length(value.isoformat())
    if isinstance(value, (UUID, Path)):
        return _get_json_string_length(redact(str(value)))
    if isinstance(value, Decimal):
        return _get_json_string_length(str(value))
    if isinstance(value, str):
        return _get_json_string_length(redact(value))
    if isinstance(value, (bool, int, float)):
        return len(json.dumps(value, default=str))
    return _UNAVAILABLE_JSON_LENGTH


def _redact_value_counts(
    value: dict[Any, Any], *, depth: int, active_ids: set[int]
) -> dict[str, Any]:
    """Mask credential text in value-count labels while keeping integer counts."""
    result: dict[str, Any] = {}
    for item_key, item in value.items():
        redacted_key = redact(str(item_key))
        is_count = isinstance(item, int) and not isinstance(item, bool)
        if is_count:
            existing = result.get(redacted_key)
            if isinstance(existing, int) and not isinstance(existing, bool):
                result[redacted_key] = existing + item
                continue
        output_key = redacted_key
        if output_key in result:
            suffix = 2
            while f"{redacted_key} [{suffix}]" in result:
                suffix += 1
            output_key = f"{redacted_key} [{suffix}]"
        result[output_key] = (
            item
            if is_count
            else _redact_data(
                item,
                key=str(item_key),
                depth=depth + 1,
                active_ids=active_ids,
                mask=True,
            )
        )
    return result


@lru_cache(maxsize=4096)
def _classify_key(key: str) -> _KeyMaskPolicy:
    """Classify how a mapping key's value must be checked for masking."""
    words = _split_name_words(key)
    if _is_explicit_credential_token_name(words):
        return _KeyMaskPolicy.ALWAYS
    is_token_count = _is_token_count_name(words)
    # Token usage and plural token-count fields hold counts, so non-count
    # values under them are masked like credentials.
    if not (_is_credential_words(words) or key in _TOKEN_USAGE_KEYS or is_token_count):
        return _KeyMaskPolicy.NEVER
    if key in _TOKEN_USAGE_KEYS:
        return _KeyMaskPolicy.USAGE_FIELD
    if key == "tokens":
        return _KeyMaskPolicy.TOKENS_CONTAINER
    if is_token_count:
        return _KeyMaskPolicy.TOKEN_COUNT
    if _PLURAL_TOKEN_KEY.search(key):
        return _KeyMaskPolicy.PLURAL_TOKEN
    return _KeyMaskPolicy.ALWAYS


def _should_mask_key(key: str, value: Any) -> bool:
    """Return whether a mapping key must be masked for the given value."""
    policy = _classify_key(key)
    if policy is _KeyMaskPolicy.NEVER:
        return False
    if policy is _KeyMaskPolicy.ALWAYS:
        return True
    if policy is _KeyMaskPolicy.USAGE_FIELD:
        return not _is_usage_count(value)
    if policy is _KeyMaskPolicy.TOKENS_CONTAINER:
        if isinstance(value, dict):
            return not all(
                field in _TOKEN_USAGE_KEYS and _is_usage_count(count)
                for field, count in value.items()
            )
        # A bare `tokens` total is a raw API count, so a fractional one is suspect.
        return not _is_whole_token_count(value)
    if policy is _KeyMaskPolicy.TOKEN_COUNT:
        return not _is_whole_usage_count(value)
    return not _is_whole_token_count(value)


def _is_usage_count(value: Any) -> bool:
    """Recognize a token usage field's count, which a setting holds as digits."""
    return _is_token_count(value) or (
        isinstance(value, str) and _DIGITS.fullmatch(value) is not None
    )


def _is_whole_usage_count(value: Any) -> bool:
    """Recognize a whole-number token count, including a setting held as digits."""
    return _is_whole_token_count(value) or (
        isinstance(value, str) and _DIGITS.fullmatch(value) is not None
    )


def _is_token_count(value: Any) -> bool:
    """Recognize a missing, whole, or averaged token count."""
    return _is_whole_token_count(value) or isinstance(value, float)


def _is_whole_token_count(value: Any) -> bool:
    """Recognize a missing or whole-number token count."""
    return value is None or (isinstance(value, int) and not isinstance(value, bool))
