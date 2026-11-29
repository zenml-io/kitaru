#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Validated settings for the local Kitaru MCP runtime."""

import json
import math
import os
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import Annotated

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    field_validator,
    model_validator,
)


class CapabilityMode(StrEnum):
    """Cumulative tool capability modes."""

    READ_ONLY = "read-only"
    STANDARD = "standard"
    DESTRUCTIVE = "destructive"

    @property
    def rank(self) -> int:
        """Return the cumulative capability rank."""
        return list(type(self)).index(self)


class MCPSettings(BaseModel):
    """Immutable MCP process settings."""

    # `label_key` is a secret, so a refused value never shows in the error.
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    mode: CapabilityMode = CapabilityMode.READ_ONLY
    server_url: str | None = None
    timeout: float = Field(default=30.0, gt=0)
    handler_timeout: float = Field(default=120.0, gt=0)
    pool_size: int = Field(default=20, ge=1, le=1000)
    max_concurrency: int = Field(default=10, ge=1, le=1000)
    viewers_dir: Path | None = None
    # Off, only the viewers bundled with Kitaru exist: nothing is read from the
    # viewers folder, and no answer names it.
    custom_viewers: bool = True
    debug: bool = False
    workspace_roots: tuple[Path, ...] = ()
    # Turn on for a server that runs as several copies behind one address: a
    # follow-up call can reach another copy, so no state is kept in memory
    # between calls. The failure matrix then returns no snapshot_id and each
    # cell reads its sessions again. Custom viewers are still read from each
    # copy's own viewers folder unless `custom_viewers` is off.
    stateless: bool = False
    # Keys the digest that tells apart state labels redaction made equal. Copies
    # that serve one matrix and its cells must share it; when unset, each
    # process draws its own.
    label_key: SecretStr | None = Field(default=None, min_length=32)
    # Keys that tagged labels before `label_key` replaced them, so on a
    # `stateless` server a cell of a matrix built before the rotation still
    # finds its sessions. A server that keeps matrices answers cells from its
    # copy, which the restart that rotates the key has already dropped.
    previous_label_keys: tuple[Annotated[SecretStr, Field(min_length=32)], ...] = ()

    @field_validator("server_url")
    @classmethod
    def _reject_blank_target(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("explicit server target must not be blank")
        return value

    @field_validator("workspace_roots")
    @classmethod
    def _validate_workspace_roots(cls, value: tuple[Path, ...]) -> tuple[Path, ...]:
        roots: list[Path] = []
        for path in value:
            if not path.is_absolute():
                raise ValueError("workspace roots must be absolute")
            resolved = path.resolve(strict=True)
            if not resolved.is_dir():
                raise ValueError("workspace roots must be existing directories")
            if resolved not in roots:
                roots.append(resolved)
        return tuple(roots)

    @field_validator("previous_label_keys", mode="before")
    @classmethod
    def _parse_previous_label_keys(cls, value: object) -> object:
        # The environment holds the keys as a JSON array of strings, so each
        # keeps its exact bytes, as `KITARU_MCP_LABEL_KEY` held them.
        if not isinstance(value, str):
            return value
        try:
            keys = json.loads(value)
        except ValueError:
            keys = None
        if not isinstance(keys, list) or not all(isinstance(k, str) for k in keys):
            raise ValueError("must be a JSON array of strings")
        return tuple(keys)

    @field_validator("viewers_dir", mode="before")
    @classmethod
    def _ignore_blank_viewers_dir(cls, value: object) -> object:
        # An empty variable would otherwise become `Path(".")`, the host's cwd.
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @model_validator(mode="after")
    def _validate_settings(self) -> "MCPSettings":
        if not math.isfinite(self.timeout) or not math.isfinite(self.handler_timeout):
            raise ValueError("timeouts must be finite")
        return self

    @classmethod
    def from_environment(
        cls, environment: Mapping[str, str] | None = None, **overrides: object
    ) -> "MCPSettings":
        """Load MCP-specific environment values with explicit overrides."""
        env = os.environ if environment is None else environment
        values: dict[str, object] = {}
        mapping = {
            "mode": "KITARU_MCP_MODE",
            "server_url": "KITARU_MCP_SERVER",
            "timeout": "KITARU_MCP_TIMEOUT",
            "handler_timeout": "KITARU_MCP_HANDLER_TIMEOUT",
            "pool_size": "KITARU_MCP_POOL_SIZE",
            "max_concurrency": "KITARU_MCP_MAX_CONCURRENCY",
            "viewers_dir": "KITARU_MCP_VIEWERS_DIR",
            "custom_viewers": "KITARU_MCP_CUSTOM_VIEWERS",
            "debug": "KITARU_MCP_DEBUG",
            "stateless": "KITARU_MCP_STATELESS",
            "label_key": "KITARU_MCP_LABEL_KEY",
            "previous_label_keys": "KITARU_MCP_PREVIOUS_LABEL_KEYS",
        }
        for field, variable in mapping.items():
            value = env.get(variable)
            if value is not None:
                values[field] = value
        if "server_url" not in values and env.get("KITARU_API_URL") is not None:
            values["server_url"] = env["KITARU_API_URL"]
        workspace_roots = env.get("KITARU_MCP_WORKSPACE_ROOTS")
        if workspace_roots is not None:
            values["workspace_roots"] = tuple(
                Path(value) for value in workspace_roots.split(os.pathsep) if value
            )
        values.update(
            {key: value for key, value in overrides.items() if value is not None}
        )
        return cls.model_validate(values)
