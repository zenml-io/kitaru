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
"""Tests for the on-disk client configuration."""

import json
import uuid
from pathlib import Path

import httpx
import pytest

from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.auth import RenewingTokenAuth, StaticTokenAuth
from kitaru.client.client import KitaruClient
from kitaru.client.config import (
    ENV_CLIENT_ANALYTICS_DEBUG,
    ENV_CLIENT_ID,
    ENV_CONFIG_DIR,
    ENV_DISABLE_CLIENT_ANALYTICS,
    ENV_DO_NOT_TRACK,
    ClientConfig,
    get_analytics_id,
    get_client_id,
    get_server_url,
    is_client_analytics_debug_enabled,
    load_config,
    set_server_url,
)


def test_round_trip(tmp_path: Path) -> None:
    """Write the server URL and read it back normalized."""
    set_server_url("https://kitaru.example.com/")

    assert (tmp_path / "config" / "kitaru" / "config.json").exists()
    assert get_server_url() == "https://kitaru.example.com"


def test_missing_file_reads_as_empty() -> None:
    """Read an empty configuration when the file does not exist."""
    assert load_config() == ClientConfig()


def test_malformed_file_is_ignored(tmp_path: Path) -> None:
    """Read an empty configuration when the file cannot be parsed."""
    path = tmp_path / "config" / "kitaru" / "config.json"
    path.parent.mkdir(parents=True)
    path.write_text("not-json", encoding="utf-8")

    assert load_config() == ClientConfig()


def test_environment_overrides_the_config_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read and write inside the directory the environment names."""
    override = tmp_path / "elsewhere"
    monkeypatch.setenv(ENV_CONFIG_DIR, str(override))

    set_server_url("https://kitaru.example.com")

    assert (override / "config.json").exists()
    assert get_server_url() == "https://kitaru.example.com"


def test_clearing_the_server_url(tmp_path: Path) -> None:
    """Drop the server URL from the file when cleared."""
    set_server_url("https://kitaru.example.com")
    set_server_url(None)

    path = tmp_path / "config" / "kitaru" / "config.json"
    assert get_server_url() is None
    assert json.loads(path.read_text(encoding="utf-8")) == {
        "cli": {"machine_mode": False}
    }


def test_explicit_url_beats_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use the server URL passed to the constructor over the environment."""
    monkeypatch.setenv("KITARU_API_URL", "http://environment")

    client = KitaruAPIClient(base_url="http://explicit")

    assert client._http.base_url == httpx.URL("http://explicit")


def test_environment_url_beats_the_stored_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use the server URL the environment names over the stored one."""
    monkeypatch.setenv("KITARU_API_URL", "http://environment")
    set_server_url("http://stored")

    client = KitaruAPIClient()

    assert client._http.base_url == httpx.URL("http://environment")


def test_uses_the_stored_server_url() -> None:
    """Use the stored server URL when the environment names none."""
    set_server_url("http://stored")

    client = KitaruAPIClient()

    assert client._http.base_url == httpx.URL("http://stored")


def test_fails_without_a_server_url() -> None:
    """Raise when neither the environment nor the file names a server."""
    with pytest.raises(RuntimeError):
        KitaruAPIClient()


def test_prefers_the_environment_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authenticate with the credential the environment names."""
    monkeypatch.setenv("KITARU_API_KEY", "kitaru-key")
    set_server_url("http://stored")

    client = KitaruAPIClient()

    assert isinstance(client._auth, StaticTokenAuth)


def test_falls_back_to_stored_credentials() -> None:
    """Authenticate through the credential store without an environment credential."""
    set_server_url("http://stored")

    client = KitaruAPIClient()

    assert isinstance(client._auth, RenewingTokenAuth)


def test_kitaru_client_defaults_to_the_resolved_server() -> None:
    """Build the default API client from the stored configuration."""
    set_server_url("http://stored")

    client = KitaruClient()

    assert client._api_client._http.base_url == httpx.URL("http://stored")


def test_generated_client_id_is_reused_across_calls(tmp_path: Path) -> None:
    """Write a generated id once and read it back on the next call."""
    first = get_client_id()

    assert (tmp_path / "config" / "kitaru" / "config.json").exists()
    assert get_client_id() == first


def test_environment_overrides_the_stored_client_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prefer the id the environment names over the stored one."""
    stored = get_client_id()
    override = uuid.uuid4()
    monkeypatch.setenv(ENV_CLIENT_ID, str(override))

    assert get_client_id() == override
    assert override != stored


def test_malformed_stored_client_id_is_replaced(tmp_path: Path) -> None:
    """Generate a fresh id when the stored one cannot be parsed."""
    path = tmp_path / "config" / "kitaru" / "config.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"client_id": "not-a-uuid"}), encoding="utf-8")

    client_id = get_client_id()

    assert get_client_id() == client_id


def test_malformed_environment_client_id_falls_back_to_the_stored_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ignore an unparsable environment id rather than failing the login."""
    stored = get_client_id()
    monkeypatch.setenv(ENV_CLIENT_ID, "not-a-uuid")

    assert get_client_id() == stored


def test_client_id_shares_the_file_with_the_server_url() -> None:
    """Keep the stored server URL when generating an id."""
    set_server_url("http://stored")
    client_id = get_client_id()

    assert get_server_url() == "http://stored"
    assert get_client_id() == client_id


def test_generated_analytics_id_is_reused_across_calls(tmp_path: Path) -> None:
    """Write a generated id once and read it back on the next call."""
    first = get_analytics_id()

    assert (tmp_path / "config" / "kitaru" / "config.json").exists()
    assert get_analytics_id() == first


def test_analytics_id_is_disabled_through_kitaru_disable_client_analytics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report no analytics id and skip the write when disabled through Kitaru."""
    monkeypatch.setenv(ENV_DISABLE_CLIENT_ANALYTICS, "1")

    assert get_analytics_id() is None
    assert not (tmp_path / "config" / "kitaru" / "config.json").exists()


def test_analytics_id_is_disabled_through_do_not_track(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report no analytics id and skip the write when DO_NOT_TRACK is set."""
    monkeypatch.setenv(ENV_DO_NOT_TRACK, "1")

    assert get_analytics_id() is None
    assert not (tmp_path / "config" / "kitaru" / "config.json").exists()


def test_analytics_id_is_omitted_when_the_write_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Report no analytics id when the generated id cannot be written."""

    def fail_save(config: ClientConfig) -> None:
        raise OSError

    monkeypatch.setattr("kitaru.client.config.save_config", fail_save)

    assert get_analytics_id() is None


def test_client_analytics_debug_defaults_false_and_reads_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read KITARU_CLIENT_ANALYTICS_DEBUG as a boolean flag."""
    assert is_client_analytics_debug_enabled() is False

    monkeypatch.setenv(ENV_CLIENT_ANALYTICS_DEBUG, "true")

    assert is_client_analytics_debug_enabled() is True
