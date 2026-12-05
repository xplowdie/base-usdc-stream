"""Settings come from the environment and .env; secrets never show in repr."""

import pytest
from pydantic import ValidationError

from usdc_stream.config import Settings, get_settings

NAMES = ("KAFKA_BOOTSTRAP", "CLICKHOUSE_URL", "CLICKHOUSE_PASSWORD")


def test_defaults_without_env(monkeypatch):
    for name in NAMES:
        monkeypatch.delenv(name, raising=False)
    s = Settings(_env_file=None)
    assert (s.kafka_bootstrap, s.clickhouse_url) == ("127.0.0.1:9092", "http://127.0.0.1:8123")
    assert s.clickhouse_password.get_secret_value() == ""


def test_env_overrides_and_password_hidden(monkeypatch):
    monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "s3cret-value")
    s = Settings(_env_file=None)
    assert s.clickhouse_url == "http://ch:8123"
    assert s.clickhouse_password.get_secret_value() == "s3cret-value"
    assert "s3cret-value" not in repr(s)


def test_unknown_env_file_keys_are_ignored(tmp_path):
    env = tmp_path / ".env"
    env.write_text("KAFKA_BOOTSTRAP=k:1\nHYPERSYNC_URL=https://x\nQUIET_WINDOW=\n")
    assert Settings(_env_file=env).kafka_bootstrap == "k:1"


def test_get_settings_is_cached():
    get_settings.cache_clear()
    assert get_settings() is get_settings()


def test_run_settings(monkeypatch):
    for name in ("HYPERSYNC_TOKEN", "HYPERSYNC_URL", "RPC_URL", "MAX_MBPS", "QUIET_WINDOW",
                 "POLL_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    s = Settings(_env_file=None)
    assert (s.hypersync_url, s.rpc_url) == ("https://8453.hypersync.xyz/query",
                                            "https://mainnet.base.org")
    assert (s.max_mbps, s.quiet_window, s.poll_seconds) == (0.0, "", 10.0)
    assert s.hypersync_token.get_secret_value() == ""

    monkeypatch.setenv("HYPERSYNC_TOKEN", "hs-secret-token")
    monkeypatch.setenv("MAX_MBPS", "2.5")
    s = Settings(_env_file=None)
    assert (s.max_mbps, s.hypersync_token.get_secret_value()) == (2.5, "hs-secret-token")
    assert "hs-secret-token" not in repr(s)


def test_a_bad_quiet_window_fails_at_start(monkeypatch):
    # not at the first tick: under `restart: unless-stopped` that would be a restart loop
    monkeypatch.setenv("QUIET_WINDOW", "18:45-20:30 Mars/Olympus_Mons")
    with pytest.raises(ValidationError, match="time zone"):
        Settings(_env_file=None)
    monkeypatch.setenv("QUIET_WINDOW", "18:45-20:30 Asia/Tokyo")
    assert Settings(_env_file=None).quiet_window == "18:45-20:30 Asia/Tokyo"
