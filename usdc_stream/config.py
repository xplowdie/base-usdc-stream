"""Settings from the environment and .env (never committed); one cached instance per process.

Secrets are SecretStr, so they never appear in repr, logs or tracebacks. Unknown keys in .env
are ignored: the same file also feeds docker compose and later tasks' settings.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap: str = "127.0.0.1:9092"
    clickhouse_url: str = "http://127.0.0.1:8123"
    clickhouse_password: SecretStr = SecretStr("")

    # `run` and `backfill` only
    hypersync_url: str = "https://8453.hypersync.xyz/query"
    hypersync_token: SecretStr = SecretStr("")
    rpc_url: str = "https://mainnet.base.org"
    max_mbps: float = 0.0  # average HyperSync download cap in Mbit/s; 0 = none
    quiet_window: str = ""  # e.g. 18:45-20:30, Etc/GMT-2; empty = off
    poll_seconds: float = 10.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
