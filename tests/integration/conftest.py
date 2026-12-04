"""Integration fixtures: the compose services on 127.0.0.1, the `demo` database and `demo.*` topics.

The tests fail, never skip, when Kafka or ClickHouse is missing (`make up && make topics` first).
"""

from __future__ import annotations

import itertools
import os
import time
from collections.abc import Callable

import clickhouse_connect
import pytest
from confluent_kafka import Producer

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")  # from .env via `make`
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
DB = "demo"
TOPIC_TRANSFERS = "demo.usdc.transfers"
TOPIC_BLOCKS = "demo.blocks"
FLUSH_MS = 1000  # kafka_flush_interval_ms in clickhouse/init/*.sql

_blocks = itertools.count(int(time.time()) * 1000)


@pytest.fixture(scope="session")
def ch():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST, port=8123, database=DB, password=CLICKHOUSE_PASSWORD
    )


@pytest.fixture
def block_base() -> int:
    """A fresh block range per test, so rows from earlier runs never match."""
    return next(_blocks) * 100


@pytest.fixture(scope="session")
def send() -> Callable[[str, list[dict]], None]:
    import json

    producer = Producer(
        {"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all", "compression.type": "lz4"}
    )

    def _send(topic: str, msgs: list[dict]) -> None:
        failed = []
        for m in msgs:
            producer.produce(
                topic,
                json.dumps(m).encode(),
                key=f"{m['block_number']}:{m.get('log_index', 0)}".encode(),
                on_delivery=lambda err, _msg: failed.append(err) if err else None,
            )
        assert producer.flush(10) == 0 and not failed, failed

    return _send


@pytest.fixture(scope="session", autouse=True)
def pipeline_ready(ch, send) -> None:
    """Both demo Kafka consumers deliver a sentinel before any test runs.

    After ClickHouse restarts, the broker keeps the old group members until their session
    times out (librdkafka default 45 s), so the new consumers get no partition for ~45 s.
    Messages wait in Kafka meanwhile; only the per-test timeouts would be too short.
    """
    from usdc_stream.messages import block_message, transfer_message
    from usdc_stream.model import TransferRow

    sentinel = next(_blocks) * 100
    row = TransferRow(block_number=sentinel, block_hash="0xready", block_time=0, log_index=0,
                      tx_hash="0x", from_addr="0x", to_addr="0x", value=0, kind="transfer")
    send(TOPIC_TRANSFERS, [transfer_message(row, "safe", 0)])
    send(TOPIC_BLOCKS, [block_message(sentinel + 1, "0xready", "safe", 0)])
    seen = "SELECT count() FROM events WHERE block_number IN ({a:UInt64}, {b:UInt64})"
    took = wait_until(lambda: scalar(ch, seen, a=sentinel, b=sentinel + 1) == 2, 90)
    print(f"pipeline ready after {took:.1f} s")


def wait_until(check: Callable[[], bool], timeout_s: float) -> float:
    """Seconds until `check()` was true; fails the test after `timeout_s`."""
    start = time.monotonic()
    while time.monotonic() - start < timeout_s:
        if check():
            return time.monotonic() - start
        time.sleep(0.2)
    pytest.fail(f"condition not met within {timeout_s} s")


def scalar(ch, sql: str, **params):
    return ch.query(sql, parameters=params).result_rows[0][0]
