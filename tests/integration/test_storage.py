"""Kafka → ClickHouse storage, end to end, on the `demo` database only (Task 3a)."""

from __future__ import annotations

import pytest

from usdc_stream.messages import block_message, transfer_message
from usdc_stream.model import TransferRow

from .conftest import FLUSH_MS, TOPIC_BLOCKS, TOPIC_TRANSFERS, scalar, wait_until

pytestmark = pytest.mark.integration

DEFAULT_TABLES = ("transfers", "blocks", "events", "watermark", "coverage")


@pytest.fixture(scope="module", autouse=True)
def default_counts(ch):
    """Row counts in `default` before this module runs; checked by test_default_untouched."""
    return {t: scalar(ch, f"SELECT count() FROM default.{t}") for t in DEFAULT_TABLES}


def row(block: int, idx: int = 0, value: int = 1, block_hash: str = "0xaa") -> TransferRow:
    return TransferRow(
        block_number=block,
        block_hash=block_hash,
        block_time=1_733_300_000,
        log_index=idx,
        tx_hash="0x" + "22" * 32,
        from_addr="0x" + "ab" * 20,
        to_addr="0x" + "cd" * 20,
        value=value,
        kind="transfer",
    )


def events_in(ch, lo: int, hi: int) -> int:
    return scalar(
        ch, "SELECT count() FROM events WHERE block_number BETWEEN {lo:UInt64} AND {hi:UInt64}",
        lo=lo, hi=hi,
    )


def test_replacing_semantics(ch, send, block_base):
    b = block_base
    final_count = "SELECT count() FROM transfers FINAL WHERE block_number = {b:UInt64}"
    send(TOPIC_TRANSFERS, [transfer_message(row(b), "safe", 1)])
    send(TOPIC_TRANSFERS, [transfer_message(row(b), "deleted", 2)])
    wait_until(lambda: events_in(ch, b, b) == 2, FLUSH_MS / 1000 + 10)
    assert scalar(ch, final_count, b=b) == 0

    send(TOPIC_TRANSFERS, [transfer_message(row(b, block_hash="0xbb"), "finalized", 3)])
    wait_until(lambda: events_in(ch, b, b) == 3, FLUSH_MS / 1000 + 10)
    got = ch.query(
        "SELECT version, block_hash FROM transfers FINAL WHERE block_number = {b:UInt64}",
        parameters={"b": b},
    ).result_rows
    assert got == [(3, "0xbb")]


def test_uint256_through_kafka(ch, send, block_base):
    b, big = block_base, 2**255 + 1
    send(TOPIC_TRANSFERS, [transfer_message(row(b, value=big), "safe", 1)])
    wait_until(lambda: events_in(ch, b, b) == 1, FLUSH_MS / 1000 + 10)
    sql = "SELECT toString(value) FROM transfers FINAL WHERE block_number = {b:UInt64}"
    assert scalar(ch, sql, b=b) == str(big)


def test_duplicate_batch_idempotent(ch, send, block_base):
    b = block_base
    batch = [transfer_message(row(b + i, idx=i), "safe", 1) for i in range(10)]
    send(TOPIC_TRANSFERS, batch)
    send(TOPIC_TRANSFERS, batch)
    wait_until(lambda: events_in(ch, b, b + 9) == 20, FLUSH_MS / 1000 + 10)
    sql = ("SELECT count() FROM transfers FINAL "
           "WHERE block_number BETWEEN {lo:UInt64} AND {hi:UInt64}")
    assert scalar(ch, sql, lo=b, hi=b + 9) == 10


def test_blocks_versions(ch, send, block_base):
    b = block_base
    send(TOPIC_BLOCKS, [block_message(b, "0xaa", "safe", 1),
                        block_message(b, "0xaa", "orphaned", 2)])
    wait_until(lambda: events_in(ch, b, b) == 2, FLUSH_MS / 1000 + 10)
    got = ch.query(
        "SELECT status, version FROM blocks FINAL WHERE block_number = {b:UInt64}",
        parameters={"b": b},
    ).result_rows
    assert got == [("orphaned", 2)]


def test_kafka_path_latency(ch, send, block_base):
    b = block_base
    send(TOPIC_TRANSFERS, [transfer_message(row(b), "safe", 1)])
    count = "SELECT count() FROM transfers WHERE block_number = {b:UInt64}"
    took = wait_until(lambda: scalar(ch, count, b=b) == 1, FLUSH_MS / 1000 + 5)
    print(f"kafka -> clickhouse: {took:.2f} s")


def test_new_consumer_group_reads_from_start(ch, send, block_base):
    """A message sent before a consumer group exists is still read: no loss at first start
    or after `make rebuild` (librdkafka's default would start at the latest offset)."""
    b = block_base
    send(TOPIC_TRANSFERS, [transfer_message(row(b), "safe", 1)])
    probe = f"probe_{b}"
    ch.command(f"CREATE TABLE {probe}_sink (block_number UInt64) "
               "ENGINE = MergeTree ORDER BY tuple()")
    ch.command(
        f"CREATE TABLE {probe}_kafka (block_number UInt64) ENGINE = Kafka SETTINGS "
        f"kafka_broker_list = 'kafka:29092', kafka_topic_list = '{TOPIC_TRANSFERS}', "
        f"kafka_group_name = 'test-{probe}', kafka_format = 'JSONEachRow', "
        f"input_format_skip_unknown_fields = 1, kafka_flush_interval_ms = 1000"
    )
    ch.command(f"CREATE MATERIALIZED VIEW {probe}_mv TO {probe}_sink "
               f"AS SELECT * FROM {probe}_kafka")
    try:
        seen = f"SELECT count() FROM {probe}_sink WHERE block_number = {{b:UInt64}}"
        wait_until(lambda: scalar(ch, seen, b=b) >= 1, FLUSH_MS / 1000 + 20)
    finally:
        for name, kind in ((f"{probe}_mv", "VIEW"), (f"{probe}_kafka", "TABLE"),
                           (f"{probe}_sink", "TABLE")):
            ch.command(f"DROP {kind} IF EXISTS {name}")


def test_default_untouched(ch, default_counts):
    """Runs last in this module: the suite wrote only to `demo`."""
    after = {t: scalar(ch, f"SELECT count() FROM default.{t}") for t in DEFAULT_TABLES}
    assert after == default_counts
