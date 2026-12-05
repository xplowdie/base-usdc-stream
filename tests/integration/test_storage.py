"""Kafka → ClickHouse storage, end to end, on the `demo` database only."""

from __future__ import annotations

import pytest

from usdc_stream.messages import block_message, transfer_message
from usdc_stream.model import StoredKey, TransferRow
from usdc_stream.producer import ProduceError, Producer

from .conftest import (
    FLUSH_MS,
    TOPIC_BLOCKS,
    TOPIC_TRANSFERS,
    default_counts,
    scalar,
    wait_until,
)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def default_before(ch):
    """Row counts in `default` before this module runs; checked by test_default_untouched."""
    return default_counts(ch)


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


def test_resent_finalized_row_replaces_the_earlier_one(ch, send, block_base):
    # the repair path for a wrong finalized row: same key, same version 3, sent again later;
    # with equal versions FINAL keeps the row inserted last
    b = block_base
    send(TOPIC_TRANSFERS, [transfer_message(row(b, value=1), "finalized", 3)])
    wait_until(lambda: events_in(ch, b, b) == 1, FLUSH_MS / 1000 + 10)
    send(TOPIC_TRANSFERS, [transfer_message(row(b, value=7, block_hash="0xbb"), "finalized", 3)])
    wait_until(lambda: events_in(ch, b, b) == 2, FLUSH_MS / 1000 + 10)
    got = ch.query(
        "SELECT toString(value), block_hash FROM transfers FINAL WHERE block_number = {b:UInt64}",
        parameters={"b": b},
    ).result_rows
    assert got == [("7", "0xbb")]
    ch.command("OPTIMIZE TABLE transfers FINAL")  # the same after a merge, not only at read time
    assert ch.query(
        "SELECT toString(value) FROM transfers WHERE block_number = {b:UInt64}",
        parameters={"b": b},
    ).result_rows == [("7",)]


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


def test_stored_keys_half_open_and_without_deleted(ch, send, store, block_base):
    b = block_base
    send(TOPIC_TRANSFERS, [transfer_message(row(b, idx=1), "safe", 1),
                           transfer_message(row(b, idx=0), "safe", 1),
                           transfer_message(row(b + 1), "safe", 1),
                           transfer_message(row(b + 2), "safe", 1),
                           transfer_message(row(b + 2), "deleted", 2),
                           transfer_message(row(b + 3), "safe", 1)])
    wait_until(lambda: events_in(ch, b, b + 3) == 6, FLUSH_MS / 1000 + 10)
    assert store.stored_keys(b, b + 3) == [
        StoredKey(b, 0, "0xaa"), StoredKey(b, 1, "0xaa"), StoredKey(b + 1, 0, "0xaa"),
    ]


def test_finalize_gate_and_safe_rows_below(ch, send, store, block_base):
    """block_base is the highest block in `demo` so far, so nothing safe lies above b + 1."""
    b = block_base
    before = store.safe_rows_below(b + 2)
    send(TOPIC_TRANSFERS, [transfer_message(row(b), "safe", 1),
                           transfer_message(row(b + 1), "safe", 1)])
    wait_until(lambda: events_in(ch, b, b + 1) == 2, FLUSH_MS / 1000 + 10)
    assert store.safe_transfer_seen_above(b) is True
    assert store.safe_transfer_seen_above(b + 1) is False
    assert store.safe_rows_below(b + 2) - before == 2

    send(TOPIC_TRANSFERS, [transfer_message(row(b), "finalized", 3)])
    wait_until(lambda: events_in(ch, b, b) == 2, FLUSH_MS / 1000 + 10)
    assert store.safe_rows_below(b + 2) - before == 1


def test_watermark_and_coverage_roundtrip(store, block_base):
    b = block_base
    name = f"test_{b}"
    assert store.get_watermark(name) is None
    store.set_watermark(name, 5)
    store.set_watermark(name, 7)
    assert store.get_watermark(name) == 7
    store.set_watermarks({name: 9, f"{name}_from": 3})  # one INSERT, both rows
    assert (store.get_watermark(name), store.get_watermark(f"{name}_from")) == (9, 3)
    # the rebuild guard: the server's clock, and None for a name never written
    assert 0 <= store.seconds_since_watermark((name, "safe_never_written")) < 60
    assert store.seconds_since_watermark(("never_written_anywhere",)) is None

    store.add_coverage(b, b + 10, "backfill")
    store.add_coverage(b + 10, b + 20, "live")
    store.add_coverage(b + 30, b + 40, "backfill")
    assert store.covered(b, b + 20)
    assert store.covered(b + 5, b + 15)
    assert store.covered(b + 30, b + 40)
    assert store.covered(b + 3, b + 3)  # empty interval
    assert not store.covered(b, b + 21)
    assert not store.covered(b + 15, b + 35)
    assert not store.covered(b - 1, b + 5)


def test_covered_joins_backfill_and_flow(store, block_base):
    # backfill [b, b+100), flow from live_start to wm_finalized; the demo database has no flow
    b = block_base
    store.add_coverage(b, b + 100, "backfill")
    store.set_watermark("finalized", b + 249)
    store.set_watermark("live_start", b + 101)
    assert not store.covered(b, b + 250)  # block b+100 is in neither
    assert store.covered_start(b + 250) == b + 101
    store.set_watermark("live_start", b + 100)
    assert store.covered(b, b + 250)
    assert not store.covered(b, b + 251)  # b+250 is not finalized yet
    assert store.covered_start(b + 250) == b  # the span a report reconciles


def test_fetch_stats_roundtrip(ch, store, block_base):
    b = block_base
    store.add_fetch_stats("safe", b, b + 465, 445_488, 8108)
    rows = ch.query(
        "SELECT kind, from_block, to_block_excl, wire_bytes, logs, ts > now64(3) - 60 "
        "FROM fetch_stats WHERE from_block = {b:UInt64}", parameters={"b": b},
    ).result_rows
    assert rows == [("safe", b, b + 465, 445_488, 8108, True)]


def test_producer_raises_without_ack():
    producer = Producer("127.0.0.1:1", timeout_s=2)
    with pytest.raises(ProduceError):
        producer.send_batch(TOPIC_TRANSFERS, [{"block_number": 1}],
                            key_fn=lambda m: str(m["block_number"]))


def test_default_untouched(ch, default_before):
    """Runs last in this module: the suite wrote only to `demo`."""
    assert default_counts(ch) == default_before
