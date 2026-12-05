"""make rebuild on demo: transfers and blocks refilled from Kafka alone, nothing else touched."""

from __future__ import annotations

import pytest

from usdc_stream.messages import block_message, transfer_message
from usdc_stream.model import TransferRow
from usdc_stream.rebuild import rebuild

from .conftest import SETTINGS, TOPIC_BLOCKS, TOPIC_TRANSFERS, scalar, wait_until

pytestmark = pytest.mark.integration


def counts(ch) -> dict[str, int]:
    return {
        "transfers": scalar(ch, "SELECT count() FROM transfers FINAL"),
        "value": scalar(ch, "SELECT toString(sum(value)) FROM transfers FINAL"),
        "blocks": scalar(ch, "SELECT count() FROM blocks FINAL"),
        "events": scalar(ch, "SELECT count() FROM events"),
        "watermark": scalar(ch, "SELECT count() FROM watermark"),
    }


def test_rebuild_same_counts(ch, send, store, block_base):
    # idle_s=0: the demo watermarks are test data, not a running flow
    # first rebuild: the tables become exactly what the topics hold (the reorg demo truncates
    # demo tables, the topics keep everything); its groups expire by themselves
    rebuild(store, SETTINGS.kafka_bootstrap, "demo", "demo", group_wait_s=0, idle_s=0)

    b = block_base

    def row(i: int, block_hash: str, value: int | None = None) -> TransferRow:
        return TransferRow(b, block_hash, 1_733_000_000, i, f"0x{b:x}{i}", "0x1", "0x2",
                           2**200 + i if value is None else value, "transfer")

    def events_at_b() -> int:
        return scalar(ch, "SELECT count() FROM events WHERE block_number = {b:UInt64}", b=b)

    def value_of(i: int) -> str:
        return scalar(ch, "SELECT toString(value) FROM transfers FINAL "
                          "WHERE block_number = {b:UInt64} AND log_index = {i:UInt32}", b=b, i=i)

    send(TOPIC_TRANSFERS, [transfer_message(row(0, "0xa"), "safe", 1),
                           transfer_message(row(1, "0xa"), "safe", 1),
                           transfer_message(row(0, "0xb"), "finalized", 2)])
    send(TOPIC_BLOCKS, [block_message(b, "0xa", "safe", 1),
                        block_message(b, "0xb", "finalized", 2)])
    wait_until(lambda: events_at_b() == 5, 30)
    # a wrong v3, then its repair in a later batch: the same key sent again as v3
    send(TOPIC_TRANSFERS, [transfer_message(row(2, "0xb", value=1), "finalized", 3)])
    wait_until(lambda: events_at_b() == 6, 30)
    send(TOPIC_TRANSFERS, [transfer_message(row(2, "0xb"), "finalized", 4)])
    wait_until(lambda: events_at_b() == 7, 30)
    assert value_of(2) == str(2**200 + 2)
    store.set_watermark(f"test_{b}", b)
    before = counts(ch)

    report = rebuild(store, SETTINGS.kafka_bootstrap, "demo", "demo", idle_s=0)

    assert counts(ch) == before
    assert value_of(2) == str(2**200 + 2)  # the replay keeps the repair: it comes later in Kafka
    assert (report.transfers, report.blocks) == (before["transfers"], before["blocks"])
    assert scalar(ch, "SELECT count() FROM system.tables WHERE database = 'demo' "
                      "AND name LIKE 'rebuild_%'") == 0
    assert report.groups_left == []  # the second pair's consumer groups are deleted
