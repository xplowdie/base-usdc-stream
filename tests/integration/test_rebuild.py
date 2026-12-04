"""make rebuild on demo: transfers and blocks refilled from Kafka alone, nothing else touched."""

from __future__ import annotations

from usdc_stream.messages import block_message, transfer_message
from usdc_stream.model import TransferRow
from usdc_stream.rebuild import rebuild

from .conftest import SETTINGS, TOPIC_BLOCKS, TOPIC_TRANSFERS, scalar, wait_until


def counts(ch) -> dict[str, int]:
    return {
        "transfers": scalar(ch, "SELECT count() FROM transfers FINAL"),
        "value": scalar(ch, "SELECT toString(sum(value)) FROM transfers FINAL"),
        "blocks": scalar(ch, "SELECT count() FROM blocks FINAL"),
        "events": scalar(ch, "SELECT count() FROM events"),
        "watermark": scalar(ch, "SELECT count() FROM watermark"),
    }


def test_rebuild_same_counts(ch, send, store, block_base):
    # first rebuild: the tables become exactly what the topics hold (the reorg demo truncates
    # demo tables, the topics keep everything); its groups expire by themselves
    rebuild(store, SETTINGS.kafka_bootstrap, "demo", "demo", group_wait_s=0)

    b = block_base

    def row(i: int, block_hash: str) -> TransferRow:
        return TransferRow(b, block_hash, 1_733_000_000, i, f"0x{b:x}{i}", "0x1", "0x2",
                           2**200 + i, "transfer")

    send(TOPIC_TRANSFERS, [transfer_message(row(0, "0xa"), "safe", 1),
                           transfer_message(row(1, "0xa"), "safe", 1),
                           transfer_message(row(0, "0xb"), "finalized", 2)])
    send(TOPIC_BLOCKS, [block_message(b, "0xa", "safe", 1),
                        block_message(b, "0xb", "finalized", 2)])
    wait_until(lambda: scalar(ch, "SELECT count() FROM events WHERE block_number = {b:UInt64}",
                              b=b) == 5, 30)
    store.set_watermark(f"test_{b}", b)
    before = counts(ch)

    report = rebuild(store, SETTINGS.kafka_bootstrap, "demo", "demo")

    assert counts(ch) == before
    assert (report.transfers, report.blocks) == (before["transfers"], before["blocks"])
    assert scalar(ch, "SELECT count() FROM system.tables WHERE database = 'demo' "
                      "AND name LIKE 'rebuild_%'") == 0
    assert report.groups_left == []  # the second pair's consumer groups are deleted
