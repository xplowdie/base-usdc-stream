"""The supply sums and the report queries on the real ClickHouse (demo database only)."""

import time
from datetime import UTC

import pytest

from tests.integration.conftest import TOPIC_BLOCKS, TOPIC_TRANSFERS, scalar, wait_until
from usdc_stream.messages import block_message, deletion_message, now_ms, transfer_message
from usdc_stream.model import StoredKey, TransferRow
from usdc_stream.report import load_queries

pytestmark = pytest.mark.integration

ZERO = "0x" + "0" * 40
HOLDER = "0x" + "1" * 40
ENDS = {"mint": (ZERO, HOLDER), "burn": (HOLDER, ZERO), "transfer": (HOLDER, HOLDER)}


def row(n: int, kind: str, value: int, block_time: int = 0, log_index: int = 0) -> TransferRow:
    src, dst = ENDS[kind]
    return TransferRow(block_number=n, block_hash=f"0x{n:x}", block_time=block_time,
                       log_index=log_index, tx_hash=f"0x{n:x}{log_index}", from_addr=src,
                       to_addr=dst, value=value, kind=kind)


def tombstone(n: int, log_index: int = 0) -> dict:
    return deletion_message(StoredKey(n, log_index, f"0x{n:x}"), now_ms())


def events_in(ch, a: int, b: int) -> int:
    return scalar(ch, "SELECT count() FROM events "
                      "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64}", a=a, b=b)


def records(ch, sql: str) -> list[dict]:
    r = ch.query(sql)
    return [dict(zip(r.column_names, values, strict=True)) for values in r.result_rows]


def test_mint_burn_counts_final_rows(store, send, ch, block_base):
    b = block_base
    msgs = [
        transfer_message(row(b, "mint", 999), "finalized", 0),          # before the range
        transfer_message(row(b + 1, "mint", 400), "safe", 0),
        transfer_message(row(b + 1, "mint", 400), "finalized", 0),      # same row: counted once
        transfer_message(row(b + 2, "burn", 100), "finalized", 0),      # last block in the range
        transfer_message(row(b + 2, "mint", 77, log_index=1), "safe", 0),
        tombstone(b + 2, log_index=1),                                  # removed by a reorg
        transfer_message(row(b + 3, "mint", 50), "finalized", 0),       # the exclusive end
    ]
    send(TOPIC_TRANSFERS, msgs)
    wait_until(lambda: events_in(ch, b, b + 4) == len(msgs), 30)

    assert store.mint_burn(b + 1, b + 3) == (400, 100)


def test_top_addresses_and_flows(store, send, ch, block_base):
    b = block_base
    a, c = "0x" + "a" * 40, "0x" + "c" * 40
    rows = [
        (b, HOLDER, a, 9_999),         # before the range
        (b + 1, HOLDER, a, 300),
        (b + 2, a, c, 100),
        (b + 3, ZERO, c, 10_000),      # a mint: the zero address is never a holder
        (b + 4, a, a, 999),            # to itself
        (b + 5, HOLDER, a, 50),        # removed by a reorg
        (b + 6, c, HOLDER, 1),         # the exclusive end
    ]
    msgs = [transfer_message(TransferRow(
        block_number=n, block_hash=f"0x{n:x}", block_time=0, log_index=0, tx_hash="0x",
        from_addr=src, to_addr=dst, value=v,
        kind="mint" if src == ZERO else "transfer"), "safe" if n == b + 5 else "finalized", 0)
        for n, src, dst, v in rows]
    msgs.append(tombstone(b + 5))
    send(TOPIC_TRANSFERS, msgs)
    wait_until(lambda: events_in(ch, b, b + 7) == len(msgs), 30)

    # volume in [b+1, b+6): c 10,100; a 300 + 100 + 999 (counted once); HOLDER 300
    assert store.top_addresses(b + 1, b + 6, 3) == [c, a, HOLDER]
    assert store.flows([a, c, HOLDER], b + 1, b + 6) == {
        a: (300 + 999, 100 + 999), c: (10_100, 0), HOLDER: (0, 300)}
    assert store.flows([a.upper().replace("0X", "0x")], b + 1, b + 6) == {a: (1_299, 1_099)}


def test_report_queries_on_seeded_demo(store, send, ch, block_base):
    store.reset_demo()
    b, t = block_base, int(time.time())
    store.set_watermark("live_start", b)
    transfers = [
        transfer_message(row(b, "mint", 1_000, t - 25 * 3600), "finalized", now_ms()),  # > 24 h
        transfer_message(row(b + 1, "mint", 200, t - 3600), "safe", now_ms()),
        transfer_message(row(b + 1, "mint", 200, t - 3600), "finalized", now_ms()),
        transfer_message(row(b + 2, "burn", 500, t - 60), "finalized", now_ms()),
        transfer_message(row(b + 3, "transfer", 10**12, t - 10), "finalized", now_ms()),
        transfer_message(row(b + 4, "mint", 77, t - 5), "safe", now_ms()),
        tombstone(b + 4),
    ]
    send(TOPIC_TRANSFERS, transfers)
    send(TOPIC_BLOCKS, [block_message(b + 4, f"0x{b + 4:x}", "orphaned", now_ms())])
    wait_until(lambda: events_in(ch, b, b + 5) == len(transfers) + 1, 30)
    q = load_queries()

    # the 24 h end at the newest block held (t - 10); the deleted row at t - 5 does not count
    [net] = records(ch, q["net_issuance_24h"])
    assert (net["mints"], net["burns"], net["minted_raw"], net["burned_raw"], net["net_raw"]) == (
        1, 1, 200, 500, -300)
    # the window may start before the data does: say where the data starts
    assert int(net["data_from"].replace(tzinfo=UTC).timestamp()) == t - 3600

    top = records(ch, q["top_transfers"])
    assert [r["block_number"] for r in top] == [b + 3, b + 2, b + 1]

    latency = {r["state"]: r for r in records(ch, q["latency"])}
    assert {s: r["rows"] for s, r in latency.items()} == {"safe": 1, "finalized": 4}
    assert latency["safe"]["p50_s"] >= 3600

    [corrections] = records(ch, q["corrections"])
    assert (corrections["deleted_transfers"], corrections["orphaned_blocks"]) == (1, 1)

    lag = records(ch, q["consumer_lag"])
    assert {"kafka_transfers", "kafka_blocks"} <= {r["table"] for r in lag}
