"""Decoding USDC Transfer logs (pure, no network)."""

import json
import pathlib

import pytest

from usdc_stream.decode import TRANSFER_TOPIC, decode_transfer, raw_logs
from usdc_stream.model import RawLog

FIXTURE = pathlib.Path(__file__).parent.parent / "fixtures" / "hypersync_usdc.json"
ZERO_TOPIC = "0x" + "0" * 64
ZERO_ADDR = "0x" + "0" * 40
A = "0x" + "ab" * 20
B = "0x" + "cd" * 20


def topic(addr: str) -> str:
    return "0x" + "0" * 24 + addr[2:]


def raw(topics: list[str], value: int = 1) -> RawLog:
    return RawLog(
        block_number=10,
        block_hash="0x" + "11" * 32,
        block_time=1_700_000_000,
        log_index=3,
        tx_hash="0x" + "22" * 32,
        topics=topics,
        data="0x" + f"{value:064x}",
    )


def test_decode_mint():
    row = decode_transfer(raw([TRANSFER_TOPIC, ZERO_TOPIC, topic(A)], 500))
    assert (row.kind, row.from_addr, row.to_addr, row.value) == ("mint", ZERO_ADDR, A, 500)


def test_decode_burn():
    row = decode_transfer(raw([TRANSFER_TOPIC, topic(B), ZERO_TOPIC], 7))
    assert (row.kind, row.from_addr, row.to_addr, row.value) == ("burn", B, ZERO_ADDR, 7)


def test_decode_plain_transfer_lowercases():
    upper = TRANSFER_TOPIC.upper().replace("0X", "0x")
    row = decode_transfer(raw([upper, topic(A).upper(), topic(B)]))
    assert (row.kind, row.from_addr, row.to_addr) == ("transfer", A, B)


def test_rejects_other_events():
    with pytest.raises(ValueError):
        decode_transfer(raw(["0x" + "99" * 32, topic(A), topic(B)]))
    with pytest.raises(ValueError):
        decode_transfer(raw([TRANSFER_TOPIC, topic(A)]))


def test_decode_fixture():
    logs = raw_logs(json.loads(FIXTURE.read_text()))
    rows = [decode_transfer(log) for log in logs]
    assert len(rows) == 256
    assert sum(r.kind == "burn" for r in rows) == 1
    assert all(r.block_time > 1_700_000_000 and r.value >= 0 for r in rows)
    assert all(65555621 <= r.block_number <= 65555640 for r in rows)
    assert len({(r.block_number, r.log_index) for r in rows}) == 256


def test_raw_logs_needs_block_time():
    page = {"data": [{"logs": [{"block_number": 5, "block_hash": "0x1", "log_index": 0,
                                "transaction_hash": "0x2", "data": "0x" + "0" * 64,
                                "topic0": TRANSFER_TOPIC, "topic1": topic(A),
                                "topic2": topic(B)}], "blocks": []}]}
    with pytest.raises(ValueError, match="block 5"):
        raw_logs(page)
