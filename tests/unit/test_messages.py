"""Kafka messages: the version is the finality step; the highest one wins."""

from usdc_stream.decode import TRANSFER_TOPIC, decode_transfer
from usdc_stream.messages import (
    BLOCK_VERSION,
    TRANSFER_VERSION,
    block_message,
    deletion_message,
    transfer_message,
)
from usdc_stream.model import RawLog, StoredKey

A = "0x" + "ab" * 20
B = "0x" + "cd" * 20


def row(value: int = 1):
    return decode_transfer(
        RawLog(
            block_number=10,
            block_hash="0x" + "11" * 32,
            block_time=1_700_000_000,
            log_index=3,
            tx_hash="0x" + "22" * 32,
            topics=[TRANSFER_TOPIC, "0x" + "0" * 24 + A[2:], "0x" + "0" * 24 + B[2:]],
            data="0x" + f"{value:064x}",
        )
    )


def test_value_uint256_exact():
    msg = transfer_message(row(2**255 + 1), "safe", 0)
    assert msg["value"] == str(2**255 + 1)
    assert isinstance(msg["value"], str)


def test_transfer_versions():
    msgs = {s: transfer_message(row(), s, 0) for s in ("safe", "deleted", "finalized")}
    got = {s: (m["version"], m["is_deleted"]) for s, m in msgs.items()}
    assert got == {"safe": (1, 0), "deleted": (2, 1), "finalized": (3, 0)}
    assert TRANSFER_VERSION == {"safe": 1, "deleted": 2, "finalized": 3}


def test_block_versions():
    got = {s: block_message(10, "0xh", s, 0)["version"] for s in ("safe", "orphaned", "finalized")}
    assert got == {"safe": 1, "orphaned": 2, "finalized": 3}
    assert BLOCK_VERSION == {"safe": 1, "orphaned": 2, "finalized": 3}
    assert block_message(10, "0xh", "orphaned", 0)["status"] == "orphaned"


def test_message_fields():
    t = transfer_message(row(5), "finalized", 1_733_300_000_123)
    assert set(t) == {
        "block_number", "log_index", "block_hash", "block_time", "tx_hash", "from_addr",
        "to_addr", "value", "kind", "state", "version", "is_deleted", "observed_at",
    }
    assert (t["state"], t["kind"], t["observed_at"]) == ("finalized", "transfer", 1_733_300_000_123)
    b = block_message(10, "0xh", "safe", 1)
    assert set(b) == {"block_number", "block_hash", "status", "version", "observed_at"}


def test_deletion_message_is_a_tombstone():
    d = deletion_message(StoredKey(10, 3, "0x" + "11" * 32), 7)
    assert set(d) == set(transfer_message(row(), "safe", 0))
    assert (d["block_number"], d["log_index"], d["block_hash"]) == (10, 3, "0x" + "11" * 32)
    assert (d["state"], d["version"], d["is_deleted"], d["observed_at"]) == ("deleted", 2, 1, 7)
    # the payload is not known from the key; FINAL drops the row, so only valid types matter
    assert (d["block_time"], d["tx_hash"], d["value"]) == (0, "", "0")
