"""Kafka message bodies (JSON) for transfers and blocks.

The version is the finality step, so the highest version wins in ClickHouse's
ReplacingMergeTree whatever order the messages arrive in:

    transfers: safe 1, deleted 2 (is_deleted = 1), finalized 3
    blocks:    safe 1, orphaned 2, finalized 3

`value` travels as a decimal string: JSON numbers would lose uint256 precision.
`observed_at` is Unix milliseconds, set when the ingester saw the data.
"""

from __future__ import annotations

import time
from typing import Literal

from .model import StoredKey, TransferRow

TransferState = Literal["safe", "deleted", "finalized"]
BlockState = Literal["safe", "orphaned", "finalized"]

TRANSFER_VERSION = {"safe": 1, "deleted": 2, "finalized": 3}
BLOCK_VERSION = {"safe": 1, "orphaned": 2, "finalized": 3}


def now_ms() -> int:
    """`observed_at`: Unix milliseconds."""
    return int(time.time() * 1000)


def message_key(m: dict) -> str:
    """Kafka key: block and log index (0 for blocks); one partition keeps the order anyway."""
    return f"{m['block_number']}:{m.get('log_index', 0)}"


def transfer_message(row: TransferRow, state: TransferState, observed_at: int) -> dict:
    return {
        "block_number": row.block_number,
        "log_index": row.log_index,
        "block_hash": row.block_hash,
        "block_time": row.block_time,
        "tx_hash": row.tx_hash,
        "from_addr": row.from_addr,
        "to_addr": row.to_addr,
        "value": str(row.value),
        "kind": row.kind,
        "state": state,
        "version": TRANSFER_VERSION[state],
        "is_deleted": 1 if state == "deleted" else 0,
        "observed_at": observed_at,
    }


def deletion_message(key: StoredKey, observed_at: int) -> dict:
    """A tombstone for a stored key: v2 with is_deleted = 1.

    Only the key and the version matter (FINAL drops the row); the payload is not known from
    the key, so it gets empty values of the right types for the Kafka table.
    """
    return {
        "block_number": key.block_number,
        "log_index": key.log_index,
        "block_hash": key.block_hash,
        "block_time": 0,
        "tx_hash": "",
        "from_addr": "",
        "to_addr": "",
        "value": "0",
        "kind": "",
        "state": "deleted",
        "version": TRANSFER_VERSION["deleted"],
        "is_deleted": 1,
        "observed_at": observed_at,
    }


def block_message(block_number: int, block_hash: str, state: BlockState, observed_at: int) -> dict:
    return {
        "block_number": block_number,
        "block_hash": block_hash,
        "status": state,
        "version": BLOCK_VERSION[state],
        "observed_at": observed_at,
    }
