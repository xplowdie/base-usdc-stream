"""Kafka message bodies (JSON) for transfers and blocks.

The version is the finality step, so the highest version wins in ClickHouse's
ReplacingMergeTree whatever order the messages arrive in:

    transfers: safe 1, deleted 2 (is_deleted = 1), finalized 3
    blocks:    safe 1, orphaned 2, finalized 3

`value` travels as a decimal string: JSON numbers would lose uint256 precision.
`observed_at` is Unix milliseconds, set when the ingester saw the data.
"""

from __future__ import annotations

from typing import Literal

from .model import TransferRow

TransferState = Literal["safe", "deleted", "finalized"]
BlockState = Literal["safe", "orphaned", "finalized"]

TRANSFER_VERSION = {"safe": 1, "deleted": 2, "finalized": 3}
BLOCK_VERSION = {"safe": 1, "orphaned": 2, "finalized": 3}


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


def block_message(block_number: int, block_hash: str, state: BlockState, observed_at: int) -> dict:
    return {
        "block_number": block_number,
        "block_hash": block_hash,
        "status": state,
        "version": BLOCK_VERSION[state],
        "observed_at": observed_at,
    }
