"""Plain records passed between the adapters (HyperSync, Kafka, ClickHouse) and the pure logic.

Invariants:
- hex strings (hashes, addresses, topics) are lowercase with a `0x` prefix;
- `value` is an exact Python int (uint256 can exceed 2**63; it never becomes a float);
- `block_time` is Unix seconds.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Kind = Literal["mint", "burn", "transfer"]


@dataclass(frozen=True)
class RawLog:
    block_number: int
    block_hash: str
    block_time: int
    log_index: int
    tx_hash: str
    topics: list[str]
    data: str


@dataclass(frozen=True)
class TransferRow:
    block_number: int
    block_hash: str
    block_time: int
    log_index: int
    tx_hash: str
    from_addr: str
    to_addr: str
    value: int
    kind: Kind


@dataclass(frozen=True)
class StoredKey:
    """A transfer as ClickHouse holds it: enough to tell whether a reorg removed it."""

    block_number: int
    log_index: int
    block_hash: str
