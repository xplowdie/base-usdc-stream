"""`make reorg-demo`: the correction path end to end, on the demo.* topics and the demo database.

Three blocks arrive safe on hash A. The finalized chain then has block 2 on hash B with another
log, so the safe transfer 2/A is deleted, 2/B arrives finalized and block 2/A is orphaned.
The messages are built by hand with messages.py; detecting a reorg on the live chain comes later.

Invariants: only demo.* and the demo database are touched (Store.reset_demo refuses any other
database); finalization is sent only after the finalize gate saw a safe transfer above it;
the report is computed from what ClickHouse shows afterwards, not from what was sent.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from dataclasses import dataclass

from .messages import block_message, transfer_message
from .model import TransferRow
from .producer import Producer
from .store import Store

HASH_A = "0x" + "aa" * 32
HASH_B = "0x" + "bb" * 32
TOPIC_TRANSFERS = "demo.usdc.transfers"
TOPIC_BLOCKS = "demo.blocks"
BLOCKS = (1, 2, 3)


@dataclass(frozen=True)
class DemoReport:
    deleted: int
    finalized: int
    orphaned_blocks: list[int]


EXPECTED = DemoReport(deleted=1, finalized=3, orphaned_blocks=[2])


@dataclass(frozen=True)
class Snapshot:
    transfers: list[tuple]  # (block_number, log_index, block_hash, state, version)
    blocks: list[tuple]  # (block_number, block_hash, status, version)


def _transfer(block: int, block_hash: str, log_index: int = 0) -> TransferRow:
    tx = hashlib.sha256(f"{block_hash}:{block}:{log_index}".encode()).hexdigest()
    return TransferRow(
        block_number=block, block_hash=block_hash, block_time=1_733_300_000 + 2 * block,
        log_index=log_index, tx_hash="0x" + tx, from_addr="0x" + "ab" * 20,
        to_addr="0x" + "cd" * 20, value=1_000_000 * block, kind="transfer",
    )


def _key(m: dict) -> str:
    return f"{m['block_number']}:{m.get('log_index', 0)}"


def _now_ms() -> int:
    return int(time.time() * 1000)


def _wait(check: Callable[[], bool], what: str, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        if time.monotonic() > deadline:
            raise TimeoutError(f"reorg demo: {what} not seen within {timeout_s} s")
        time.sleep(0.2)


def _snapshot(store: Store) -> Snapshot:
    lo, hi = BLOCKS[0], BLOCKS[-1] + 1
    return Snapshot(store.transfer_rows(lo, hi), store.block_rows(lo, hi))


def reorg_demo(
    producer: Producer,
    store: Store,
    on_snapshot: Callable[[str, Snapshot], None] | None = None,
    timeout_s: float = 90.0,
) -> DemoReport:
    store.reset_demo()

    safe = (
        (TOPIC_BLOCKS, [block_message(n, HASH_A, "safe", _now_ms()) for n in BLOCKS]),
        (TOPIC_TRANSFERS, [transfer_message(_transfer(n, HASH_A), "safe", _now_ms())
                           for n in BLOCKS]),
    )
    sent = _send(producer, safe)
    _wait(lambda: store.safe_transfer_seen_above(BLOCKS[-1] - 1), "the finalize gate", timeout_s)
    _wait(lambda: store.events_count() == sent, f"{sent} safe messages", timeout_s)
    before = _snapshot(store)

    final_hash = {n: HASH_B if n == 2 else HASH_A for n in BLOCKS}
    final = (
        (TOPIC_BLOCKS, [block_message(2, HASH_A, "orphaned", _now_ms())]
         + [block_message(n, final_hash[n], "finalized", _now_ms()) for n in BLOCKS]),
        (TOPIC_TRANSFERS, [transfer_message(_transfer(2, HASH_A), "deleted", _now_ms())]
         + [transfer_message(_transfer(n, final_hash[n], log_index=1 if n == 2 else 0),
                             "finalized", _now_ms()) for n in BLOCKS]),
    )
    sent += _send(producer, final)
    _wait(lambda: store.events_count() == sent, f"{sent} messages in total", timeout_s)
    after = _snapshot(store)

    if on_snapshot is not None:
        on_snapshot("safe, before finalization", before)
        on_snapshot("after finalization: block 2 is on hash B", after)
    gone = {t[:3] for t in before.transfers} - {t[:3] for t in after.transfers}
    return DemoReport(
        deleted=len(gone),
        finalized=sum(t[3] == "finalized" for t in after.transfers),
        orphaned_blocks=sorted({b[0] for b in after.blocks if b[2] == "orphaned"}),
    )


def _send(producer: Producer, batches) -> int:
    for topic, msgs in batches:
        producer.send_batch(topic, msgs, key_fn=_key)
    return sum(len(msgs) for _, msgs in batches)
