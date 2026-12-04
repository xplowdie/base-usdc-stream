"""finalize_range: what ClickHouse holds (safe) against the finalized chain."""

import pytest

from usdc_stream.messages import block_message, transfer_message
from usdc_stream.model import StoredKey, TransferRow
from usdc_stream.reorg import finalize_range

A = "0x" + "aa" * 32
B = "0x" + "bb" * 32
OBS = 1_733_300_000_000


def row(block: int, block_hash: str, log_index: int = 0) -> TransferRow:
    return TransferRow(
        block_number=block, block_hash=block_hash, block_time=1_733_300_000 + 2 * block,
        log_index=log_index, tx_hash="0x" + f"{block:032x}{log_index:032x}",
        from_addr="0x" + "11" * 20, to_addr="0x" + "22" * 20, value=10**18 * block, kind="transfer",
    )


def keys(*rows: TransferRow) -> list[StoredKey]:
    return [StoredKey(r.block_number, r.log_index, r.block_hash) for r in rows]


def shape(msgs: list[dict]) -> list[tuple]:
    fields = ("block_number", "log_index", "block_hash", "state", "version", "is_deleted")
    return [tuple(m[f] for f in fields) for m in msgs]


def test_no_reorg_confirms_all():
    canonical = [row(1, A), row(2, A), row(3, A)]
    blocks = {1: A, 2: A, 3: A}

    r = finalize_range(keys(*canonical), list(reversed(canonical)), blocks, OBS)

    assert (r.deleted, r.confirmed, r.orphaned_blocks) == (0, 3, [])
    assert r.transfer_msgs == [transfer_message(t, "finalized", OBS) for t in canonical]
    assert r.block_msgs == [block_message(n, A, "finalized", OBS) for n in (1, 2, 3)]


def test_reorg_same_key():
    # block 2 was safe on A; the finalized chain has block 2 on B, same log_index
    stored = keys(row(1, A), row(2, A), row(3, A))
    canonical = [row(1, A), row(2, B), row(3, A)]

    r = finalize_range(stored, canonical, {1: A, 2: B, 3: A}, OBS)

    assert (r.deleted, r.confirmed, r.orphaned_blocks) == (1, 3, [2])
    assert shape(r.transfer_msgs) == [
        (2, 0, A, "deleted", 2, 1),  # the deletion comes first
        (1, 0, A, "finalized", 3, 0),
        (2, 0, B, "finalized", 3, 0),
        (3, 0, A, "finalized", 3, 0),
    ]


def test_reorg_orphan_key():
    # on B, block 2 has only log 0: the safe 2/1 on A has no finalized row to replace it
    stored = keys(row(2, A, 0), row(2, A, 1))

    r = finalize_range(stored, [row(2, B, 0)], {2: B}, OBS)

    assert (r.deleted, r.confirmed, r.orphaned_blocks) == (2, 1, [2])
    assert shape(r.transfer_msgs) == [
        (2, 0, A, "deleted", 2, 1),
        (2, 1, A, "deleted", 2, 1),  # nothing finalized will overwrite this key
        (2, 0, B, "finalized", 3, 0),
    ]


def test_reorged_block_without_finalized_logs():
    # the finalized block 5 has no USDC transfer at all, so it is not in canonical_blocks
    r = finalize_range(keys(row(5, A)), [], {}, OBS)

    assert (r.deleted, r.confirmed, r.orphaned_blocks) == (1, 0, [5])
    assert r.block_msgs == [block_message(5, A, "orphaned", OBS)]


def test_missing_log_in_same_block_deleted_but_block_not_orphaned():
    # a block that keeps its hash keeps its logs, so this means a bad fetch, not a reorg;
    # the rule is still per key: the row goes, the block stays finalized
    stored = keys(row(3, A, 0), row(3, A, 5))

    r = finalize_range(stored, [row(3, A, 0)], {3: A}, OBS)

    assert (r.deleted, r.confirmed, r.orphaned_blocks) == (1, 1, [])
    assert shape(r.transfer_msgs)[0] == (3, 5, A, "deleted", 2, 1)
    assert r.block_msgs == [block_message(3, A, "finalized", OBS)]


def test_idempotent():
    stored = keys(row(1, A), row(2, A), row(3, A))
    canonical = [row(1, A), row(2, B), row(3, A)]
    blocks = {1: A, 2: B, 3: A}

    first = finalize_range(stored, canonical, blocks, OBS)
    assert finalize_range(stored, canonical, blocks, OBS) == first

    # once ClickHouse holds the finalized rows, running the range again deletes nothing
    second = finalize_range(keys(*canonical), canonical, blocks, OBS)
    assert (second.deleted, second.confirmed, second.orphaned_blocks) == (0, 3, [])
    assert second.transfer_msgs == [m for m in first.transfer_msgs if m["state"] == "finalized"]


def test_block_messages():
    stored = keys(row(1, A), row(2, A), row(3, A))
    blocks = {3: A, 1: A, 2: B}

    r = finalize_range(stored, [row(1, A), row(2, B), row(3, A)], blocks, OBS)

    assert r.block_msgs == [
        block_message(2, A, "orphaned", OBS),  # orphaned (v2) first
        block_message(1, A, "finalized", OBS),
        block_message(2, B, "finalized", OBS),
        block_message(3, A, "finalized", OBS),
    ]


def test_canonical_row_must_sit_on_canonical_block():
    with pytest.raises(ValueError, match="2/0"):
        finalize_range([], [row(2, B)], {2: A}, OBS)
    with pytest.raises(ValueError, match="2/0"):
        finalize_range([], [row(2, B)], {}, OBS)
