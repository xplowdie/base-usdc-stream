"""Finalization of a block range: what ClickHouse holds as safe against the finalized chain.

Pure, no I/O. The caller reads the stored keys of a range, fetches the finalized logs and block
hashes of the same range, then sends what this returns in order, one partition per topic:

1. a deletion (v2) for every stored key the finalized chain does not have on the same block
   hash, and `orphaned` (v2) for every stored block hash that is not the finalized one;
2. every finalized row (v3), and `finalized` (v3) for every finalized block.

The highest version wins, so a v3 row on the same (block, log) key replaces the deletion sent
before it, and a deleted key with no v3 stays deleted. A block hash fixes its logs: a block that
keeps its hash keeps its rows, so a stored block missing from `canonical_blocks` was reorged
away (the finalized block at that height has no USDC transfer).
"""

from __future__ import annotations

from dataclasses import dataclass

from .messages import block_message, deletion_message, transfer_message
from .model import StoredKey, TransferRow


@dataclass(frozen=True)
class FinalizeResult:
    transfer_msgs: list[dict]
    block_msgs: list[dict]
    deleted: int
    confirmed: int
    orphaned_blocks: list[int]


def finalize_range(
    stored: list[StoredKey],
    canonical: list[TransferRow],
    canonical_blocks: dict[int, str],
    observed_at: int,
) -> FinalizeResult:
    for t in canonical:
        if canonical_blocks.get(t.block_number) != t.block_hash:
            raise ValueError(
                f"finalized row {t.block_number}/{t.log_index} is on {t.block_hash}, "
                f"the finalized block is {canonical_blocks.get(t.block_number)}"
            )

    final_keys = {(t.block_number, t.log_index, t.block_hash) for t in canonical}
    gone = sorted(
        {k for k in stored if (k.block_number, k.log_index, k.block_hash) not in final_keys},
        key=lambda k: (k.block_number, k.log_index, k.block_hash),
    )
    orphaned = sorted(
        {(k.block_number, k.block_hash) for k in stored
         if canonical_blocks.get(k.block_number) != k.block_hash}
    )
    rows = sorted(canonical, key=lambda t: (t.block_number, t.log_index))

    return FinalizeResult(
        transfer_msgs=[deletion_message(k, observed_at) for k in gone]
        + [transfer_message(t, "finalized", observed_at) for t in rows],
        block_msgs=[block_message(n, h, "orphaned", observed_at) for n, h in orphaned]
        + [block_message(n, canonical_blocks[n], "finalized", observed_at)
           for n in sorted(canonical_blocks)],
        deleted=len(gone),
        confirmed=len(rows),
        orphaned_blocks=sorted({n for n, _ in orphaned}),
    )
