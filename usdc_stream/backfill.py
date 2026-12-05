"""Backfill: finalized history sent straight as v3, page by page, resumable.

Rules: only blocks the live flow already finalized (to_block_excl - 1 <= wm_finalized), so no
reorg can touch them; by default up to `live_start`, where the flow began, so backfill + flow
cover one continuous range. The `backfill` watermark (last block done) moves only after Kafka
acknowledged the page, then `backfill_from` takes the first block of the run that moved it. A run
resumes only a run with the same first block that stopped before its end; any other range, a
finished one sent again included (the repair path), is sent whole. The quiet window, a stop
request or a page without progress end the run cleanly, before the next page. Coverage is
recorded only when the whole range is done.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from .decode import decode_transfer
from .heads import in_quiet_window
from .messages import block_message, now_ms, transfer_message
from .runner import LIVE, Topics, send


@dataclass(frozen=True)
class BackfillReport:
    from_block: int
    to_block_excl: int
    next_block: int  # where a resumed run would start
    rows: int
    pages: int
    wire_bytes: int
    stopped: str | None  # None when complete; "quiet_window", "stop" or "no_progress"


def backfill(
    from_block: int,
    to_block_excl: int | None = None,
    *,
    hs,
    producer,
    store,
    now_fn: Callable[[], datetime],
    quiet_window: str | None,
    topics: Topics = LIVE,
    stop: threading.Event | None = None,
) -> BackfillReport:
    if to_block_excl is None:
        to_block_excl = store.get_watermark("live_start")
        if to_block_excl is None:
            raise ValueError("no live_start yet: start `run` first; backfill ends where it began")
    if from_block >= to_block_excl:
        raise ValueError(f"empty range [{from_block}, {to_block_excl})")
    finalized = store.get_watermark("finalized")
    if finalized is None:
        raise ValueError("the live flow has not finalized any block yet; nothing is known final")
    if to_block_excl - 1 > finalized:
        raise ValueError(f"block {to_block_excl - 1} is above the finalized block {finalized}")

    done = store.get_watermark("backfill")
    resume = (done is not None and store.get_watermark("backfill_from") == from_block
              and from_block <= done < to_block_excl - 1)
    a = done + 1 if resume else from_block
    rows = pages = wire = 0
    stopped: str | None = None
    while a < to_block_excl:
        if in_quiet_window(now_fn(), quiet_window):
            stopped = "quiet_window"
            break
        page = hs.page(a, to_block_excl)
        end = min(page.next_block, to_block_excl)
        store.add_fetch_stats("backfill", a, max(end, a), page.wire_bytes, len(page.logs))
        pages, wire = pages + 1, wire + page.wire_bytes
        if page.next_block <= a:
            stopped = "no_progress"
            break
        observed = now_ms()
        batch = [decode_transfer(raw) for raw in page.logs if raw.block_number < end]
        blocks = {n: h for n, (h, _) in page.blocks.items() if a <= n < end}
        send(producer, topics.blocks,
              [block_message(n, h, "finalized", observed) for n, h in sorted(blocks.items())])
        send(producer, topics.transfers,
             [transfer_message(r, "finalized", observed) for r in batch])
        store.set_watermark("backfill", end - 1)
        if not resume and pages == 1:
            # after `backfill`, never before: until this run's first page is acknowledged, the
            # watermark belongs to the previous run and must not be taken for this one
            store.set_watermark("backfill_from", from_block)
        rows, a = rows + len(batch), end
        if stop is not None and stop.is_set() and a < to_block_excl:
            stopped = "stop"
            break
    if stopped is None:
        store.add_coverage(from_block, to_block_excl, "backfill")
    return BackfillReport(from_block, to_block_excl, a, rows, pages, wire, stopped)
