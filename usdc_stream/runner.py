"""The work cycle: one tick reads the heads, ingests up to `safe`, then finalizes up to `finalized`.

Order in a tick, and what each step promises:
1. the heads (RPC) and the archive height (HyperSync); reading stops at min(safe, archive);
2. safe ingest of [wm_safe + 1, read_limit + 1), page by page: blocks and transfers (v1) are
   acknowledged by Kafka before `wm_safe` = min(next_block, to) - 1 is written;
3. when f = min(finalized, archive) passed `wm_finalized`: (a) the RPC and HyperSync agree on the
   hash of block f, otherwise CrossCheckError and nothing is sent; (b) the gate: a safe transfer
   strictly above f already reached ClickHouse (one partition, so everything before it did too),
   otherwise wait for the next tick; (c) page by page over [wm_finalized + 1, f + 1), the keys
   ClickHouse holds for exactly that page go through finalize_range; blocks first, then
   transfers, then `wm_finalized` = page end - 1;
4. the invariant, for the watermark read at the start of the tick (its messages had a whole poll
   interval to arrive): no safe row below it, otherwise a warning.

On the first start `live_start` = read_limit and both watermarks start just below it; the
backfill covers what lies before. A stop request is honoured between pages.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime

from clickhouse_connect.driver.exceptions import ClickHouseError

from .decode import decode_transfer
from .heads import HeadState, in_quiet_window, next_heads
from .hypersync import HyperSyncError
from .messages import block_message, transfer_message
from .producer import ProduceError
from .reorg import finalize_range
from .rpc import RpcError

log = logging.getLogger("usdc_stream.runner")


@dataclass(frozen=True)
class Topics:
    transfers: str
    blocks: str


LIVE = Topics("base.usdc.transfers", "base.blocks")


@dataclass(frozen=True)
class RunConfig:
    topics: Topics = field(default=LIVE)
    quiet_window: str | None = None


class CrossCheckError(Exception):
    """The RPC and HyperSync disagree on the hash of the finalized block."""


def _now_ms() -> int:
    return int(time.time() * 1000)


def _key(m: dict) -> str:
    return f"{m['block_number']}:{m.get('log_index', 0)}"


def _send(producer, topic: str, msgs: list[dict]) -> None:
    if msgs:
        producer.send_batch(topic, msgs, key_fn=_key)


def _watermark(store, name: str, default: int) -> int:
    value = store.get_watermark(name)
    return default if value is None else value


def tick(state: HeadState | None, rpc, hs, producer, store, now: datetime,
         cfg: RunConfig = RunConfig(), stop: threading.Event | None = None) -> HeadState | None:
    if in_quiet_window(now, cfg.quiet_window):
        return state
    rpc_safe, rpc_finalized = rpc.head_numbers()
    archive = hs.height()
    heads = next_heads(state, rpc_safe, rpc_finalized, archive)

    live_start = store.get_watermark("live_start")
    if live_start is None:
        live_start = heads.read_limit
        store.set_watermark("live_start", live_start)
        log.info("first start: live_start = %d", live_start)
    wm_safe = _watermark(store, "safe", live_start - 1)
    wm_final = _watermark(store, "finalized", live_start - 1)

    if n := store.safe_rows_below(wm_final + 1):
        log.warning("%d safe rows below the finalized watermark %d", n, wm_final)

    if not _ingest_safe(wm_safe + 1, heads.read_limit + 1, hs, producer, store, cfg.topics, stop):
        return heads
    f = min(heads.finalized, archive)
    if f > wm_final:
        _finalize(wm_final + 1, f, rpc, hs, producer, store, cfg.topics, stop)
    return heads


def _ingest_safe(a: int, to: int, hs, producer, store, topics: Topics,
                 stop: threading.Event | None) -> bool:
    """Safe ingest of [a, to). False when a stop request ended it early."""
    while a < to:
        page = hs.page(a, to)
        end = min(page.next_block, to)
        store.add_fetch_stats("safe", a, max(end, a), page.wire_bytes, len(page.logs))
        if page.next_block <= a:
            log.warning("hypersync page [%d, %d) made no progress; next tick retries", a, to)
            return True
        observed = _now_ms()
        rows = [decode_transfer(raw) for raw in page.logs if raw.block_number < end]
        blocks = sorted({(r.block_number, r.block_hash) for r in rows})
        _send(producer, topics.blocks, [block_message(n, h, "safe", observed) for n, h in blocks])
        _send(producer, topics.transfers, [transfer_message(r, "safe", observed) for r in rows])
        store.set_watermark("safe", end - 1)
        a = end
        if stop is not None and stop.is_set():
            return False
    return True


def _finalize(a: int, f: int, rpc, hs, producer, store, topics: Topics,
              stop: threading.Event | None) -> None:
    rpc_hash, hs_hash = rpc.block_hash(f).lower(), hs.block_hash(f)
    if rpc_hash != hs_hash:
        raise CrossCheckError(f"block {f}: rpc {rpc_hash}, hypersync {hs_hash}; nothing sent")
    if not store.safe_transfer_seen_above(f):
        log.info("finalize gate: no safe transfer above %d in ClickHouse yet; waiting", f)
        return
    to = f + 1
    while a < to:
        page = hs.page(a, to)
        end = min(page.next_block, to)
        store.add_fetch_stats("finalized", a, max(end, a), page.wire_bytes, len(page.logs))
        if page.next_block <= a:
            log.warning("hypersync page [%d, %d) made no progress; next tick retries", a, to)
            return
        canonical = [decode_transfer(raw) for raw in page.logs if raw.block_number < end]
        blocks = {n: h for n, (h, _) in page.blocks.items() if a <= n < end}
        result = finalize_range(store.stored_keys(a, end), canonical, blocks, _now_ms())
        _send(producer, topics.blocks, result.block_msgs)
        _send(producer, topics.transfers, result.transfer_msgs)
        store.set_watermark("finalized", end - 1)
        if result.deleted or result.orphaned_blocks:
            log.warning("reorg in [%d, %d): %d transfers deleted, orphaned blocks %s",
                        a, end, result.deleted, result.orphaned_blocks)
        a = end
        if stop is not None and stop.is_set():
            return


TRANSIENT = (RpcError, HyperSyncError, ProduceError, CrossCheckError, ClickHouseError)


def run(tick_fn: Callable[[HeadState | None], HeadState | None], stop: threading.Event,
        poll_seconds: float) -> None:
    """Tick every `poll_seconds` until `stop` is set; a stop lets the current tick finish."""
    state: HeadState | None = None
    while not stop.is_set():
        try:
            state = tick_fn(state)
        except TRANSIENT as e:
            log.warning("tick failed, watermarks unchanged: %s", e)
        stop.wait(poll_seconds)
