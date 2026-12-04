"""Command line: `python -m usdc_stream.cli reorg-demo | run`; later tasks add backfill, report.

Exit code 0 only when the command did what it claims (the demo checks its own result), so CI
can run it as a test.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from datetime import UTC, datetime

from .config import get_settings
from .demo import EXPECTED, Snapshot, reorg_demo
from .hypersync import HyperSync
from .producer import Producer
from .rpc import Rpc
from .runner import LIVE, RunConfig, run, tick
from .store import Store


def _short(h: str) -> str:
    return h[:6] + "…"


def print_snapshot(title: str, snap: Snapshot) -> None:
    print(f"\n== {title} ==")
    print("transfers (FINAL)\n  block  log  hash     state      v")
    for block, log_index, block_hash, state, version in snap.transfers:
        print(f"  {block:>5}  {log_index:>3}  {_short(block_hash)}  {state:<9}  {version}")
    print("blocks (FINAL)\n  block  hash     status     v")
    for block, block_hash, status, version in snap.blocks:
        print(f"  {block:>5}  {_short(block_hash)}  {status:<9}  {version}")


def _reorg_demo() -> int:
    s = get_settings()
    store = Store(s.clickhouse_url, "demo", password=s.clickhouse_password.get_secret_value())
    report = reorg_demo(Producer(s.kafka_bootstrap), store, on_snapshot=print_snapshot)
    ok = report == EXPECTED
    print(f"\n{report.deleted} transfer deleted, {report.finalized} finalized, "
          f"orphaned blocks {report.orphaned_blocks}")
    print(f"result: {'OK' if ok else f'FAILED, expected {EXPECTED}'}")
    return 0 if ok else 1


def _setup_logging() -> None:
    logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger().setLevel(logging.INFO)  # also when handlers were already installed
    logging.getLogger("httpx").setLevel(logging.WARNING)  # its INFO lines carry request URLs


def _run() -> int:
    """The live flow into the `default` database and the base.* topics, until SIGTERM/SIGINT."""
    s = get_settings()
    token = s.hypersync_token.get_secret_value()
    if not token:
        print("HYPERSYNC_TOKEN is empty: put it in .env (chmod 600)", file=sys.stderr)
        return 2
    _setup_logging()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    rpc = Rpc(s.rpc_url)
    hs = HyperSync(s.hypersync_url, token, max_mbps=s.max_mbps)
    producer = Producer(s.kafka_bootstrap)
    store = Store(s.clickhouse_url, "default", password=s.clickhouse_password.get_secret_value())
    cfg = RunConfig(topics=LIVE, quiet_window=s.quiet_window or None)
    run(lambda state: tick(state, rpc, hs, producer, store, datetime.now(UTC), cfg, stop),
        stop, s.poll_seconds)
    logging.info("stopped after a finished tick")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="usdc-stream")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("reorg-demo", help="safe → reorg → finalized, end to end on demo.* only")
    sub.add_parser("run", help="the live flow: HyperSync → Kafka base.* → ClickHouse default")
    args = parser.parse_args(argv)
    if args.command == "reorg-demo":
        return _reorg_demo()
    if args.command == "run":
        return _run()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
