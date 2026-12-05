"""Command line: `python -m usdc_stream.cli reorg-demo | run | backfill | rebuild`.

Exit code 0 only when the command did what it claims (the demo checks its own result), so CI
can run it as a test.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from datetime import UTC, datetime

from .backfill import backfill
from .config import get_settings
from .demo import EXPECTED, Snapshot, reorg_demo
from .hypersync import HyperSync
from .producer import Producer
from .rebuild import check_target, rebuild
from .report import load_queries, write_report
from .rpc import Rpc, RpcError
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


def _token() -> str | None:
    token = get_settings().hypersync_token.get_secret_value()
    if not token:
        print("HYPERSYNC_TOKEN is empty: put it in .env (chmod 600)", file=sys.stderr)
    return token or None


def _stop_on_signals() -> threading.Event:
    """SIGTERM/SIGINT set the event; the work loop stops at its next clean boundary."""
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    return stop


def _run() -> int:
    """The live flow into the `default` database and the base.* topics, until SIGTERM/SIGINT."""
    if (token := _token()) is None:
        return 2
    s = get_settings()
    _setup_logging()
    stop = _stop_on_signals()
    rpc = Rpc(s.rpc_url)
    hs = HyperSync(s.hypersync_url, token, max_mbps=s.max_mbps)
    producer = Producer(s.kafka_bootstrap)
    store = Store(s.clickhouse_url, "default", password=s.clickhouse_password.get_secret_value())
    cfg = RunConfig(topics=LIVE, quiet_window=s.quiet_window or None)
    run(lambda state: tick(state, rpc, hs, producer, store, datetime.now(UTC), cfg, stop),
        stop, s.poll_seconds)
    logging.info("stopped after a finished tick")
    return 0


def _backfill(from_block: int, to_block: int | None) -> int:
    """Finalized history into `default` via base.*; exit 0 only when the whole range is done."""
    if (token := _token()) is None:
        return 2
    s = get_settings()
    _setup_logging()
    stop = _stop_on_signals()
    store = Store(s.clickhouse_url, "default", password=s.clickhouse_password.get_secret_value())
    hs = HyperSync(s.hypersync_url, token, max_mbps=s.max_mbps)
    started = time.monotonic()
    try:
        r = backfill(from_block, to_block, hs=hs, producer=Producer(s.kafka_bootstrap), store=store,
                     now_fn=lambda: datetime.now(UTC), quiet_window=s.quiet_window or None,
                     topics=LIVE, stop=stop)
    except ValueError as e:
        print(f"backfill refused: {e}", file=sys.stderr)
        return 2
    took = time.monotonic() - started
    print(f"backfill [{r.from_block}, {r.to_block_excl}): {r.rows} rows, {r.pages} pages, "
          f"{r.wire_bytes / 1e6:.1f} MB on the wire, {took:.0f} s "
          f"({r.rows / took if took else 0:.0f} rows/s)")
    if r.stopped:
        print(f"stopped ({r.stopped}) before block {r.next_block}; run it again to resume")
        return 1
    print("complete; coverage recorded")
    return 0


def _rebuild(db: str, prefix: str, yes: bool) -> int:
    try:
        check_target(db, prefix, yes)
    except ValueError as e:
        print(f"rebuild refused: {e}", file=sys.stderr)
        return 2
    s = get_settings()
    store = Store(s.clickhouse_url, db, password=s.clickhouse_password.get_secret_value())
    try:
        r = rebuild(store, s.kafka_bootstrap, db, prefix, yes=yes)
    except ValueError as e:
        print(f"rebuild refused: {e}", file=sys.stderr)
        return 2
    print(f"rebuilt {r.database} from {prefix}.* in {r.seconds} s: "
          f"{r.transfers} transfers, {r.blocks} blocks (FINAL)")
    if r.groups_left:
        print(f"consumer groups left (inactive, Kafka drops them after 7 days): "
              f"{', '.join(r.groups_left)}")
    return 0


def _report(db: str) -> int:
    """The supply check over the covered span, then sql/queries/. No HyperSync token needed."""
    s = get_settings()
    store = Store(s.clickhouse_url, db, password=s.clickhouse_password.get_secret_value())
    try:
        return write_report(Rpc(s.rpc_url), store, sys.stdout, load_queries())
    except RpcError as e:
        print(f"report: {e}", file=sys.stderr)
        return 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="usdc-stream")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("reorg-demo", help="safe → reorg → finalized, end to end on demo.* only")
    sub.add_parser("run", help="the live flow: HyperSync → Kafka base.* → ClickHouse default")
    bf = sub.add_parser("backfill", help="finalized history before live_start, straight as v3")
    bf.add_argument("--from-block", type=int, required=True)
    bf.add_argument("--to-block", type=int, default=None,
                    help="exclusive end; default live_start, where the live flow began")
    rb = sub.add_parser("rebuild", help="refill transfers and blocks of one database from Kafka")
    rb.add_argument("--db", required=True, help="default or demo")
    rb.add_argument("--topics", required=True, help="that database's topic prefix: base or demo")
    rb.add_argument("--yes", action="store_true", help="required for any database but demo")
    rp = sub.add_parser("report", help="supply reconciliation and the report queries")
    rp.add_argument("--db", default="default", help="default (the live data) or demo")
    args = parser.parse_args(argv)
    if args.command == "reorg-demo":
        return _reorg_demo()
    if args.command == "run":
        return _run()
    if args.command == "backfill":
        return _backfill(args.from_block, args.to_block)
    if args.command == "rebuild":
        return _rebuild(args.db, args.topics, args.yes)
    if args.command == "report":
        return _report(args.db)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
