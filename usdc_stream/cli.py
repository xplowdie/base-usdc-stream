"""Command line: `python -m usdc_stream.cli reorg-demo`; later tasks add run, backfill, report.

Exit code 0 only when the command did what it claims (the demo checks its own result), so CI
can run it as a test.
"""

from __future__ import annotations

import argparse

from .config import get_settings
from .demo import EXPECTED, Snapshot, reorg_demo
from .producer import Producer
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="usdc-stream")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("reorg-demo", help="safe → reorg → finalized, end to end on demo.* only")
    args = parser.parse_args(argv)
    if args.command == "reorg-demo":
        return _reorg_demo()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
