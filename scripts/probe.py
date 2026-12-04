"""Record the facts the code relies on, by hand, once: `make probe` (needs HYPERSYNC_TOKEN in .env).

Writes the section between the probe markers in docs/FACTS.md and the test fixture
tests/fixtures/hypersync_usdc.json (a real HyperSync page of ~20 blocks with a mint or burn).

What it measures:
- a HyperSync page of USDC Transfer logs: the fields, logs and blocks per page;
- `next_block` on a page with no logs;
- traffic: bytes on the wire (after gzip) and decompressed JSON per page, bytes per log, and the
  daily estimate from transfers per day;
- the exact image tags: the newest ClickHouse LTS (.3/.8 lines) and the newest Kafka release.

The safe/finalized lag was measured on 2026-11-28 (60 samples) and is copied, not re-measured.
The bearer token is never printed, and error bodies are never echoed (they may repeat it).
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import sys
import time

import httpx

ROOT = pathlib.Path(__file__).resolve().parent.parent
FACTS = ROOT / "docs" / "FACTS.md"
FIXTURE = ROOT / "tests" / "fixtures" / "hypersync_usdc.json"
START, END = "<!-- probe:start -->", "<!-- probe:end -->"

USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO_TOPIC = "0x" + "0" * 64
USER_AGENT = "base-usdc-stream/0.1.0"
PACING_S = 3
BLOCKS_PER_S = 5.01  # measured 2026-11-28 (60 samples over one hour)

FIELDS = {
    "block": ["number", "hash", "timestamp"],
    "log": [
        "block_number", "block_hash", "transaction_hash", "log_index",
        "address", "data", "topic0", "topic1", "topic2", "topic3",
    ],
}


def load_env(path: pathlib.Path) -> dict[str, str]:
    env = {}
    if path.is_file():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


class HyperSync:
    def __init__(self, url: str, token: str):
        self.url, self.token = url, token
        self.client = httpx.Client(timeout=60, headers={"user-agent": USER_AGENT})
        self.last = 0.0

    def query(self, from_block: int, to_block_excl: int, topics: list) -> tuple[dict, int, int]:
        """One page. Returns (json, bytes on the wire, decompressed bytes)."""
        wait = PACING_S - (time.monotonic() - self.last)
        if wait > 0:
            time.sleep(wait)
        body = {
            "from_block": from_block,
            "to_block": to_block_excl,
            "logs": [{"address": [USDC], "topics": topics}],
            "field_selection": FIELDS,
        }
        headers = {"authorization": f"Bearer {self.token}"}
        for attempt in range(2):
            r = self.client.post(self.url, json=body, headers=headers)
            self.last = time.monotonic()
            if r.status_code != 429:
                break
            if attempt == 0:
                time.sleep(30)
        if r.status_code != 200:
            sys.exit(f"HyperSync answered HTTP {r.status_code}")  # body never echoed
        return r.json(), r.num_bytes_downloaded, len(r.content)


def logs_of(page: dict) -> list[dict]:
    return [log for chunk in page.get("data", []) for log in chunk.get("logs", []) or []]


def blocks_of(page: dict) -> list[dict]:
    return [b for chunk in page.get("data", []) for b in chunk.get("blocks", []) or []]


def rpc(url: str, method: str, params: list):
    r = httpx.post(
        url,
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        headers={"user-agent": USER_AGENT},
        timeout=30,
    )
    if r.status_code != 200:
        sys.exit(f"RPC {method} answered HTTP {r.status_code}")
    return r.json()["result"]


def newest_tag(repo: str, pattern: str, pages: int = 3) -> str:
    """Highest version tag of `repo` whose name matches `pattern` (numeric groups only)."""
    url = f"https://hub.docker.com/v2/repositories/{repo}/tags?page_size=100&ordering=last_updated"
    best: tuple[int, ...] | None = None
    for _ in range(pages):
        page = httpx.get(url, timeout=30).json()
        for t in page.get("results", []):
            m = re.match(pattern, t["name"])
            if m:
                v = tuple(int(g) for g in m.groups())
                best = max(best, v) if best else v
        url = page.get("next")
        if not url:
            break
    return f"{repo}:{'.'.join(map(str, best))}" if best else f"{repo}: no tag matches {pattern}"


def main() -> int:
    env = {**load_env(ROOT / ".env"), **os.environ}
    token = env.get("HYPERSYNC_TOKEN", "")
    if not token:
        sys.exit("HYPERSYNC_TOKEN is empty: put it in .env (chmod 600)")
    hs = HyperSync(env.get("HYPERSYNC_URL", "https://8453.hypersync.xyz/query"), token)
    rpc_url = env.get("RPC_URL", "https://mainnet.base.org")

    finalized = int(rpc(rpc_url, "eth_getBlockByNumber", ["finalized", False])["number"], 16)

    # 1. a typical page of all USDC transfers, ending at finalized
    page, wire, raw = hs.query(finalized - 2000, finalized + 1, [[TRANSFER]])
    n_logs = len(logs_of(page))
    covered = page["next_block"] - (finalized - 2000)
    per_block = n_logs / max(covered, 1)
    sample_log = logs_of(page)[0] if n_logs else {}
    sample_block = blocks_of(page)[0] if blocks_of(page) else {}

    # 2. a page with no logs: before native USDC existed on Base
    empty, _, _ = hs.query(1_000, 1_100, [[TRANSFER]])

    # 3. fixture: ~20 blocks around the latest mint or burn
    mints, _, _ = hs.query(finalized - 400_000, finalized + 1, [[TRANSFER], [ZERO_TOPIC]])
    burns, _, _ = hs.query(finalized - 400_000, finalized + 1, [[TRANSFER], [], [ZERO_TOPIC]])
    found = [int(x["block_number"]) for x in logs_of(mints) + logs_of(burns)]
    if not found:
        sys.exit("no mint or burn in the last ~400k blocks: widen the window")
    m = max(found)
    fixture, _, _ = hs.query(m - 10, m + 10, [[TRANSFER]])
    FIXTURE.parent.mkdir(parents=True, exist_ok=True)
    FIXTURE.write_text(json.dumps(fixture, indent=1, sort_keys=True) + "\n")

    # 4. image tags
    # ClickHouse LTS lines are the .3 and .8 releases; Kafka: newest release without -rc
    ch = newest_tag("clickhouse/clickhouse-server", r"^(\d+)\.(3|8)\.(\d+)\.(\d+)$")
    kafka = newest_tag("apache/kafka", r"^(\d+)\.(\d+)\.(\d+)$")

    per_day = per_block * BLOCKS_PER_S * 86_400
    wire_per_log = wire / max(n_logs, 1)
    gb_day = wire_per_log * per_day / 1e9
    mbps = wire_per_log * per_day * 8 / 86_400 / 1e6
    today = time.strftime("%Y-%m-%d")
    lines = [
        START,
        "## Base and HyperSync (written by `make probe`)",
        "",
        "| Fact | Value | Checked |",
        "|---|---|---|",
        f"| HyperSync page (all USDC transfers, from finalized−2000) | {n_logs} logs, "
        f"{covered} blocks covered (`next_block` − `from_block`), "
        f"{per_block:.2f} transfers/block | {today} |",
        f"| Log fields received | {', '.join(sorted(sample_log))} | {today} |",
        f"| Block fields received | {', '.join(sorted(sample_block))} | {today} |",
        f"| Page with no logs (blocks 1000–1100) | `next_block` = {empty['next_block']}, "
        f"`data` chunks = {len(empty.get('data', []))}, "
        f"`archive_height` = {empty.get('archive_height')} | {today} |",
        f"| Traffic per page | {wire:,} bytes on the wire (gzip), {raw:,} bytes JSON | {today} |",
        f"| Traffic per log | {wire_per_log:.0f} bytes on the wire | {today} |",
        f"| USDC transfers per day (estimate) | {per_day:,.0f} "
        f"({per_block:.2f}/block × {BLOCKS_PER_S} blocks/s) | {today} |",
        f"| Live traffic estimate | {gb_day:.2f} GB/day, {mbps:.3f} Mbit/s on average | {today} |",
        "| safe / finalized lag | safe median 36 s (11–77 s), finalized median 1,062 s "
        "(852–1,262 s), 5.01 blocks/s; 60 samples over one hour, 0 errors | 2026-11-28 |",
        f"| ClickHouse LTS image (newest .3/.8 line) | `{ch}` | {today} |",
        f"| Kafka image (newest release) | `{kafka}` | {today} |",
        f"| Fixture | `tests/fixtures/hypersync_usdc.json`: blocks {m - 10}–{m + 9}, "
        f"{len(logs_of(fixture))} logs, a mint or burn at block {m} | {today} |",
        END,
    ]
    text = FACTS.read_text() if FACTS.exists() else "# Facts\n"
    if START in text:
        text = text[: text.index(START)] + "\n".join(lines) + text[text.index(END) + len(END):]
    else:
        text = text.rstrip("\n") + "\n\n" + "\n".join(lines) + "\n"
    FACTS.write_text(text)
    print("\n".join(lines[5:-1]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
