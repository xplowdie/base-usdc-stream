"""An in-memory chain behind a fake HyperSync and a fake RPC, and a fake ClickHouse behind Kafka.

The chain: every block has a hash on a fork ("a" by default) and 0..n USDC transfers. HyperSync
answers like the real API (JSON pages, `next_block`, partial pages of `hs_span` blocks, `/height`,
injectable 429s); the RPC gives the heads and block hashes. The fake ClickHouse keeps what
ReplacingMergeTree + FINAL would show: per key the highest version wins (a tie goes to the later
message), deleted keys vanish, and `events` keeps every message. With `hold`, messages stay in
"Kafka" until `consume()`, like a consumer that is behind.
"""

from __future__ import annotations

import gzip
import json
from dataclasses import dataclass, field

import httpx

from usdc_stream.decode import TRANSFER_TOPIC
from usdc_stream.hypersync import HyperSync
from usdc_stream.model import StoredKey
from usdc_stream.producer import ProduceError
from usdc_stream.rpc import USDC, RpcRefused
from usdc_stream.store import ZERO_ADDRESS, is_covered, span_start

HS_URL = "https://hs.example/query"
TOKEN = "TOKEN-never-shown"


def block_hash(n: int, fork: str = "a") -> str:
    return "0x" + fork + f"{n:063x}"


def shout(h: str) -> str:
    """Hex in upper case, as some nodes send it; the code must compare in lower case."""
    return "0x" + h[2:].upper()


def _pad(addr_byte: int) -> str:
    return "0x" + "0" * 24 + f"{addr_byte:02x}" * 20


class World:
    def __init__(self, logs: dict[int, int], safe: int, finalized: int,
                 archive: int | None = None, hs_span: int = 1_000_000, hs_overshoot: int = 0):
        self.logs = dict(logs)  # block -> number of USDC transfers
        self.fork: dict[int, str] = {}
        self.safe, self.finalized = safe, finalized
        self.archive = safe + 10 if archive is None else archive
        self.hs_span = hs_span
        self.hs_overshoot = hs_overshoot  # pages run this many blocks past `to_block`, logs too
        self.hs_429 = 0  # the next n HyperSync requests answer 429
        self.hs_stall = False  # pages make no progress (next_block = from_block)
        self.hs_requests: list[dict] = []
        self.rpc_refuse = False
        self.rpc_hash: dict[int, str] = {}  # what the RPC says instead of the chain
        self.t = 0.0
        self.sleeps: list[float] = []

    # chain
    def hash_of(self, n: int) -> str:
        return block_hash(n, self.fork.get(n, "a"))

    def reorg(self, n: int, fork: str, logs: int) -> None:
        self.fork[n] = fork
        self.logs[n] = logs

    def _log(self, n: int, i: int) -> dict:
        fork = self.fork.get(n, "a")
        return {
            "block_number": n, "block_hash": shout(self.hash_of(n)),
            "transaction_hash": "0x" + f"{fork}{n:031x}{i:032x}", "log_index": i,
            "address": USDC.lower(), "data": "0x" + f"{10**6 * (i + 1):064x}",
            "topic0": TRANSFER_TOPIC, "topic1": _pad(0x11), "topic2": _pad(0x22),
        }

    # HyperSync
    def _hs(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/height"):
            return httpx.Response(200, json={"height": self.archive})
        body = json.loads(request.content)
        self.hs_requests.append(body)
        if self.hs_429:
            self.hs_429 -= 1
            return httpx.Response(429)
        a, to = body["from_block"], body["to_block"]
        if body.get("include_all_blocks"):
            blocks = [{"number": a, "hash": shout(self.hash_of(a))}] if a <= self.archive else []
            return self._page([{"blocks": blocks}], a + 1)
        end = a if self.hs_stall else min(to + self.hs_overshoot, a + self.hs_span,
                                          self.archive + 1)
        logs = [self._log(n, i) for n in range(a, end) for i in range(self.logs.get(n, 0))]
        blocks = [{"number": n, "hash": shout(self.hash_of(n)),
                   "timestamp": hex(1_733_000_000 + 2 * n)}
                  for n in sorted({lg["block_number"] for lg in logs})]
        return self._page([{"logs": logs, "blocks": blocks}] if logs else [], end)

    def _page(self, data: list, next_block: int) -> httpx.Response:
        raw = json.dumps({"data": data, "next_block": next_block,
                          "archive_height": self.archive}).encode()
        return httpx.Response(200, stream=httpx.ByteStream(gzip.compress(raw)),
                              headers={"content-encoding": "gzip",
                                       "content-type": "application/json"})

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.t += s

    def hyper_sync(self) -> HyperSync:
        return HyperSync(HS_URL, TOKEN, transport=httpx.MockTransport(self._hs),
                         sleep=self.sleep, clock=lambda: self.t)

    def rpc(self) -> FakeRpc:
        return FakeRpc(self)


class FakeRpc:
    def __init__(self, world: World):
        self.w = world
        self.calls = 0

    def head_numbers(self) -> tuple[int, int]:
        self.calls += 1
        if self.w.rpc_refuse:
            raise RpcRefused("rpc eth_getBlockByNumber: refused twice (HTTP 403)")
        return self.w.safe, self.w.finalized

    def block_hash(self, n: int) -> str:
        self.calls += 1
        return shout(self.w.rpc_hash.get(n, self.w.hash_of(n)))


@dataclass
class FakeClickHouse:
    transfers: dict[tuple, dict] = field(default_factory=dict)  # (block, log_index) -> message
    blocks: dict[tuple, dict] = field(default_factory=dict)  # (block, hash) -> message
    events: list[tuple] = field(default_factory=list)  # (kind, state, block_number)
    watermarks: dict[str, int] = field(default_factory=dict)
    fetch_stats: list[tuple] = field(default_factory=list)
    coverage: list[tuple] = field(default_factory=list)  # (from_block, to_block_excl, source)
    hold: bool = False
    pending: list[tuple[str, list[dict]]] = field(default_factory=list)
    query_results: dict[str, tuple[list[str], list[tuple]]] = field(default_factory=dict)

    def deliver(self, topic: str, msgs: list[dict]) -> None:
        self.pending.append((topic, msgs))
        if not self.hold:
            self.consume()

    def consume(self) -> None:
        for topic, msgs in self.pending:
            for m in msgs:
                n = m["block_number"]
                if topic.endswith(".blocks"):
                    key, table, state = (n, m["block_hash"]), self.blocks, m["status"]
                    self.events.append(("block", state, n))
                else:
                    key, table, state = (n, m["log_index"]), self.transfers, m["state"]
                    self.events.append(("transfer", state, n))
                if key not in table or m["version"] >= table[key]["version"]:
                    table[key] = m
        self.pending.clear()

    # what FINAL shows
    def live_transfers(self) -> list[dict]:
        return [m for _, m in sorted(self.transfers.items()) if not m["is_deleted"]]

    def block_status(self) -> dict[tuple, str]:
        return {k: m["status"] for k, m in sorted(self.blocks.items())}


class FakeStore:
    def __init__(self, ch: FakeClickHouse):
        self.ch = ch

    def stored_keys(self, from_block: int, to_block_excl: int) -> list[StoredKey]:
        return [StoredKey(m["block_number"], m["log_index"], m["block_hash"])
                for m in self.ch.live_transfers()
                if from_block <= m["block_number"] < to_block_excl]

    def safe_transfer_seen_above(self, block: int) -> bool:
        return any(k == "transfer" and s == "safe" and n > block for k, s, n in self.ch.events)

    def get_watermark(self, name: str) -> int | None:
        return self.ch.watermarks.get(name)

    def set_watermark(self, name: str, block: int) -> None:
        self.ch.watermarks[name] = block

    def set_watermarks(self, blocks: dict[str, int]) -> None:
        self.ch.watermarks.update(blocks)

    def safe_rows_below(self, block: int) -> int:
        return sum(m["state"] == "safe" and m["block_number"] < block
                   for m in self.ch.live_transfers())

    def add_fetch_stats(self, kind: str, from_block: int, to_block_excl: int,
                        wire_bytes: int, logs: int) -> None:
        self.ch.fetch_stats.append((kind, from_block, to_block_excl, wire_bytes, logs))

    def add_coverage(self, from_block: int, to_block: int, source: str) -> None:
        self.ch.coverage.append((from_block, to_block, source))

    def _intervals(self) -> list[tuple[int, int]]:
        intervals = [(a, b) for a, b, _ in self.ch.coverage]
        w = self.ch.watermarks
        if "live_start" in w and "finalized" in w:
            intervals.append((w["live_start"], w["finalized"] + 1))
        return intervals

    def covered(self, from_block: int, to_block: int) -> bool:
        return is_covered(self._intervals(), from_block, to_block)

    def covered_start(self, end_excl: int) -> int | None:
        return span_start(self._intervals(), end_excl)

    def mint_burn(self, from_block: int, to_block_excl: int) -> tuple[int, int]:
        rows = [m for m in self.ch.live_transfers()
                if from_block <= m["block_number"] < to_block_excl]
        return (sum(int(m["value"]) for m in rows if m["kind"] == "mint"),
                sum(int(m["value"]) for m in rows if m["kind"] == "burn"))

    def _rows_in(self, from_block: int, to_block_excl: int) -> list[dict]:
        return [m for m in self.ch.live_transfers()
                if from_block <= m["block_number"] < to_block_excl]

    def top_addresses(self, from_block: int, to_block_excl: int, n: int) -> list[str]:
        volume: dict[str, int] = {}
        for m in self._rows_in(from_block, to_block_excl):
            for addr in {m["from_addr"], m["to_addr"]} - {ZERO_ADDRESS}:
                volume[addr] = volume.get(addr, 0) + int(m["value"])
        return sorted(volume, key=lambda a: (-volume[a], a))[:n]

    def flows(self, addrs: list[str], from_block: int,
              to_block_excl: int) -> dict[str, tuple[int, int]]:
        out: dict[str, tuple[int, int]] = {}
        for addr in (a.lower() for a in addrs):
            rows = [m for m in self._rows_in(from_block, to_block_excl)
                    if addr in (m["from_addr"], m["to_addr"])]
            if rows:
                out[addr] = (sum(int(m["value"]) for m in rows if m["to_addr"] == addr),
                             sum(int(m["value"]) for m in rows if m["from_addr"] == addr))
        return out

    def run_query(self, sql: str) -> tuple[list[str], list[tuple]]:
        return self.ch.query_results[sql]


class FakeProducer:
    def __init__(self, ch: FakeClickHouse):
        self.ch = ch
        self.sent: list[tuple[str, list[dict]]] = []
        self.fail_topics: set[str] = set()
        self.after_send = None  # called after each acknowledged batch

    def send_batch(self, topic: str, msgs: list[dict], key_fn) -> None:
        for m in msgs:
            key_fn(m)
        if topic in self.fail_topics:
            raise ProduceError(f"{topic}: 0 failed, {len(msgs)} unconfirmed of {len(msgs)}")
        self.sent.append((topic, msgs))
        self.ch.deliver(topic, msgs)
        if self.after_send is not None:
            self.after_send(topic, msgs)

    def messages(self, topic_suffix: str = "") -> list[dict]:
        return [m for t, msgs in self.sent if t.endswith(topic_suffix) for m in msgs]


def rig(world: World, started_at: int | None = None):
    """(rpc, hs, producer, store, ch); with `started_at`, the flow already ran up to it."""
    ch = FakeClickHouse()
    if started_at is not None:
        ch.watermarks.update(live_start=started_at, safe=started_at - 1, finalized=started_at - 1)
    return world.rpc(), world.hyper_sync(), FakeProducer(ch), FakeStore(ch), ch
