"""HyperSync JSON API: pages of USDC Transfer logs, the archive height, single block hashes.

Rules: `to_block` is exclusive; a 429 waits 30 s and retries once, then HyperSyncRateLimited.
Every request waits `pause_after(...)` after the one before (at least 3 s), so pacing holds on
every path. Errors name the request and the status only: an error body may repeat the bearer
token, so it is never read into a message. Hashes are lower case from here on.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

import httpx

from .decode import TRANSFER_TOPIC, raw_logs
from .model import RawLog
from .rpc import USDC, USER_AGENT

FIELDS = {
    "block": ["number", "hash", "timestamp"],
    "log": ["block_number", "block_hash", "transaction_hash", "log_index", "address", "data",
            "topic0", "topic1", "topic2", "topic3"],
}


class HyperSyncError(Exception):
    """HyperSync gave no usable answer."""


class HyperSyncRateLimited(HyperSyncError):
    """429 twice in a row."""


@contextmanager
def _usable(what: str) -> Iterator[None]:
    """A 200 answer that cannot be read is a HyperSyncError, which `run` treats as transient.

    Only the exception type goes into the message: the body may repeat the bearer token.
    """
    try:
        yield
    except (ValueError, KeyError, TypeError, IndexError, AttributeError) as e:
        raise HyperSyncError(f"hypersync {what}: unusable answer ({type(e).__name__})") from None


@dataclass(frozen=True)
class Page:
    logs: list[RawLog]
    blocks: dict[int, tuple[str, int]]  # block -> (hash, unix time), only blocks with logs
    next_block: int
    archive_height: int
    wire_bytes: int  # bytes received on the wire (gzip), not the decoded JSON


def pause_after(wire_bytes: int, elapsed_s: float, min_pause_s: float, max_mbps: float) -> float:
    """Seconds to wait after a response so the average rate stays under `max_mbps` (0 = no cap)."""
    if max_mbps <= 0:
        return min_pause_s
    return max(min_pause_s, wire_bytes * 8 / (max_mbps * 1e6) - elapsed_s)


class HyperSync:
    def __init__(
        self,
        url: str,
        token: str,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        min_pause_s: float = 3.0,
        max_mbps: float = 0.0,
        timeout_s: float = 60.0,
    ):
        self._url = url
        self._height_url = str(httpx.URL(url).join("height"))
        self._sleep, self._clock = sleep, clock
        self._min_pause_s, self._max_mbps = min_pause_s, max_mbps
        self._next_at: float | None = None
        self._client = httpx.Client(
            transport=transport, timeout=timeout_s,
            headers={"user-agent": USER_AGENT, "authorization": f"Bearer {token}"},
        )

    def _request(self, what: str, body: dict | None = None) -> httpx.Response:
        for attempt in range(2):
            if self._next_at is not None and (wait := self._next_at - self._clock()) > 0:
                self._sleep(wait)
            started = self._clock()
            try:
                if body is None:
                    r = self._client.get(self._height_url)
                else:
                    r = self._client.post(self._url, json=body)
            except httpx.HTTPError as e:
                self._next_at = self._clock() + self._min_pause_s
                raise HyperSyncError(f"hypersync {what}: {type(e).__name__}") from None
            elapsed = self._clock() - started
            self._next_at = self._clock() + pause_after(
                r.num_bytes_downloaded, elapsed, self._min_pause_s, self._max_mbps)
            if r.status_code != 429:
                break
            if attempt == 0:
                self._sleep(30.0)
        else:
            raise HyperSyncRateLimited(f"hypersync {what}: HTTP 429 twice")
        if r.status_code != 200:
            raise HyperSyncError(f"hypersync {what}: HTTP {r.status_code}")
        return r

    def height(self) -> int:
        r = self._request("height")
        with _usable("height"):
            return int(r.json()["height"])

    def page(self, from_block: int, to_block_excl: int) -> Page:
        body = {
            "from_block": from_block,
            "to_block": to_block_excl,
            "logs": [{"address": [USDC.lower()], "topics": [[TRANSFER_TOPIC]]}],
            "field_selection": FIELDS,
        }
        what = f"page [{from_block}, {to_block_excl})"
        r = self._request(what, body)
        with _usable(what):
            data = r.json()
            blocks = {
                int(b["number"]): (str(b["hash"]).lower(), int(str(b["timestamp"]), 16))
                for chunk in data.get("data") or [] for b in chunk.get("blocks") or []
            }
            return Page(
                logs=raw_logs(data),
                blocks=blocks,
                next_block=int(data["next_block"]),
                archive_height=int(data["archive_height"]),
                wire_bytes=r.num_bytes_downloaded,
            )

    def block_hash(self, n: int) -> str:
        body = {"from_block": n, "to_block": n + 1, "include_all_blocks": True,
                "field_selection": {"block": ["number", "hash"]}}
        r = self._request(f"block {n}", body)
        with _usable(f"block {n}"):
            for chunk in r.json().get("data") or []:
                for b in chunk.get("blocks") or []:
                    if int(b["number"]) == n:
                        return str(b["hash"]).lower()
        raise HyperSyncError(f"hypersync block {n}: not in the archive yet")
