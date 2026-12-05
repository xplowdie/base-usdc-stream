"""Base JSON-RPC: tagged heads, block hashes, and USDC calls pinned to a block.

Refusal rule: on 429, 403 or a Cloudflare challenge page (HTML instead of JSON), one retry after
1 s, then RpcRefused. Other failures raise RpcError at once. Errors name the method and the
cause only: the URL can carry a provider key, so it never reaches a message or a traceback.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import httpx

USER_AGENT = "base-usdc-stream/0.1.0"
USDC = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
TOTAL_SUPPLY = "0x18160ddd"
BALANCE_OF = "0x70a08231"


class RpcError(Exception):
    """The node gave no usable answer."""


class RpcRefused(RpcError):
    """Rate limited or challenged twice in a row."""


@contextmanager
def _usable(what: str) -> Iterator[None]:
    """A 200 answer that cannot be read is an RpcError, which `run` treats as transient."""
    try:
        yield
    except (ValueError, KeyError, TypeError, IndexError, AttributeError) as e:
        raise RpcError(f"rpc {what}: unusable answer ({type(e).__name__})") from None


def _refused(r: httpx.Response) -> bool:
    html = r.headers.get("content-type", "").startswith("text/html")
    return r.status_code in (403, 429) or "cf-mitigated" in r.headers or html


class Rpc:
    def __init__(
        self,
        url: str,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        timeout_s: float = 20.0,
    ):
        self._url = url
        self._sleep = sleep
        self._client = httpx.Client(
            transport=transport, timeout=timeout_s, headers={"user-agent": USER_AGENT}
        )

    def _call(self, method: str, params: list):
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        for attempt in range(2):
            try:
                r = self._client.post(self._url, json=body)
            except httpx.HTTPError as e:
                raise RpcError(f"rpc {method}: {type(e).__name__}") from None
            if not _refused(r):
                break
            if attempt == 0:
                self._sleep(1.0)
        else:
            raise RpcRefused(f"rpc {method}: refused twice (HTTP {r.status_code})")
        if r.status_code != 200:
            raise RpcError(f"rpc {method}: HTTP {r.status_code}")
        try:
            reply = r.json()
        except ValueError:
            raise RpcError(f"rpc {method}: the answer is not JSON") from None
        with _usable(method):
            if "error" in reply:
                err = reply["error"]
                raise RpcError(f"rpc {method}: {err.get('code')} {str(err.get('message'))[:200]}")
            return reply["result"]

    def _block(self, tag: str) -> dict:
        block = self._call("eth_getBlockByNumber", [tag, False])
        if block is None:
            raise RpcError(f"rpc eth_getBlockByNumber: no block {tag}")
        return block

    def head_numbers(self) -> tuple[int, int]:
        """(safe, finalized) block numbers."""
        safe, finalized = self._block("safe"), self._block("finalized")
        with _usable("eth_getBlockByNumber"):
            return int(safe["number"], 16), int(finalized["number"], 16)

    def block_hash(self, n: int) -> str:
        block = self._block(hex(n))
        with _usable("eth_getBlockByNumber"):
            if not isinstance(block_hash := block["hash"], str):
                raise TypeError(type(block_hash).__name__)
            return block_hash

    def _usdc_call(self, data: str, block: int) -> int:
        result = self._call("eth_call", [{"to": USDC, "data": data}, hex(block)])
        with _usable("eth_call"):
            return int(result, 16)

    def total_supply(self, block: int) -> int:
        return self._usdc_call(TOTAL_SUPPLY, block)

    def balance_of(self, addr: str, block: int) -> int:
        return self._usdc_call(BALANCE_OF + "0" * 24 + addr.lower().removeprefix("0x"), block)
