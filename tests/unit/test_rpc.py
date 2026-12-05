"""Base RPC: tagged heads, block hashes, USDC calls pinned to a block, and the refusal rule."""

import json

import httpx
import pytest

from usdc_stream.rpc import USDC, Rpc, RpcError, RpcRefused

URL = "https://rpc.example/v2/SECRETKEY"


class Node:
    """A fake JSON-RPC node: `replies` are served in order, then the last one forever."""

    def __init__(self, *replies: httpx.Response):
        self.replies = list(replies)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]

    def bodies(self) -> list[dict]:
        return [json.loads(r.content) for r in self.requests]


def ok(result) -> httpx.Response:
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})


def rpc(node: Node, sleeps: list | None = None) -> Rpc:
    return Rpc(URL, transport=httpx.MockTransport(node),
               sleep=(sleeps.append if sleeps is not None else lambda s: None))


def test_rpc_429_then_ok():
    sleeps: list[float] = []
    node = Node(httpx.Response(429), ok({"number": "0x64", "hash": "0x" + "11" * 32}))

    assert rpc(node, sleeps).block_hash(100) == "0x" + "11" * 32
    assert (len(node.requests), sleeps) == (2, [1.0])


def test_rpc_cloudflare_challenge_refused():
    challenge = httpx.Response(
        403, headers={"content-type": "text/html", "cf-mitigated": "challenge"},
        text="<html><title>Just a moment...</title></html>",
    )
    node = Node(challenge)

    with pytest.raises(RpcRefused):
        rpc(node).block_hash(100)
    assert len(node.requests) == 2


def test_html_page_with_200_counts_as_challenge():
    node = Node(httpx.Response(200, headers={"content-type": "text/html"}, text="<html></html>"))
    with pytest.raises(RpcRefused):
        rpc(node).block_hash(100)
    assert len(node.requests) == 2


def test_head_numbers_and_block_hash():
    node = Node(ok({"number": "0x64", "hash": "0xs"}), ok({"number": "0x32", "hash": "0xf"}),
                ok({"number": "0x7", "hash": "0x" + "22" * 32}))
    r = rpc(node)

    assert r.head_numbers() == (100, 50)
    assert r.block_hash(7) == "0x" + "22" * 32
    assert [(b["method"], b["params"]) for b in node.bodies()] == [
        ("eth_getBlockByNumber", ["safe", False]),
        ("eth_getBlockByNumber", ["finalized", False]),
        ("eth_getBlockByNumber", ["0x7", False]),
    ]
    assert node.requests[0].headers["user-agent"].startswith("base-usdc-stream/")


def test_total_supply_decodes():
    node = Node(ok("0x" + f"{2**255 + 5:064x}"))

    assert rpc(node).total_supply(50_400_000) == 2**255 + 5
    assert node.bodies()[0]["method"] == "eth_call"
    assert node.bodies()[0]["params"] == [{"to": USDC, "data": "0x18160ddd"}, hex(50_400_000)]


def test_balance_of_pins_block():
    holder = "0x" + "Ab" * 20
    node = Node(ok("0x" + f"{123:064x}"))

    assert rpc(node).balance_of(holder, 39_000_000) == 123
    call, block = node.bodies()[0]["params"]
    assert block == hex(39_000_000)
    assert call == {"to": USDC, "data": "0x70a08231" + "0" * 24 + "ab" * 20}


def test_json_rpc_error_raises():
    error = {"code": -32000, "message": "header not found"}
    node = Node(httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": error}))
    with pytest.raises(RpcError, match="-32000"):
        rpc(node).total_supply(1)
    assert len(node.requests) == 1


def test_errors_do_not_leak_the_url():
    def down(request):
        raise httpx.ConnectTimeout("timed out", request=request)

    r = Rpc(URL, transport=httpx.MockTransport(down), sleep=lambda s: None)
    with pytest.raises(RpcError) as e:
        r.head_numbers()
    assert "SECRETKEY" not in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__

    with pytest.raises(RpcError) as e:
        rpc(Node(httpx.Response(500, text="oops at " + URL))).head_numbers()
    assert "SECRETKEY" not in str(e.value)


@pytest.mark.parametrize("reply, call", [
    (httpx.Response(200, json={"jsonrpc": "2.0", "id": 1}), lambda r: r.head_numbers()),  # none
    (httpx.Response(200, json=[1, 2]), lambda r: r.head_numbers()),                       # a list
    (ok({"hash": "0xab"}), lambda r: r.head_numbers()),                     # a block without number
    (ok({"number": "0x1"}), lambda r: r.block_hash(1)),                     # a block without hash
    (ok({"number": "0x1", "hash": None}), lambda r: r.block_hash(1)),       # a null hash
    (ok(None), lambda r: r.total_supply(5)),                                # eth_call null
    (ok("0x"), lambda r: r.total_supply(5)),                                # eth_call empty
])
def test_unusable_answer_is_an_rpc_error(reply, call):
    # an RpcError is transient for `run`; a KeyError or TypeError would end the process
    with pytest.raises(RpcError, match="unusable answer") as e:
        call(rpc(Node(reply)))
    assert "SECRETKEY" not in str(e.value)
