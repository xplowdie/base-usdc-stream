"""HyperSync client: request shape, 429 rule, pacing, wire bytes, heights and block hashes."""

import gzip
import json
import pathlib

import httpx
import pytest

from usdc_stream.hypersync import HyperSync, HyperSyncError, HyperSyncRateLimited, pause_after

URL = "https://hs.example/query"
TOKEN = "TOKEN-very-secret"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
FIXTURE = pathlib.Path(__file__).parent.parent / "fixtures" / "hypersync_usdc.json"


class Server:
    def __init__(self, *replies: httpx.Response):
        self.replies = list(replies)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]


class Clock:
    def __init__(self):
        self.t, self.sleeps = 0.0, []

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.t += s


def client(server: Server, clock: Clock | None = None, **kw) -> HyperSync:
    clock = clock or Clock()
    return HyperSync(URL, TOKEN, transport=httpx.MockTransport(server),
                     sleep=clock.sleep, clock=lambda: clock.t, **kw)


def empty_page(next_block: int) -> httpx.Response:
    return httpx.Response(200, json={"data": [], "next_block": next_block, "archive_height": 999})


def test_hypersync_request_shape():
    server = Server(empty_page(200))
    page = client(server).page(100, 200)

    req = server.requests[0]
    body = json.loads(req.content)
    assert (body["from_block"], body["to_block"]) == (100, 200)  # to_block is exclusive
    assert body["logs"] == [{"address": ["0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"],
                             "topics": [[TRANSFER]]}]
    assert req.headers["authorization"] == f"Bearer {TOKEN}"
    assert req.headers["user-agent"].startswith("base-usdc-stream/")
    assert TOKEN not in req.content.decode()
    assert (page.logs, page.blocks, page.next_block, page.archive_height) == ([], {}, 200, 999)

    denied = Server(httpx.Response(401, text=f"bad token {TOKEN}"))
    with pytest.raises(HyperSyncError) as e:
        client(denied).page(100, 200)
    assert "401" in str(e.value) and TOKEN not in str(e.value)


def test_hypersync_429_then_ok_and_429_twice_raises():
    clock = Clock()
    server = Server(httpx.Response(429), empty_page(200))
    assert client(server, clock).page(100, 200).next_block == 200
    assert (len(server.requests), clock.sleeps) == (2, [30.0])

    clock = Clock()
    server = Server(httpx.Response(429))
    with pytest.raises(HyperSyncRateLimited):
        client(server, clock).page(100, 200)
    assert (len(server.requests), clock.sleeps) == (2, [30.0])


def test_pause_after():
    assert pause_after(5_000_000, 1.0, 3.0, 2.0) == 19.0
    assert pause_after(100_000, 1.0, 3.0, 2.0) == 3.0
    assert pause_after(5_000_000, 1.0, 3.0, 0) == 3.0


def test_pacing_between_every_request():
    clock = Clock()
    server = Server(httpx.Response(200, json={"height": 5}), empty_page(200), empty_page(300))
    hs = client(server, clock)

    hs.height()
    hs.page(100, 200)
    hs.page(200, 300)
    assert clock.sleeps == [3.0, 3.0]  # nothing before the first request, 3 s before each next


def test_page_counts_wire_bytes():
    raw = json.dumps({"data": [], "next_block": 200, "archive_height": 999,
                      "pad": "x" * 50_000}).encode()
    body = gzip.compress(raw)
    # a stream, as from the network: a Response built with content= is already read and counts 0
    server = Server(httpx.Response(200, stream=httpx.ByteStream(body),
                                   headers={"content-encoding": "gzip"}))

    page = client(server).page(100, 200)
    assert page.wire_bytes == len(body)
    assert page.wire_bytes < len(raw) / 10


def test_page_parses_fixture():
    data = json.loads(FIXTURE.read_text())
    page = client(Server(httpx.Response(200, json=data))).page(65555621, 65555641)

    assert (len(page.logs), page.next_block) == (256, 65555641)
    assert {log.block_number for log in page.logs} <= set(page.blocks)
    for log in page.logs:
        assert page.blocks[log.block_number][0] == log.block_hash
    assert all(h == h.lower() for h, _ in page.blocks.values())


def test_height_and_block_hash_lowercase():
    one_block = {"data": [{"blocks": [{"number": 1000, "hash": "0xABC"}]}],
                 "next_block": 1001, "archive_height": 65994225}
    server = Server(httpx.Response(200, json={"height": 65994239}),
                    httpx.Response(200, json=one_block))
    hs = client(server)

    assert hs.height() == 65994239
    assert str(server.requests[0].url) == "https://hs.example/height"
    assert hs.block_hash(1000) == "0xabc"
    body = json.loads(server.requests[1].content)
    assert (body["from_block"], body["to_block"], body["include_all_blocks"]) == (1000, 1001, True)


def test_block_hash_missing_raises():
    server = Server(empty_page(1000))
    with pytest.raises(HyperSyncError, match="1000"):
        client(server).block_hash(1000)


def test_network_error_hides_details():
    def down(request):
        raise httpx.ConnectError(f"cannot reach {request.url} with {TOKEN}", request=request)

    hs = HyperSync(URL, TOKEN, transport=httpx.MockTransport(down), sleep=lambda s: None)
    with pytest.raises(HyperSyncError) as e:
        hs.page(1, 2)
    assert TOKEN not in str(e.value) and e.value.__cause__ is None


@pytest.mark.parametrize("reply", [
    httpx.Response(200, text="<html>maintenance</html>"),                  # not JSON
    httpx.Response(200, json={"data": [], "archive_height": 9}),           # no next_block
    httpx.Response(200, json=["not", "an", "object"]),
    httpx.Response(200, json={"data": [{"blocks": [{"number": "x"}]}], "next_block": 2,
                              "archive_height": 9}),                       # a broken block
])
def test_unusable_answer_is_a_hypersync_error(reply):
    # a HyperSyncError is transient for `run` (the tick fails, watermarks stay); anything else
    # would end the process
    with pytest.raises(HyperSyncError, match=r"page \[1, 2\): unusable answer") as e:
        client(Server(reply)).page(1, 2)
    assert TOKEN not in str(e.value) and "maintenance" not in str(e.value)
    with pytest.raises(HyperSyncError, match="unusable answer"):
        client(Server(reply)).height()
    with pytest.raises(HyperSyncError):  # "unusable answer" or "not in the archive yet"
        client(Server(reply)).block_hash(1)
