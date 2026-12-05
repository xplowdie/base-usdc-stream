"""The work cycle on an in-memory chain: safe ingest, the finalize gate, reorgs, stops."""

import logging
import threading
from datetime import UTC, datetime

import pytest

from tests.world import World, block_hash, rig
from usdc_stream.heads import HeadState
from usdc_stream.hypersync import HyperSyncRateLimited
from usdc_stream.producer import ProduceError
from usdc_stream.rpc import RpcRefused
from usdc_stream.runner import CrossCheckError, RunConfig, Topics, run, tick

NOW = datetime(2026, 12, 4, 10, 0, tzinfo=UTC)  # 12:00 at UTC+2
CFG = RunConfig(topics=Topics("t.usdc.transfers", "t.blocks"))


def go(world, rpc, hs, producer, store, state=None, cfg=CFG, stop=None, now=NOW):
    return tick(state, rpc, hs, producer, store, now, cfg, stop)


def v(producer, version: int) -> list[dict]:
    return [m for m in producer.messages(".usdc.transfers") if m["version"] == version]


def test_first_start_saves_live_start():
    w = World({n: 1 for n in range(100, 200)}, safe=150, finalized=100)
    rpc, hs, producer, store, ch = rig(w)

    heads = go(w, rpc, hs, producer, store)

    assert heads == HeadState(safe=150, finalized=100, read_limit=150)
    assert ch.watermarks == {"live_start": 150, "safe": 150}
    assert [m["block_number"] for m in producer.messages(".usdc.transfers")] == [150]


def test_fetch_stats_one_row_per_page():
    w = World({n: 1 for n in range(100, 190)}, safe=189, finalized=50, hs_span=30)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    assert [(k, a, b, logs) for k, a, b, _, logs in ch.fetch_stats] == [
        ("safe", 100, 130, 30), ("safe", 130, 160, 30), ("safe", 160, 190, 30)]
    assert all(wire > 0 for *_, wire, _ in ch.fetch_stats)


def test_page_without_logs_advances_watermark():
    w = World({}, safe=199, finalized=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    assert ch.watermarks["safe"] == 199
    assert producer.sent == []
    assert len(ch.fetch_stats) == 1


def test_paginates_until_to_block():
    w = World({n: 2 for n in range(100, 200)}, safe=199, finalized=50, hs_span=30)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    assert [(r["from_block"], r["to_block"]) for r in w.hs_requests] == [
        (100, 200), (130, 200), (160, 200), (190, 200)]
    keys = [(m["block_number"], m["log_index"]) for m in producer.messages(".usdc.transfers")]
    assert keys == [(n, i) for n in range(100, 200) for i in range(2)]
    assert ch.watermarks["safe"] == 199
    assert w.sleeps and all(s >= 3.0 for s in w.sleeps)  # paced between requests


def test_no_watermark_without_ack():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    producer.fail_topics = {"t.usdc.transfers"}

    with pytest.raises(ProduceError):
        go(w, rpc, hs, producer, store)
    assert ch.watermarks["safe"] == 99


def test_rpc_refused_no_advance():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    w.rpc_refuse = True

    with pytest.raises(RpcRefused):
        go(w, rpc, hs, producer, store)
    assert (ch.watermarks["safe"], ch.watermarks["finalized"]) == (99, 99)
    assert w.hs_requests == [] and producer.sent == []


def test_cross_check_mismatch_sends_nothing():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    w.rpc_hash[150] = block_hash(150, "f")

    with pytest.raises(CrossCheckError, match="150"):
        go(w, rpc, hs, producer, store)
    assert v(producer, 3) == [] and v(producer, 2) == []
    assert ch.watermarks["finalized"] == 99


def test_cross_check_ignores_hex_case():
    # the fake RPC and HyperSync both send upper-case hex; equal hashes must still match
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)
    assert ch.watermarks["finalized"] == 150
    assert all(m["block_hash"] == m["block_hash"].lower() for m in producer.messages())


def test_gate_waits_for_clickhouse():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    ch.hold = True  # the Kafka engine in ClickHouse is behind

    state = go(w, rpc, hs, producer, store)
    assert v(producer, 3) == [] and ch.watermarks["finalized"] == 99

    ch.consume()
    go(w, rpc, hs, producer, store, state)
    assert [m["block_number"] for m in v(producer, 3)] == list(range(100, 151))
    assert ch.watermarks["finalized"] == 150


def test_gate_not_stuck_on_empty_tail():
    # transfers up to 155, the last safe blocks 156..199 are empty
    w = World({n: 1 for n in range(100, 156)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)
    assert ch.watermarks["finalized"] == 150


def test_long_outage_safe_then_finalized():
    w = World({n: 1 for n in range(100, 10_101, 10)}, safe=10_100, finalized=10_000, hs_span=1000)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    states = [m["version"] for m in producer.messages(".usdc.transfers")]
    first_v3 = states.index(3)
    assert set(states[:first_v3]) == {1} and set(states[first_v3:]) == {3}
    assert max(m["block_number"] for m in v(producer, 1)) == 10_100
    assert max(m["block_number"] for m in v(producer, 3)) == 10_000
    assert v(producer, 2) == []  # paging the finalized range never deletes what lies past a page
    assert (ch.watermarks["safe"], ch.watermarks["finalized"]) == (10_100, 10_000)
    assert store.safe_rows_below(10_001) == 0


def test_no_progress_page_stops():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    w.hs_stall = True

    go(w, rpc, hs, producer, store)
    assert ch.watermarks["safe"] == 99
    assert len(w.hs_requests) == 1 and producer.sent == []


def test_safe_block_messages():
    w = World({101: 2, 103: 1}, safe=104, finalized=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    blocks = producer.messages(".blocks")
    assert [(m["block_number"], m["block_hash"], m["status"], m["version"]) for m in blocks] == [
        (101, block_hash(101), "safe", 1), (103, block_hash(103), "safe", 1)]


def test_reorg_through_tick():
    w = World({n: 2 for n in range(100, 130)}, safe=109, finalized=90)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    state = go(w, rpc, hs, producer, store)  # safe on fork a, nothing final yet
    assert ch.watermarks["finalized"] == 99

    w.reorg(105, "b", logs=1)  # block 105 is now on hash b with one transfer
    w.safe, w.finalized = 120, 109
    go(w, rpc, hs, producer, store, state)

    assert [(m["log_index"], m["block_hash"], m["state"])
            for m in ch.live_transfers() if m["block_number"] == 105] == [
        (0, block_hash(105, "b"), "finalized")]
    assert ch.block_status()[(105, block_hash(105))] == "orphaned"
    assert ch.block_status()[(105, block_hash(105, "b"))] == "finalized"
    assert len(v(producer, 2)) == 2
    assert store.safe_rows_below(110) == 0


def test_reorg_retry_after_blocks_topic_fails():
    w = World({n: 1 for n in range(100, 130)}, safe=109, finalized=90)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    state = go(w, rpc, hs, producer, store)
    w.reorg(105, "b", logs=1)
    w.safe, w.finalized = 120, 109

    producer.fail_topics = {"t.blocks"}
    with pytest.raises(ProduceError):
        go(w, rpc, hs, producer, store, state)
    assert v(producer, 3) == [] and ch.watermarks["finalized"] == 99

    producer.fail_topics = set()
    go(w, rpc, hs, producer, store, state)
    assert ch.block_status()[(105, block_hash(105))] == "orphaned"
    assert ch.watermarks["finalized"] == 109


def test_stop_between_pages():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150, hs_span=30)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    stop = threading.Event()
    producer.after_send = lambda topic, msgs: stop.set()

    go(w, rpc, hs, producer, store, stop=stop)

    assert ch.watermarks["safe"] == 129  # the page in flight is finished and recorded
    assert len(w.hs_requests) == 1 and v(producer, 3) == []


def test_quiet_window_skips_tick():
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    cfg = RunConfig(topics=CFG.topics, quiet_window="11:30-12:30")

    prev = HeadState(safe=150, finalized=120, read_limit=150)
    assert go(w, rpc, hs, producer, store, state=prev, cfg=cfg) == prev
    assert rpc.calls == 0 and w.hs_requests == []


def test_invariant_warns_on_safe_rows_below_finalized(caplog):
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)
    ch.deliver("t.usdc.transfers", [{"block_number": 90, "log_index": 0, "block_hash": "0x1",
                                     "state": "safe", "version": 1, "is_deleted": 0}])
    ch.watermarks["finalized"] = 99

    with caplog.at_level(logging.WARNING):
        go(w, rpc, hs, producer, store)
    assert "1 safe rows below" in caplog.text


def test_sigterm_finishes_tick():
    stop = threading.Event()
    ticks: list[str] = []

    def one_tick(state):
        ticks.append("start")
        stop.set()  # SIGTERM arrives in the middle of the tick
        ticks.append("end")
        return state

    run(one_tick, stop, poll_seconds=60)
    assert ticks == ["start", "end"]


def test_run_survives_a_failed_tick(caplog):
    stop = threading.Event()
    calls = []

    def flaky(state):
        calls.append(1)
        if len(calls) == 1:
            raise RpcRefused("rpc eth_getBlockByNumber: refused twice (HTTP 429)")
        stop.set()
        return state

    run(flaky, stop, poll_seconds=0)
    assert len(calls) == 2 and "refused twice" in caplog.text


def finalized_blocks(producer) -> list[int]:
    return [m["block_number"] for m in producer.messages(".blocks") if m["status"] == "finalized"]


def test_pages_that_overshoot_to_block_are_clipped():
    # HyperSync may answer past `to_block`: nothing beyond it is sent, no watermark passes it
    w = World({n: 1 for n in range(100, 260)}, safe=199, finalized=150, hs_overshoot=50)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    go(w, rpc, hs, producer, store)

    assert [m["block_number"] for m in v(producer, 1)] == list(range(100, 200))
    assert [m["block_number"] for m in v(producer, 3)] == list(range(100, 151))
    assert finalized_blocks(producer) == list(range(100, 151))
    assert v(producer, 2) == []
    assert (ch.watermarks["safe"], ch.watermarks["finalized"]) == (199, 150)


def test_gate_holds_when_clickhouse_has_rows_up_to_exactly_f():
    # "strictly above": a safe row at f itself does not prove that f's whole block was read
    w = World({n: 1 for n in range(100, 151)}, safe=199, finalized=150)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    state = go(w, rpc, hs, producer, store)
    assert v(producer, 3) == [] and ch.watermarks["finalized"] == 99

    w.logs[205], w.safe = 1, 210  # a later transfer arrives
    go(w, rpc, hs, producer, store, state)
    assert ch.watermarks["finalized"] == 150


def test_finalized_watermark_moves_page_by_page():
    # Kafka fails on the second finalized page: the watermark stays at the end of the first
    w = World({n: 1 for n in range(100, 200)}, safe=199, finalized=150, hs_span=20)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    def fail_after_first_v3(topic, msgs):
        if topic.endswith(".usdc.transfers") and any(m["version"] == 3 for m in msgs):
            producer.fail_topics = {"t.blocks"}

    producer.after_send = fail_after_first_v3
    with pytest.raises(ProduceError):
        go(w, rpc, hs, producer, store)
    assert ch.watermarks["finalized"] == 119
    assert [m["block_number"] for m in v(producer, 3)] == list(range(100, 120))

    producer.after_send, producer.fail_topics = None, set()
    go(w, rpc, hs, producer, store, HeadState(199, 150, 199))
    assert ch.watermarks["finalized"] == 150


def test_hypersync_429_on_the_second_page_keeps_the_first():
    w = World({n: 1 for n in range(100, 190)}, safe=189, finalized=50, hs_span=30)
    rpc, hs, producer, store, ch = rig(w, started_at=100)

    def rate_limit_after_first_page(topic, msgs):
        if topic.endswith(".usdc.transfers") and producer.after_send is not None:
            w.hs_429, producer.after_send = 2, None

    producer.after_send = rate_limit_after_first_page
    with pytest.raises(HyperSyncRateLimited):
        go(w, rpc, hs, producer, store)
    assert ch.watermarks["safe"] == 129

    go(w, rpc, hs, producer, store, HeadState(189, 50, 189))
    assert [m["block_number"] for m in v(producer, 1)] == list(range(100, 190))  # each once
    assert ch.watermarks["safe"] == 189
