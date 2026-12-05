"""Backfill: finalized history straight as v3, resumable, stopped by the quiet window."""

from datetime import UTC, datetime, timedelta

import pytest

from tests.world import World, rig
from usdc_stream.backfill import backfill
from usdc_stream.hypersync import HyperSyncRateLimited
from usdc_stream.runner import Topics
from usdc_stream.store import is_covered

TOPICS = Topics("t.usdc.transfers", "t.blocks")
NOON = datetime(2026, 12, 4, 10, 0, tzinfo=UTC)  # 12:00 at UTC+2


def flowing(world, live_start=1000, finalized=1099):
    """A rig where the live flow started at `live_start` and finalized up to `finalized`."""
    rpc, hs, producer, store, ch = rig(world)
    ch.watermarks.update(live_start=live_start, safe=finalized + 50, finalized=finalized)
    return hs, producer, store, ch


def go(hs, producer, store, from_block, to_block_excl=None, now_fn=lambda: NOON,
       quiet_window=None, stop=None):
    return backfill(from_block, to_block_excl, hs=hs, producer=producer, store=store,
                    now_fn=now_fn, quiet_window=quiet_window, topics=TOPICS, stop=stop)


def test_backfill_defaults_to_live_start():
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)

    report = go(hs, producer, store, 900)

    assert (w.hs_requests[0]["from_block"], w.hs_requests[0]["to_block"]) == (900, 1000)
    assert (report.rows, report.next_block, report.stopped) == (100, 1000, None)
    assert ch.coverage == [(900, 1000, "backfill")]
    assert ch.watermarks["backfill"] == 999


def test_backfill_sends_finalized_rows_and_blocks():
    w = World({901: 2, 905: 1}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)

    go(hs, producer, store, 900)

    assert {(m["state"], m["version"]) for m in producer.messages(".usdc.transfers")} == {
        ("finalized", 3)}
    assert [(m["block_number"], m["status"]) for m in producer.messages(".blocks")] == [
        (901, "finalized"), (905, "finalized")]
    assert store.safe_rows_below(10_000) == 0


def test_backfill_refuses_above_finalized():
    w = World({}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w, live_start=1000, finalized=1099)
    with pytest.raises(ValueError, match="1100"):
        go(hs, producer, store, 900, to_block_excl=1101)

    hs, producer, store, ch = rig(w)[1:]  # the flow never ran: nothing is known to be final
    with pytest.raises(ValueError, match="finalized"):
        go(hs, producer, store, 900, to_block_excl=1000)
    with pytest.raises(ValueError, match="live_start"):
        go(hs, producer, store, 900)
    assert w.hs_requests == []


def test_backfill_refuses_empty_range():
    w = World({}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    with pytest.raises(ValueError):
        go(hs, producer, store, 1000)


def test_backfill_stops_at_quiet_window():
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099, hs_span=30)
    hs, producer, store, ch = flowing(w)
    clock = iter([NOON, NOON + timedelta(hours=7)])  # the second page would start at 19:00

    report = go(hs, producer, store, 900, now_fn=lambda: next(clock), quiet_window="18:45-20:30")

    assert (report.stopped, report.next_block, report.rows) == ("quiet_window", 930, 30)
    assert ch.watermarks["backfill"] == 929
    assert ch.coverage == []


def test_backfill_resumes():
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099, hs_span=30)
    hs, producer, store, ch = flowing(w)
    clock = iter([NOON, NOON + timedelta(hours=7)])
    go(hs, producer, store, 900, now_fn=lambda: next(clock), quiet_window="18:45-20:30")

    report = go(hs, producer, store, 900, quiet_window="18:45-20:30")

    assert [r["from_block"] for r in w.hs_requests] == [900, 930, 960, 990]
    blocks = [m["block_number"] for m in producer.messages(".usdc.transfers")]
    assert blocks == list(range(900, 1000))  # every row exactly once over both runs
    assert (report.stopped, report.next_block) == (None, 1000)
    assert ch.coverage == [(900, 1000, "backfill")]


def test_backfill_watermark_of_another_range_is_ignored():
    w = World({n: 1 for n in range(800, 1000)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    ch.watermarks["backfill"] = 999  # an earlier backfill of [900, 1000) finished

    go(hs, producer, store, 800, to_block_excl=900)
    assert (w.hs_requests[0]["from_block"], w.hs_requests[0]["to_block"]) == (800, 900)
    assert ch.coverage == [(800, 900, "backfill")]


def test_repair_inside_a_finished_backfill_resends_v3():
    # the README's repair path: blocks of an earlier, finished backfill sent again as v3
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    go(hs, producer, store, 900)
    sent = len(producer.messages(".usdc.transfers"))

    report = go(hs, producer, store, 950, to_block_excl=960)

    assert (w.hs_requests[-1]["from_block"], w.hs_requests[-1]["to_block"]) == (950, 960)
    again = producer.messages(".usdc.transfers")[sent:]
    assert [(m["block_number"], m["version"]) for m in again] == [(n, 3) for n in range(950, 960)]
    assert (report.rows, report.stopped) == (10, None)


def test_backfill_sends_a_finished_range_again():
    # only a run that stopped before its end resumes; a finished range sent again is sent whole
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    go(hs, producer, store, 900)
    sent = len(producer.messages(".usdc.transfers"))

    report = go(hs, producer, store, 900)  # the same range again

    assert w.hs_requests[-1]["from_block"] == 900
    assert (report.rows, report.next_block, report.stopped) == (100, 1000, None)
    assert len(producer.messages(".usdc.transfers")) == sent + 100


def test_backfill_range_crossing_an_earlier_one_is_sent_whole():
    # the block after the earlier run's watermark (1000) lies inside [950, 1050): still from 950
    w = World({n: 1 for n in range(900, 1050)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    go(hs, producer, store, 900, to_block_excl=1000)

    report = go(hs, producer, store, 950, to_block_excl=1050)

    assert (w.hs_requests[-1]["from_block"], w.hs_requests[-1]["to_block"]) == (950, 1050)
    assert (report.rows, report.stopped) == (100, None)


def test_a_run_ended_before_its_first_page_takes_no_other_runs_place():
    # run 1 stops after one page; run 2 (another start) ends before its first page; run 2 again
    # must send its whole range, not resume at run 1's watermark (coverage would then be false)
    w = World({n: 1 for n in range(800, 1000)}, safe=1149, finalized=1099, hs_span=30)
    hs, producer, store, ch = flowing(w)
    evening = NOON + timedelta(hours=7)  # 19:00 at UTC+2, inside the window
    clock = iter([NOON, evening])
    go(hs, producer, store, 900, now_fn=lambda: next(clock), quiet_window="18:45-20:30")
    assert ch.watermarks["backfill"] == 929
    report = go(hs, producer, store, 800, now_fn=lambda: evening, quiet_window="18:45-20:30")
    assert (report.stopped, report.pages) == ("quiet_window", 0)

    report = go(hs, producer, store, 800, quiet_window="18:45-20:30")

    assert w.hs_requests[1]["from_block"] == 800
    assert (report.rows, report.stopped) == (200, None)
    blocks = sorted(m["block_number"] for m in producer.messages(".usdc.transfers"))
    assert set(blocks) == set(range(800, 1000))


class Killed(BaseException):
    """The process dies here."""


class DiesAfterAWatermark:
    """A store whose process is killed right after its first watermark write reached ClickHouse."""

    def __init__(self, store):
        self._store = store

    def __getattr__(self, name):
        return getattr(self._store, name)

    def set_watermark(self, name, block):
        self._store.set_watermark(name, block)
        raise Killed

    def set_watermarks(self, blocks):
        self._store.set_watermarks(blocks)
        raise Killed


def test_a_run_killed_after_its_first_page_leaves_no_mixed_watermarks():
    # run 1 [900, 1000) stops at 929; run 2 [950, 1050) is killed right after its first page's
    # watermark write; run 1 again must not resume at run 2's block (it would skip 930-949)
    w = World({n: 1 for n in range(900, 1050)}, safe=1149, finalized=1099, hs_span=30)
    hs, producer, store, ch = flowing(w)
    clock = iter([NOON, NOON + timedelta(hours=7)])
    go(hs, producer, store, 900, now_fn=lambda: next(clock), quiet_window="18:45-20:30")
    with pytest.raises(Killed):
        go(hs, producer, DiesAfterAWatermark(store), 950, to_block_excl=1050)
    sent = len(producer.messages(".usdc.transfers"))

    report = go(hs, producer, store, 900)

    again = {m["block_number"] for m in producer.messages(".usdc.transfers")[sent:]}
    assert set(range(930, 1000)) <= again
    assert report.stopped is None


def test_backfill_no_progress_page_stops():
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099)
    hs, producer, store, ch = flowing(w)
    w.hs_stall = True

    report = go(hs, producer, store, 900)
    assert (report.stopped, report.next_block, report.rows) == ("no_progress", 900, 0)
    assert ch.coverage == [] and "backfill" not in ch.watermarks


def test_coverage_gap_detected():
    backfilled = [(100, 200)]
    assert is_covered(backfilled + [(201, 260)], 100, 250) is False  # live_start = 201
    assert is_covered(backfilled + [(200, 260)], 100, 250) is True   # live_start = 200
    assert is_covered(backfilled + [(200, 240)], 100, 250) is False  # finalized only to 239
    assert is_covered([(150, 200), (100, 160)], 100, 200) is True    # order and overlap
    assert is_covered([], 5, 5) is True  # an empty interval


def test_backfill_clips_an_overshoot():
    w = World({n: 1 for n in range(900, 1100)}, safe=1149, finalized=1099, hs_overshoot=50)
    hs, producer, store, ch = flowing(w)

    report = go(hs, producer, store, 900)

    assert [m["block_number"] for m in producer.messages(".usdc.transfers")] == list(
        range(900, 1000))
    assert [m["block_number"] for m in producer.messages(".blocks")] == list(range(900, 1000))
    assert (ch.watermarks["backfill"], report.next_block) == (999, 1000)


def test_backfill_429_on_the_second_page_keeps_the_first():
    w = World({n: 1 for n in range(900, 1000)}, safe=1149, finalized=1099, hs_span=30)
    hs, producer, store, ch = flowing(w)

    def rate_limit_after_first_page(topic, msgs):
        if topic.endswith(".usdc.transfers") and producer.after_send is not None:
            w.hs_429, producer.after_send = 2, None

    producer.after_send = rate_limit_after_first_page
    with pytest.raises(HyperSyncRateLimited):
        go(hs, producer, store, 900)
    assert ch.watermarks["backfill"] == 929 and ch.coverage == []

    go(hs, producer, store, 900)  # the same command resumes
    blocks = [m["block_number"] for m in producer.messages(".usdc.transfers")]
    assert blocks == list(range(900, 1000))  # each once
    assert ch.coverage == [(900, 1000, "backfill")]
