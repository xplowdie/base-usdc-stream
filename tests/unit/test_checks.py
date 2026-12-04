"""Supply reconciliation: totalSupply(b2) - totalSupply(b1) against Σmint - Σburn in (b1, b2]."""

import pytest

from tests.world import FakeClickHouse, FakeStore
from usdc_stream.checks import BalanceCheck, SupplyCheck, reconcile_balances, reconcile_supply
from usdc_stream.messages import deletion_message, transfer_message
from usdc_stream.model import StoredKey, TransferRow
from usdc_stream.store import span_start

ZERO = "0x" + "0" * 40
HOLDER = "0x" + "1" * 40
ENDS = {"mint": (ZERO, HOLDER), "burn": (HOLDER, ZERO), "transfer": (HOLDER, HOLDER)}


class SupplyRpc:
    def __init__(self, supply: dict[int, int], balances: dict[tuple[str, int], int] | None = None):
        self.supply, self.calls = supply, []
        self.balances, self.balance_calls = balances or {}, []

    def total_supply(self, block: int) -> int:
        self.calls.append(block)
        return self.supply[block]

    def balance_of(self, addr: str, block: int) -> int:
        self.balance_calls.append((addr, block))
        return self.balances[(addr.lower(), block)]


def held(*rows, live_start=100, finalized=200, deleted=()) -> FakeStore:
    """The flow covers [live_start, finalized + 1); rows are (block, kind, value, state).

    `deleted` blocks get a tombstone for log 0 after their row, as a reorg would send.
    """
    ch = FakeClickHouse()
    ch.watermarks.update(live_start=live_start, safe=finalized, finalized=finalized)
    for n, kind, value, state in rows:
        src, dst = ENDS[kind]
        row = TransferRow(block_number=n, block_hash=f"0x{n:x}", block_time=0, log_index=0,
                          tx_hash="0x", from_addr=src, to_addr=dst, value=value, kind=kind)
        ch.deliver("t.usdc.transfers", [transfer_message(row, state, 0)])
    for n in deleted:
        ch.deliver("t.usdc.transfers", [deletion_message(StoredKey(n, 0, f"0x{n:x}"), 0)])
    return FakeStore(ch)


def test_reconcile_exact():
    store = held((110, "mint", 999, "finalized"),     # at b1: before the interval
                 (120, "mint", 300, "finalized"),
                 (130, "burn", 100, "finalized"),
                 (135, "transfer", 5_000, "finalized"),  # moves no supply
                 (140, "mint", 77, "safe"),           # removed by a reorg
                 (150, "mint", 100, "finalized"),     # at b2: inside
                 (151, "mint", 999, "finalized"),     # after b2
                 deleted=(140,))
    rpc = SupplyRpc({110: 1000, 150: 1300})

    assert reconcile_supply(rpc, store, 110, 150) == SupplyCheck(
        delta_supply=300, net_issuance=300, diff=0)


def test_reconcile_negative_net():
    # more burned than minted: the supply shrinks and the sums must not wrap
    store = held((120, "mint", 200, "finalized"), (130, "burn", 500, "finalized"))
    rpc = SupplyRpc({110: 1000, 150: 700})

    assert reconcile_supply(rpc, store, 110, 150) == SupplyCheck(
        delta_supply=-300, net_issuance=-300, diff=0)


def test_reconcile_reports_a_gap():
    store = held((120, "mint", 250, "finalized"))
    rpc = SupplyRpc({110: 1000, 150: 1300})

    assert reconcile_supply(rpc, store, 110, 150).diff == 50


def test_reconcile_joins_backfill_and_flow():
    store = held((60, "mint", 40, "finalized"), (120, "burn", 10, "finalized"))
    store.ch.coverage.append((40, 100, "backfill"))
    rpc = SupplyRpc({50: 1000, 150: 1030})

    assert reconcile_supply(rpc, store, 50, 150).diff == 0


def test_reconcile_refuses_above_finalized():
    store, rpc = held(finalized=200), SupplyRpc({})

    with pytest.raises(ValueError, match="above the finalized watermark 200"):
        reconcile_supply(rpc, store, 150, 201)
    assert rpc.calls == []


def test_reconcile_refuses_uncovered():
    store, rpc = held(live_start=100), SupplyRpc({})

    with pytest.raises(ValueError, match=r"\[51, 151\) is not covered"):
        reconcile_supply(rpc, store, 50, 150)
    assert rpc.calls == []


def test_reconcile_refuses_empty_range():
    store, rpc = held(), SupplyRpc({})

    with pytest.raises(ValueError, match="empty"):
        reconcile_supply(rpc, store, 150, 150)
    assert rpc.calls == []


def test_reconcile_refuses_before_anything_finalized():
    store, rpc = FakeStore(FakeClickHouse()), SupplyRpc({})

    with pytest.raises(ValueError, match="nothing finalized"):
        reconcile_supply(rpc, store, 110, 150)
    assert rpc.calls == []


def test_span_start():
    assert span_start([(40, 100), (100, 201)], 201) == 40       # backfill meets the flow
    assert span_start([(100, 201), (40, 100)], 201) == 40       # order does not matter
    assert span_start([(40, 90), (100, 201)], 201) == 100       # a gap stops it
    assert span_start([(40, 120), (100, 201)], 201) == 40       # overlap
    assert span_start([(40, 100)], 201) is None                 # 200 itself not covered
    assert span_start([], 201) is None


A, B, C = ("0x" + c * 40 for c in "abc")


def moved(*rows, live_start=100, finalized=200, deleted=()) -> FakeStore:
    """Like `held`, with explicit ends: rows are (block, from, to, value)."""
    ch = FakeClickHouse()
    ch.watermarks.update(live_start=live_start, safe=finalized, finalized=finalized)
    for n, src, dst, value in rows:
        kind = "mint" if src == ZERO else "burn" if dst == ZERO else "transfer"
        row = TransferRow(block_number=n, block_hash=f"0x{n:x}", block_time=0, log_index=0,
                          tx_hash="0x", from_addr=src, to_addr=dst, value=value, kind=kind)
        state = "safe" if n in deleted else "finalized"  # a reorg can only remove a safe row
        ch.deliver("t.usdc.transfers", [transfer_message(row, state, 0)])
    for n in deleted:
        ch.deliver("t.usdc.transfers", [deletion_message(StoredKey(n, 0, f"0x{n:x}"), 0)])
    return FakeStore(ch)


def test_balance_exact():
    store = moved((110, B, A, 7),       # at b1: before the interval
                  (120, B, A, 300),
                  (130, A, C, 100),
                  (140, ZERO, A, 50),   # a mint to A
                  (145, A, A, 999),     # to itself: no change
                  (148, B, A, 77),      # removed by a reorg
                  (151, B, A, 5),       # after b2
                  deleted=(148,))
    rpc = SupplyRpc({}, {(A, 110): 1000, (A, 150): 1250, (C, 110): 0, (C, 150): 100})

    assert reconcile_balances(rpc, store, [A.upper().replace("0X", "0x"), C], 110, 150) == [
        BalanceCheck(addr=A, delta_balance=250, net_flow=250, diff=0),
        BalanceCheck(addr=C, delta_balance=100, net_flow=100, diff=0),
    ]


def test_balance_reports_a_gap():
    store = moved((120, B, A, 300))
    rpc = SupplyRpc({}, {(A, 110): 0, (A, 150): 280})

    assert reconcile_balances(rpc, store, [A], 110, 150)[0].diff == -20


def test_balance_refuses_uncovered():
    store, rpc = moved(live_start=100), SupplyRpc({})

    with pytest.raises(ValueError, match=r"\[51, 151\) is not covered"):
        reconcile_balances(rpc, store, [A], 50, 150)
    assert rpc.balance_calls == []


def test_balance_refuses_above_finalized():
    store, rpc = moved(finalized=200), SupplyRpc({})

    with pytest.raises(ValueError, match="above the finalized watermark 200"):
        reconcile_balances(rpc, store, [A], 150, 201)
    assert rpc.balance_calls == []

