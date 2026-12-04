"""Supply reconciliation: the chain's own totalSupply() against the mints and burns we hold.

totalSupply(b2) - totalSupply(b1) must equal Σmint - Σburn over blocks (b1, b2]. It is asked only
where the answer means something: finalized blocks (nothing there can still change) that the
backfills and the live flow cover with no gap (a missing block would read as a diff).

The same holds per address: balanceOf(addr, b2) - balanceOf(addr, b1) = Σin - Σout over (b1, b2]
(completeness: a transfer we missed shows up in someone's balance, not in the total supply).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SupplyCheck:
    delta_supply: int  # totalSupply(b2) - totalSupply(b1), raw units (6 decimals)
    net_issuance: int  # Σmint - Σburn over (b1, b2] in ClickHouse
    diff: int  # delta_supply - net_issuance; 0 when nothing is missing or extra


@dataclass(frozen=True)
class BalanceCheck:
    addr: str  # lower case
    delta_balance: int  # balanceOf(addr, b2) - balanceOf(addr, b1), raw units
    net_flow: int  # Σin - Σout over (b1, b2] in ClickHouse
    diff: int  # delta_balance - net_flow


def _check_span(store, b1: int, b2: int) -> None:
    """(b1, b2] is non-empty, finalized and covered with no gap; otherwise ValueError."""
    if b2 <= b1:
        raise ValueError(f"({b1}, {b2}] is empty")
    finalized = store.get_watermark("finalized")
    if finalized is None:
        raise ValueError("nothing finalized yet")
    if b2 > finalized:
        raise ValueError(f"block {b2} is above the finalized watermark {finalized}")
    if not store.covered(b1 + 1, b2 + 1):
        raise ValueError(f"[{b1 + 1}, {b2 + 1}) is not covered by backfills and the flow")


def reconcile_supply(rpc, store, b1: int, b2: int) -> SupplyCheck:
    _check_span(store, b1, b2)
    before, after = rpc.total_supply(b1), rpc.total_supply(b2)
    delta = after - before
    minted, burned = store.mint_burn(b1 + 1, b2 + 1)
    net = minted - burned
    return SupplyCheck(delta_supply=delta, net_issuance=net, diff=delta - net)


def reconcile_balances(rpc, store, addrs: list[str], b1: int, b2: int) -> list[BalanceCheck]:
    _check_span(store, b1, b2)
    addrs = [a.lower() for a in addrs]
    flows = store.flows(addrs, b1 + 1, b2 + 1)
    checks = []
    for addr in addrs:
        before, after = rpc.balance_of(addr, b1), rpc.balance_of(addr, b2)
        delta = after - before
        inflow, outflow = flows.get(addr, (0, 0))
        net = inflow - outflow
        checks.append(BalanceCheck(addr=addr, delta_balance=delta, net_flow=net, diff=delta - net))
    return checks
