"""`report`: the supply check over the whole gap-free span, then the queries in sql/queries/.

The span is the coverage that reaches the finalized watermark: b1 is the block just before it,
b2 = wm_finalized. Exit code 0 when the supply matches, 1 on a diff, 2 when there is nothing to
check yet. A diff right after a backfill can be ClickHouse still reading from Kafka: the consumer
lag is printed next to it.
"""

from __future__ import annotations

from pathlib import Path
from typing import TextIO

from .checks import reconcile_supply

QUERY_DIR = Path(__file__).resolve().parent.parent / "sql" / "queries"
ORDER = ("consumer_lag", "net_issuance_24h", "top_transfers", "latency", "corrections")


def load_queries(directory: Path = QUERY_DIR) -> dict[str, str]:
    """name -> SQL, in report order; the trailing `;` goes (the HTTP interface rejects it)."""
    return {name: (directory / f"{name}.sql").read_text().strip().removesuffix(";")
            for name in ORDER}


def usdc(raw: int) -> str:
    """Raw units (6 decimals) as an exact decimal: -59442067133130 -> -59,442,067.133130."""
    whole, frac = divmod(abs(raw), 10**6)
    return f"{'-' if raw < 0 else ''}{whole:,}.{frac:06d}"


def render(columns: list[str], rows: list[tuple]) -> str:
    if not rows:
        return "  ".join(columns) + "\n(no rows)"
    cells = [columns, *[[str(v) for v in r] for r in rows]]
    widths = [max(len(line[i]) for line in cells) for i in range(len(columns))]
    return "\n".join("  ".join(c.ljust(w) for c, w in zip(line, widths, strict=True)).rstrip()
                     for line in cells)


def _supply(rpc, store, out: TextIO) -> int:
    finalized = store.get_watermark("finalized")
    start = None if finalized is None else store.covered_start(finalized + 1)
    if start is None:
        out.write("== supply ==\nnothing finalized and covered yet\n")
        return 2
    b1, b2 = start - 1, finalized
    c = reconcile_supply(rpc, store, b1, b2)
    verdict = "OK" if c.diff == 0 else "MISMATCH"
    out.write(f"== supply, blocks ({b1}, {b2}] ==\n"
              f"totalSupply change  {usdc(c.delta_supply)} USDC\n"
              f"mints - burns       {usdc(c.net_issuance)} USDC\n"
              f"diff {c.diff} {verdict}\n")
    return 0 if c.diff == 0 else 1


def write_report(rpc, store, out: TextIO, queries: dict[str, str]) -> int:
    rc = _supply(rpc, store, out)
    for name, sql in queries.items():
        columns, rows = store.run_query(sql)
        out.write(f"\n== {name} ==\n{render(columns, rows)}\n")
    return rc
