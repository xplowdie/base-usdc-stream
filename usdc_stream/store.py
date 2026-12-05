"""ClickHouse reads and small writes for the ingester: stored keys, the finalize gate,
watermarks and coverage.

Invariants: reads from transfers use FINAL (the highest version per key wins); every block
interval is half-open [from, to); the database is always given, never defaulted.
"""

from __future__ import annotations

from urllib.parse import urlsplit

import clickhouse_connect

from .model import StoredKey


def is_covered(intervals: list[tuple[int, int]], a: int, b: int) -> bool:
    """[a, b) lies inside the union of half-open `intervals`, with no gap."""
    reached = a
    for lo, hi in sorted(intervals):
        if reached >= b or lo > reached:
            break
        reached = max(reached, hi)
    return reached >= b


def span_start(intervals: list[tuple[int, int]], end_excl: int) -> int | None:
    """Where the gap-free union of `intervals` that reaches `end_excl` begins.

    None when block end_excl - 1 itself is not covered.
    """
    start = end_excl
    moved = True
    while moved:
        moved = False
        for lo, hi in intervals:
            if lo < start <= hi:
                start, moved = lo, True
    return start if start < end_excl else None


ZERO_ADDRESS = "0x" + "0" * 40

DEMO_TABLES = ("transfers", "blocks", "events", "watermark", "coverage", "fetch_stats")


class Store:
    def __init__(self, url: str, database: str, password: str = "") -> None:
        self.database = database
        u = urlsplit(url)
        self._ch = clickhouse_connect.get_client(
            host=u.hostname,
            port=u.port or (8443 if u.scheme == "https" else 8123),
            interface=u.scheme or "http",
            username=u.username or "default",
            password=password,
            database=database,
        )

    def _rows(self, sql: str, **params) -> list[tuple]:
        return self._ch.query(sql, parameters=params).result_rows

    def stored_keys(self, from_block: int, to_block_excl: int) -> list[StoredKey]:
        rows = self._rows(
            "SELECT block_number, log_index, block_hash FROM transfers FINAL "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} AND is_deleted = 0 "
            "ORDER BY block_number, log_index",
            a=from_block, b=to_block_excl,
        )
        return [StoredKey(*r) for r in rows]

    def safe_transfer_seen_above(self, block: int) -> bool:
        """The finalize gate: a safe transfer above `block` reached ClickHouse through Kafka."""
        rows = self._rows(
            "SELECT 1 FROM events WHERE kind = 'transfer' AND state = 'safe' "
            "AND block_number > {b:UInt64} LIMIT 1",
            b=block,
        )
        return bool(rows)

    def get_watermark(self, name: str) -> int | None:
        rows = self._rows("SELECT block FROM watermark FINAL WHERE name = {n:String}", n=name)
        return rows[0][0] if rows else None

    def set_watermark(self, name: str, block: int) -> None:
        self.set_watermarks({name: block})

    def set_watermarks(self, blocks: dict[str, int]) -> None:
        """Several watermarks in one INSERT, one block: ClickHouse keeps all of them or none."""
        self._ch.insert("watermark", [[n, b] for n, b in blocks.items()],
                        column_names=["name", "block"])

    def seconds_since_watermark(self, names: tuple[str, ...]) -> float | None:
        """Seconds since any of `names` was last written, by the server's clock; None if never."""
        [(n, ms)] = self._rows(
            "SELECT count(), dateDiff('millisecond', max(updated_at), now64(3)) "
            "FROM watermark WHERE name IN {names:Array(String)}", names=list(names))
        return None if n == 0 else ms / 1000

    def safe_rows_below(self, block: int) -> int:
        """Transfers still `safe` below `block`; below the finalized watermark this must be 0."""
        return self._rows(
            "SELECT count() FROM transfers FINAL "
            "WHERE block_number < {b:UInt64} AND state = 'safe'",
            b=block,
        )[0][0]

    def add_coverage(self, from_block: int, to_block: int, source: str) -> None:
        self._ch.insert("coverage", [[from_block, to_block, source]],
                        column_names=["from_block", "to_block", "source"])

    def add_fetch_stats(self, kind: str, from_block: int, to_block_excl: int,
                        wire_bytes: int, logs: int) -> None:
        """One HyperSync page: wire bytes and logs received for [from_block, to_block_excl)."""
        self._ch.insert("fetch_stats", [[kind, from_block, to_block_excl, wire_bytes, logs]],
                        column_names=["kind", "from_block", "to_block_excl", "wire_bytes", "logs"])

    def command(self, sql: str) -> None:
        self._ch.command(sql)

    def truncate_transfers_and_blocks(self) -> None:
        """For `make rebuild` only: the two tables it refills from Kafka; nothing else."""
        for table in ("transfers", "blocks"):
            self._ch.command(f"TRUNCATE TABLE {self.database}.{table}")

    def final_counts(self) -> tuple[int, int]:
        """(transfers, blocks) rows as FINAL shows them."""
        return (self._rows("SELECT count() FROM transfers FINAL")[0][0],
                self._rows("SELECT count() FROM blocks FINAL")[0][0])

    def reset_demo(self) -> None:
        """Empty the demo tables. Refuses every other database: the demo never touches real data."""
        if self.database != "demo":
            raise ValueError(f"reset_demo runs only on the demo database, not {self.database!r}")
        for table in DEMO_TABLES:
            self._ch.command(f"TRUNCATE TABLE demo.{table}")

    def events_count(self) -> int:
        return self._rows("SELECT count() FROM events")[0][0]

    def transfer_rows(self, from_block: int, to_block_excl: int) -> list[tuple]:
        """(block_number, log_index, block_hash, state, version) as FINAL shows them."""
        return self._rows(
            "SELECT block_number, log_index, block_hash, state, version FROM transfers FINAL "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} AND is_deleted = 0 "
            "ORDER BY block_number, log_index",
            a=from_block, b=to_block_excl,
        )

    def block_rows(self, from_block: int, to_block_excl: int) -> list[tuple]:
        """(block_number, block_hash, status, version) as FINAL shows them."""
        return self._rows(
            "SELECT block_number, block_hash, status, version FROM blocks FINAL "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} "
            "ORDER BY block_number, block_hash",
            a=from_block, b=to_block_excl,
        )

    def _intervals(self) -> list[tuple[int, int]]:
        """Covered block intervals: the backfills (rows of `coverage`) and the live flow,
        which covers [live_start, wm_finalized + 1)."""
        intervals = self._rows("SELECT from_block, to_block FROM coverage")
        live_start, finalized = self.get_watermark("live_start"), self.get_watermark("finalized")
        if live_start is not None and finalized is not None:
            intervals.append((live_start, finalized + 1))
        return intervals

    def covered(self, from_block: int, to_block: int) -> bool:
        """[from_block, to_block) is covered with no gap by backfills and the live flow."""
        return is_covered(self._intervals(), from_block, to_block)

    def covered_start(self, end_excl: int) -> int | None:
        """The first block of the gap-free coverage that reaches `end_excl`."""
        return span_start(self._intervals(), end_excl)

    def mint_burn(self, from_block: int, to_block_excl: int) -> tuple[int, int]:
        """(minted, burned) in raw units over [from_block, to_block_excl), as FINAL shows them.

        Two sums, not their difference: UInt256 would wrap when more is burned than minted.
        """
        minted, burned = self._rows(
            "SELECT sumIf(value, kind = 'mint'), sumIf(value, kind = 'burn') FROM transfers FINAL "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} AND is_deleted = 0",
            a=from_block, b=to_block_excl,
        )[0]
        return int(minted), int(burned)

    def top_addresses(self, from_block: int, to_block_excl: int, n: int) -> list[str]:
        """The n addresses with the most volume (in + out) in [from_block, to_block_excl).

        The zero address is left out: it is where mints come from and burns go, not a holder.
        """
        rows = self._rows(
            "SELECT addr, sum(value) AS volume FROM transfers FINAL "
            "ARRAY JOIN arrayDistinct([from_addr, to_addr]) AS addr "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} AND is_deleted = 0 "
            "AND addr != {zero:String} "
            "GROUP BY addr ORDER BY volume DESC, addr LIMIT {n:UInt32}",
            a=from_block, b=to_block_excl, zero=ZERO_ADDRESS, n=n,
        )
        return [addr for addr, _ in rows]

    def flows(self, addrs: list[str], from_block: int,
              to_block_excl: int) -> dict[str, tuple[int, int]]:
        """addr -> (Σin, Σout) in raw units over [from_block, to_block_excl), as FINAL shows them.

        A transfer to itself counts once on each side. Addresses with no transfer are missing.
        """
        rows = self._rows(
            "SELECT addr, sumIf(value, to_addr = addr), sumIf(value, from_addr = addr) "
            "FROM transfers FINAL ARRAY JOIN arrayDistinct([from_addr, to_addr]) AS addr "
            "WHERE block_number >= {a:UInt64} AND block_number < {b:UInt64} AND is_deleted = 0 "
            "AND addr IN {addrs:Array(String)} GROUP BY addr",
            a=from_block, b=to_block_excl, addrs=[x.lower() for x in addrs],
        )
        return {addr: (int(inflow), int(outflow)) for addr, inflow, outflow in rows}

    def run_query(self, sql: str) -> tuple[list[str], list[tuple]]:
        """A report query from sql/queries/: (column names, rows)."""
        r = self._ch.query(sql)
        return list(r.column_names), r.result_rows
