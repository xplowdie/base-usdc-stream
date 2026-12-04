"""Chain heads for the ingester, and the quiet window when the machine is busy with other work.

`safe` and `finalized` never go back: a public RPC behind a load balancer can answer from a node
that is a few blocks behind, and that answer is ignored. Reading stops at what HyperSync has.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo

_WINDOW = re.compile(r"^(\d{2}):(\d{2})-(\d{2}):(\d{2})$")


@dataclass(frozen=True)
class HeadState:
    safe: int
    finalized: int
    read_limit: int


def next_heads(
    prev: HeadState | None, rpc_safe: int, rpc_finalized: int, archive_height: int
) -> HeadState:
    safe = rpc_safe if prev is None else max(prev.safe, rpc_safe)
    finalized = rpc_finalized if prev is None else max(prev.finalized, rpc_finalized)
    return HeadState(safe=safe, finalized=finalized, read_limit=min(safe, archive_height))


def in_quiet_window(now: datetime, window: str | None, tz: str = "Etc/GMT-2") -> bool:
    """True inside `HH:MM-HH:MM` local time, start included, end excluded; may cross midnight."""
    if not window:
        return False
    m = _WINDOW.match(window)
    if m is None:
        raise ValueError(f"quiet window must look like 18:45-20:30, got {window!r}")
    if now.tzinfo is None:
        raise ValueError("now must carry a time zone")
    h1, m1, h2, m2 = map(int, m.groups())
    start, end = time(h1, m1), time(h2, m2)
    local = now.astimezone(ZoneInfo(tz)).time()
    if start <= end:
        return start <= local < end
    return local >= start or local < end
