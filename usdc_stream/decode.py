"""From a HyperSync page to decoded USDC transfers (pure).

`Transfer(address indexed from, address indexed to, uint256 value)`: topic1 = from, topic2 = to,
data = value as 32 bytes. A mint comes from the zero address, a burn goes to it.
"""

from __future__ import annotations

from .model import RawLog, TransferRow

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO_ADDR = "0x" + "0" * 40


def _addr(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def decode_transfer(log: RawLog) -> TransferRow:
    """Raises ValueError unless the log is a three-topic ERC-20 Transfer with 32-byte data."""
    topics = [t.lower() for t in log.topics]
    if len(topics) != 3 or topics[0] != TRANSFER_TOPIC:
        raise ValueError(f"not a Transfer log: block {log.block_number}, index {log.log_index}")
    if len(log.data) != 66 or not log.data.startswith("0x"):
        raise ValueError(f"Transfer data is not 32 bytes: block {log.block_number}")
    from_addr, to_addr = _addr(topics[1]), _addr(topics[2])
    if from_addr == ZERO_ADDR:
        kind = "mint"
    elif to_addr == ZERO_ADDR:
        kind = "burn"
    else:
        kind = "transfer"
    return TransferRow(
        block_number=log.block_number,
        block_hash=log.block_hash.lower(),
        block_time=log.block_time,
        log_index=log.log_index,
        tx_hash=log.tx_hash.lower(),
        from_addr=from_addr,
        to_addr=to_addr,
        value=int(log.data, 16),
        kind=kind,
    )


def raw_logs(page: dict) -> list[RawLog]:
    """A HyperSync response (`data` = list of chunks) joined to block times.

    Raises ValueError if a log's block has no timestamp in the page.
    """
    times: dict[int, int] = {}
    for chunk in page.get("data") or []:
        for b in chunk.get("blocks") or []:
            times[int(b["number"])] = int(str(b["timestamp"]), 16)
    out = []
    for chunk in page.get("data") or []:
        for log in chunk.get("logs") or []:
            block = int(log["block_number"])
            if block not in times:
                raise ValueError(f"HyperSync page lacks the time of block {block}")
            topics = [log.get(f"topic{i}") for i in range(4)]
            out.append(
                RawLog(
                    block_number=block,
                    block_hash=str(log["block_hash"]).lower(),
                    block_time=times[block],
                    log_index=int(log["log_index"]),
                    tx_hash=str(log["transaction_hash"]).lower(),
                    topics=[t.lower() for t in topics if isinstance(t, str)],
                    data=str(log.get("data") or "0x"),
                )
            )
    return out
