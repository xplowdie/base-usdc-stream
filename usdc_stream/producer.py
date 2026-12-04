"""Kafka producer that sends one batch at a time: every message acknowledged, or ProduceError.

Invariant: send_batch returns only after the broker acknowledged every message of the batch
(acks=all, idempotent, so retries add no duplicates). A batch is never half-sent silently;
the caller moves its watermark only after send_batch returns.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import confluent_kafka


class ProduceError(RuntimeError):
    """Some messages of a batch were not acknowledged by the broker."""


class Producer:
    def __init__(self, bootstrap: str, timeout_s: float = 30.0) -> None:
        self._timeout_s = timeout_s
        self._producer = confluent_kafka.Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "message.timeout.ms": int(timeout_s * 1000),
        })

    def send_batch(self, topic: str, msgs: list[dict], key_fn: Callable[[dict], str]) -> None:
        errors: list[confluent_kafka.KafkaError] = []

        def on_delivery(err, _msg) -> None:
            if err is not None:
                errors.append(err)

        for m in msgs:
            self._producer.produce(
                topic,
                json.dumps(m, separators=(",", ":")).encode(),
                key=key_fn(m).encode(),
                on_delivery=on_delivery,
            )
        remaining = self._producer.flush(self._timeout_s + 5)
        if remaining or errors:
            first = f": {errors[0]}" if errors else ""
            raise ProduceError(
                f"{topic}: {len(errors)} failed, {remaining} unconfirmed of {len(msgs)}{first}"
            )
