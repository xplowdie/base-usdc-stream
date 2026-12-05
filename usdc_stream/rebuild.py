"""`make rebuild DB=… TOPICS=…`: refill transfers and blocks of one database from Kafka alone.

It works because the version is the finality step: the order messages arrive in does not matter.
Steps: refuse while the live flow is writing watermarks; TRUNCATE transfers and blocks (only
these: events, watermark, coverage and fetch_stats stay as they are); read the end offsets of
both topics; attach a second pair of Kafka tables with a new consumer group, which starts from
the earliest offset, and MVs into transfers and blocks only, never into events; wait until the
new groups committed those end offsets; drop the pair and delete the groups. The live consumers
keep running meanwhile: what both pairs read lands twice and FINAL keeps one. If it fails
half-way, the topics still hold everything: run it again.

A dropped Kafka table's consumer stays a group member until its session times out (~45 s, even
with DROP ... SYNC), so the groups can be deleted only after that; an empty group Kafka would
otherwise drop by itself after offsets.retention.minutes (7 days by default).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

SCHEMA = Path(__file__).resolve().parent.parent / "clickhouse" / "schema.sql.in"
PAIRS = {"default": "base", "demo": "demo"}  # database -> topic prefix, as scripts/render_schema
KINDS = ("transfers", "blocks")
# `run` writes `safe` or `finalized` whenever the heads move, normally at least every ~80 s (the
# safe head's measured lag is 11-77 s): five quiet minutes mean the flow is very likely stopped.
# A guard, not a lock (a stalled chain or the quiet window also go quiet): stop `run` first.
IDLE_S = 300.0
DB = "{{DB}}"  # the template's placeholder


@dataclass(frozen=True)
class RebuildReport:
    database: str
    transfers: int  # rows FINAL shows after the rebuild
    blocks: int
    seconds: float
    groups_left: list[str]  # consumer groups that could not be deleted (harmless, inactive)


def check_target(db: str, prefix: str, yes: bool) -> None:
    if db not in PAIRS:
        raise ValueError(f"unknown database {db!r}; known: {', '.join(PAIRS)}")
    if PAIRS[db] != prefix:
        raise ValueError(f"database {db!r} reads the {PAIRS[db]!r} topics, not {prefix!r}")
    if db != "demo" and not yes:
        raise ValueError(f"rebuilding {db!r} empties its transfers and blocks first; pass --yes")


def _statement(statements: list[str], head: str) -> str:
    for s in statements:
        body = "\n".join(line for line in s.splitlines() if not line.startswith("--")).strip()
        if body.startswith(head):
            return body
    raise ValueError(f"schema.sql.in has no statement starting with {head!r}")


def rebuild_statements(db: str, prefix: str, group: str) -> tuple[list[str], list[str]]:
    """(create, drop) for the second consumer pair, cut from schema.sql.in so nothing drifts."""
    statements = SCHEMA.read_text().split(";")
    create = []
    for kind in KINDS:
        kafka = _statement(statements, f"CREATE TABLE IF NOT EXISTS {DB}.kafka_{kind}")
        live_group = f"kafka_group_name = 'clickhouse-{DB}-{kind}'"
        if live_group not in kafka:
            raise ValueError(f"kafka_{kind} in schema.sql.in has no {live_group}")
        kafka = (kafka.replace(f"{DB}.kafka_{kind}", f"{DB}.rebuild_kafka_{kind}")
                      .replace(live_group, f"kafka_group_name = '{group}-{kind}'"))
        mv = _statement(statements, f"CREATE MATERIALIZED VIEW IF NOT EXISTS {DB}.mv_{kind} TO")
        mv = (mv.replace(f"{DB}.mv_{kind} TO", f"{DB}.rebuild_mv_{kind} TO")
                .replace(f"FROM {DB}.kafka_{kind}", f"FROM {DB}.rebuild_kafka_{kind}"))
        create += [kafka, mv]
    drop = ([f"DROP VIEW IF EXISTS {DB}.rebuild_mv_{k}" for k in KINDS]
            + [f"DROP TABLE IF EXISTS {DB}.rebuild_kafka_{k}" for k in KINDS])

    def render(s: str) -> str:
        return s.replace(DB, db).replace("{{PREFIX}}", prefix)

    return [render(s) for s in create], [render(s) for s in drop]


def _end_offsets(admin: AdminClient, topics: list[str]) -> dict[str, int]:
    futures = admin.list_offsets({TopicPartition(t, 0): OffsetSpec.latest() for t in topics},
                                 request_timeout=10)
    return {tp.topic: f.result().offset for tp, f in futures.items()}


def _committed(admin: AdminClient, group: str, topic: str) -> int:
    request = [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, 0)])]
    try:
        result = admin.list_consumer_group_offsets(request, request_timeout=10)[group].result()
    except KafkaException:
        return 0  # the group does not exist yet
    return max(result.topic_partitions[0].offset, 0)


def _wait_committed(admin: AdminClient, targets: dict[str, tuple[str, int]],
                    timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        behind = [g for g, (topic, end) in targets.items() if _committed(admin, g, topic) < end]
        if not behind:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"rebuild: {', '.join(behind)} not at the end offsets "
                               f"within {timeout_s} s")
        time.sleep(1.0)


def _delete_groups(admin: AdminClient, groups: list[str], wait_s: float) -> list[str]:
    """Delete the rebuild groups, retrying for `wait_s` while their members time out."""
    left, deadline = list(groups), time.monotonic() + wait_s
    while True:
        for group, future in admin.delete_consumer_groups(left, request_timeout=10).items():
            try:
                future.result()
                left.remove(group)
            except KafkaException:
                pass  # still has its member
        if not left or time.monotonic() >= deadline:
            return left
        time.sleep(2.0)


def rebuild(store, bootstrap: str, db: str, prefix: str, yes: bool = False,
            timeout_s: float = 600.0, group_wait_s: float = 60.0,
            idle_s: float = IDLE_S) -> RebuildReport:
    check_target(db, prefix, yes)
    if store.database != db:
        raise ValueError(f"the store is on {store.database!r}, not {db!r}")
    since = store.seconds_since_watermark(("safe", "finalized"))
    if since is not None and since < idle_s:
        raise ValueError(f"the live flow wrote a watermark {since:.0f} s ago: stop `run` and wait "
                         f"until {idle_s:.0f} s have passed (finalization reads `transfers`, "
                         f"which a rebuild empties)")
    group = f"clickhouse-{db}-rebuild-{int(time.time())}"
    topics = {kind: f"{prefix}.usdc.transfers" if kind == "transfers" else f"{prefix}.blocks"
              for kind in KINDS}
    admin = AdminClient({"bootstrap.servers": bootstrap})
    create, drop = rebuild_statements(db, prefix, group)

    started = time.monotonic()
    store.truncate_transfers_and_blocks()
    # after the TRUNCATE: whatever the live consumer stored before it lies below these offsets
    ends = _end_offsets(admin, list(topics.values()))
    try:
        for sql in create:
            store.command(sql)
        _wait_committed(admin, {f"{group}-{k}": (t, ends[t]) for k, t in topics.items()},
                        timeout_s)
    finally:
        for sql in drop:
            store.command(sql)
    left = _delete_groups(admin, [f"{group}-{k}" for k in KINDS], group_wait_s)
    transfers, blocks = store.final_counts()
    return RebuildReport(db, transfers, blocks, round(time.monotonic() - started, 1), left)
