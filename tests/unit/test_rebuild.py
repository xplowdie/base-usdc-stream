"""make rebuild: the second consumer pair is cut from the schema, never written twice."""

import pathlib

import pytest

from usdc_stream import rebuild
from usdc_stream.rebuild import check_target, rebuild_statements

SCHEMA = pathlib.Path(__file__).parent.parent.parent / "clickhouse" / "init" / "002_demo.sql"


def test_rebuild_statements_cut_from_schema():
    create, drop = rebuild_statements("demo", "demo", "g")

    names = [s.split("EXISTS ")[1].split()[0] for s in create]
    assert names == ["demo.rebuild_kafka_transfers", "demo.rebuild_mv_transfers",
                     "demo.rebuild_kafka_blocks", "demo.rebuild_mv_blocks"]
    assert not any("events" in s for s in create)  # the rebuild never writes events
    assert "kafka_group_name = 'g-transfers'" in create[0]
    assert "kafka_topic_list = 'demo.usdc.transfers'" in create[0]
    assert "kafka_group_name = 'g-blocks'" in create[2]

    # with the names put back, each statement is the live one, word for word
    schema = SCHEMA.read_text()
    for s, live in zip(create, ("kafka_transfers", "mv_transfers", "kafka_blocks", "mv_blocks"),
                       strict=True):
        kind = live.split("_")[1]
        back = (s.replace("rebuild_kafka_", "kafka_").replace("rebuild_mv_", "mv_")
                 .replace(f"'g-{kind}'", f"'clickhouse-demo-{kind}'"))
        assert back in schema, live

    assert drop == ["DROP VIEW IF EXISTS demo.rebuild_mv_transfers",
                    "DROP VIEW IF EXISTS demo.rebuild_mv_blocks",
                    "DROP TABLE IF EXISTS demo.rebuild_kafka_transfers",
                    "DROP TABLE IF EXISTS demo.rebuild_kafka_blocks"]


def test_check_target():
    check_target("demo", "demo", yes=False)
    check_target("default", "base", yes=True)
    with pytest.raises(ValueError, match="base"):
        check_target("demo", "base", yes=True)  # never refill a database from another's topics
    with pytest.raises(ValueError, match="--yes"):
        check_target("default", "base", yes=False)
    with pytest.raises(ValueError):
        check_target("prod", "prod", yes=True)


class Target:
    """The store as rebuild uses it, recording what happens in which order."""

    database = "demo"

    def __init__(self, idle_s: float | None, log: list[str]):
        self.idle_s, self.log = idle_s, log

    def seconds_since_watermark(self, names):
        assert set(names) == {"safe", "finalized"}
        return self.idle_s

    def truncate_transfers_and_blocks(self):
        self.log.append("truncate")

    def command(self, sql):
        self.log.append("command")

    def final_counts(self):
        return 0, 0


def test_rebuild_refuses_while_the_live_flow_writes_watermarks():
    # finalization reads `transfers`, which a rebuild empties: a reorg met then would go uncorrected
    log: list[str] = []
    with pytest.raises(ValueError, match="stop `run`"):
        rebuild.rebuild(Target(12.0, log), "unused:9092", "demo", "demo")
    assert log == []  # refused before anything was touched


def test_rebuild_reads_the_end_offsets_after_the_truncate(monkeypatch):
    # a message the live consumer stores between the two would be truncated and never awaited
    log: list[str] = []
    monkeypatch.setattr(rebuild, "AdminClient", lambda conf: object())
    monkeypatch.setattr(rebuild, "_end_offsets",
                        lambda admin, topics: log.append("end offsets") or dict.fromkeys(topics, 0))
    monkeypatch.setattr(rebuild, "_wait_committed", lambda admin, targets, timeout_s: None)
    monkeypatch.setattr(rebuild, "_delete_groups", lambda admin, groups, wait_s: [])

    rebuild.rebuild(Target(None, log), "unused:9092", "demo", "demo")

    assert log.index("truncate") < log.index("end offsets")


def test_image_carries_the_schema_template():
    # on EC2 every Python command runs in the image: rebuild cuts its statements from this file
    root = pathlib.Path(__file__).resolve().parents[2]
    rel = rebuild.SCHEMA.relative_to(root).as_posix()
    assert rel == "clickhouse/schema.sql.in"
    assert f"COPY {rel} ./{rel}" in (root / "Dockerfile").read_text().splitlines()
    assert f"!{rel}" in (root / ".dockerignore").read_text().split()  # the build context allow-list
