"""make rebuild: the second consumer pair is cut from the schema, never written twice."""

import pathlib

import pytest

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
