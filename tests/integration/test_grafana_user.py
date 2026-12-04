"""The ClickHouse user `grafana` on the real server: it reads what the dashboard shows, no more.

Any Grafana viewer can send any SQL through the data source, so these refusals are the boundary.
"""

import os

import clickhouse_connect
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError
from dotenv import dotenv_values

from tests.integration.conftest import CLICKHOUSE_HOST, CLICKHOUSE_PORT

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def grafana():
    password = (os.environ.get("CLICKHOUSE_GRAFANA_PASSWORD")
                or dotenv_values(".env").get("CLICKHOUSE_GRAFANA_PASSWORD"))
    assert password, "CLICKHOUSE_GRAFANA_PASSWORD missing from the environment and .env"
    return clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT,
                                         username="grafana", password=password,
                                         database="default")


def test_reads_the_dashboard_tables(grafana):
    assert grafana.query("SELECT count() FROM transfers FINAL").result_rows[0][0] >= 0
    assert grafana.query("SELECT count() FROM fetch_stats").result_rows[0][0] >= 0
    assert grafana.query("SELECT count() FROM system.kafka_consumers").result_rows[0][0] >= 0


@pytest.mark.parametrize("sql", [
    "SELECT * FROM url('http://127.0.0.1:8123/ping', 'RawBLOB')",
    "SELECT count() FROM remote('127.0.0.1:9000', system.one, 'default', '')",
    "SELECT * FROM file('x.csv', 'RawBLOB')",
    "CREATE TEMPORARY TABLE grafana_probe (x UInt8)",
    "TRUNCATE TABLE demo.coverage",
    "SELECT count() FROM demo.transfers",
    "SELECT 1 SETTINGS max_execution_time = 100000",
    "SELECT 1 SETTINGS max_memory_usage = 0",
])
def test_refused(grafana, sql):
    with pytest.raises(DatabaseError):
        grafana.query(sql)
