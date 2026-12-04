"""grafana/dashboards/usdc.json is rendered from the SQL files, so no panel drifts from them."""

import importlib.util
import json
import pathlib
import re

from usdc_stream.report import load_queries

ROOT = pathlib.Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "render_dashboard", ROOT / "scripts" / "render_dashboard.py"
)
render_dashboard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(render_dashboard)

DASHBOARD = ROOT / "grafana" / "dashboards" / "usdc.json"


def panels() -> list[dict]:
    return json.loads(DASHBOARD.read_text())["panels"]


def sql_of(panel: dict) -> str:
    [target] = panel["targets"]
    return target["rawSql"]


def test_committed_dashboard_is_the_rendered_one():
    assert json.loads(DASHBOARD.read_text()) == render_dashboard.render()


def test_every_report_query_is_a_panel_verbatim():
    shown = {sql_of(p) for p in panels()}
    for name, sql in load_queries().items():
        assert sql in shown, name


def test_mb_per_hour_from_fetch_stats():
    [panel] = [p for p in panels() if "MB" in p["title"]]
    assert re.search(r"FROM\s+fetch_stats\b", sql_of(panel))
    assert "$__timeFilter(ts)" in sql_of(panel)


def test_every_panel_reads_final():
    for p in panels():
        assert not re.search(r"(?:FROM|JOIN)\s+(?:transfers|blocks)\b(?!\s+FINAL)", sql_of(p)), \
            p["title"]


def test_panels_use_the_provisioned_datasource():
    ds = (ROOT / "grafana" / "provisioning" / "datasources" / "clickhouse.yaml").read_text()
    assert re.search(r"^\s+uid: clickhouse$", ds, re.M)
    assert re.search(r"^\s+username: grafana$", ds, re.M)  # the read-only ClickHouse user
    assert re.search(r"^\s+password: \$CLICKHOUSE_GRAFANA_PASSWORD$", ds, re.M)  # its own secret
    for p in panels():
        [target] = p["targets"]
        assert p["datasource"] == target["datasource"] == {
            "type": "grafana-clickhouse-datasource", "uid": "clickhouse"}, p["title"]


def test_grafana_user_is_read_only():
    users = (ROOT / "clickhouse" / "users.d" / "grafana-user.xml").read_text()
    assert re.search(r"<readonly>2</readonly>", users)  # reads and SET only: no INSERT, no DDL
    assert re.search(r"<max_execution_time>\d+</max_execution_time>", users)
    assert '<password from_env="CLICKHOUSE_GRAFANA_PASSWORD"/>' in users
    # only what the dashboard reads: no url(), remote(), file(), no other database
    assert re.findall(r"<query>(.*?)</query>", users) == [
        "GRANT SELECT ON default.*", "GRANT SELECT ON system.kafka_consumers"]
    # readonly 2 lets the user SET; constraints keep the limits from being raised
    constraints = re.search(r"<constraints>(.*?)</constraints>", users, re.S).group(1)
    assert re.search(r"<max_execution_time>\s*<max>30</max>", constraints)
    # the plugin sends max_execution_time = its query timeout + 4 s (query_log: 25 -> 29);
    # above the cap every panel fails with code 452
    ds = (ROOT / "grafana" / "provisioning" / "datasources" / "clickhouse.yaml").read_text()
    timeout = int(re.search(r'^\s+queryTimeout: "(\d+)"', ds, re.M).group(1))
    assert timeout + 4 <= 30
    assert re.search(r"<max_memory_usage>\s*<min>1</min>\s*<max>536870912</max>", constraints)
