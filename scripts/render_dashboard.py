"""Render grafana/dashboards/usdc.json from sql/queries/ and grafana/panels/.

The SQL lives only in those files; the dashboard carries a copy that a unit test keeps equal.
Each panel's description is the comment block at the top of its SQL file.
"""

import json
import pathlib

from usdc_stream.report import load_queries

ROOT = pathlib.Path(__file__).resolve().parent.parent
PANEL_DIR = ROOT / "grafana" / "panels"
TARGET = ROOT / "grafana" / "dashboards" / "usdc.json"
DATASOURCE = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
TIME_SERIES, TABLE = 0, 1  # the plugin's `format` (grafana-plugin-sdk-go sqlds FormatQueryOption)

# title, SQL source, panel type, (x, y, w, h), extra panel fields
LAYOUT = [
    ("Net issuance, last 24 h held", "net_issuance_24h", "stat", (0, 0, 8, 5),
     {"fields": "/^(net_usdc|mints|burns)$/", "unit": "short"}),
    ("Corrections (reorgs)", "corrections", "stat", (8, 0, 6, 5),
     {"fields": "/^(deleted_transfers|orphaned_blocks)$/"}),
    ("Kafka consumer lag", "consumer_lag", "table", (14, 0, 10, 5), {}),
    ("USDC transfers per 15 minutes", "panels/transfers_per_15m", "timeseries", (0, 5, 12, 8), {}),
    ("Net issuance per 15 minutes (USDC)", "panels/net_per_15m", "timeseries", (12, 5, 12, 8),
     {"bars": True, "unit": "short"}),
    ("Block → ClickHouse latency (live flow)", "latency", "table", (0, 13, 12, 6), {}),
    ("HyperSync MB downloaded per hour", "panels/mb_per_hour", "timeseries", (12, 13, 12, 6),
     {"bars": True}),
    ("Largest transfers, last 24 h held", "top_transfers", "table", (0, 19, 24, 12), {}),
]


def _sql(source: str) -> str:
    if source.startswith("panels/"):
        name = source.removeprefix("panels/")
        return (PANEL_DIR / f"{name}.sql").read_text().strip().removesuffix(";")
    return load_queries()[source]


def _description(sql: str) -> str:
    lines = []
    for line in sql.splitlines():
        if not line.startswith("--"):
            break
        lines.append(line.removeprefix("--").strip())
    return " ".join(lines)


def _panel(panel_id: int, title: str, source: str, kind: str, grid: tuple, extra: dict) -> dict:
    sql = _sql(source)
    x, y, w, h = grid
    panel = {
        "id": panel_id,
        "type": kind,
        "title": title,
        "description": _description(sql),
        "datasource": DATASOURCE,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{
            "refId": "A",
            "datasource": DATASOURCE,
            "editorType": "sql",
            "queryType": "timeseries" if kind == "timeseries" else "table",
            "format": TIME_SERIES if kind == "timeseries" else TABLE,
            "rawSql": sql,
        }],
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": {},
    }
    if "unit" in extra:
        panel["fieldConfig"]["defaults"]["unit"] = extra["unit"]
    if kind == "stat":
        panel["options"] = {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": extra["fields"], "values": False},
            "textMode": "value_and_name", "colorMode": "none", "graphMode": "none",
        }
    if kind == "timeseries":
        panel["fieldConfig"]["defaults"]["custom"] = (
            {"drawStyle": "bars", "fillOpacity": 70, "lineWidth": 1} if extra.get("bars")
            else {"drawStyle": "line", "fillOpacity": 15, "lineWidth": 2})
    if kind == "table":
        panel["options"] = {"showHeader": True, "cellHeight": "sm"}
    return panel


def render() -> dict:
    return {
        "uid": "usdc-stream",
        "title": "Base USDC stream",
        "tags": ["base", "usdc", "kafka", "clickhouse"],
        "timezone": "utc",
        "time": {"from": "now-24h", "to": "now"},
        "refresh": "1m",
        "editable": False,
        "schemaVersion": 41,
        "templating": {"list": []},
        "annotations": {"list": []},
        "panels": [_panel(i, *spec) for i, spec in enumerate(LAYOUT, start=1)],
    }


if __name__ == "__main__":
    TARGET.write_text(json.dumps(render(), indent=2, ensure_ascii=False) + "\n")
    print(f"wrote {TARGET.relative_to(ROOT)}")
