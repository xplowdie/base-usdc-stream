"""Render clickhouse/schema.sql.in into clickhouse/init/ for `default` and `demo`."""

import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
TEMPLATE = ROOT / "clickhouse" / "schema.sql.in"
TARGETS = {"001_schema.sql": ("default", "base"), "002_demo.sql": ("demo", "demo")}


def render(db: str, prefix: str) -> str:
    return TEMPLATE.read_text().replace("{{DB}}", db).replace("{{PREFIX}}", prefix)


if __name__ == "__main__":
    for name, (db, prefix) in TARGETS.items():
        (ROOT / "clickhouse" / "init" / name).write_text(render(db, prefix))
        print(f"wrote clickhouse/init/{name}")
