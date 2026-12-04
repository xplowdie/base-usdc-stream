"""clickhouse/init/ must be exactly what `make schema` renders from the template."""

import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "render_schema", ROOT / "scripts" / "render_schema.py"
)
render_schema = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(render_schema)


def test_init_files_match_template():
    for name, (db, prefix) in render_schema.TARGETS.items():
        assert (ROOT / "clickhouse" / "init" / name).read_text() == render_schema.render(db, prefix)


def test_demo_never_names_default_topics():
    demo = render_schema.render("demo", "demo")
    assert "base." not in demo and "default." not in demo
