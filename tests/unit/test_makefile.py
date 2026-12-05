"""make rebuild takes the database and the topics explicitly, never a default."""

import pathlib
import re
import subprocess

ROOT = pathlib.Path(__file__).parent.parent.parent


def make(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["make", "--no-print-directory", *args], cwd=ROOT,
                          capture_output=True, text=True, timeout=30)


def test_rebuild_needs_db_and_topics():
    for args in ((), ("DB=demo",), ("TOPICS=demo",)):
        r = make("rebuild", *args)
        assert r.returncode != 0 and "usage: make rebuild" in r.stderr, args


def test_rebuild_passes_yes_only_with_confirm():
    demo = make("-n", "rebuild", "DB=demo", "TOPICS=demo").stdout
    assert "rebuild --db demo --topics demo" in demo and "--yes" not in demo
    prod = make("-n", "rebuild", "DB=default", "TOPICS=base", "CONFIRM=yes").stdout
    assert "rebuild --db default --topics base --yes" in prod


def test_topics_target_still_lists_every_topic():
    dry = make("-n", "topics").stdout
    for topic in ("base.usdc.transfers", "base.blocks", "demo.usdc.transfers", "demo.blocks"):
        assert topic in dry


def test_report_defaults_to_the_live_data():
    assert "cli report\n" in make("-n", "report").stdout
    assert "cli report --db demo" in make("-n", "report", "DB=demo").stdout


def test_integration_tests_collect_only_their_own_directory():
    # collecting tests/unit imports boto3 (the `aws` extra), which the integration job does not
    # install: the first CI run failed with ModuleNotFoundError before any test ran
    assert "pytest -m integration tests/integration" in make("-n", "test-integration").stdout
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert re.search(r"^\s+- run: uv run pytest -m integration tests/integration$", ci, re.M)
