"""`report`: the supply check over the whole gap-free span, then the queries in sql/queries/."""

import io
import pathlib
import re

from tests.unit.test_checks import HOLDER, SupplyRpc, held
from usdc_stream.report import ORDER, QUERY_DIR, load_queries, render, usdc, write_report

ROOT = pathlib.Path(__file__).parent.parent.parent


def test_usdc_is_exact():
    assert usdc(-59_442_067_133_130) == "-59,442,067.133130"
    assert usdc(1) == "0.000001"
    assert usdc(0) == "0.000000"
    assert usdc(10**30) == "1,000,000,000,000,000,000,000,000.000000"


def test_report_reconciles_the_whole_span():
    # backfill [40, 100) + flow [100, 201): b1 = 39 (before the span), b2 = 200 (finalized)
    store = held((60, "mint", 40, "finalized"), (150, "burn", 10, "finalized"))
    store.ch.coverage.append((40, 100, "backfill"))
    rpc = SupplyRpc({39: 1000, 200: 1030}, {(HOLDER, 39): 0, (HOLDER, 200): 30})
    out = io.StringIO()

    assert write_report(rpc, store, out, {}) == 0
    assert rpc.calls == [39, 200] and rpc.balance_calls == [(HOLDER, 39), (HOLDER, 200)]
    assert "(39, 200]" in out.getvalue() and "diff 0 OK" in out.getvalue()
    assert re.search(rf"{HOLDER}\s+0\.000030\s+0\.000030\s+0\s+OK$", out.getvalue(), re.M)


def test_report_exit_1_on_a_diff():
    store = held((150, "mint", 25, "finalized"))
    rpc = SupplyRpc({99: 1000, 200: 1030}, {(HOLDER, 99): 0, (HOLDER, 200): 25})
    out = io.StringIO()

    assert write_report(rpc, store, out, {}) == 1
    assert "diff 5 MISMATCH" in out.getvalue()


def test_report_exit_1_on_a_balance_diff():
    store = held((150, "mint", 25, "finalized"))
    rpc = SupplyRpc({99: 1000, 200: 1025}, {(HOLDER, 99): 0, (HOLDER, 200): 24})
    out = io.StringIO()

    assert write_report(rpc, store, out, {}) == 1
    assert "diff 0 OK" in out.getvalue() and "MISMATCH" in out.getvalue()


def test_report_exit_2_when_nothing_is_finalized():
    from tests.world import FakeClickHouse, FakeStore

    rpc, out = SupplyRpc({}), io.StringIO()
    assert write_report(rpc, FakeStore(FakeClickHouse()), out, {}) == 2
    assert rpc.calls == [] and "nothing finalized" in out.getvalue()


def test_report_prints_each_query():
    store = held((150, "mint", 30, "finalized"))
    store.ch.query_results = {"SELECT 1": (["a", "bb"], [(1, "x"), (22, "yy")])}
    out = io.StringIO()

    rpc = SupplyRpc({99: 0, 200: 30}, {(HOLDER, 99): 0, (HOLDER, 200): 30})
    write_report(rpc, store, out, {"one": "SELECT 1"})
    assert "== one ==\na   bb\n1   x\n22  yy\n" in out.getvalue()


def test_render_empty():
    assert render(["a"], []) == "a\n(no rows)"


def test_queries_load_in_order():
    queries = load_queries()
    assert list(queries) == list(ORDER)
    assert sorted(p.stem for p in QUERY_DIR.glob("*.sql")) == sorted(ORDER)
    assert all(not sql.rstrip().endswith(";") for sql in queries.values())


def test_queries_read_final_and_name_no_database():
    for name, sql in load_queries().items():
        assert not re.search(r"(?:FROM|JOIN)\s+(?:transfers|blocks)\b(?!\s+FINAL)", sql), name
        assert not re.search(r"\b(?:default|demo)\.", sql), name


def test_latency_and_corrections_read_events():
    queries = load_queries()
    for name in ("latency", "corrections"):
        assert re.search(r"FROM\s+events\b", queries[name]), name


def test_image_carries_the_queries():
    # on EC2 every Python command runs in the image, `report` included
    assert re.search(r"^COPY sql \./sql$", (ROOT / "Dockerfile").read_text(), re.M)
    assert "!sql/" in (ROOT / ".dockerignore").read_text().split()  # the build context allow-list


def test_latency_quantiles_are_exact():
    # quantile() samples, so two runs over the same events could print different figures
    assert not re.search(r"\bquantile\(", load_queries()["latency"])
