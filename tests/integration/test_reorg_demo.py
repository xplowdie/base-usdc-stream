"""The vertical slice on `demo`: three safe blocks on hash A, then the finalized chain has
block 2 on hash B with another log. Runs in CI too (`make reorg-demo`)."""

from __future__ import annotations

import pytest

from usdc_stream.demo import HASH_A, HASH_B, DemoReport, reorg_demo
from usdc_stream.store import Store

from .conftest import SETTINGS, default_counts

pytestmark = pytest.mark.integration


def test_reorg_demo_corrects_block_2(ch, producer, store):
    before_default = default_counts(ch)

    report = reorg_demo(producer, store)

    assert report == DemoReport(deleted=1, finalized=3, orphaned_blocks=[2])
    transfers = ch.query(
        "SELECT block_number, block_hash, state, version FROM transfers FINAL "
        "WHERE block_number < 4 ORDER BY block_number, log_index"
    ).result_rows
    assert [r for r in transfers if r[0] == 2] == [(2, HASH_B, "finalized", 3)]
    assert all(r[2] == "finalized" for r in transfers) and len(transfers) == 3
    blocks = dict(ch.query(
        "SELECT block_hash, status FROM blocks FINAL WHERE block_number = 2"
    ).result_rows)
    assert blocks == {HASH_A: "orphaned", HASH_B: "finalized"}
    assert store.safe_rows_below(4) == 0
    assert default_counts(ch) == before_default


def test_cli_reorg_demo_prints_before_and_after(capsys):
    from usdc_stream.cli import main

    assert main(["reorg-demo"]) == 0
    out = capsys.readouterr().out
    assert "safe, before finalization" in out and "after finalization" in out
    assert "orphaned" in out and "result: OK" in out


def test_reset_refuses_any_database_but_demo(ch):
    before = default_counts(ch)
    other = Store(SETTINGS.clickhouse_url, "default",
                  password=SETTINGS.clickhouse_password.get_secret_value())
    with pytest.raises(ValueError, match="demo"):
        other.reset_demo()
    assert default_counts(ch) == before
