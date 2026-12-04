"""Command line: `run` needs the HyperSync token before it touches anything."""

from usdc_stream import cli
from usdc_stream.config import get_settings


def test_run_refuses_without_token(monkeypatch, tmp_path, capsys):
    monkeypatch.chdir(tmp_path)  # no .env here
    monkeypatch.delenv("HYPERSYNC_TOKEN", raising=False)
    get_settings.cache_clear()
    try:
        assert cli.main(["run"]) == 2
    finally:
        get_settings.cache_clear()
    assert "HYPERSYNC_TOKEN" in capsys.readouterr().err
