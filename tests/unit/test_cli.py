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


def test_logging_keeps_request_urls_out():
    # httpx logs every request URL at INFO; a provider RPC URL can carry its key
    import logging

    root, httpx_log = logging.getLogger(), logging.getLogger("httpx")
    before = root.level, httpx_log.level
    try:
        cli._setup_logging()
        assert httpx_log.getEffectiveLevel() >= logging.WARNING
        assert logging.getLogger("usdc_stream.runner").getEffectiveLevel() == logging.INFO
    finally:
        root.setLevel(before[0])
        httpx_log.setLevel(before[1])
