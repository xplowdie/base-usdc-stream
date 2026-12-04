"""Heads: safe and finalized never go back; reading stops at what HyperSync has; quiet window."""

from datetime import UTC, datetime

import pytest

from usdc_stream.heads import HeadState, in_quiet_window, next_heads


def test_safe_never_decreases():
    prev = HeadState(safe=100, finalized=50, read_limit=100)
    assert next_heads(prev, rpc_safe=90, rpc_finalized=50, archive_height=200).safe == 100
    assert next_heads(prev, rpc_safe=110, rpc_finalized=50, archive_height=200).safe == 110


def test_finalized_never_decreases():
    prev = HeadState(safe=100, finalized=50, read_limit=100)
    assert next_heads(prev, rpc_safe=100, rpc_finalized=40, archive_height=200).finalized == 50
    assert next_heads(prev, rpc_safe=100, rpc_finalized=60, archive_height=200).finalized == 60


def test_read_limit_is_min_with_archive():
    assert next_heads(None, rpc_safe=100, rpc_finalized=50, archive_height=80) == HeadState(
        safe=100, finalized=50, read_limit=80
    )
    assert next_heads(None, rpc_safe=100, rpc_finalized=50, archive_height=120).read_limit == 100


def utc_plus_2(hh: int, mm: int) -> datetime:
    # 4 December: at UTC+2, 03:01 is 01:01 UTC
    return datetime(2026, 12, 4, (hh - 2) % 24, mm, tzinfo=UTC)


def test_quiet_window_simple():
    assert in_quiet_window(utc_plus_2(3, 1), "02:30-05:00") is True
    assert in_quiet_window(utc_plus_2(5, 0), "02:30-05:00") is False
    assert in_quiet_window(utc_plus_2(2, 29), "02:30-05:00") is False
    assert in_quiet_window(utc_plus_2(19, 0), "18:45-20:30") is True


def test_quiet_window_over_midnight():
    assert in_quiet_window(utc_plus_2(0, 15), "23:30-01:00") is True
    assert in_quiet_window(utc_plus_2(23, 45), "23:30-01:00") is True
    assert in_quiet_window(utc_plus_2(1, 0), "23:30-01:00") is False
    assert in_quiet_window(utc_plus_2(12, 0), "23:30-01:00") is False


def test_quiet_window_off():
    assert in_quiet_window(utc_plus_2(3, 1), None) is False
    assert in_quiet_window(utc_plus_2(3, 1), "") is False


def test_quiet_window_rejects_bad_input():
    with pytest.raises(ValueError):
        in_quiet_window(utc_plus_2(3, 1), "2:30 to 5")
    with pytest.raises(ValueError):  # a naive time would silently mean the machine's zone
        in_quiet_window(datetime(2026, 12, 4, 3, 1), "02:30-05:00")
