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


def utc(hh: int, mm: int) -> datetime:
    return datetime(2026, 12, 4, hh, mm, tzinfo=UTC)


def test_quiet_window_simple():
    assert in_quiet_window(utc(3, 1), "02:30-05:00") is True
    assert in_quiet_window(utc(5, 0), "02:30-05:00") is False
    assert in_quiet_window(utc(2, 29), "02:30-05:00") is False
    assert in_quiet_window(utc(19, 0), "18:45-20:30") is True


def test_quiet_window_over_midnight():
    assert in_quiet_window(utc(0, 15), "23:30-01:00") is True
    assert in_quiet_window(utc(23, 45), "23:30-01:00") is True
    assert in_quiet_window(utc(1, 0), "23:30-01:00") is False
    assert in_quiet_window(utc(12, 0), "23:30-01:00") is False


def test_quiet_window_off():
    assert in_quiet_window(utc(3, 1), None) is False
    assert in_quiet_window(utc(3, 1), "") is False


def test_quiet_window_is_utc_unless_a_zone_follows():
    # the zone lives in the operator's .env, not in the code; Asia/Tokyo is UTC+9 all year
    assert in_quiet_window(utc(10, 0), "18:45-20:30") is False
    assert in_quiet_window(utc(10, 0), "18:45-20:30 Asia/Tokyo") is True
    assert in_quiet_window(utc(12, 0), "18:45-20:30 Asia/Tokyo") is False


def test_quiet_window_rejects_bad_input():
    with pytest.raises(ValueError):
        in_quiet_window(utc(3, 1), "2:30 to 5")
    with pytest.raises(ValueError):  # a naive time would silently mean the machine's zone
        in_quiet_window(datetime(2026, 12, 4, 3, 1), "02:30-05:00")
    with pytest.raises(ValueError, match="time zone"):
        in_quiet_window(utc(3, 1), "02:30-05:00 Mars/Olympus_Mons")
