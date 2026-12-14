"""How a range becomes requests: the api's window rules, offline."""
from __future__ import annotations

import pytest

from bravado_data import chunks


def test_days_are_whole_days_sent_as_days():
    assert chunks.days("2026-12-01", "2026-12-03") == [("2026-12-01", "2026-12-01"), ("2026-12-02", "2026-12-02"),
                                                       ("2026-12-03", "2026-12-03")]


def test_edges_keep_their_hours():
    assert chunks.days("2026-12-01T05", "2026-12-02T03") == [("2026-12-01T05", "2026-12-01"), ("2026-12-02", "2026-12-02T03")]
    assert chunks.days("2026-12-01T05", "2026-12-01T07") == [("2026-12-01T05", "2026-12-01T07")]
    assert chunks.days("2026-12-31T23", "2027-01-01T00") == [("2026-12-31T23", "2026-12-31"), ("2027-01-01", "2027-01-01T00")]


def test_windows_touch_at_most_31_calendar_days():
    assert chunks.windows("2026-11-01", "2026-12-13") == [("2026-11-01", "2026-12-01"), ("2026-12-02", "2026-12-13")]
    assert chunks.windows("2026-12-01T05", "2026-12-07") == [("2026-12-01T05", "2026-12-07")]
    year = chunks.windows("2026-01-01", "2026-12-31")
    assert len(year) == 12 and year[-1] == ("2026-12-08", "2026-12-31")  # 11 x 31 = 341 days, then 24
    for lo, hi in year:
        first, last = chunks.span(lo, hi)
        assert (last.date() - first.date()).days + 1 <= 31


def test_halves_split_by_hours_down_to_one_hour():
    assert chunks.halves("2026-12-01", "2026-12-01") == [("2026-12-01", "2026-12-01T11"), ("2026-12-01T12", "2026-12-01")]
    assert chunks.halves("2026-12-01T00", "2026-12-01T02") == [("2026-12-01", "2026-12-01T00"), ("2026-12-01T01", "2026-12-01T02")]
    assert chunks.halves("2026-12-01T05", "2026-12-01T05") is None


def test_narrowed_covers_the_missing_hours_only_when_every_key_names_one():
    keys = ["lake/b/dt=2026-12-01/hh=03/a.parquet", "lake/b/dt=2026-12-01/hh=07/b.parquet"]
    assert chunks.narrowed(keys) == ("2026-12-01T03", "2026-12-01T07")
    assert chunks.narrowed(["lake/b/dt=2026-12-01/hh=00/a.parquet", "lake/b/dt=2026-12-01/hh=23/b.parquet"]) == ("2026-12-01", "2026-12-01")
    assert chunks.narrowed(keys + ["lake/b/dt=2026-12-01/c.parquet"]) is None
    assert chunks.narrowed([]) is None


def test_an_inverted_range_is_refused():
    with pytest.raises(ValueError):
        chunks.span("2026-12-02", "2026-12-01")
