"""How a requested range is split into charged requests.

A download is bought ONE UTC DAY AT A TIME, in order. A day is small enough to
finish well inside the life of its download links, a refused day (no served
hour, the plan's daily cap) does not refuse the days around it, and a day
whose links expire is re-requested for its missing hours only.

Bounds follow the api's window rules: a whole day is sent as `YYYY-MM-DD`; a
part of a day as `YYYY-MM-DDTHH` (inclusive). Any hour bound makes the window
hourly, and an hourly window drops objects whose key names no hour, so whole
days are always sent as days.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Sequence, Tuple

HOUR = timedelta(hours=1)
MAX_RANGE_DAYS = 31
# The api's own pattern for the hour an object belongs to (the slashes matter).
HOUR_OF_KEY = re.compile(r"/dt=(\d{4}-\d{2}-\d{2})/hh=(\d{2})/")

Bounds = Tuple[str, str]


def parse(bound: str, end: bool) -> datetime:
    """The first hour a bound names (`end=False`) or the last (`end=True`)."""
    if "T" in bound:
        return datetime.strptime(bound, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    day = datetime.strptime(bound, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return day + timedelta(hours=23) if end else day


def span(start: str, end: str) -> Tuple[datetime, datetime]:
    first, last = parse(start, False), parse(end, True)
    if last < first:
        raise ValueError("--to is before --from")
    return first, last


def bounds(first: datetime, last: datetime) -> Bounds:
    """Request bounds for the hours `first..last`: a bound on a day edge is written as the day."""
    lo = first.strftime("%Y-%m-%d") if first.hour == 0 else first.strftime("%Y-%m-%dT%H")
    hi = last.strftime("%Y-%m-%d") if last.hour == 23 else last.strftime("%Y-%m-%dT%H")
    return lo, hi


def days(start: str, end: str) -> List[Bounds]:
    """One piece per UTC day touched by the range, edges kept to the hour."""
    first, last = span(start, end)
    pieces, cursor = [], first
    while cursor <= last:
        piece_end = min(cursor.replace(hour=23), last)
        pieces.append(bounds(cursor, piece_end))
        cursor = piece_end + HOUR
    return pieces


def windows(start: str, end: str, max_days: int = MAX_RANGE_DAYS) -> List[Bounds]:
    """Pieces touching at most `max_days` calendar days each: what one api call accepts."""
    first, last = span(start, end)
    pieces, cursor = [], first
    while cursor <= last:
        piece_end = min(cursor.replace(hour=23) + timedelta(days=max_days - 1), last)
        pieces.append(bounds(cursor, piece_end))
        cursor = piece_end + HOUR
    return pieces


def halves(start: str, end: str) -> Optional[List[Bounds]]:
    """Two contiguous pieces of the range, or None for a single hour (which cannot be split)."""
    first, last = span(start, end)
    count = int((last - first) / HOUR) + 1
    if count < 2:
        return None
    mid = first + HOUR * (count // 2 - 1)
    return [bounds(first, mid), bounds(mid + HOUR, last)]


def hour_of(key: str) -> Optional[datetime]:
    match = HOUR_OF_KEY.search(key)
    if not match:
        return None
    return datetime.strptime(f"{match.group(1)}T{match.group(2)}", "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)


def narrowed(keys: Sequence[str]) -> Optional[Bounds]:
    """The smallest window covering the hours of these keys, or None if any key names no hour."""
    hours = [hour_of(key) for key in keys]
    if not hours or any(h is None for h in hours):
        return None
    return bounds(min(hours), max(hours))  # type: ignore[type-var]
