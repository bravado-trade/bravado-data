"""A slice refused with 409 BULK_SLICE_TOO_LARGE is halved like a 413, on the download and on the estimate.

The api refuses a slice whose worst-case read is over its per-request limit before any query, so nothing is
charged, and names `worst_bytes` and `max_bytes`. The fake applies the same rule: (hours in the window) x
`slice_bytes_per_hour` against `slice_max_bytes`, for ticker requests.
"""
from __future__ import annotations

import json
from datetime import timedelta

from bravado_data import chunks

SERIES = "KXMLBGAME"  # a series code: every market of the series, as one slice
HOUR = timedelta(hours=1)
MONTH = ("--from", "2026-05-22", "--to", "2026-06-21")  # 31 days, 744 hours: one slice window


def _sent(fake, path):
    return [(r["query"]["from"], r["query"]["to"]) for r in fake.api_requests if r["path"].endswith(path)]


def _hours(fake, piece):
    return fake.window_hours(fake.window({"from": piece[0], "to": piece[1]}))


def _contiguous(pieces):
    spans = [chunks.span(a, b) for a, b in pieces]
    return all(nxt[0] == prev[1] + HOUR for prev, nxt in zip(spans, spans[1:]))


def test_a_series_slice_too_large_for_one_request_is_split_until_the_pieces_pass(fake, run, tmp_path):
    fake.slice_max_bytes, fake.max_manifests = 24 * 10, 100  # at most 10 days of hours per request
    out = str(tmp_path / "data")
    argv = ("download", "book_events", *MONTH, "--ticker", SERIES, "--out", out, "--yes")
    result = run(*argv)
    assert result.code == 0, result.err
    sent = fake.manifest_bounds("book_events")
    assert len(sent) == len(set(sent))  # never the same bounds twice
    charged = [c[:2] for c in fake.charged]
    hours = [_hours(fake, piece) for piece in charged]
    assert all(h <= 240 for h in hours), hours  # every piece bought is under the limit
    assert sum(hours) == 744 and _contiguous(charged)  # every hour exactly once, in order
    assert charged[0][0] == "2026-05-22" and charged[-1][1] == "2026-06-21"
    assert "too large for one request (BULK_SLICE_TOO_LARGE); requesting it in two parts" in result.out
    requests = len(fake.api_requests)
    assert run(*argv).code == 0 and len(fake.api_requests) == requests  # the split is remembered


def test_a_slice_still_too_large_at_one_hour_is_reported_with_its_sizes_and_never_looped(fake, run, tmp_path):
    # The estimate passes and the manifest refuses: the manifest's own smallest-piece rule.
    fake.slice_max_bytes, fake.slice_limit_on, fake.max_manifests = 0, {"manifest"}, 100
    out = str(tmp_path / "data")
    result = run("download", "book_events", "--from", "2026-05-22", "--to", "2026-05-22", "--ticker", SERIES, "--out", out, "--yes")
    assert result.code == 1
    sent = fake.manifest_bounds("book_events")
    assert len(sent) == len(set(sent)), sent  # never asked again with the same bounds
    assert fake.charged == []  # refused before any cut
    assert [_hours(fake, piece) for piece in sent] == [24, 12, 6, 3, 1]  # halved down to one hour, then stopped
    assert "still too large for one request at its smallest size (BULK_SLICE_TOO_LARGE, worst_bytes 1 (" in result.err
    assert ", max_bytes 0 (" in result.err


def test_an_estimate_still_too_large_at_one_hour_names_both_sizes(fake, run, tmp_path):
    fake.slice_max_bytes = 0
    result = run("estimate", "book_events", "--from", "2026-05-22", "--to", "2026-05-22", "--ticker", SERIES)
    assert result.code == 1
    sent = _sent(fake, "/bulk/estimate")
    assert len(sent) == len(set(sent)) and [_hours(fake, piece) for piece in sent] == [24, 12, 6, 3, 1]
    assert "is still too large for one request at its smallest size, worst_bytes 1 (" in result.err
    assert ", max_bytes 0 (" in result.err
    # A download whose estimate cannot be split buys nothing at all.
    download = run("download", "book_events", "--from", "2026-05-22", "--to", "2026-05-22", "--ticker", SERIES,
                   "--out", str(tmp_path / "data"), "--yes")
    assert download.code == 1 and fake.manifest_bounds("book_events") == [] and fake.charged == []


def test_an_estimate_too_large_for_one_request_is_split_and_requoted(fake, run):
    fake.slice_max_bytes = 24 * 10
    result = run("estimate", "book_events", *MONTH, "--ticker", SERIES, "--json")
    assert result.code == 0, result.err
    sent = _sent(fake, "/bulk/estimate")
    # the window refused, its two halves refused, then four quarters quoted
    assert len(sent) == len(set(sent)) == 7, sent
    quote = json.loads(result.out)
    per_piece = sum(len(o.data) for o in fake.slice_objects)
    assert quote["windows"] == 4 and quote["split_windows"] == 1
    assert quote["bytes"] == str(4 * per_piece)  # every piece quoted: a refused window is never counted as 0
    assert quote["from"] == "2026-05-22" and quote["to"] == "2026-06-21"
    text = run("estimate", "book_events", *MONTH, "--ticker", SERIES)
    assert text.code == 0 and "1 window(s) were too large for one request and were estimated in parts." in text.out


def test_other_409_refusals_keep_their_meaning(fake, run, tmp_path):
    def manifest_409(code):
        fake.manifest_override = (409, json.dumps({"code": code, "error": "test refusal"}).encode(), "application/json")

    # BULK_SLICE_RANGE_UNAVAILABLE stays "nothing served here": asked once, not split, the run succeeds.
    manifest_409("BULK_SLICE_RANGE_UNAVAILABLE")
    one_day = ("download", "book_events", "--from", "2026-05-22", "--to", "2026-05-22", "--ticker", SERIES, "--yes")
    assert run(*one_day, "--out", str(tmp_path / "a")).code == 0
    assert len(fake.manifest_bounds("book_events")) == 1
    # Any other 409 stays a refusal: asked once, never split.
    manifest_409("BULK_RANGE_CONFLICT")
    result = run(*one_day, "--out", str(tmp_path / "b"))
    assert result.code == 1 and len(fake.manifest_bounds("book_events")) == 2
    assert "requesting it in two parts" not in result.out


def test_an_estimate_refused_for_another_reason_is_not_split(fake, run):
    fake.estimate_override = (409, {"code": "BULK_RANGE_CONFLICT", "error": "test refusal"})
    result = run("estimate", "book_events", *MONTH, "--ticker", SERIES)
    assert result.code == 1 and "BULK_RANGE_CONFLICT" in result.err
    assert len(_sent(fake, "/bulk/estimate")) == 1  # asked once, never halved
