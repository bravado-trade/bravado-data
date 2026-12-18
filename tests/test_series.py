"""`--series S`: a slice of every market of one series, end to end and offline (T3)."""
from __future__ import annotations

import json
import os

from bravado_data.job import job_id

SERIES = "KXETH15M"
DAY = ["--from", "2026-12-13", "--to", "2026-12-13"]


def _files(root):
    found = []
    for base, _, names in os.walk(root):
        for name in names:
            if ".bravado-data" not in base and name.endswith(".parquet"):
                found.append(os.path.relpath(os.path.join(base, name), root))
    return sorted(found)


def _slice_queries(fake, dataset="book_snapshots"):
    return [r["query"] for r in fake.api_requests if r["path"].endswith("/bulk/" + dataset)]


def test_series_download_sends_series_and_files_by_series(fake, run, tmp_path):
    fake.pending_polls = 1
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes")
    assert result.code == 0, result.err
    queries = _slice_queries(fake)
    assert queries and all(q.get("series") == SERIES and "ticker" not in q for q in queries)  # sent as series=, never as a ticker
    assert len(queries) == 2  # one poll, then the manifest
    assert _files(out) == [
        f"book_snapshots/series={SERIES}/2026-12-13_2026-12-13/{SERIES}_2026-12-13_2026-12-13_1.parquet",
        f"book_snapshots/series={SERIES}/2026-12-13_2026-12-13/{SERIES}_2026-12-13_2026-12-13_2.parquet",
    ]


def test_series_estimate_sends_series_and_states_the_ceiling(fake, run):
    result = run("estimate", "book_snapshots", *DAY, "--series", SERIES)
    assert result.code == 0, result.err
    estimates = [r["query"] for r in fake.api_requests if r["path"].endswith("/bulk/estimate")]
    assert estimates == [{"dataset": "book_snapshots", "from": "2026-12-13", "to": "2026-12-13", "series": SERIES}]
    assert "priced at the whole-day ceiling" in result.out


def test_series_and_ticker_together_are_refused_before_any_request(fake, run, tmp_path):
    result = run("download", "book_snapshots", *DAY, "--series", SERIES, "--ticker", "KXETH15M-26DEC13-T3500",
                 "--out", str(tmp_path / "d"), "--yes")
    assert result.code != 0
    assert fake.api_requests == []


def test_malformed_series_is_refused_before_any_request(fake, run, tmp_path):
    for bad in ("kxeth15m", "KXETH15M-", "KX_ETH", "KX%", "A" * 33, ""):
        result = run("download", "book_snapshots", *DAY, "--series", bad, "--out", str(tmp_path / "d"), "--yes")
        assert result.code != 0, bad
    assert fake.api_requests == []


def test_a_series_slice_is_not_split_by_day_only_at_31_days(fake, run, tmp_path):
    result = run("download", "book_snapshots", "--from", "2026-11-01", "--to", "2026-12-10", "--series", SERIES,
                 "--out", str(tmp_path / "data"), "--yes")
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [("2026-11-01", "2026-12-01"), ("2026-12-02", "2026-12-10")]


def test_a_series_and_a_ticker_spelled_alike_never_share_a_job_or_a_folder(fake, run, tmp_path):
    assert job_id("book_snapshots", "2026-12-13", "2026-12-13", None, SERIES) != job_id("book_snapshots", "2026-12-13", "2026-12-13", SERIES)
    assert job_id("book_snapshots", "2026-12-13", "2026-12-13", None, SERIES) != job_id("book_snapshots", "2026-12-13", "2026-12-13", None)
    out = str(tmp_path / "data")
    assert run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes").code == 0
    assert run("download", "book_snapshots", *DAY, "--ticker", SERIES, "--out", out, "--yes").code == 0
    folders = sorted({f.split("/")[1] for f in _files(out)})
    assert folders == [f"series={SERIES}", f"ticker={SERIES}"]


def test_ticker_and_whole_day_job_ids_are_unchanged(fake):
    # Existing state files must still resume: no series, the id is the one it always was.
    raw = json.dumps(["book_snapshots", "2026-12-13", "2026-12-13", "KXBTC-1"], separators=(",", ":"))
    import hashlib
    assert job_id("book_snapshots", "2026-12-13", "2026-12-13", "KXBTC-1") == hashlib.sha256(raw.encode()).hexdigest()[:16]


def test_a_series_rerun_resumes_and_requests_nothing(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes").code == 0
    before = len(fake.api_requests)
    again = run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes")
    assert again.code == 0, again.err
    assert [r for r in fake.api_requests[before:] if r["path"].endswith("/bulk/book_snapshots")] == []


def test_series_report_names_the_series(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes").code == 0
    name = f"_report-{job_id('book_snapshots', '2026-12-13', '2026-12-13', None, SERIES)}.json"
    with open(os.path.join(out, "book_snapshots", name), encoding="utf-8") as handle:
        report = json.load(handle)
    assert report["request"] == {"dataset": "book_snapshots", "from": "2026-12-13", "to": "2026-12-13", "ticker": None, "series": SERIES}


def test_verify_finds_the_series_files(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run("download", "book_snapshots", *DAY, "--series", SERIES, "--out", out, "--yes").code == 0
    result = run("verify", "book_snapshots", *DAY, "--series", SERIES, "--out", out)
    assert result.code == 0, result.err
