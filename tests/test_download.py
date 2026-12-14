"""End-to-end, offline: the real CLI against the fake api and object store."""
from __future__ import annotations

import json
import os

from conftest import DOTTED, hourly_objects
from fakeserver import FakeObject, b64sha

from bravado_data.job import RunLock

TWO_DAYS = ["download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02", "--yes", "--parallel", "1"]
WEEK = [f"2026-12-0{d}" for d in range(1, 8)]


def _files(root):
    found = []
    for base, _, names in os.walk(root):
        for name in names:
            if ".bravado-data" not in base:
                found.append(os.path.relpath(os.path.join(base, name), root))
    return sorted(found)


def _parquet(root):
    return [f for f in _files(root) if f.endswith(".parquet")]


def _report(out, dataset="book_snapshots"):
    folder = os.path.join(out, dataset)
    name = next(n for n in os.listdir(folder) if n.startswith("_report-"))
    with open(os.path.join(folder, name)) as handle:
        return json.load(handle)


def _states(out):
    state_dir = os.path.join(out, ".bravado-data")
    return [os.path.join(state_dir, n) for n in sorted(os.listdir(state_dir)) if n.endswith(".json")]


def _day(n):
    return (f"2026-12-0{n}", f"2026-12-0{n}")


# ── happy path ─────────────────────────────────────────────────────────────
def test_happy_path_downloads_and_verifies_every_file(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0
    assert fake.manifest_bounds() == [_day(1), _day(2)] and fake.count("/bulk/estimate") == 1
    assert _parquet(out) == sorted(os.path.join("book_snapshots", f"dt={o.key.split('dt=')[1].split('/')[0]}",
                                                f"hh={o.key.split('hh=')[1].split('/')[0]}", o.name) for o in fake.objects)
    for obj in fake.objects:
        rel = [f for f in _parquet(out) if f.endswith(obj.name)][0]
        with open(os.path.join(out, rel), "rb") as handle:
            assert handle.read() == obj.data
    assert _report(out)["counts"] == {"verified": 4}
    assert "Summary: 4 verified" in result.out


def test_no_presigned_link_or_secret_is_printed_or_kept_in_the_shared_copy(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0
    for text in (result.out, result.err):
        assert "X-Amz-Signature" not in text and fake.secret not in text
    folder = os.path.join(out, "book_snapshots")
    shared = [n for n in os.listdir(folder) if n.startswith("_manifest-")]
    assert len(shared) == 2
    for name in shared:
        with open(os.path.join(folder, name)) as handle:
            text = handle.read()
        assert "X-Amz-Signature" not in text and '"url"' not in text
    state_dir = os.path.join(out, ".bravado-data")
    for name in os.listdir(state_dir):
        assert os.stat(os.path.join(state_dir, name)).st_mode & 0o077 == 0  # the state holds links: owner only


def test_catalog_and_estimate(fake, run):
    result = run("catalog")
    assert result.code == 0 and "book_snapshots" in result.out and "$10/GB" in result.out
    result = run("estimate", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02T05")
    assert result.code == 0 and "Estimate:" in result.out
    assert fake.bad_signatures == 0


def test_no_checksum_published_is_reported_as_size_only(fake, run, tmp_path):
    for obj in fake.objects:
        obj.publish_sha = False
    result = run(*TWO_DAYS, "--out", str(tmp_path / "d"))
    assert result.code == 3
    assert "content is not verified" in result.err


# ── one UTC day at a time ──────────────────────────────────────────────────
def test_a_week_is_bought_one_day_at_a_time_in_order(fake, run, tmp_path):
    fake.objects = hourly_objects(days=WEEK)
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", WEEK[0], "--to", WEEK[-1], "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [(d, d) for d in WEEK]
    assert [c[:2] for c in fake.charged] == [(d, d) for d in WEEK]  # each day charged exactly once
    assert fake.count("/bulk/estimate") == 1  # one estimate, one confirmation, for the whole range
    # every file of a day is fetched before the next day is requested
    manifests = [i for i, e in enumerate(fake.events) if e[0] == "manifest"]
    for n, day in enumerate(WEEK):
        gets = [i for i, e in enumerate(fake.events) if e[0] == "get" and day in e[1]]
        assert len(gets) == 2 and min(gets) > manifests[n]
        if n + 1 < len(WEEK):
            assert max(gets) < manifests[n + 1]
    assert _report(out)["counts"] == {"verified": 14}
    assert "7 manifests" in result.out


def test_partial_days_at_the_edges_keep_their_hours(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-01T01", "--to", "2026-12-02T00", "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [("2026-12-01T01", "2026-12-01"), ("2026-12-02", "2026-12-02T00")]
    assert [os.path.basename(f) for f in _parquet(out)] == ["part-2026-12-01-01.parquet", "part-2026-12-02-00.parquet"]


def test_a_day_with_no_served_hour_is_a_gap_and_the_run_continues(fake, run, tmp_path):
    fake.objects = hourly_objects(days=("2026-12-02",))
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [_day(1), _day(2)]
    assert [c[:2] for c in fake.charged] == [_day(2)]  # the empty day was refused before any charge
    assert "no data: 2026-12-01" in result.out
    again = run(*TWO_DAYS, "--out", out)  # the gap is settled: a rerun does not ask for it again
    assert again.code == 0 and len(fake.manifest_bounds()) == 2


def test_a_day_too_large_for_one_request_is_split(fake, run, tmp_path):
    fake.max_objects, fake.max_manifests = 1, 100
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-01", "--out", out, "--yes")
    assert result.code == 0, result.err
    # halved until each part fits: 00-11, 00-05, 00-02, then 00 and 01-02 (the empty halves answer 409, free)
    assert [c[:2] for c in fake.charged] == [("2026-12-01", "2026-12-01T00"), ("2026-12-01T01", "2026-12-01T02")]
    assert _report(out)["counts"] == {"verified": 2}
    requests = len(fake.api_requests)
    assert run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-01", "--out", out, "--yes").code == 0
    assert len(fake.charged) == 2 and len(fake.api_requests) == requests  # the split is remembered


def test_daily_allowance_mid_run_keeps_finished_days_and_exits_7(fake, run, tmp_path):
    day_bytes = sum(len(o.data) for o in fake.objects if "2026-12-01" in o.key)
    fake.cap_bytes = day_bytes + 10
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 7, result.err
    assert "resets at 2026-12-15T00:00:00.000Z" in result.err
    assert [c[:2] for c in fake.charged] == [_day(1)]
    assert _report(out)["counts"] == {"verified": 2}
    fake.used_bytes = 0  # the allowance resets
    calls = len(fake.api_requests)
    again = run(*TWO_DAYS, "--out", out)
    assert again.code == 0, again.err
    assert [c[:2] for c in fake.charged] == [_day(1), _day(2)]
    assert fake.manifest_bounds()[-1] == _day(2) and len(fake.api_requests) == calls + 2  # one estimate, one manifest


def test_a_day_larger_than_the_allowance_is_split(fake, run, tmp_path):
    fake.cap_bytes, fake.max_manifests = int(len(fake.objects[0].data) * 1.5), 100
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-01", "--out", out, "--yes")
    assert result.code == 7, result.err
    assert [c[:2] for c in fake.charged] == [("2026-12-01", "2026-12-01T00")]


# ── 202 then 200 ───────────────────────────────────────────────────────────
def test_slice_answers_202_then_200(fake, run, tmp_path):
    fake.pending_polls = 2
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", "KXHIGHNY-26DEC13-B45",
                 "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.count("/bulk/book_snapshots") == 3  # two polls, then the manifest
    assert result.sleeps[:2] == [0.0, 0.0]  # waited as Retry-After said
    names = sorted(os.path.basename(f) for f in _parquet(out))
    assert names == ["KXHIGHNY-26DEC13-B45_2026-12-13_2026-12-13_1.parquet", "KXHIGHNY-26DEC13-B45_2026-12-13_2026-12-13_2.parquet"]


def test_a_slice_is_not_split_by_day_only_at_31_days(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-11-01", "--to", "2026-12-10", "--ticker", "KXHIGHNY-26DEC13-B45",
                 "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [("2026-11-01", "2026-12-01"), ("2026-12-02", "2026-12-10")]


# ── resume ─────────────────────────────────────────────────────────────────
def test_resume_continues_a_partial_file_with_a_range_request(fake, run, tmp_path):
    out = str(tmp_path / "data")
    target = fake.objects[0]
    folder = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=00")
    os.makedirs(folder)
    with open(os.path.join(folder, target.name + ".part"), "wb") as handle:
        handle.write(target.data[:1000])
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert [g["range"] for g in fake.gets_of(target.name)] == ["bytes=1000-"]
    with open(os.path.join(folder, target.name), "rb") as handle:
        assert handle.read() == target.data


def test_a_server_that_ignores_range_restarts_the_file_instead_of_splicing(fake, run, tmp_path):
    fake.ignore_range = True
    out = str(tmp_path / "data")
    target = fake.objects[0]
    folder = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=00")
    os.makedirs(folder)
    with open(os.path.join(folder, target.name + ".part"), "wb") as handle:
        handle.write(target.data[:1000])
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 1
    with open(os.path.join(folder, target.name), "rb") as handle:
        assert handle.read() == target.data


def test_rerun_skips_finished_days_with_no_api_call(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*TWO_DAYS, "--out", out).code == 0
    gets, calls = len(fake.object_gets), len(fake.api_requests)
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0
    assert len(fake.object_gets) == gets and len(fake.api_requests) == calls
    assert "4 already present" in result.out


def test_complete_download_with_expired_links_requests_nothing_on_rerun(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*TWO_DAYS, "--out", out).code == 0
    for state_file in _states(out):
        with open(state_file) as handle:
            state = json.load(handle)
        state["manifest"]["presign_expires_at"] = "2000-01-01T00:00:00Z"  # an old download: its links are long dead
        with open(state_file, "w") as handle:
            json.dump(state, handle)
    calls = len(fake.api_requests)
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.api_requests) == calls  # no estimate, no charged manifest: everything is already here


def test_a_damaged_local_file_is_downloaded_again_on_rerun(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*TWO_DAYS, "--out", out).code == 0
    target = fake.objects[1]
    path = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=01", target.name)
    with open(path, "r+b") as handle:
        handle.write(b"\x00\x00\x00")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 2
    with open(path, "rb") as handle:
        assert handle.read() == target.data


def test_a_second_run_on_the_same_folder_is_refused(fake, run, tmp_path):
    out = str(tmp_path / "data")
    os.makedirs(out)
    with RunLock(out):
        result = run(*TWO_DAYS, "--out", out)
    assert result.code == 1
    assert "Another bravado-data download" in result.err
    assert fake.api_requests == []


# ── checksum mismatch ──────────────────────────────────────────────────────
def test_checksum_mismatch_is_downloaded_again_once(fake, run, tmp_path):
    target = fake.objects[2]
    fake.corrupt_serves[target.name] = 1
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 2
    assert _report(out)["counts"] == {"verified": 4}


def test_checksum_mismatch_twice_fails_loudly(fake, run, tmp_path):
    target = fake.objects[2]
    fake.corrupt_serves[target.name] = 99
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 1
    assert len(fake.gets_of(target.name)) == 2
    assert "sha256_mismatch" in result.err and "not delivered intact" in result.err
    folder = os.path.join(out, "book_snapshots", "dt=2026-12-02", "hh=00")
    assert os.path.exists(os.path.join(folder, target.name + ".corrupt"))
    assert not os.path.exists(os.path.join(folder, target.name))
    assert _report(out)["counts"] == {"sha256_mismatch": 1, "verified": 3}


def test_wrong_size_without_a_checksum_is_never_accepted(fake, run, tmp_path):
    target = fake.objects[0]
    target.publish_sha = False
    fake.short_serves[target.name] = 1
    out = str(tmp_path / "data")
    run(*TWO_DAYS, "--out", out)
    path = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=00", target.name)
    assert os.path.getsize(path) == len(target.data)
    assert len(fake.gets_of(target.name)) == 2


# ── retries with backoff ───────────────────────────────────────────────────
def test_transient_store_errors_are_retried_with_backoff(fake, run, tmp_path):
    target = fake.objects[0]
    fake.fail_serves[target.name] = 2
    result = run(*TWO_DAYS, "--out", str(tmp_path / "data"))
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 3
    assert len(result.sleeps) == 2 and 0.7 < result.sleeps[0] < 1.3 and 1.5 < result.sleeps[1] < 2.5


# ── expired links ──────────────────────────────────────────────────────────
def test_expired_link_refreshes_only_the_missing_hours(fake, run, tmp_path):
    fake.expire_after_gets = 1
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [_day(1), ("2026-12-01T01", "2026-12-01T01"), _day(2)]
    assert fake.charged[1][2] == len(fake.objects[1].data)  # the refresh paid for the missing hour only
    assert len(fake.gets_of(fake.objects[0].name)) == 1  # the file already fetched is not fetched again
    assert _report(out)["counts"] == {"verified": 4}
    assert "charged again" in result.out


def test_keys_without_an_hour_refresh_the_whole_day(fake, run, tmp_path):
    # An hourly window drops objects whose key names no hour, so such a day is refreshed as a day.
    fake.objects = [FakeObject("lake/x/book_snapshots/dt=2026-12-01/hh=00/part-a.parquet", os.urandom(1000)),
                    FakeObject("lake/x/book_snapshots/dt=2026-12-01/part-b.parquet", os.urandom(1000))]
    fake.expire_after_gets = 0
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-01", "--out", out, "--yes", "--parallel", "1")
    assert result.code == 0, result.err
    assert fake.manifest_bounds() == [_day(1), _day(1)]
    assert os.path.exists(os.path.join(out, "book_snapshots", "dt=2026-12-01", "part-b.parquet"))


def test_expired_links_beyond_the_refresh_limit_stop_and_stay_stopped(fake, run, tmp_path):
    fake.expire_after_gets, fake.expire_every_generation = 0, True
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out, "--max-refreshes", "1")
    assert result.code == 1
    assert fake.manifest_bounds() == [_day(1), ("2026-12-01", "2026-12-01T01")]
    assert "refresh limit 1 reached" in result.err
    assert _report(out)["counts"] == {"link_expired": 2}
    assert "not requested: 2026-12-02" in result.out  # links outlived twice: nothing more is bought this run
    fake.expire_after_gets = None  # the store is healthy again
    again = run(*TWO_DAYS, "--out", out, "--max-refreshes", "1")
    assert again.code == 1  # day 1 keeps its limit across runs (no third request for it) ...
    assert fake.manifest_bounds()[2:] == [_day(2)]  # ... and does not hold back day 2


def test_a_403_that_is_not_expiry_never_buys_again(fake, run, tmp_path):
    fake.deny_names = {fake.objects[0].name}
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 1
    assert fake.manifest_bounds() == [_day(1), _day(2)]  # no refresh: new links would be refused the same way
    assert _report(out)["counts"] == {"access_denied": 1, "verified": 3}


# ── dotted tickers ─────────────────────────────────────────────────────────
def test_dotted_ticker_slice_is_signed_sent_and_named_correctly(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-13T05", "--to", "2026-12-13T05", "--ticker", DOTTED,
                 "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0
    sent = [r for r in fake.api_requests if r["path"].endswith("/bulk/book_snapshots")]
    assert sent and all(r["query"]["ticker"] == DOTTED for r in sent)
    names = sorted(os.path.basename(f) for f in _parquet(out))
    assert names[0] == f"{DOTTED}_2026-12-13T05_2026-12-13T05_1.parquet"
    assert os.path.isdir(os.path.join(out, "book_snapshots", f"ticker={DOTTED}"))


def test_dotted_ticker_estimate(fake, run):
    result = run("estimate", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", "KXBIGGESTQUAKE-13DEC26-5.2")
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0


def test_malformed_tickers_and_bounds_are_refused_before_any_request(fake, run, tmp_path):
    for bad in ("KX..A", "KXA.", ".KXA", "kxlower", "KX A", "KXA\n"):
        result = run("estimate", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", bad)
        assert result.code == 2, bad
    for start, end in (("2026-12-02", "2026-12-01"), ("2026-12-01T05", "2026-12-01T04"), ("2026-12-01\n", "2026-12-01")):
        assert run("estimate", "book_snapshots", "--from", start, "--to", end).code == 2, (start, end)
    assert fake.api_requests == []


# ── estimates over 31 days ─────────────────────────────────────────────────
def test_ranges_over_31_days_are_estimated_in_windows_and_summed(fake, run):
    result = run("estimate", "book_snapshots", "--from", "2026-11-01", "--to", "2026-12-13", "--json")
    assert result.code == 0, result.err
    sent = [(r["query"]["from"], r["query"]["to"]) for r in fake.api_requests if r["path"].endswith("/bulk/estimate")]
    assert sent == [("2026-11-01", "2026-12-01"), ("2026-12-02", "2026-12-13")]
    quote = json.loads(result.out)
    assert quote["bytes"] == str(sum(len(o.data) for o in fake.objects)) and quote["windows"] == 2


def test_yes_does_not_approve_an_estimate_with_no_size(fake, run, tmp_path):
    fake.estimate_bytes_null = True
    result = run(*TWO_DAYS, "--out", str(tmp_path / "d"))
    assert result.code == 4
    assert "states no size" in result.err
    assert fake.manifest_bounds() == []


# ── a charged request with no usable answer ────────────────────────────────
def test_unknown_outcome_is_never_bought_again_without_rebuy_unknown(fake, run, tmp_path):
    fake.manifest_override = (504, b"<html><body>504 Gateway Time-out</body></html>", "text/html")
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 5
    assert fake.manifest_bounds() == [_day(1)]  # nothing more is bought in a run that lost an answer
    assert "may have been charged" in result.err
    fake.manifest_override = None
    # --yes approves new purchases; it never re-buys a day that may already have been charged.
    again = run(*TWO_DAYS, "--out", out)
    assert again.code == 5
    assert fake.manifest_bounds() == [_day(1), _day(2)]
    assert "may have been charged" in again.err
    # A terminal user who answers "y" is not asked about it either.
    asked = run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02", "--out", out, answer="y")
    assert asked.code == 5 and asked.prompts == [] and len(fake.manifest_bounds()) == 2
    rebuy = run(*TWO_DAYS, "--out", out, "--rebuy-unknown")
    assert rebuy.code == 0, rebuy.err
    assert fake.manifest_bounds() == [_day(1), _day(2), _day(1)]


def test_a_5xx_answer_to_a_manifest_request_is_an_unknown_outcome(fake, run, tmp_path):
    fake.manifest_override = (503, json.dumps({"code": "BULK_EXPORT_UNAVAILABLE", "error": "could not be built"}).encode(), "application/json")
    result = run(*TWO_DAYS, "--out", str(tmp_path / "d"))
    assert result.code == 5
    assert "may have been charged" in result.err and "Nothing was charged" not in result.err


def test_a_withheld_200_is_reported_with_its_request_id_and_never_bought_again(fake, run, tmp_path):
    fake.withhold_manifests = 1
    out = str(tmp_path / "data")
    result = run(*TWO_DAYS, "--out", out)
    assert result.code == 5
    assert "req-test-1" in result.err and "RESPONSE_WITHHELD" in result.err
    again = run(*TWO_DAYS, "--out", out)
    assert again.code == 5
    assert [c[:2] for c in fake.charged] == [_day(1), _day(2)]  # day 1 is not bought a second time


def test_refusal_is_reported_with_a_hint(fake, run, tmp_path):
    fake.manifest_override = (403, json.dumps({"code": "HISTORIC_DEPTH_REQUIRED", "error": "needs the product"}).encode(), "application/json")
    result = run(*TWO_DAYS, "--out", str(tmp_path / "d"))
    assert result.code == 1
    assert "HISTORIC_DEPTH_REQUIRED" in result.err and "catalog and estimate work without it" in result.err
    assert len(fake.manifest_bounds()) == 1  # the same refusal would answer every day: stop asking


# ── verify, offline ────────────────────────────────────────────────────────
def test_verify_finds_a_file_changed_after_download(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*TWO_DAYS, "--out", out).code == 0
    gets = len(fake.object_gets)
    target = fake.objects[3]
    path = os.path.join(out, "book_snapshots", "dt=2026-12-02", "hh=01", target.name)
    with open(path, "r+b") as handle:
        handle.write(b"\xff")
    result = run("verify", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02", "--out", out)
    assert result.code == 1
    assert "sha256_mismatch" in result.out
    assert len(fake.object_gets) == gets  # verify is offline


def test_b64sha_matches_what_the_store_publishes():
    data = b"parquet bytes"
    obj = FakeObject("lake/x/dt=2026-12-01/hh=00/a.parquet", data)
    assert b64sha(obj.data).endswith("=") and len(b64sha(obj.data)) == 44
