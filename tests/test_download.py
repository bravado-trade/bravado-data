"""End-to-end, offline: the real CLI against the fake api and object store."""
from __future__ import annotations

import json
import os

from conftest import DOTTED
from fakeserver import FakeObject, b64sha

WEEKISH = ["download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02", "--yes", "--parallel", "1"]


def _files(root):
    found = []
    for base, _, names in os.walk(root):
        for name in names:
            if ".bravado-data" not in base:
                found.append(os.path.relpath(os.path.join(base, name), root))
    return sorted(found)


def _report(out, dataset="book_snapshots"):
    folder = os.path.join(out, dataset)
    name = next(n for n in os.listdir(folder) if n.startswith("_report-"))
    with open(os.path.join(folder, name)) as handle:
        return json.load(handle)


# ── happy path ─────────────────────────────────────────────────────────────
def test_happy_path_downloads_and_verifies_every_file(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0
    assert fake.count("/bulk/book_snapshots") == 1 and fake.count("/bulk/estimate") == 1
    parquet = [f for f in _files(out) if f.endswith(".parquet")]
    assert parquet == sorted(os.path.join("book_snapshots", f"dt={o.key.split('dt=')[1].split('/')[0]}",
                                          f"hh={o.key.split('hh=')[1].split('/')[0]}", o.name) for o in fake.objects)
    for obj in fake.objects:
        rel = [f for f in parquet if f.endswith(obj.name)][0]
        with open(os.path.join(out, rel), "rb") as handle:
            assert handle.read() == obj.data
    assert _report(out)["counts"] == {"verified": 4}
    assert "Summary: 4 verified" in result.out


def test_no_presigned_link_or_secret_is_printed_or_kept_in_the_shared_copy(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0
    for text in (result.out, result.err):
        assert "X-Amz-Signature" not in text and fake.secret not in text
    folder = os.path.join(out, "book_snapshots")
    for name in os.listdir(folder):
        if name.startswith("_manifest-"):
            with open(os.path.join(folder, name)) as handle:
                shared = handle.read()
            assert "X-Amz-Signature" not in shared and '"url"' not in shared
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
    result = run(*WEEKISH, "--out", str(tmp_path / "d"))
    assert result.code == 3
    assert "content is not verified" in result.err


# ── 202 then 200 ───────────────────────────────────────────────────────────
def test_slice_answers_202_then_200(fake, run, tmp_path):
    fake.pending_polls = 2
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", "KXHIGHNY-26DEC13-B45",
                 "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.count("/bulk/book_snapshots") == 3  # two polls, then the manifest
    assert result.sleeps[:2] == [0.0, 0.0]  # waited as Retry-After said
    names = sorted(os.path.basename(f) for f in _files(out) if f.endswith(".parquet"))
    assert names == ["KXHIGHNY-26DEC13-B45_2026-12-13_2026-12-13_1.parquet", "KXHIGHNY-26DEC13-B45_2026-12-13_2026-12-13_2.parquet"]


# ── resume ─────────────────────────────────────────────────────────────────
def test_resume_continues_a_partial_file_with_a_range_request(fake, run, tmp_path):
    out = str(tmp_path / "data")
    target = fake.objects[0]
    folder = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=00")
    os.makedirs(folder)
    with open(os.path.join(folder, target.name + ".part"), "wb") as handle:
        handle.write(target.data[:1000])
    result = run(*WEEKISH, "--out", out)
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
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 1
    with open(os.path.join(folder, target.name), "rb") as handle:
        assert handle.read() == target.data


def test_rerun_skips_complete_files_and_requests_nothing(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*WEEKISH, "--out", out).code == 0
    gets, manifests = len(fake.object_gets), fake.count("/bulk/book_snapshots")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0
    assert len(fake.object_gets) == gets and fake.count("/bulk/book_snapshots") == manifests
    assert "4 already present" in result.out


def test_complete_download_with_expired_links_requests_nothing_on_rerun(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*WEEKISH, "--out", out).code == 0
    state_dir = os.path.join(out, ".bravado-data")
    state_file = os.path.join(state_dir, os.listdir(state_dir)[0])
    with open(state_file) as handle:
        state = json.load(handle)
    state["manifest"]["presign_expires_at"] = "2000-01-01T00:00:00Z"  # an old download: its links are long dead
    with open(state_file, "w") as handle:
        json.dump(state, handle)
    calls = len(fake.api_requests)
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.api_requests) == calls  # no estimate, no charged manifest: everything is already here


def test_a_damaged_local_file_is_downloaded_again_on_rerun(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*WEEKISH, "--out", out).code == 0
    target = fake.objects[1]
    path = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=01", target.name)
    with open(path, "r+b") as handle:
        handle.write(b"\x00\x00\x00")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 2
    with open(path, "rb") as handle:
        assert handle.read() == target.data


# ── checksum mismatch ──────────────────────────────────────────────────────
def test_checksum_mismatch_is_downloaded_again_once(fake, run, tmp_path):
    target = fake.objects[2]
    fake.corrupt_serves[target.name] = 1
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 2
    assert _report(out)["counts"] == {"verified": 4}


def test_checksum_mismatch_twice_fails_loudly(fake, run, tmp_path):
    target = fake.objects[2]
    fake.corrupt_serves[target.name] = 99
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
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
    run(*WEEKISH, "--out", out)
    path = os.path.join(out, "book_snapshots", "dt=2026-12-01", "hh=00", target.name)
    assert os.path.getsize(path) == len(target.data)
    assert len(fake.gets_of(target.name)) == 2


# ── retries with backoff ───────────────────────────────────────────────────
def test_transient_store_errors_are_retried_with_backoff(fake, run, tmp_path):
    target = fake.objects[0]
    fake.fail_serves[target.name] = 2
    result = run(*WEEKISH, "--out", str(tmp_path / "data"))
    assert result.code == 0, result.err
    assert len(fake.gets_of(target.name)) == 3
    assert len(result.sleeps) == 2 and 0.7 < result.sleeps[0] < 1.3 and 1.5 < result.sleeps[1] < 2.5


# ── expired links ──────────────────────────────────────────────────────────
def test_expired_link_requests_the_manifest_again_and_finishes(fake, run, tmp_path):
    fake.expire_after_gets = 1
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 0, result.err
    assert fake.count("/bulk/book_snapshots") == 2
    assert len(fake.gets_of(fake.objects[0].name)) == 1  # the file already fetched is not fetched again
    assert _report(out)["counts"] == {"verified": 4}
    assert "charged again" in result.out or "charged again" in result.err


def test_expired_links_beyond_the_refresh_limit_fail_without_looping(fake, run, tmp_path):
    fake.expire_after_gets, fake.expire_every_generation = 0, True
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out, "--max-refreshes", "1")
    assert result.code == 1
    assert fake.count("/bulk/book_snapshots") == 2
    assert "refresh limit 1 reached" in result.err
    assert _report(out)["counts"] == {"link_expired": 4}


# ── dotted tickers ─────────────────────────────────────────────────────────
def test_dotted_ticker_slice_is_signed_sent_and_named_correctly(fake, run, tmp_path):
    out = str(tmp_path / "data")
    result = run("download", "book_snapshots", "--from", "2026-12-13T05", "--to", "2026-12-13T05", "--ticker", DOTTED,
                 "--out", out, "--yes")
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0
    sent = [r for r in fake.api_requests if r["path"].endswith("/bulk/book_snapshots")]
    assert sent and all(r["query"]["ticker"] == DOTTED for r in sent)
    names = sorted(os.path.basename(f) for f in _files(out) if f.endswith(".parquet"))
    assert names[0] == f"{DOTTED}_2026-12-13T05_2026-12-13T05_1.parquet"
    assert os.path.isdir(os.path.join(out, "book_snapshots", f"ticker={DOTTED}"))


def test_dotted_ticker_estimate(fake, run):
    result = run("estimate", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", "KXBIGGESTQUAKE-13DEC26-5.2")
    assert result.code == 0, result.err
    assert fake.bad_signatures == 0


def test_malformed_tickers_are_refused_before_any_request(fake, run, tmp_path):
    for bad in ("KX..A", "KXA.", ".KXA", "kxlower", "KX A"):
        result = run("estimate", "book_snapshots", "--from", "2026-12-13", "--to", "2026-12-13", "--ticker", bad)
        assert result.code == 2, bad
    assert fake.api_requests == []


# ── a charged request with no readable answer ──────────────────────────────
def test_unknown_outcome_is_never_retried(fake, run, tmp_path):
    fake.manifest_override = (504, b"<html><body>504 Gateway Time-out</body></html>", "text/html")
    out = str(tmp_path / "data")
    result = run(*WEEKISH, "--out", out)
    assert result.code == 5
    assert fake.count("/bulk/book_snapshots") == 1
    assert "may have been charged" in result.err
    fake.manifest_override = None
    # Even a user at a terminal who answers "y" to everything is not asked: the rerun needs an explicit --yes.
    again = run("download", "book_snapshots", "--from", "2026-12-01", "--to", "2026-12-02", "--out", out, answer="y")
    assert again.code == 4
    assert again.prompts == []
    assert "may have been charged" in again.err
    assert fake.count("/bulk/book_snapshots") == 1


def test_refusal_is_reported_with_a_hint(fake, run, tmp_path):
    fake.manifest_override = (403, json.dumps({"code": "HISTORIC_DEPTH_REQUIRED", "error": "needs the product"}).encode(), "application/json")
    result = run(*WEEKISH, "--out", str(tmp_path / "d"))
    assert result.code == 1
    assert "HISTORIC_DEPTH_REQUIRED" in result.err and "catalog and estimate work without it" in result.err


# ── verify, offline ────────────────────────────────────────────────────────
def test_verify_finds_a_file_changed_after_download(fake, run, tmp_path):
    out = str(tmp_path / "data")
    assert run(*WEEKISH, "--out", out).code == 0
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
