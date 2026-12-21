"""Mutation check: break each guard and show that the test protecting it goes red.

    python tests/mutants.py              # every mutant
    python tests/mutants.py --batch 1/3  # the first third (for short runs)

Each mutant replaces ONE exact snippet (it must occur exactly once, otherwise
the mutant is INVALID, never silently skipped) in a fresh copy of the repo, runs
the suite there, and is KILLED only if the run fails AND the named test is among
the failures. The unmutated baseline must pass first. Exit code 0 means every
selected mutant was killed by its named test; anything else (a survivor, an
invalid mutant, a red baseline) exits 1.
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TIMEOUT_S = 60

D, C, A, R = "src/bravado_data/download.py", "src/bravado_data/cli.py", "src/bravado_data/auth.py", "src/bravado_data/redact.py"
K, J = "src/bravado_data/chunks.py", "src/bravado_data/job.py"
UNKNOWN = "test_unknown_outcome_is_never_bought_again_without_rebuy_unknown"
MUTANTS = [
    # verification and resume
    ("sha256-compare", D, 'return "verified" if sha256_b64(path) == sha_b64 else "sha256_mismatch"', 'return "verified"',
     "test_checksum_mismatch_twice_fails_loudly"),
    ("redownload-once", D, "if mismatches >= 2:", "if mismatches >= 1:",
     "test_checksum_mismatch_is_downloaded_again_once"),
    ("range-header", D, 'headers["Range"] = f"bytes={offset}-"', "pass",
     "test_resume_continues_a_partial_file_with_a_range_request"),
    ("no-splice", D, 'mode = "wb"  # the server did not resume', 'mode = "ab"  # the server did not resume',
     "test_a_server_that_ignores_range_restarts_the_file_instead_of_splicing"),
    ("size-check", D, '    if os.path.getsize(path) != size:\n        return "size_mismatch"\n', "",
     "test_wrong_size_without_a_checksum_is_never_accepted"),
    ("retry-backoff", D, "            sleep(backoff(attempt - 1))", "            pass",
     "test_transient_store_errors_are_retried_with_backoff"),
    ("skip-complete", C, "return status if status in OK_STATUSES else None", "return None",
     "test_complete_download_with_expired_links_requests_nothing_on_rerun"),
    # one UTC day at a time
    ("per-day-pieces", C, "return chunks.days(self.args.start, self.args.end)", "return [(self.args.start, self.args.end)]",
     "test_a_week_is_bought_one_day_at_a_time_in_order"),
    ("days-sent-as-days", K, 'lo = first.strftime("%Y-%m-%d") if first.hour == 0 else first.strftime("%Y-%m-%dT%H")',
     'lo = first.strftime("%Y-%m-%dT%H")', "test_keys_without_an_hour_refresh_the_whole_day"),
    ("gap-continues", C, 'if answer.kind == "empty":', 'if answer.kind == "never":',
     "test_a_day_with_no_served_hour_is_a_gap_and_the_run_continues"),
    ("gap-settled", C, 'if job.status == "empty":  # settled', 'if False:  # settled',
     "test_a_day_with_no_served_hour_is_a_gap_and_the_run_continues"),
    ("split-on-413", C, "elif error.status == 413 or (error.status", "elif error.status == 999 or (error.status",
     "test_a_day_too_large_for_one_request_is_split"),
    ("cap-defers", C, 'kind = "cap" if error.code == "BULK_DAILY_CAP_REACHED" else "credit_limit"', 'kind = "credit_limit"',
     "test_daily_allowance_mid_run_keeps_finished_days_and_exits_7"),
    ("cap-split", C, 'too_big = int(str(body.get("requested_bytes"))) > int(str(body.get("cap_bytes")))', "too_big = False",
     "test_a_day_larger_than_the_allowance_is_split"),
    ("yes-needs-a-size", C, 'or narrow the range.")\n                return EXIT_CONFIRM', 'or narrow the range.")',
     "test_yes_does_not_approve_an_estimate_with_no_size"),
    ("run-lock", J, "fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)", "pass",
     "test_a_second_run_on_the_same_folder_is_refused"),
    # 202 polling and expired links
    ("poll-202", C, "if reply.status == 202:", "if reply.status == 299:",
     "test_slice_answers_202_then_200"),
    ("refresh-on-expiry", C, "if refreshes >= self.args.max_refreshes:", "if True:",
     "test_expired_link_refreshes_only_the_missing_hours"),
    ("refresh-bound", C, "refreshes=refreshes + 1)", "refreshes=refreshes)",
     "test_expired_links_beyond_the_refresh_limit_stop_and_stay_stopped"),
    ("refresh-persisted", C, 'refreshes = int(job.state.get("refreshes", 0))', "refreshes = 0",
     "test_expired_links_beyond_the_refresh_limit_stop_and_stay_stopped"),
    ("refresh-narrowed", C, 'narrowed = None if self.args.ticker else chunks.narrowed([e["key"] for e in todo])', "narrowed = None",
     "test_expired_link_refreshes_only_the_missing_hours"),
    ("narrow-needs-every-hour", K, "if not hours or any(h is None for h in hours):\n        return None",
     "hours = [h for h in hours if h is not None]\n    if not hours:\n        return None",
     "test_keys_without_an_hour_refresh_the_whole_day"),
    ("expiry-only-on-expiry", D, 'if "request has expired" in body:', "if True:",
     "test_a_403_that_is_not_expiry_never_buys_again"),
    # a charged request with no usable answer
    ("unknown-not-retried", C, 'return Answer("unknown")\n', "continue\n", UNKNOWN),
    ("unknown-needs-rebuy-flag", C, 'if job.status in BLOCKED and not self.args.rebuy_unknown:\n            self.record(',
     "if False:\n            self.record(", UNKNOWN),
    ("stop-after-unknown", C, "            self.record(job, answer.kind, EXIT_UNKNOWN)\n            self.stop(EXIT_UNKNOWN)\n",
     "            self.record(job, answer.kind, EXIT_UNKNOWN)\n", UNKNOWN),
    ("5xx-is-unknown", C, "if error.status >= 500:", "if error.status >= 600:",
     "test_a_5xx_answer_to_a_manifest_request_is_an_unknown_outcome"),
    ("withheld-200", C, "if not is_manifest(reply.body):", "if False:",
     "test_a_withheld_200_is_reported_with_its_request_id_and_never_bought_again"),
    # signing, tickers, secrets
    ("dotted-ticker", C, r'TICKER = re.compile(r"[A-Z0-9](?:[A-Z0-9-]|\.(?=[A-Z0-9])){0,63}")',
     r'TICKER = re.compile(r"[A-Z0-9](?:[A-Z0-9-]){0,63}")',
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("sign-sorted-query", A, "entries = sorted((str(k), str(v))", "entries = list((str(k), str(v))",
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("sign-dot-unreserved", A, 'b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~"',
     'b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_~"',
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("redact-links", R, 'return (host.group(0) if host else "https://") + "/<presigned-url-redacted>"', "return url",
     "test_redact_hides_presigned_links"),
    ("credentials-mode", A, "if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):", "if False:",
     "test_credentials_file_readable_by_others_is_refused"),
    # 409 BULK_SLICE_TOO_LARGE is split like a 413 (download and estimate); the smallest piece is named, never looped
    ("split-on-409-slice", C, "elif error.status == 413 or (error.status == 409 and error.code == SLICE_TOO_LARGE):",
     "elif error.status == 413:", "test_a_series_slice_too_large_for_one_request_is_split_until_the_pieces_pass"),
    ("split-409-only-its-code", C, "elif error.status == 413 or (error.status == 409 and error.code == SLICE_TOO_LARGE):",
     "elif error.status == 413 or error.status == 409:", "test_other_409_refusals_keep_their_meaning"),
    ("manifest-no-loop", C, "            parts = chunks.halves(job.start, job.end)\n            if parts:",
     "            parts = chunks.halves(job.start, job.end) or [(job.start, job.end)]\n            if parts:",
     "test_a_slice_still_too_large_at_one_hour_is_reported_with_its_sizes_and_never_looped"),
    ("manifest-smallest-named", C, "            detail = too_large_detail(body)\n", "            detail = \"\"\n",
     "test_a_slice_still_too_large_at_one_hour_is_reported_with_its_sizes_and_never_looped"),
    ("estimate-splits", C, "        if not (error.status == 409 and error.code == SLICE_TOO_LARGE):\n            raise",
     "        raise", "test_an_estimate_too_large_for_one_request_is_split_and_requoted"),
    ("estimate-409-only-its-code", C, "        if not (error.status == 409 and error.code == SLICE_TOO_LARGE):",
     "        if not error.status == 409:", "test_an_estimate_refused_for_another_reason_is_not_split"),
    ("estimate-requotes", C, "return [quote for lo, hi in parts for quote in _window_quotes(client, dataset, lo, hi, ticker)]",
     'return [dict(error.body, bytes="0", credits=0, usd=0)]', "test_an_estimate_too_large_for_one_request_is_split_and_requoted"),
    ("estimate-no-loop", C, "        if not parts:\n            message", "        if False:\n            message",
     "test_an_estimate_still_too_large_at_one_hour_names_both_sizes"),
    ("estimate-smallest-named", C, "is still too large for one request at its smallest size{too_large_detail(error.body)}",
     "is still too large for one request at its smallest size", "test_an_estimate_still_too_large_at_one_hour_names_both_sizes"),
]

FAILED = re.compile(r"^FAILED \S+::(\w+)", re.MULTILINE)


def copy_tree(dest: str) -> None:
    ignore = shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache")
    for part in ("src", "tests"):
        shutil.copytree(os.path.join(ROOT, part), os.path.join(dest, part), ignore=ignore)
    shutil.copy(os.path.join(ROOT, "pyproject.toml"), dest)


def run_suite(tree: str):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    try:
        done = subprocess.run([sys.executable, "-m", "pytest", "-q", "-rf", "-p", "no:cacheprovider"], cwd=tree, env=env,
                              capture_output=True, text=True, timeout=TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return None, ""
    return done.returncode, done.stdout + done.stderr


def select(batch: str) -> list:
    index, count = (int(n) for n in batch.split("/"))
    if not 1 <= index <= count:
        raise SystemExit("--batch is i/n with 1 <= i <= n")
    size = -(-len(MUTANTS) // count)
    return list(enumerate(MUTANTS))[(index - 1) * size:index * size]


def main() -> int:
    options = argparse.ArgumentParser()
    options.add_argument("--batch", default="1/1")
    chosen = select(options.parse_args().batch)
    started = time.time()
    with tempfile.TemporaryDirectory(prefix="bravado-data-mutants-") as tmp:
        base = os.path.join(tmp, "baseline")
        copy_tree(base)
        rc, out = run_suite(base)
        if rc != 0:
            print(f"BASELINE RED (rc={rc}): no mutant table without a passing baseline")
            print(out[-3000:])
            return 1
        print(f"baseline: green ({out.strip().splitlines()[-1]})")
        rows = []
        for index, (name, file, old, new, test) in chosen:
            tree = os.path.join(tmp, f"m{index:02d}")
            copy_tree(tree)
            path = os.path.join(tree, file)
            with open(path, encoding="utf-8") as handle:
                text = handle.read()
            anchors = text.count(old)
            if anchors != 1:
                rows.append((name, "INVALID", f"anchor occurs {anchors} times in {file}"))
                continue
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(text.replace(old, new))
            rc, out = run_suite(tree)
            failed = set(FAILED.findall(out))
            if rc is None:
                rows.append((name, "INVALID", f"timeout after {TIMEOUT_S}s"))
            elif rc == 0:
                rows.append((name, "SURVIVED", f"suite green; {test} did not catch it"))
            elif rc == 1 and test in failed:
                rows.append((name, "KILLED", f"by {test}" + (f" (+{len(failed) - 1} more)" if len(failed) > 1 else "")))
            elif rc == 1:
                rows.append((name, "INVALID", f"red, but not by {test}: {sorted(failed)}"))
            else:
                rows.append((name, "INVALID", f"pytest rc={rc} (collection or import error)"))
    width = max(len(r[0]) for r in rows)
    for name, verdict, detail in rows:
        print(f"{name:<{width}}  {verdict:<8}  {detail}")
    killed = sum(1 for r in rows if r[1] == "KILLED")
    print(f"{killed}/{len(rows)} killed in {time.time() - started:.1f}s")
    return 0 if killed == len(rows) == len(chosen) else 1


if __name__ == "__main__":
    sys.exit(main())
