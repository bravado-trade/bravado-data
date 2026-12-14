"""Mutation check: break each guard and show that the test protecting it goes red.

    python tests/mutants.py

Each mutant replaces ONE exact snippet (it must occur exactly once, otherwise
the mutant is INVALID, never silently skipped) in a fresh copy of the repo, runs
the suite there, and is KILLED only if the run fails AND the named test is among
the failures. The unmutated baseline must pass first. Exit code 0 means every
mutant was killed by its named test; anything else (a survivor, an invalid
mutant, a red baseline) exits 1.
"""
from __future__ import annotations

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
MUTANTS = [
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
    ("poll-202", C, "if reply.status == 202:", "if reply.status == 299:",
     "test_slice_answers_202_then_200"),
    ("refresh-on-expiry", C, "if refreshes >= args.max_refreshes:", "if True:",
     "test_expired_link_requests_the_manifest_again_and_finishes"),
    ("refresh-bound", C, "refreshes += 1", "refreshes += 0",
     "test_expired_links_beyond_the_refresh_limit_fail_without_looping"),
    ("dotted-ticker", C, r'TICKER = re.compile(r"^[A-Z0-9](?:[A-Z0-9-]|\.(?=[A-Z0-9])){0,63}$")',
     r'TICKER = re.compile(r"^[A-Z0-9](?:[A-Z0-9-]){0,63}$")',
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("sign-sorted-query", A, "entries = sorted((str(k), str(v))", "entries = list((str(k), str(v))",
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("sign-dot-unreserved", A, 'b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~"',
     'b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_~"',
     "test_dotted_ticker_slice_is_signed_sent_and_named_correctly"),
    ("unknown-not-retried", C, "            return EXIT_UNKNOWN\n", "            continue\n",
     "test_unknown_outcome_is_never_retried"),
    ("unknown-needs-yes", C, 'if job.status in ("requesting", "unknown"):', 'if job.status in ("requesting",):',
     "test_unknown_outcome_is_never_retried"),
    ("skip-complete", C, "return status if status in OK_STATUSES else None", "return None",
     "test_complete_download_with_expired_links_requests_nothing_on_rerun"),
    ("redact-links", R, 'return (host.group(0) if host else "https://") + "/<presigned-url-redacted>"', "return url",
     "test_redact_hides_presigned_links"),
    ("credentials-mode", A, "if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):", "if False:",
     "test_credentials_file_readable_by_others_is_refused"),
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


def main() -> int:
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
        for index, (name, file, old, new, test) in enumerate(MUTANTS):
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
    return 0 if killed == len(rows) == len(MUTANTS) else 1


if __name__ == "__main__":
    sys.exit(main())
