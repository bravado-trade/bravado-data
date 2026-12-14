"""`bravado-data`: bulk download of Bravado market-data history.

    bravado-data catalog
    bravado-data estimate book_snapshots --from 2026-12-01 --to 2026-12-07 [--ticker T]
    bravado-data download book_snapshots --from 2026-12-01 --to 2026-12-07 --out ./data [--ticker T] [--yes]
    bravado-data verify   book_snapshots --from 2026-12-01 --to 2026-12-07 --out ./data [--ticker T] [--parquet]

Exit codes: 0 every file verified against its published sha256; 3 every file
complete, but some have no published checksum (size checked, content not
verified); 1 a failure; 2 usage or credentials; 4 confirmation needed or
declined; 5 a charged request got no readable answer (it may have been
charged); 6 a slice is still being cut after --max-wait.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from typing import Callable, Dict, List, Optional, TextIO

from . import __version__
from .auth import CredentialError, load_credentials
from .client import DEFAULT_API_URL, ApiError, Client, UnknownOutcome, retry_after
from .download import OK_STATUSES, FileResult, LayoutError, fetch_all, plan, verify
from .job import Job
from .redact import redact

EXIT_OK, EXIT_FAIL, EXIT_USAGE, EXIT_UNVERIFIED, EXIT_CONFIRM, EXIT_UNKNOWN, EXIT_PENDING = 0, 1, 2, 3, 4, 5, 6
BOUND = re.compile(r"^\d{4}-\d{2}-\d{2}(T([01]\d|2[0-3]))?$")
TICKER = re.compile(r"^[A-Z0-9](?:[A-Z0-9-]|\.(?=[A-Z0-9])){0,63}$")
DATASET = re.compile(r"^[a-z0-9][a-z0-9_]{0,63}$")


class Io:
    """Every line the CLI prints goes through `redact`."""

    def __init__(self, out: TextIO = sys.stdout, err: TextIO = sys.stderr, ask: Optional[Callable[[str], str]] = None,
                 interactive: Optional[bool] = None):
        self.out, self.err = out, err
        self.interactive = sys.stdin.isatty() if interactive is None else interactive
        self.ask = ask or input

    def say(self, text: str = "") -> None:
        print(redact(text), file=self.out, flush=True)

    def warn(self, text: str) -> None:
        print(redact(text), file=self.err, flush=True)

    def confirm(self, question: str, assume_yes: bool) -> bool:
        if assume_yes:
            self.say(f"{question} Yes (--yes).")
            return True
        if not self.interactive:
            self.warn(f"{question} Not a terminal: rerun with --yes to proceed.")
            return False
        return self.ask(redact(f"{question} [y/N] ")).strip().lower() in ("y", "yes")


def human_bytes(value: object) -> str:
    try:
        n = float(int(str(value)))
    except (TypeError, ValueError):
        return "unknown size"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1000 or unit == "TB":
            return f"{int(n)} B" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1000
    return str(value)


def show_gaps(io: Io, body: dict) -> None:
    """Gaps are published facts, printed as such: hours with no file are not charged."""
    days = body.get("missing_days") or []
    hours = body.get("missing_hours") or []
    unavailable = body.get("unavailable_days") or []
    gaps = body.get("declared_gaps") or []
    if not (days or hours or unavailable or gaps):
        return
    io.say("Coverage notes (nothing is charged for hours with no file):")
    if unavailable:
        io.say(f"  days with no served hour: {', '.join(map(str, unavailable))}")
    if days:
        io.say(f"  days with no data: {', '.join(map(str, days))}")
    if hours:
        io.say(f"  hours with no file: {', '.join(map(str, hours))}")
    for gap in gaps:
        if isinstance(gap, dict):
            io.say(f"  {gap.get('from', '?')} to {gap.get('to', '?')} (end exclusive): {gap.get('reason') or 'declared partial'}")


def show_estimate(io: Io, quote: dict) -> None:
    bound = "up to " if quote.get("basis") == "whole_day_partitions_upper_bound" else ""
    credits, usd = quote.get("credits"), quote.get("usd")
    line = f"Estimate: {bound}{human_bytes(quote.get('bytes'))}"
    line += f", {bound}{credits} credits" if credits is not None else ", credits not stated"
    if usd is not None:
        line += f" (${usd} at your plan's list price)"
    io.say(line + f"  [basis: {quote.get('basis') or 'unknown'}]")
    if quote.get("ticker"):
        io.say("  A per-market slice is priced at the whole-day ceiling; the slice delivered is smaller.")
    if quote.get("reason"):
        io.say(f"  {quote['reason']}")
    show_gaps(io, quote)


# ── commands ───────────────────────────────────────────────────────────────
def cmd_catalog(args: argparse.Namespace, io: Io, client: Client) -> int:
    catalog = client.catalog()
    if args.json:
        io.say(json.dumps(catalog, indent=2, sort_keys=True))
        return EXIT_OK
    for venue in catalog.get("venues") or []:
        io.say(f"{venue.get('venue', '?')} (as of {venue.get('as_of') or 'unknown'})")
        for ds in venue.get("datasets") or []:
            cov = ds.get("coverage") or {}
            price = f"${ds['usd_per_gb']}/GB" if ds.get("usd_per_gb") is not None else (ds.get("price_reason") or "no price stated")
            io.say(f"  {ds.get('dataset', '?'):<24} {ds.get('status') or '-':<12} "
                   f"{(cov.get('first_day') or '?')} .. {(cov.get('last_day') or '?')}  "
                   f"{human_bytes(cov.get('bytes')):>10}  {price}  {ds.get('label') or ''}")
    io.say("Full schemas, coverage and limitations: bravado-data catalog --json")
    return EXIT_OK


def cmd_estimate(args: argparse.Namespace, io: Io, client: Client) -> int:
    quote = client.estimate(args.dataset, args.start, args.end, args.ticker)
    if args.json:
        io.say(json.dumps(quote, indent=2, sort_keys=True))
    else:
        show_estimate(io, quote)
    return EXIT_OK


def _request_manifest(args: argparse.Namespace, io: Io, client: Client, job: Job, sleep: Callable[[float], None],
                      now: Callable[[], float]) -> Optional[int]:
    """The ONLY place a charged call is made. Returns an exit code, or None once a manifest is held."""
    deadline = now() + args.max_wait
    while True:
        job.mark("requesting")  # before the call: a crash from here on is an unknown outcome, never a silent retry
        try:
            reply = client.manifest(args.dataset, args.start, args.end, args.ticker)
        except UnknownOutcome as error:
            job.mark("unknown")
            io.warn(f"No readable answer to the manifest request ({error}). It may have been charged. "
                    "Check your usage in the Console, then rerun with --yes to request it again.")
            return EXIT_UNKNOWN
        except ApiError as error:
            if error.status == 429 and now() < deadline:
                # Throttled before anything was started or charged: wait and ask again.
                wait = retry_after(error.body, error.headers, default=10.0)
                job.mark("new")
                io.say(f"Busy ({error.code}); asking again in {wait:.0f}s.")
                sleep(wait)
                continue
            job.mark("refused", last_refusal={"status": error.status, "code": error.code})
            io.warn(f"Refused: {error}. Nothing was charged for data.")
            show_gaps(io, error.body)
            return EXIT_FAIL
        if reply.status == 202:
            job.mark("pending", polls=job.state.get("polls", 0) + 1)
            wait = retry_after(reply.body, reply.headers, default=10.0)
            if now() + wait > deadline:
                io.warn(f"The slice is still being cut (state {reply.body.get('state', '?')}). "
                        "Rerun the same command to keep polling; polling never starts a second cut.")
                return EXIT_PENDING
            io.say(f"Slice being cut ({reply.body.get('state', '?')}); checking again in {wait:.0f}s.")
            sleep(wait)
            continue
        credits = reply.body.get("credits") or {}
        charges = job.state.get("charges", []) + [credits]
        job.mark("granted", manifest=reply.body, charged_requests=job.state.get("charged_requests", 0) + 1, charges=charges)
        io.say(f"Manifest received: {reply.body.get('object_count')} file(s), {human_bytes(reply.body.get('total_bytes'))}; "
               f"charged {credits.get('bytes', 'unknown')} data credits + {credits.get('request', 'unknown')} request credit. "
               f"Links valid until {reply.body.get('presign_expires_at', 'unknown')}.")
        show_gaps(io, reply.body)
        return None


def _quote_and_confirm(args: argparse.Namespace, io: Io, client: Client, job: Job, question: str) -> bool:
    quote = client.estimate(args.dataset, args.start, args.end, args.ticker)
    job.state["estimate"] = quote
    job.save()
    show_estimate(io, quote)
    return io.confirm(question, args.yes)


def _present(out_dir: str, entry: dict) -> Optional[str]:
    path = os.path.join(out_dir, entry["rel"])
    if not os.path.exists(path):
        return None
    status = verify(path, entry["size"], entry["sha256_b64"])
    return status if status in OK_STATUSES else None


def cmd_download(args: argparse.Namespace, io: Io, client: Client, sleep: Callable[[float], None] = time.sleep,
                 now: Callable[[], float] = time.time, opener=None) -> int:
    started = now()
    os.makedirs(args.out, exist_ok=True)
    job = Job(args.out, args.dataset, args.start, args.end, args.ticker).load()

    if job.status in ("requesting", "unknown"):
        io.warn("A previous manifest request for this exact range got no readable answer: it may have been charged.")
        if not args.yes:
            io.warn("Check your usage in the Console. Rerun with --yes to request it again.")
            return EXIT_CONFIRM
    if job.status == "pending":
        io.say("Resuming the poll of a slice being cut (no data is charged until it is ready).")
        code = _request_manifest(args, io, client, job, sleep, now)
        if code is not None:
            return code
    elif job.status != "granted":
        if not _quote_and_confirm(args, io, client, job, "Request this export now? The manifest is a charged request."):
            return EXIT_CONFIRM
        code = _request_manifest(args, io, client, job, sleep, now)
        if code is not None:
            return code

    done: Dict[str, FileResult] = {}
    refreshes = 0
    while True:
        try:
            entries = plan(job.state["manifest"], args.dataset, args.ticker)
        except LayoutError as error:
            io.warn(f"Cannot place the files safely: {error}")
            return EXIT_FAIL
        done = {rel: r for rel, r in done.items() if r.status != "link_expired"}  # a refused link is fetched again
        todo = []
        for entry in entries:
            if entry["rel"] in done:
                continue
            status = _present(args.out, entry)
            if status:
                done[entry["rel"]] = FileResult(entry["key"], entry["rel"], entry["size"], status, "already present")
            else:
                todo.append(entry)
        if not todo:
            return _report(args, io, job, entries, done, started, now)
        if not job.links_valid(now()):
            if refreshes >= args.max_refreshes:
                for entry in todo:
                    done[entry["rel"]] = FileResult(entry["key"], entry["rel"], entry["size"], "link_expired", "links expired")
                io.warn(f"{len(todo)} file(s) left and the download links have expired (refresh limit {args.max_refreshes} reached). "
                        "Rerun the same command to continue; completed files are kept.")
                return _report(args, io, job, entries, done, started, now)
            io.say(f"{len(todo)} file(s) left and the download links have expired.")
            if not _quote_and_confirm(args, io, client, job, "Request fresh links? This requests the manifest again and is charged again."):
                return EXIT_CONFIRM
            code = _request_manifest(args, io, client, job, sleep, now)
            if code is not None:
                return code
            refreshes += 1
            continue
        io.say(f"Downloading {len(todo)} file(s), {args.parallel} at a time...")
        for result in fetch_all(todo, args.out, args.parallel, **({"opener": opener} if opener else {}), sleep=sleep,
                                on_done=lambda r: io.say(f"  {r.status:<16} {r.path}" + (f"  ({r.detail})" if r.detail else ""))):
            done[result.path] = result
        if not any(r.status == "link_expired" for r in done.values()):
            return _report(args, io, job, entries, done, started, now)
        job.state["manifest"]["presign_expires_at"] = "1970-01-01T00:00:00Z"  # a refused link: treat the set as expired
        job.save()


def _report(args: argparse.Namespace, io: Io, job: Job, entries: List[dict], done: Dict[str, FileResult],
            started: float, now: Callable[[], float]) -> int:
    results = [done.get(e["rel"]) or FileResult(e["key"], e["rel"], e["size"], "missing") for e in entries]
    manifest = dict(job.state["manifest"])
    manifest["objects"] = [{k: v for k, v in o.items() if k not in ("url", "provenance_url")} for o in manifest.get("objects", [])]
    base = os.path.join(args.out, args.dataset)
    os.makedirs(base, exist_ok=True)
    # Names start with "_" so Parquet readers that scan the folder (pyarrow, polars) skip them.
    with open(os.path.join(base, f"_manifest-{job.id}.json"), "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)  # links stripped: this copy is safe to share
    counts: Dict[str, int] = {}
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
    report = {
        "request": job.state["request"],
        "manifests_requested": job.state.get("charged_requests", 0),
        "charges": job.state.get("charges", []),
        "files": [{"key": r.key, "path": r.path, "size_bytes": str(r.size), "status": r.status, "detail": r.detail} for r in results],
        "counts": counts,
    }
    report_name = f"_report-{job.id}.json"
    with open(os.path.join(base, report_name), "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, sort_keys=True)
    fetched = sum(r.bytes_fetched for r in results)
    present = sum(1 for r in results if r.detail == "already present")
    io.say("Summary: " + ", ".join(f"{n} {s}" for s, n in sorted(counts.items()))
           + (f" ({present} already present)" if present else "")
           + f"; {human_bytes(fetched)} downloaded in {now() - started:.0f}s; "
           + f"manifests requested: {report['manifests_requested']}. Report: {os.path.join(args.dataset, report_name)}")
    failed = [r for r in results if r.status not in OK_STATUSES]
    if failed:
        io.warn(f"{len(failed)} file(s) not delivered intact: " + ", ".join(sorted({r.status for r in failed}))
                + ". Rerun the same command to resume them.")
        return EXIT_FAIL
    if any(r.status == "size_only" for r in results):
        io.warn("Every file is complete. Some have no published checksum: their size matches, their content is not verified.")
        return EXIT_UNVERIFIED
    return EXIT_OK


def cmd_verify(args: argparse.Namespace, io: Io, now: Callable[[], float] = time.time) -> int:
    started = now()
    job = Job(args.out, args.dataset, args.start, args.end, args.ticker).load()
    if job.status != "granted":
        io.warn("No manifest is held for this request in this directory; run download first.")
        return EXIT_FAIL
    parquet = None
    if args.parquet:
        try:
            import pyarrow.parquet as parquet  # type: ignore[import-not-found,no-redef]
        except ImportError:
            io.warn('--parquet needs pyarrow: pip install "bravado-data[parquet] @ git+https://github.com/bravado-trade/bravado-data"')
            return EXIT_USAGE
    entries = plan(job.state["manifest"], args.dataset, args.ticker)
    done: Dict[str, FileResult] = {}
    for entry in entries:
        path = os.path.join(args.out, entry["rel"])
        status = verify(path, entry["size"], entry["sha256_b64"]) if os.path.exists(path) else "missing"
        detail = ""
        if parquet is not None and status in OK_STATUSES:
            try:
                detail = f"{parquet.ParquetFile(path).metadata.num_rows} rows"
            except Exception as error:  # a file that is not readable Parquet is a failure, whatever its checksum
                status, detail = "not_parquet", type(error).__name__
        done[entry["rel"]] = FileResult(entry["key"], entry["rel"], entry["size"], status, detail)
        io.say(f"  {status:<16} {entry['rel']}" + (f"  ({detail})" if detail else ""))
    return _report(args, io, job, entries, done, started, now)


# ── argument parsing ───────────────────────────────────────────────────────
def _bound(value: str) -> str:
    if not BOUND.match(value):
        raise argparse.ArgumentTypeError("use YYYY-MM-DD or YYYY-MM-DDTHH (UTC, hour 00-23)")
    return value


def _ticker(value: str) -> str:
    if not TICKER.match(value):
        raise argparse.ArgumentTypeError("not a market ticker (A-Z, 0-9, '-' and '.', at most 64 characters)")
    return value


def _dataset(value: str) -> str:
    if not DATASET.match(value):
        raise argparse.ArgumentTypeError("not a dataset name; see bravado-data catalog")
    return value


def _parallel(value: str) -> int:
    n = int(value)
    if not 1 <= n <= 16:
        raise argparse.ArgumentTypeError("use 1 to 16")
    return n


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(prog="bravado-data", description="Bulk download of Bravado market-data history.")
    top.add_argument("--version", action="version", version=f"bravado-data {__version__}")
    top.add_argument("--api-url", default=os.environ.get("BRAVADO_API_URL", DEFAULT_API_URL), help=argparse.SUPPRESS)
    top.add_argument("--credentials", default=None, help="credentials file (default ~/.config/bravado/credentials)")
    sub = top.add_subparsers(dest="command", required=True)

    cat = sub.add_parser("catalog", help="datasets, coverage and your plan's price")
    cat.add_argument("--json", action="store_true", help="print the full catalog")

    def window(p: argparse.ArgumentParser) -> None:
        p.add_argument("dataset", type=_dataset)
        p.add_argument("--from", dest="start", required=True, type=_bound, help="first UTC day or hour, inclusive")
        p.add_argument("--to", dest="end", required=True, type=_bound, help="last UTC day or hour, inclusive")
        p.add_argument("--ticker", type=_ticker, default=None, help="one market: a per-market slice")

    est = sub.add_parser("estimate", help="the size and cost of a request")
    window(est)
    est.add_argument("--json", action="store_true")
    dl = sub.add_parser("download", help="request a manifest and download its files")
    window(dl)
    dl.add_argument("--out", required=True, help="output directory")
    dl.add_argument("--yes", action="store_true", help="do not ask before a charged request")
    dl.add_argument("--parallel", type=_parallel, default=4, help="parallel downloads, 1-16 (default 4)")
    dl.add_argument("--max-wait", type=float, default=1800.0, help="seconds to keep polling a slice (default 1800)")
    dl.add_argument("--max-refreshes", type=int, default=1, help="times to request fresh links if they expire (default 1)")
    ver = sub.add_parser("verify", help="re-check downloaded files against their manifest, offline")
    window(ver)
    ver.add_argument("--out", required=True)
    ver.add_argument("--parquet", action="store_true", help="also open each file with pyarrow")
    return top


def main(argv: Optional[List[str]] = None, io: Optional[Io] = None, sleep: Callable[[float], None] = time.sleep) -> int:
    io = io or Io()
    try:
        args = parser().parse_args(argv)
    except SystemExit as exit_:
        return EXIT_USAGE if exit_.code else EXIT_OK
    try:
        if args.command == "verify":
            return cmd_verify(args, io)
        client = Client(load_credentials(path=args.credentials), api_url=args.api_url, sleep=sleep)
        if args.command == "download":
            return cmd_download(args, io, client, sleep=sleep)
        return {"catalog": cmd_catalog, "estimate": cmd_estimate}[args.command](args, io, client)
    except CredentialError as error:
        io.warn(f"Credentials: {error}")
        return EXIT_USAGE
    except ApiError as error:
        io.warn(f"Refused: {error}")
        return EXIT_FAIL
    except UnknownOutcome as error:
        io.warn(f"No readable answer from the api: {error}")
        return EXIT_FAIL
    except ValueError as error:
        io.warn(f"Error: {redact(error)}")
        return EXIT_USAGE
    except KeyboardInterrupt:
        io.warn("Interrupted. Rerun the same command to resume.")
        return EXIT_FAIL


def main_entry() -> None:
    sys.exit(main())


if __name__ == "__main__":
    main_entry()
