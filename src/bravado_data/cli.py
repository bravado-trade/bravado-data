"""`bravado-data`: bulk download of Bravado market-data history.

    bravado-data catalog
    bravado-data estimate book_snapshots --from 2026-12-01 --to 2026-12-07 [--ticker T]
    bravado-data download book_snapshots --from 2026-12-01 --to 2026-12-07 --out ./data [--ticker T] [--yes]
    bravado-data verify   book_snapshots --from 2026-12-01 --to 2026-12-07 --out ./data [--ticker T] [--parquet]

A download is bought one UTC day at a time (a single-market slice: one request
per 31 days), in order, and each day is downloaded and verified before the
next is requested.

Exit codes: 0 every file verified against its published sha256; 3 every file
complete, but some have no published checksum (size checked, content not
verified); 1 a failure; 2 usage or credentials; 4 confirmation needed or
declined; 5 a charged request got no usable answer (it may have been
charged); 6 a slice is still being cut after --max-wait; 7 the plan's daily
download allowance is used up (rerun after it resets).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, TextIO, Tuple

from . import __version__, chunks
from .auth import CredentialError, load_credentials
from .client import DEFAULT_API_URL, ApiError, Client, UnknownOutcome, retry_after
from .download import OK_STATUSES, FileResult, LayoutError, fetch_all, plan, verify
from .job import BLOCKED, Job, LockBusy, RunLock, job_id
from .redact import redact

EXIT_OK, EXIT_FAIL, EXIT_USAGE, EXIT_UNVERIFIED, EXIT_CONFIRM, EXIT_UNKNOWN, EXIT_PENDING, EXIT_CAP = 0, 1, 2, 3, 4, 5, 6, 7
# Most severe first: the exit code of a run is its most severe piece.
SEVERITY = (EXIT_UNKNOWN, EXIT_FAIL, EXIT_CONFIRM, EXIT_CAP, EXIT_PENDING, EXIT_UNVERIFIED, EXIT_OK)
BOUND = re.compile(r"\d{4}-\d{2}-\d{2}(T([01]\d|2[0-3]))?")
TICKER = re.compile(r"[A-Z0-9](?:[A-Z0-9-]|\.(?=[A-Z0-9])){0,63}")
DATASET = re.compile(r"[a-z0-9][a-z0-9_]{0,63}")
UPPER_BOUND = "whole_day_partitions_upper_bound"
# A slice whose worst-case read is over the api's per-request limit. The api refuses it before any query, so
# nothing is charged, and its body carries `worst_bytes` and `max_bytes`. It is split like a 413.
SLICE_TOO_LARGE = "BULK_SLICE_TOO_LARGE"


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


def worst(codes: List[int]) -> int:
    return min(codes, key=SEVERITY.index) if codes else EXIT_OK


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
    bound = "up to " if quote.get("basis") == UPPER_BOUND else ""
    credits, usd = quote.get("credits"), quote.get("usd")
    line = f"Estimate: {bound}{human_bytes(quote.get('bytes'))}"
    line += f", {bound}{credits} credits" if credits is not None else ", credits not stated"
    if usd is not None:
        line += f" (${usd} at your plan's list price)"
    io.say(line + f"  [basis: {quote.get('basis') or 'unknown'}]")
    if quote.get("windows"):
        io.say(f"  Summed over {quote['windows']} estimates of at most {chunks.MAX_RANGE_DAYS} days each.")
    if quote.get("split_windows"):
        io.say(f"  {quote['split_windows']} window(s) were too large for one request and were estimated in parts.")
    if quote.get("ticker"):
        io.say("  A per-market slice is priced at the whole-day ceiling; the slice delivered is smaller.")
    if quote.get("reason"):
        io.say(f"  {quote['reason']}")
    show_gaps(io, quote)


def too_large_detail(body: dict) -> str:
    """', worst_bytes W (h), max_bytes M (h)' from a too-large refusal, or '' when it carries neither."""
    sizes = [(key, body.get(key)) for key in ("worst_bytes", "max_bytes") if body.get(key) is not None]
    return "".join(f", {key} {value} ({human_bytes(value)})" for key, value in sizes)


def _window_quotes(client: Client, dataset: str, start: str, end: str, ticker: Optional[str]) -> List[dict]:
    """The quotes for one window. A window refused as too large is halved and each half quoted again, never
    counted as 0. At a single hour (`halves` gives None) the refusal is raised, naming both sizes."""
    try:
        return [client.estimate(dataset, start, end, ticker)]
    except ApiError as error:
        if not (error.status == 409 and error.code == SLICE_TOO_LARGE):
            raise
        parts = chunks.halves(start, end)
        if not parts:
            message = f"{start}..{end} is still too large for one request at its smallest size{too_large_detail(error.body)}"
            raise ApiError(error.status, error.code, dict(error.body, error=message), error.headers) from None
        return [quote for lo, hi in parts for quote in _window_quotes(client, dataset, lo, hi, ticker)]


def _sum(values: List[object], cast: Callable[[object], object]) -> object:
    if any(v is None for v in values):
        return None
    try:
        return sum(cast(v) for v in values)  # type: ignore[misc]
    except (TypeError, ValueError):
        return None


def estimate_range(client: Client, dataset: str, start: str, end: str, ticker: Optional[str]) -> dict:
    """One estimate per window the api accepts (31 days), summed. Nothing here is charged for data. A window
    refused as too large for one request is estimated in parts (`split_windows` counts those windows)."""
    quotes, split = [], 0
    for lo, hi in chunks.windows(start, end):
        parts = _window_quotes(client, dataset, lo, hi, ticker)
        split += len(parts) > 1
        quotes.extend(parts)
    if len(quotes) == 1:
        return quotes[0]
    merged = dict(quotes[0])
    if split:
        merged["split_windows"] = split
    total = _sum([q.get("bytes") for q in quotes], lambda v: int(str(v)))
    usd = _sum([q.get("usd") for q in quotes], lambda v: float(str(v)))
    merged.update({
        "from": start, "to": end, "windows": len(quotes),
        "bytes": None if total is None else str(total),
        "credits": _sum([q.get("credits") for q in quotes], lambda v: v if isinstance(v, (int, float)) else float(str(v))),
        "usd": None if usd is None else round(float(usd), 2),  # type: ignore[arg-type]
        "basis": UPPER_BOUND if any(q.get("basis") == UPPER_BOUND for q in quotes)
        else (quotes[0].get("basis") if len({q.get("basis") for q in quotes}) == 1 else "mixed"),
        "reason": " ".join(dict.fromkeys(str(q["reason"]) for q in quotes if q.get("reason"))) or None,
    })
    for key in ("missing_days", "missing_hours", "unavailable_days"):
        merged[key] = [v for q in quotes for v in (q.get(key) or [])]
    seen, gaps = set(), []
    for gap in (g for q in quotes for g in (q.get("declared_gaps") or []) if isinstance(g, dict)):
        mark = (gap.get("from"), gap.get("to"), gap.get("reason"))
        if mark not in seen:  # a gap can run past a window: list it once
            seen.add(mark)
            gaps.append(gap)
    merged["declared_gaps"] = gaps
    return merged


# ── catalog, estimate ──────────────────────────────────────────────────────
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
    quote = estimate_range(client, args.dataset, args.start, args.end, args.ticker)
    if args.json:
        io.say(json.dumps(quote, indent=2, sort_keys=True))
    else:
        show_estimate(io, quote)
    return EXIT_OK


# ── download and verify ────────────────────────────────────────────────────
@dataclass
class Answer:
    kind: str  # granted | pending | empty | too_large | cap | credit_limit | busy | unknown | unusable | refused
    body: dict = field(default_factory=dict)
    error: Optional[ApiError] = None


def is_manifest(body: dict) -> bool:
    return isinstance(body.get("objects"), list) and isinstance(body.get("presign_expires_at"), str) and body.get("total_bytes") is not None


def label(job: Job) -> str:
    return job.start if job.start == job.end else f"{job.start}..{job.end}"


class Run:
    def __init__(self, args: argparse.Namespace, io: Io, client: Optional[Client], sleep: Callable[[float], None],
                 now: Callable[[], float], opener=None):
        self.args, self.io, self.client, self.sleep, self.now, self.opener = args, io, client, sleep, now, opener
        self.buying = True  # cleared by anything that makes another purchase this run unsafe or pointless
        self.stop_code = EXIT_OK  # why buying stopped: what the pieces left unrequested report
        self.refreshed: set = set()  # pieces whose links were refreshed in THIS run
        self.codes: List[int] = []
        self.pieces: List[dict] = []
        self.results: List[FileResult] = []
        self.jobs: List[Job] = []

    # ── the pieces of the range ────────────────────────────────────────────
    def load(self, bounds: List[Tuple[str, str]]) -> List[Job]:
        jobs = []
        for start, end in bounds:
            job = Job(self.args.out, self.args.dataset, start, end, self.args.ticker).load()
            parts = job.state.get("parts")
            if job.status == "split" and parts:
                jobs.extend(self.load([(str(p[0]), str(p[1])) for p in parts]))
            else:
                jobs.append(job)
        return jobs

    def piece_bounds(self) -> List[Tuple[str, str]]:
        # A slice is one server-side cut per request: never split by day, only at the 31-day limit.
        if self.args.ticker:
            return chunks.windows(self.args.start, self.args.end)
        return chunks.days(self.args.start, self.args.end)

    def needs_purchase(self, job: Job) -> bool:
        if job.state.get("manifest") or job.status in ("pending", "empty"):
            return False
        return job.status not in BLOCKED or self.args.rebuy_unknown

    def record(self, job: Job, status: str, code: int, detail: str = "") -> None:
        self.pieces.append({"from": job.start, "to": job.end, "status": status, "detail": detail})
        self.codes.append(code)

    def stop(self, code: int) -> None:
        """No new purchase for the rest of this run."""
        if self.buying or SEVERITY.index(code) < SEVERITY.index(self.stop_code):
            self.stop_code = code
        self.buying = False

    # ── the one charged call ───────────────────────────────────────────────
    def request(self, job: Job, start: str, end: str) -> Answer:
        """A manifest request for `start..end`, polled through 202s. Returns once it is settled either way."""
        deadline = self.now() + self.args.max_wait
        resume = "granted" if job.state.get("manifest") else ("pending" if job.status == "pending" else "new")
        while True:
            job.mark("requesting", requested={"from": start, "to": end})  # a crash from here on is an unknown outcome
            try:
                reply = self.client.manifest(self.args.dataset, start, end, self.args.ticker)  # type: ignore[union-attr]
            except UnknownOutcome as error:
                job.mark("unknown")
                self.io.warn(f"{label(job)}: no readable answer to the manifest request ({error}). It may have been charged. "
                             "Check your usage in the Console; rerun with --rebuy-unknown to request it again.")
                return Answer("unknown")
            except ApiError as error:
                if error.status >= 500:
                    # A 5xx can follow the charge: never assume it was free.
                    job.mark("unknown", last_refusal={"status": error.status, "code": error.code})
                    self.io.warn(f"{label(job)}: {error}. It may have been charged. "
                                 "Check your usage in the Console; rerun with --rebuy-unknown to request it again.")
                    return Answer("unknown", error.body, error)
                if error.status == 429:
                    wait = retry_after(error.body, error.headers, default=10.0)
                    job.mark(resume)  # throttled before anything was started or charged
                    if self.now() + wait > deadline:
                        return Answer("busy", error.body, error)
                    self.io.say(f"{label(job)}: busy ({error.code}); asking again in {wait:.0f}s.")
                    self.sleep(wait)
                    continue
                job.mark("granted" if resume == "granted" else "refused", last_refusal={"status": error.status, "code": error.code})
                kind = "refused"
                if error.status == 409 and error.code in ("BULK_RANGE_UNAVAILABLE", "BULK_SLICE_RANGE_UNAVAILABLE"):
                    kind = "empty"
                elif error.status == 413 or (error.status == 409 and error.code == SLICE_TOO_LARGE):
                    kind = "too_large"
                elif error.status == 402:
                    kind = "cap" if error.code == "BULK_DAILY_CAP_REACHED" else "credit_limit"
                return Answer(kind, error.body, error)
            if reply.status == 202:
                job.mark("pending", polls=job.state.get("polls", 0) + 1)
                wait = retry_after(reply.body, reply.headers, default=10.0)
                if self.now() + wait > deadline:
                    self.io.warn(f"{label(job)}: the slice is still being cut (state {reply.body.get('state', '?')}). Rerun the same "
                                 "command to keep polling: polling never starts a second cut, and checks with the same key are free.")
                    return Answer("pending", reply.body)
                self.io.say(f"{label(job)}: slice being cut ({reply.body.get('state', '?')}); checking again in {wait:.0f}s.")
                self.sleep(wait)
                continue
            if not is_manifest(reply.body):
                job.mark("unusable", withheld={"code": reply.body.get("code"), "request_id": reply.body.get("request_id")},
                         charged_requests=job.state.get("charged_requests", 0) + 1)
                self.io.warn(f"{label(job)}: the api accepted the manifest request (so it was probably charged) but sent no usable "
                             f"manifest (code {reply.body.get('code', 'none')}, request_id {reply.body.get('request_id', 'none')}). "
                             "Contact support quoting the request_id; rerun with --rebuy-unknown to request it again.")
                return Answer("unusable", reply.body)
            return Answer("granted", reply.body)

    def charged(self, job: Job, body: dict, **fields: object) -> None:
        credits = body.get("credits") or {}
        job.mark("granted", received_at=self.now(), charged_requests=job.state.get("charged_requests", 0) + 1,
                 charges=job.state.get("charges", []) + [credits], **fields)
        self.io.say(f"{label(job)}: manifest received, {body.get('object_count')} file(s), {human_bytes(body.get('total_bytes'))}; "
                    f"charged {credits.get('bytes', 'unknown')} data credits + {credits.get('request', 'unknown')} request credit. "
                    f"Links valid until {body.get('presign_expires_at', 'unknown')}.")
        show_gaps(self.io, body)

    def refused(self, job: Job, answer: Answer) -> Optional[List[Job]]:
        """A request that did not deliver. Returns the pieces that replace it, if it was split."""
        error, body = answer.error, answer.body
        code = error.code if error else answer.kind
        if answer.kind == "empty":
            job.mark("empty")
            self.io.say(f"{label(job)}: no served data in this range ({code}); nothing charged.")
            show_gaps(self.io, body)
            if body.get("slice_available_from"):
                self.io.say(f"  per-market slices are available from {body['slice_available_from']}")
            self.record(job, "no_data", EXIT_OK, code)
            return None
        if answer.kind == "pending":
            self.record(job, "pending", EXIT_PENDING)  # a slow cut stops nothing else
            return None
        too_big = answer.kind == "too_large"
        if answer.kind == "cap":
            try:
                too_big = int(str(body.get("requested_bytes"))) > int(str(body.get("cap_bytes")))
            except ValueError:
                too_big = False
        if too_big:
            parts = chunks.halves(job.start, job.end)
            if parts:
                job.mark("split", parts=[list(p) for p in parts])
                self.io.say(f"{label(job)}: too large for one request ({code}); requesting it in two parts. "
                            "Nothing was charged for the refused request.")
                return self.load(parts)
        if answer.kind == "cap":
            job.mark("deferred", resets_at=body.get("resets_at"))
            self.io.warn(f"{label(job)}: your plan's daily download allowance is used up (it resets at {body.get('resets_at', 'unknown')}). "
                         "Nothing was charged for it. Rerun the same command after that time; finished days are kept.")
            self.record(job, "deferred", EXIT_CAP, f"resets at {body.get('resets_at')}")
            self.stop(EXIT_CAP)
        elif answer.kind == "busy":
            self.io.warn(f"{label(job)}: the api is busy ({code}); nothing was charged. Rerun later to continue.")
            self.record(job, "busy", EXIT_FAIL)
            self.stop(EXIT_FAIL)
        elif answer.kind in ("unknown", "unusable"):
            self.record(job, answer.kind, EXIT_UNKNOWN)
            self.stop(EXIT_UNKNOWN)
        elif too_big and code == SLICE_TOO_LARGE:
            # halves() gave nothing (a single hour) and it is still too large: reported, never asked again with these bounds.
            detail = too_large_detail(body)
            self.io.warn(f"{label(job)}: still too large for one request at its smallest size ({code}{detail}). "
                         "Nothing was charged for it.")
            self.record(job, "refused", EXIT_FAIL, code + detail)
            self.stop(EXIT_FAIL)
        else:
            self.io.warn(f"{label(job)}: refused, {error}. Nothing was charged for data.")
            show_gaps(self.io, body)
            self.record(job, "refused", EXIT_FAIL, code)
            self.stop(EXIT_FAIL)  # the same refusal would answer the next piece: stop asking
        return None

    # ── one piece: buy, download, verify ───────────────────────────────────
    def piece(self, job: Job) -> Optional[List[Job]]:
        if job.status == "empty":  # settled: the api served nothing here when asked (a new --out asks again)
            self.record(job, "no_data", EXIT_OK, "no served data when requested")
            return None
        if job.status in BLOCKED and not self.args.rebuy_unknown:
            self.record(job, "unusable" if job.status == "unusable" else "unknown", EXIT_UNKNOWN,
                        "a previous request may have been charged; rerun with --rebuy-unknown")
            return None
        if job.status == "pending" or not job.state.get("manifest"):
            if job.status != "pending" and not self.buying:
                self.record(job, "not_requested", self.stop_code, "stopped before this piece; rerun to continue")
                return None
            answer = self.request(job, job.start, job.end)
            if answer.kind != "granted":
                return self.refused(job, answer)
            self.charged(job, answer.body, manifest=answer.body, refreshes=0)
        self.fetch(job)
        return None

    def fetch(self, job: Job) -> None:
        done: Dict[str, Tuple[FileResult, int, Optional[str]]] = {}
        while True:
            try:
                entries = plan(job.state["manifest"], self.args.dataset, self.args.ticker)
            except LayoutError as error:
                self.io.warn(f"{label(job)}: {error}")
                return self.finish(job, [], extra_code=EXIT_UNKNOWN)
            final: Dict[str, FileResult] = {}
            todo = []
            for entry in entries:
                rel = entry["rel"]
                if entry["error"]:
                    final[rel] = FileResult(entry["key"], rel, 0, "unplaceable", entry["error"])
                    continue
                if entry["withdrawn"]:
                    final[rel] = FileResult(entry["key"], rel, entry["size"], "withdrawn", "no longer served: absent from the refreshed manifest")
                    continue
                prev = done.get(rel)
                if prev and prev[0].status != "link_expired" and prev[1:] == (entry["size"], entry["sha256_b64"]):
                    final[rel] = prev[0]
                    continue
                status = _present(self.args.out, entry)  # checked against THIS manifest's size and checksum
                if status:
                    final[rel] = FileResult(entry["key"], rel, entry["size"], status, "already present")
                    done[rel] = (final[rel], entry["size"], entry["sha256_b64"])
                else:
                    todo.append(entry)
            if not todo:
                return self.finish(job, [final[e["rel"]] for e in entries])
            if not job.links_valid(self.now()):
                if not self.refresh(job, todo, set(done)):
                    for entry in todo:
                        final[entry["rel"]] = FileResult(entry["key"], entry["rel"], entry["size"], "link_expired", "links expired")
                    return self.finish(job, [final[e["rel"]] for e in entries])
                continue
            self.io.say(f"{label(job)}: downloading {len(todo)} file(s), {self.args.parallel} at a time...")
            fetched = fetch_all(todo, self.args.out, self.args.parallel, **({"opener": self.opener} if self.opener else {}),
                                sleep=self.sleep, on_done=lambda r: self.io.say(f"  {r.status:<16} {r.path}" + (f"  ({r.detail})" if r.detail else "")))
            links_dead = not job.links_valid(self.now())
            for entry, result in zip(todo, fetched):
                if result.status == "access_denied" and links_dead:
                    result.status = "link_expired"  # refused after the links' own expiry time: that is expiry
                done[result.path] = (result, entry["size"], entry["sha256_b64"])
            if not any(r.status == "link_expired" for r in fetched):
                for entry, result in zip(todo, fetched):
                    final[entry["rel"]] = result
                return self.finish(job, [final[e["rel"]] for e in entries])
            job.state["manifest"]["presign_expires_at"] = "1970-01-01T00:00:00Z"  # the store said expired: the whole set is
            job.save()

    def refresh(self, job: Job, todo: List[dict], done_rels: set) -> bool:
        """Fresh links for what is left: a NEW charged request, for the missing hours only where keys name them."""
        refreshes = int(job.state.get("refreshes", 0))
        self.io.say(f"{label(job)}: {len(todo)} file(s) left and the download links have expired.")
        if not self.buying:
            self.io.warn(f"{label(job)}: no new requests this run; rerun the same command to continue.")
            return False
        if refreshes >= self.args.max_refreshes:
            self.io.warn(f"{label(job)}: refresh limit {self.args.max_refreshes} reached for this piece. Rerun with --max-refreshes "
                         f"{refreshes + 1} to request fresh links for what is left (a new charged request); finished files are kept.")
            if job.id in self.refreshed:
                self.stop(EXIT_FAIL)  # links outlived twice in this run: buying more now would likely outlive them again
            return False
        narrowed = None if self.args.ticker else chunks.narrowed([e["key"] for e in todo])
        start, end = narrowed or (job.start, job.end)
        quote = estimate_range(self.client, self.args.dataset, start, end, self.args.ticker)  # type: ignore[arg-type]
        show_estimate(self.io, quote)
        if quote.get("bytes") is None and self.args.yes:
            self.io.warn("The estimate states no size, so --yes does not approve it. Rerun at a terminal to decide.")
            self.codes.append(EXIT_CONFIRM)
            return False
        if not self.io.confirm(f"Request fresh links for {start}..{end}? This requests the manifest again and is charged again "
                               "for those hours.", self.args.yes):
            self.codes.append(EXIT_CONFIRM)
            return False
        answer = self.request(job, start, end)
        if answer.kind != "granted":
            self.refused_refresh(job, answer)
            return False
        merged = merge(job.state["manifest"], answer.body, narrowed, done_rels, self.args)
        self.charged(job, answer.body, manifest=merged, refreshes=refreshes + 1)
        self.refreshed.add(job.id)
        return True

    def refused_refresh(self, job: Job, answer: Answer) -> None:
        if answer.kind in ("unknown", "unusable"):
            self.codes.append(EXIT_UNKNOWN)
            self.stop(EXIT_UNKNOWN)
        elif answer.kind == "pending":
            self.codes.append(EXIT_PENDING)
        elif answer.kind == "cap":
            self.io.warn(f"{label(job)}: your plan's daily download allowance is used up (it resets at "
                         f"{answer.body.get('resets_at', 'unknown')}). Rerun after then; finished files are kept.")
            self.codes.append(EXIT_CAP)
            self.stop(EXIT_CAP)
        else:
            if answer.error is not None:
                self.io.warn(f"{label(job)}: fresh links refused, {answer.error}. Nothing was charged for data.")
            self.stop(EXIT_FAIL)

    def finish(self, job: Job, results: List[FileResult], extra_code: Optional[int] = None) -> None:
        manifest = dict(job.state.get("manifest") or {})
        manifest["objects"] = [{k: v for k, v in o.items() if k not in ("url", "provenance_url")}
                               for o in manifest.get("objects") or [] if isinstance(o, dict)]
        base = os.path.join(self.args.out, self.args.dataset)
        os.makedirs(base, exist_ok=True)
        # Names start with "_" so Parquet readers that scan the folder (pyarrow, polars) skip them.
        with open(os.path.join(base, f"_manifest-{job.id}.json"), "w", encoding="utf-8") as handle:
            json.dump(manifest, handle, indent=2, sort_keys=True)  # links stripped: this copy is safe to share
        self.results.extend(results)
        bad = [r for r in results if r.status not in OK_STATUSES]
        code = EXIT_FAIL if bad else (EXIT_UNVERIFIED if any(r.status == "size_only" for r in results) else EXIT_OK)
        self.record(job, "incomplete" if bad else "complete", code if extra_code is None else extra_code)

    # ── the run ────────────────────────────────────────────────────────────
    def download(self, started: float) -> int:
        self.jobs = self.load(self.piece_bounds())
        for job in self.jobs:
            if job.status in BLOCKED and not self.args.rebuy_unknown:
                self.io.warn(f"{label(job)}: a previous manifest request got no usable answer and may have been charged. "
                             "It is skipped; check your usage in the Console, then rerun with --rebuy-unknown to request it again.")
        need = [j for j in self.jobs if self.needs_purchase(j)]
        if need:
            quote = estimate_range(self.client, self.args.dataset, need[0].start, need[-1].end, self.args.ticker)  # type: ignore[arg-type]
            show_estimate(self.io, quote)
            if len(need) > 1:
                self.io.say(f"Requested as {len(need)} manifests, in order"
                            + (", one per 31 days" if self.args.ticker else ", one per UTC day")
                            + f". Each is billed in whole GB (10^9 bytes), rounded up, so the total can be up to {len(need)} GB above this estimate.")
            if quote.get("bytes") is None and self.args.yes:
                self.io.warn("The estimate states no size, so --yes does not approve it. Rerun at a terminal to decide, or narrow the range.")
                return EXIT_CONFIRM
            if not self.io.confirm("Request this export now? Each manifest is a charged request.", self.args.yes):
                return EXIT_CONFIRM
        queue, index = list(self.jobs), 0
        while index < len(queue):
            job = queue[index]
            index += 1
            parts = self.piece(job)
            if parts:
                queue[index:index] = parts
        self.jobs = queue
        return self.report(started)

    def verify(self, started: float) -> int:
        parquet = None
        if self.args.parquet:
            try:
                import pyarrow.parquet as parquet  # type: ignore[import-not-found,no-redef]
            except ImportError:
                self.io.warn('--parquet needs pyarrow: pip install "bravado-data[parquet] @ git+https://github.com/bravado-trade/bravado-data"')
                return EXIT_USAGE
        self.jobs = self.load(self.piece_bounds())
        for job in self.jobs:
            if not job.state.get("manifest"):
                if job.status == "empty":
                    self.record(job, "no_data", EXIT_OK)
                else:
                    self.record(job, "not_downloaded", EXIT_FAIL, "no manifest held for this piece; run download")
                continue
            results = []
            for entry in plan(job.state["manifest"], self.args.dataset, self.args.ticker):
                path = os.path.join(self.args.out, entry["rel"])
                if entry["error"]:
                    status, detail = "unplaceable", entry["error"]
                else:
                    status = verify(path, entry["size"], entry["sha256_b64"]) if os.path.exists(path) else "missing"
                    detail = ""
                if parquet is not None and status in OK_STATUSES:
                    try:
                        detail = f"{parquet.ParquetFile(path).metadata.num_rows} rows"
                    except Exception as error:  # a file that is not readable Parquet is a failure, whatever its checksum
                        status, detail = "not_parquet", type(error).__name__
                results.append(FileResult(entry["key"], entry["rel"], entry["size"], status, detail))
                self.io.say(f"  {status:<16} {entry['rel']}" + (f"  ({detail})" if detail else ""))
            self.finish(job, results)
        return self.report(started)

    def report(self, started: float) -> int:
        args = self.args
        counts: Dict[str, int] = {}
        for r in self.results:
            counts[r.status] = counts.get(r.status, 0) + 1
        report = {
            "request": {"dataset": args.dataset, "from": args.start, "to": args.end, "ticker": args.ticker},
            "pieces": self.pieces,
            "manifests_requested": sum(int(j.state.get("charged_requests", 0)) for j in self.jobs),
            "charges": [c for j in self.jobs for c in j.state.get("charges", [])],
            "files": [{"key": r.key, "path": r.path, "size_bytes": str(r.size), "status": r.status, "detail": r.detail} for r in self.results],
            "counts": counts,
        }
        base = os.path.join(args.out, args.dataset)
        os.makedirs(base, exist_ok=True)
        report_name = f"_report-{job_id(args.dataset, args.start, args.end, args.ticker)}.json"
        with open(os.path.join(base, report_name), "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, sort_keys=True)
        fetched = sum(r.bytes_fetched for r in self.results)
        present = sum(1 for r in self.results if r.detail == "already present")
        self.io.say("Summary: " + (", ".join(f"{n} {s}" for s, n in sorted(counts.items())) or "no files")
                    + (f" ({present} already present)" if present else "")
                    + f"; {human_bytes(fetched)} downloaded in {self.now() - started:.0f}s; "
                    + f"manifests requested: {report['manifests_requested']}. Report: {os.path.join(args.dataset, report_name)}")
        by_status: Dict[str, List[str]] = {}
        for piece in self.pieces:
            if piece["status"] not in ("complete", "incomplete"):
                span = piece["from"] if piece["from"] == piece["to"] else f"{piece['from']}..{piece['to']}"
                by_status.setdefault(piece["status"], []).append(span)
        for status, spans in by_status.items():
            self.io.say(f"  {status.replace('_', ' ')}: {', '.join(spans)}")
        failed = [r for r in self.results if r.status not in OK_STATUSES]
        if failed:
            self.io.warn(f"{len(failed)} file(s) not delivered intact: " + ", ".join(sorted({r.status for r in failed}))
                         + ". Rerun the same command to resume them.")
        code = worst(self.codes)
        if code == EXIT_UNVERIFIED:
            self.io.warn("Every file is complete. Some have no published checksum: their size matches, their content is not verified.")
        return code


def merge(old: dict, fresh: dict, narrowed: Optional[Tuple[str, str]], done_rels: set, args: argparse.Namespace) -> dict:
    """The held manifest with fresh links for the refreshed hours.

    A slice is a new cut with new keys, and a refresh of a whole piece covers everything: the fresh
    manifest replaces those whole. Otherwise an object of the refreshed hours takes its fresh link, size
    and checksum; one the fresh manifest no longer lists is marked withdrawn (unless it is already
    here); objects outside those hours keep theirs.
    """
    if args.ticker or not narrowed:
        return fresh
    lo, hi = chunks.parse(narrowed[0], False), chunks.parse(narrowed[1], True)
    by_key = {str(o.get("key")): o for o in fresh.get("objects") or [] if isinstance(o, dict)}
    done_keys = {e["key"] for e in plan(old, args.dataset, args.ticker) if e["rel"] in done_rels}
    objects = []
    for obj in old.get("objects") or []:
        key = str(obj.get("key"))
        hour = chunks.hour_of(key)
        if hour is not None and lo <= hour <= hi:
            if key in by_key:
                obj = by_key.pop(key)
            elif key not in done_keys:
                obj = dict(obj, url=None, withdrawn=True)
        objects.append(obj)
    objects.extend(by_key.values())  # an hour that appeared since: delivered too
    return dict(old, objects=objects, presign_expires_at=fresh.get("presign_expires_at"))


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
    try:
        lock = RunLock(args.out)
    except LockBusy:
        io.warn("Another bravado-data download is using this output folder. Let it finish, or use another --out.")
        return EXIT_FAIL
    with lock:
        return Run(args, io, client, sleep, now, opener).download(started)


def cmd_verify(args: argparse.Namespace, io: Io, now: Callable[[], float] = time.time) -> int:
    return Run(args, io, None, time.sleep, now).verify(now())


# ── argument parsing ───────────────────────────────────────────────────────
def _bound(value: str) -> str:
    if not BOUND.fullmatch(value):
        raise argparse.ArgumentTypeError("use YYYY-MM-DD or YYYY-MM-DDTHH (UTC, hour 00-23)")
    return value


def _ticker(value: str) -> str:
    if not TICKER.fullmatch(value):
        raise argparse.ArgumentTypeError("not a market ticker (A-Z, 0-9, '-' and '.', at most 64 characters)")
    return value


def _dataset(value: str) -> str:
    if not DATASET.fullmatch(value):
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
    dl = sub.add_parser("download", help="request manifests, one UTC day at a time, and download their files")
    window(dl)
    dl.add_argument("--out", required=True, help="output directory")
    dl.add_argument("--yes", action="store_true", help="do not ask before a charged request")
    dl.add_argument("--rebuy-unknown", action="store_true",
                    help="request again a piece whose earlier request got no usable answer (it may have been charged)")
    dl.add_argument("--parallel", type=_parallel, default=4, help="parallel downloads, 1-16 (default 4)")
    dl.add_argument("--max-wait", type=float, default=1800.0, help="seconds to keep polling a slice (default 1800)")
    dl.add_argument("--max-refreshes", type=int, default=1,
                    help="times per piece to request fresh links if they expire, each charged (default 1)")
    ver = sub.add_parser("verify", help="re-check downloaded files against their manifests, offline")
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
        if args.command != "catalog":
            chunks.span(args.start, args.end)  # an inverted range is a usage error, before any request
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
