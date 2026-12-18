"""One bulk request, persisted in the output directory.

The state file is what makes "never pay twice by accident" hold across runs.
It is written BEFORE the charged call (status `requesting`) and updated as
soon as an answer arrives, so a crash at any point leaves one of:

    requesting / unknown  the charged call may or may not have been charged;
                          the CLI never asks again without --rebuy-unknown
    unusable              the api answered 200 (charged) without a usable
                          manifest; treated like unknown
    pending               a slice is being cut (202): a poll with the same key is
                          free, so the next run just polls
    granted               a manifest is held; its links are reused until expiry
    split                 the api refused the piece as too large for one request;
                          `parts` names the smaller pieces that replace it

The state file holds the presigned URLs, so it is created owner-only (0600)
and is never printed.
"""
from __future__ import annotations

import calendar
import hashlib
import json
import os
import tempfile
import time
from typing import Optional

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None  # type: ignore[assignment]

STATE_DIR = ".bravado-data"
VERSION = 1
BLOCKED = ("requesting", "unknown", "unusable")


class LockBusy(Exception):
    """Another run holds this output directory."""


class RunLock:
    """One run per output directory: two runs would both buy, and write the same files."""

    def __init__(self, out_dir: str):
        directory = os.path.join(out_dir, STATE_DIR)
        os.makedirs(directory, mode=0o700, exist_ok=True)
        fd = os.open(os.path.join(directory, "lock"), os.O_RDWR | os.O_CREAT, 0o600)
        self.handle = os.fdopen(fd, "r+b")
        try:
            if fcntl is not None:
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt

                self.handle.seek(0)
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            self.handle.close()
            raise LockBusy(directory) from None

    def __enter__(self) -> "RunLock":
        return self

    def __exit__(self, *exc: object) -> None:
        self.handle.close()  # closing releases the lock


def _durable(fd: int) -> None:
    """fsync; on macOS also flush the drive cache, which plain fsync does not."""
    if fcntl is not None and hasattr(fcntl, "F_FULLFSYNC"):
        try:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except OSError:
            pass
    os.fsync(fd)


def job_id(dataset: str, start: str, end: str, ticker: Optional[str], series: Optional[str] = None) -> str:
    # A series is named only when there is one, so every ticker or whole-day id is what it always was.
    raw = json.dumps([dataset, start, end, ticker or ""] + ([f"series:{series}"] if series else []), separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class Job:
    def __init__(self, out_dir: str, dataset: str, start: str, end: str, ticker: Optional[str], series: Optional[str] = None):
        self.out_dir, self.dataset, self.start, self.end, self.ticker = out_dir, dataset, start, end, ticker
        self.series = series
        self.id = job_id(dataset, start, end, ticker, series)
        self.path = os.path.join(out_dir, STATE_DIR, f"{self.id}.json")
        self.state: dict = {
            "version": VERSION,
            # `series` only when there is one, so an existing state file still matches its request.
            "request": {"dataset": dataset, "from": start, "to": end, "ticker": ticker, **({"series": series} if series else {})},
            "status": "new",
            "manifest": None,
            "estimate": None,
            "polls": 0,
            "charged_requests": 0,
        }

    def load(self) -> "Job":
        try:
            with open(self.path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return self
        if data.get("version") != VERSION or data.get("request") != self.state["request"]:
            raise ValueError(f"{self.path} belongs to another request or version; move it away to start over")
        self.state = data
        return self

    def save(self) -> None:
        directory = os.path.dirname(self.path)
        os.makedirs(directory, mode=0o700, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(self.state, handle, indent=2, sort_keys=True)
                handle.flush()
                _durable(handle.fileno())
            os.replace(tmp, self.path)
            if os.name == "posix":  # the rename itself must survive a power cut too
                dir_fd = os.open(directory, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    # ── transitions ────────────────────────────────────────────────────────
    @property
    def status(self) -> str:
        return self.state["status"]

    def mark(self, status: str, **fields: object) -> None:
        self.state["status"] = status
        self.state.update(fields)
        self.state["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self.save()

    def expires_at(self) -> Optional[float]:
        manifest = self.state.get("manifest") or {}
        expires = manifest.get("presign_expires_at")
        if not isinstance(expires, str):
            return None
        try:
            return float(calendar.timegm(time.strptime(expires.replace("Z", "").split(".")[0], "%Y-%m-%dT%H:%M:%S")))
        except ValueError:
            return None

    def links_valid(self, now: float, margin_s: float = 120.0) -> bool:
        expires = self.expires_at()
        if expires is None:
            return False
        received = self.state.get("received_at")
        if isinstance(received, (int, float)) and expires > received:
            margin_s = min(margin_s, (expires - received) / 4)  # short-lived links: a margin that still leaves time to use them
        return expires - margin_s > now
