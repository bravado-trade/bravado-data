"""One bulk request, persisted in the output directory.

The state file is what makes "never pay twice by accident" hold across runs.
It is written BEFORE the charged call (status `requesting`) and updated as
soon as an answer arrives, so a crash at any point leaves one of:

    requesting / unknown  the charged call may or may not have been charged;
                          the CLI refuses to ask again without an explicit --yes
    pending               a slice is being cut (202): polling it is not charged
                          for bytes, so the next run just polls
    granted               a manifest is held; its links are reused until expiry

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

STATE_DIR = ".bravado-data"
VERSION = 1


def job_id(dataset: str, start: str, end: str, ticker: Optional[str]) -> str:
    raw = json.dumps([dataset, start, end, ticker or ""], separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class Job:
    def __init__(self, out_dir: str, dataset: str, start: str, end: str, ticker: Optional[str]):
        self.out_dir, self.dataset, self.start, self.end, self.ticker = out_dir, dataset, start, end, ticker
        self.id = job_id(dataset, start, end, ticker)
        self.path = os.path.join(out_dir, STATE_DIR, f"{self.id}.json")
        self.state: dict = {
            "version": VERSION,
            "request": {"dataset": dataset, "from": start, "to": end, "ticker": ticker},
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
                os.fsync(handle.fileno())
            os.replace(tmp, self.path)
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

    def links_valid(self, now: float, margin_s: float = 120.0) -> bool:
        manifest = self.state.get("manifest") or {}
        expires = manifest.get("presign_expires_at")
        if not isinstance(expires, str):
            return False
        try:
            parsed = calendar.timegm(time.strptime(expires.replace("Z", "").split(".")[0], "%Y-%m-%dT%H:%M:%S"))
        except ValueError:
            return False
        return parsed - margin_s > now
