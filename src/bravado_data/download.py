"""Download a manifest's files: bounded parallelism, resume, verification.

VERIFICATION HAS THREE OUTCOMES, never two:

    verified          the size matches AND the sha256 the manifest publishes matches
    size_only         the size matches; the manifest publishes no checksum for this
                      file, so its content is not verified (never reported as "ok")
    <failure>         size_mismatch / sha256_mismatch / link_expired / access_denied /
                      not_found / unplaceable / withdrawn / error

A file is moved into place only after it verifies. A checksum mismatch is
downloaded again from zero once; a second mismatch keeps the bytes as
`<name>.corrupt` for inspection and is a failure.

RESUME. A partial download is `<name>.part`. The next attempt (this run or a
later one) asks for `Range: bytes=<size of .part>-`. A 206 whose Content-Range
does not start there, or a 200 (the server ignored the range), restarts the
file from zero rather than splicing bytes at the wrong offset.
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional
from urllib.parse import parse_qs, urlsplit

from .client import backoff
from .redact import redact

CHUNK = 1 << 20
SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=-]*$")
DT_HH = re.compile(r"(?:^|/)dt=(\d{4}-\d{2}-\d{2})(?:/hh=(\d{2}))?/([^/]+)$")
CONTENT_RANGE = re.compile(r"^bytes (\d+)-(\d+)/(\d+|\*)$")
DISPOSITION_NAME = re.compile(r'filename="([^"/\\]+)"')
MAX_PARALLEL = 16
OK_STATUSES = ("verified", "size_only")


class LayoutError(Exception):
    """A manifest entry that cannot be placed safely under the output directory."""


class LinkExpired(Exception):
    """The presigned link was refused: it expired, or is no longer valid."""


class _Retryable(Exception):
    pass


class _Fatal(Exception):
    def __init__(self, message: str, status: str = "error"):
        super().__init__(message)
        self.status = status


@dataclass
class FileResult:
    key: str
    path: str
    size: int
    status: str
    detail: str = ""
    bytes_fetched: int = 0


def _slice_name(url: object, ticker: str, start: str, end: str, index: int, count: int) -> str:
    """The download name the api signs into the link, or the same name computed the same way."""
    if isinstance(url, str):
        values = parse_qs(urlsplit(url).query).get("response-content-disposition") or []
        match = DISPOSITION_NAME.search(values[0]) if values else None
        if match:
            return match.group(1)
    return f"{ticker}_{start}_{end}_{str(index + 1).zfill(len(str(count)))}.parquet"


def local_path(dataset: str, obj: dict, index: int, count: int, ticker: Optional[str], start: str, end: str,
               series: Optional[str] = None) -> str:
    """Where a manifest object goes, relative to the output directory."""
    key = str(obj.get("key", ""))
    if ".." in key.split("/") or key.startswith("/") or "\\" in key:
        raise LayoutError(f"refusing an object key that leaves the output directory: {key!r}")
    if ticker or series:
        # A slice is cut across the whole window, not per hour: one folder per request,
        # `ticker=T` for one market, `series=S` for every market of a series.
        folder = f"ticker={ticker}" if ticker else f"series={series}"
        stem = ticker or str(series)
        parts = [dataset, folder, f"{start}_{end}", _slice_name(obj.get("url"), stem, start, end, index, count)]
    else:
        match = DT_HH.search(key)
        if not match:
            raise LayoutError(f"an object without a dt= partition in its key: {key!r}")
        day, hour, name = match.groups()
        parts = [dataset, f"dt={day}"] + ([f"hh={hour}"] if hour else []) + [name]
    for part in parts:
        if not SAFE_NAME.match(part) or part in (".", ".."):
            raise LayoutError(f"refusing an unsafe path segment {part!r} from {key!r}")
    return os.path.join(*parts)


def plan(manifest: dict, dataset: str, ticker: Optional[str], series: Optional[str] = None) -> List[dict]:
    """The manifest's objects, each with its local path, size and published checksum.

    An object that cannot be placed safely gets an `error` and is reported on its own; it never stops
    the other files of a manifest that has already been paid for.
    """
    objects = manifest.get("objects")
    if not isinstance(objects, list):
        raise LayoutError("the manifest carries no object list")
    start, end = str(manifest.get("from", "")), str(manifest.get("to", ""))
    seen: Dict[str, str] = {}
    entries = []
    for index, obj in enumerate(objects):
        obj = obj if isinstance(obj, dict) else {}
        key = str(obj.get("key", ""))
        sha = obj.get("content_sha256")
        entry = {"key": key, "rel": f"<unplaced {index + 1}>", "size": 0, "url": obj.get("url"), "error": None,
                 "sha256_b64": sha if isinstance(sha, str) and sha else None, "withdrawn": bool(obj.get("withdrawn"))}
        try:
            rel = local_path(dataset, obj, index, len(objects), ticker, start, end, series)
            if rel in seen:
                raise LayoutError(f"two objects map to one file: {seen[rel]!r} and {key!r}")
            seen[rel] = key
            entry["rel"] = rel
            try:
                entry["size"] = int(str(obj.get("size_bytes")))
            except ValueError:
                raise LayoutError(f"object {key!r} has no readable size") from None
            if entry["size"] < 0:
                raise LayoutError(f"object {key!r} has a negative size")
        except LayoutError as error:
            entry["error"] = str(error)
        entries.append(entry)
    return entries


def sha256_b64(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(CHUNK), b""):
            digest.update(block)
    return base64.b64encode(digest.digest()).decode("ascii")


def verify(path: str, size: int, sha_b64: Optional[str]) -> str:
    if os.path.getsize(path) != size:
        return "size_mismatch"
    if sha_b64 is None:
        return "size_only"
    return "verified" if sha256_b64(path) == sha_b64 else "sha256_mismatch"


Opener = Callable[[urllib.request.Request, float], "http.client.HTTPResponse"]


def _default_open(request: urllib.request.Request, timeout: float):
    return urllib.request.urlopen(request, timeout=timeout)


def _check_url(url: object) -> str:
    if not isinstance(url, str) or not url:
        raise LinkExpired("the manifest carries no link for this file")
    parts = urlsplit(url)
    if parts.scheme == "https" or (parts.scheme == "http" and parts.hostname in ("127.0.0.1", "localhost")):
        return url
    raise _Fatal("refusing a download link that is not https")


def _transfer(entry: dict, part: str, offset: int, opener: Opener, timeout: float) -> int:
    """Append to (or restart) `part`. Returns the bytes written."""
    url = _check_url(entry.get("url"))
    headers = {"User-Agent": "bravado-data"}
    if offset > 0:
        headers["Range"] = f"bytes={offset}-"
    request = urllib.request.Request(url, headers=headers, method="GET")
    try:
        reply = opener(request, timeout)
    except urllib.error.HTTPError as error:
        body = (error.read() or b"")[:4096].decode("utf-8", "replace").lower()
        if error.code == 403:
            # Only the store's own expiry answer means "fresh links would help". Any other 403 (access
            # denied, a file withdrawn from delivery) would fail the same way with new links, so it is
            # never a reason to request, and pay for, the manifest again.
            if "request has expired" in body:
                raise LinkExpired("the link has expired (403)") from None
            raise _Fatal("the store refused the link (403, access denied)", "access_denied") from None
        if error.code == 416 and offset == entry["size"]:
            return 0
        if error.code == 404:
            raise _Fatal("the file is no longer at its link (404)", "not_found") from None
        if error.code == 429 or error.code >= 500:
            raise _Retryable(f"HTTP {error.code}") from None
        raise _Fatal(f"HTTP {error.code}") from None
    written = 0
    with reply:
        status = getattr(reply, "status", 200)
        mode = "ab"
        if offset > 0:
            match = CONTENT_RANGE.match(reply.headers.get("Content-Range", "").strip())
            if status != 206 or not match or int(match.group(1)) != offset:
                mode = "wb"  # the server did not resume where asked: start over, never splice
        with open(part, mode) as handle:
            for block in iter(lambda: reply.read(CHUNK), b""):
                handle.write(block)
                written += len(block)
    return written


def fetch(entry: dict, out_dir: str, opener: Opener = _default_open, timeout: float = 120.0, attempts: int = 4,
          sleep: Callable[[float], None] = time.sleep) -> FileResult:
    """Fetch one file into place, resuming a `.part`. Never raises for a per-file failure."""
    final = os.path.join(out_dir, entry["rel"])
    part = final + ".part"
    result = FileResult(entry["key"], entry["rel"], entry["size"], "error")
    os.makedirs(os.path.dirname(final), exist_ok=True)

    if os.path.exists(final):
        status = verify(final, entry["size"], entry["sha256_b64"])
        if status in OK_STATUSES:
            result.status, result.detail = status, "already present"
            return result
        os.replace(final, final + ".corrupt")

    last_error, mismatches = "", 0
    for attempt in range(attempts):
        if attempt:
            sleep(backoff(attempt - 1))
        offset = os.path.getsize(part) if os.path.exists(part) else 0
        if offset > entry["size"]:
            os.unlink(part)
            offset = 0
        try:
            if offset < entry["size"] or entry["size"] == 0:
                result.bytes_fetched += _transfer(entry, part, offset, opener, timeout)
        except LinkExpired as error:
            result.status, result.detail = "link_expired", str(error)
            return result
        except _Fatal as error:
            result.status, result.detail = error.status, str(error)
            return result
        except (_Retryable, urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError, http.client.HTTPException) as error:
            last_error = redact(f"{type(error).__name__}: {error}")
            continue
        if not os.path.exists(part):
            open(part, "wb").close()
        status = verify(part, entry["size"], entry["sha256_b64"])
        if status == "size_mismatch":
            last_error = f"size {os.path.getsize(part)} != {entry['size']}"
            os.unlink(part)
            continue
        if status == "sha256_mismatch":
            mismatches += 1
            if mismatches >= 2:
                os.replace(part, final + ".corrupt")
                result.status = "sha256_mismatch"
                result.detail = "content does not match the published sha256 after a fresh download; kept as .corrupt"
                return result
            os.unlink(part)  # one fresh download from zero before calling it corrupt
            last_error = "sha256 mismatch"
            continue
        os.replace(part, final)
        result.status = status
        return result
    result.status, result.detail = "error", (last_error or "download failed") + f" (after {attempts} attempts)"
    return result


def fetch_all(entries: List[dict], out_dir: str, parallel: int, opener: Opener = _default_open, timeout: float = 120.0,
              sleep: Callable[[float], None] = time.sleep, on_done: Optional[Callable[[FileResult], None]] = None) -> List[FileResult]:
    parallel = max(1, min(MAX_PARALLEL, parallel))
    lock = threading.Lock()

    def run(entry: dict) -> FileResult:
        result = fetch(entry, out_dir, opener, timeout, sleep=sleep)
        if on_done:
            with lock:
                on_done(result)
        return result

    with ThreadPoolExecutor(max_workers=parallel) as pool:
        return list(pool.map(run, entries))  # map keeps manifest order
