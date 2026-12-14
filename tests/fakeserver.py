"""A local stand-in for the Bravado Data API and the object store, for offline tests.

It verifies every HMAC signature the way the api does: it canonicalizes the
query AS RECEIVED ON THE WIRE (decoded, sorted, re-encoded with the RFC 3986
unreserved set), independently of the client's code. A client that signs one
string and sends another gets 401 INVALID_SIGNATURE here, as it would in
production.

Object links behave like presigned object-store URLs: a link belongs to the
manifest that minted it (its generation), an expired generation answers 403
with an object-store style XML body, and `Range: bytes=N-` answers 206.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional
from urllib.parse import parse_qsl, quote, unquote, urlsplit

EMPTY_SHA = hashlib.sha256(b"").hexdigest()
TICKER = re.compile(r"^[A-Z0-9](?:[A-Z0-9-]|\.(?=[A-Z0-9])){0,63}$")
BOUND = re.compile(r"^\d{4}-\d{2}-\d{2}(T([01]\d|2[0-3]))?$")


def b64sha(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


class FakeObject:
    def __init__(self, key: str, data: bytes, publish_sha: bool = True):
        self.key, self.data, self.publish_sha = key, data, publish_sha
        self.name = key.rsplit("/", 1)[-1]


class FakeBravado:
    def __init__(self, api_key: str = "k" * 64, secret: str = "s" * 64):
        self.api_key, self.secret = api_key, secret
        self.lock = threading.Lock()
        self.objects: List[FakeObject] = []
        self.slice_objects: List[FakeObject] = []
        self.pending_polls = 0
        self.generation = 0
        self.expired: set = set()
        self.expire_after_gets: Optional[int] = None  # expire the live generation after N object GETs
        self.expire_every_generation = False
        self.corrupt_serves: Dict[str, int] = {}
        self.fail_serves: Dict[str, int] = {}
        self.short_serves: Dict[str, int] = {}
        self.ignore_range = False
        self.manifest_override: Optional[tuple] = None  # (status, body bytes, content type)
        self.max_manifests = 10  # a client stuck in a loop gets a refusal here instead of hanging the test
        self.ttl_seconds = 3600
        self.api_requests: List[dict] = []
        self.object_gets: List[dict] = []
        self.bad_signatures = 0
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=lambda: self.server.serve_forever(poll_interval=0.05), daemon=True)

    def __enter__(self) -> "FakeBravado":
        self.thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()

    def count(self, path_suffix: str) -> int:
        return sum(1 for r in self.api_requests if r["path"].endswith(path_suffix))

    def gets_of(self, name: str) -> List[dict]:
        return [g for g in self.object_gets if g["name"] == name]

    # ── the api's own canonicalization, from the wire ──────────────────────
    def canonical_from_wire(self, raw_path: str) -> str:
        parts = urlsplit(raw_path)
        path = unquote(parts.path)
        if len(path) > 1 and path.endswith("/"):
            path = path[:-1]
        pairs = parse_qsl(parts.query, keep_blank_values=True)
        if not pairs:
            return path
        return path + "?" + "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in sorted(pairs))

    def _handler(self):
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args) -> None:
                pass

            def _json(self, status: int, body: dict, headers: Optional[dict] = None) -> None:
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                if self.path.startswith("/objects/"):
                    return fake._serve_object(self)
                if self.path.startswith("/market-data/v1/bulk"):
                    return fake._serve_api(self)
                self._json(404, {"code": "NOT_FOUND"})

        return Handler

    def _serve_api(self, h) -> None:
        parts = urlsplit(h.path)
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        with self.lock:
            self.api_requests.append({"path": unquote(parts.path), "query": query})
        key, ts, sig = (h.headers.get(n) for n in ("X-BRAVADO-API-KEY", "X-BRAVADO-TIMESTAMP", "X-BRAVADO-SIGNATURE"))
        if not (key and ts and sig):
            return h._json(400, {"code": "MISSING_AUTH_HEADERS", "error": "missing"})
        if abs(int(time.time() * 1000) - int(ts)) > 300_000:
            return h._json(401, {"code": "STALE_TIMESTAMP", "error": "stale"})
        if key != self.api_key:
            return h._json(401, {"code": "INVALID_KEY", "error": "unknown key"})
        payload = f"{ts}\nGET\n{self.canonical_from_wire(h.path)}\n{EMPTY_SHA}"
        expected = hmac.new(self.secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, sig):
            with self.lock:
                self.bad_signatures += 1
            return h._json(401, {"code": "INVALID_SIGNATURE", "error": "signature mismatch"})
        if "ticker" in query and not TICKER.match(query["ticker"]):
            return h._json(400, {"code": "FST_ERR_VALIDATION", "error": "querystring/ticker must match pattern"})
        for bound in ("from", "to"):
            if bound in query and not BOUND.match(query[bound]):
                return h._json(400, {"code": "FST_ERR_VALIDATION", "error": f"querystring/{bound} must match pattern"})

        path = unquote(parts.path)
        if path.endswith("/bulk/catalog"):
            return h._json(200, CATALOG)
        if path.endswith("/bulk/estimate"):
            total = sum(len(o.data) for o in (self.slice_objects if "ticker" in query else self.objects))
            return h._json(200, {
                "venue": "kalshi", "dataset": query.get("dataset"), "from": query.get("from"), "to": query.get("to"),
                "ticker": query.get("ticker"), "tickers": [query["ticker"]] if "ticker" in query else [],
                "bytes": str(total), "credits": 1, "usd": 0.01, "usd_at_overage_rate": 0.01, "usd_reason": "test plan",
                "exact": "ticker" not in query, "missing_days": [], "declared_gaps": [], "days_measured": 1,
                "basis": "whole_day_partitions_upper_bound" if "ticker" in query else "measured_partitions",
                "reason": None, "purchasable": True, "observed_days": [],
            })
        dataset = path.rsplit("/", 1)[-1]
        if self.count("/bulk/" + dataset) > self.max_manifests:
            return h._json(400, {"code": "TEST_LOOP_GUARD", "error": "too many manifest requests in one test"})
        if self.manifest_override:
            status, body, ctype = self.manifest_override
            h.send_response(status)
            h.send_header("Content-Type", ctype)
            h.send_header("Content-Length", str(len(body)))
            h.end_headers()
            h.wfile.write(body)
            return
        ticker = query.get("ticker")
        if ticker and self.pending_polls > 0:
            with self.lock:
                self.pending_polls -= 1
            return h._json(202, {"state": "RUNNING", "query_execution_id": "q-1", "retry_after_seconds": 0, "ticker": ticker,
                                 "message": "The slice is being cut. Repeat this exact request to poll."}, {"Retry-After": "0"})
        with self.lock:
            self.generation += 1
            gen = self.generation
        objects = self.slice_objects if ticker else self.objects
        count = len(objects)
        listed = []
        for i, obj in enumerate(objects):
            url = f"{self.url}/objects/{gen}/{obj.name}?X-Amz-Expires={self.ttl_seconds}&X-Amz-Signature=f00d{gen:04d}"
            if ticker:
                name = f"{ticker}_{query['from']}_{query['to']}_{str(i + 1).zfill(len(str(count)))}.parquet"
                url += "&response-content-disposition=" + quote(f'attachment; filename="{name}"', safe="")
            listed.append({
                "key": obj.key, "size_bytes": str(len(obj.data)),
                "content_sha256": b64sha(obj.data) if obj.publish_sha else None,
                "provenance": "verified" if obj.publish_sha else "absent", "provenance_url": None, "url": url,
            })
        expires = (datetime.now(timezone.utc) + timedelta(seconds=self.ttl_seconds)).isoformat().replace("+00:00", "Z")
        h._json(200, {
            "dataset": dataset, "from": query["from"], "to": query["to"], "ticker": ticker, "format": "parquet",
            "compression": "zstd", "granularity": "test", "object_count": count,
            "total_bytes": str(sum(len(o.data) for o in objects)), "content_sha256_encoding": "base64",
            "presign_expires_at": expires, "objects": listed, "credits": {"request": 1, "bytes": 1,
                                                                            "daily_bytes_used_before": "0", "daily_bytes_cap": None},
        })

    def _serve_object(self, h) -> None:
        parts = urlsplit(h.path)
        _, _, gen, name = parts.path.split("/", 3)
        obj = next((o for o in self.objects + self.slice_objects if o.name == name), None)
        rng = h.headers.get("Range")
        with self.lock:
            self.object_gets.append({"name": name, "gen": int(gen), "range": rng})
            expired = int(gen) in self.expired
            if not expired and self.expire_after_gets is not None and int(gen) == self.generation:
                live = sum(1 for g in self.object_gets if g["gen"] == int(gen))
                if live > self.expire_after_gets:
                    self.expired.add(int(gen))
                    expired = True
                    if not self.expire_every_generation:
                        self.expire_after_gets = None  # one-shot: the refreshed links stay valid
            fail = self.fail_serves.get(name, 0)
            if fail:
                self.fail_serves[name] = fail - 1
            corrupt = self.corrupt_serves.get(name, 0)
            if corrupt:
                self.corrupt_serves[name] = corrupt - 1
            short = self.short_serves.get(name, 0)
            if short:
                self.short_serves[name] = short - 1
        if expired:
            body = b"<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code><Message>Request has expired</Message></Error>"
            h.send_response(403)
            h.send_header("Content-Type", "application/xml")
            h.send_header("Content-Length", str(len(body)))
            h.end_headers()
            h.wfile.write(body)
            return
        if obj is None:
            h.send_response(404)
            h.send_header("Content-Length", "0")
            h.end_headers()
            return
        if fail:
            h.send_response(500)
            h.send_header("Content-Length", "0")
            h.end_headers()
            return
        data = obj.data
        if corrupt:
            data = bytes(b ^ 0xFF for b in data)
        if short:
            data = data[: len(data) // 2]
        start = 0
        if rng and not self.ignore_range:
            m = re.match(r"^bytes=(\d+)-$", rng)
            start = int(m.group(1)) if m else 0
        if start:
            chunk = data[start:]
            h.send_response(206)
            h.send_header("Content-Range", f"bytes {start}-{len(data) - 1}/{len(data)}")
        else:
            chunk = data
            h.send_response(200)
        h.send_header("Content-Length", str(len(chunk)))
        h.end_headers()
        h.wfile.write(chunk)


CATALOG = {
    "venues": [{
        "venue": "kalshi", "as_of": "2026-12-14T00:00:00Z", "store_note": None, "limitations": [],
        "datasets": [{
            "dataset": "book_snapshots", "label": "Order-book snapshots", "summary": "L2 snapshots", "level": "book-snapshot",
            "depth_level": "L2", "level_allows": [], "level_precludes": [], "format": "parquet", "cadence": "hourly files",
            "partitioned_by": ["dt", "hh"], "fields": [], "limitations": [], "notes": [], "exportable": True, "status": "live",
            "purchasable": True, "credits_per_gb": 10, "usd_per_gb": 10, "price_plan": "build", "price_reason": None,
            "credits_per_gib": 11,
            "coverage": {"first_day": "2026-10-26", "last_day": "2026-12-13", "contiguous": True, "days_present": 49,
                         "calendar_span": 49, "missing_days": [], "objects": 1176, "bytes": "123456789", "symbols": None,
                         "symbols_note": "", "summary": None, "declared_gaps": []},
            "coverage_source": "measured", "coverage_as_of": "2026-12-14T00:00:00Z", "coverage_reason": None, "sample": None,
        }],
    }],
    "sidecar": {"state": "absent", "reason": None, "as_of": None},
}
