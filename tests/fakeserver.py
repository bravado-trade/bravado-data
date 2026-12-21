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
        self.max_objects: Optional[int] = None  # more objects in one manifest: 413
        self.max_range_days = 31
        self.cap_bytes: Optional[int] = None  # the plan's daily allowance: 402 once a manifest would pass it
        self.used_bytes = 0
        self.charged: List[tuple] = []  # (from, to, bytes) for every manifest that was charged
        self.withhold_manifests = 0  # charged 200s whose body the api withheld
        self.deny_names: set = set()  # objects the store refuses with a 403 that is not expiry
        self.estimate_bytes_null = False
        # A slice's worst-case read is (hours in the window) x slice_bytes_per_hour. Above slice_max_bytes, the
        # estimate and the manifest of a ticker request answer the api's 409 BULK_SLICE_TOO_LARGE, before any cut.
        self.slice_bytes_per_hour = 1
        self.slice_max_bytes: Optional[int] = None
        self.slice_limit_on = {"estimate", "manifest"}  # which calls apply it (the api applies it to both)
        self.estimate_override: Optional[tuple] = None  # (status, body dict) answered to every estimate
        self.events: List[tuple] = []  # ("manifest", from) and ("get", name), in the order they happened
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

    def manifest_bounds(self, dataset: str = "book_snapshots") -> List[tuple]:
        return [(r["query"].get("from"), r["query"].get("to")) for r in self.api_requests if r["path"].endswith("/bulk/" + dataset)]

    # ── the api's window rules (`bulk-export.window.ts`) ───────────────────
    @staticmethod
    def window(query: dict) -> tuple:
        start, end = query["from"], query["to"]
        first = datetime.strptime(start[:10], "%Y-%m-%d")
        last = datetime.strptime(end[:10], "%Y-%m-%d")
        days = [(first + timedelta(days=n)).strftime("%Y-%m-%d") for n in range((last - first).days + 1)]
        first_hour = int(start[11:13]) if "T" in start else 0
        last_hour = int(end[11:13]) if "T" in end else 23
        return days, first_hour, last_hour, ("T" in start or "T" in end)

    @staticmethod
    def window_hours(window: tuple) -> int:
        days, first_hour, last_hour, _ = window
        if len(days) == 1:
            return last_hour - first_hour + 1
        return (24 - first_hour) + 24 * (len(days) - 2) + (last_hour + 1)

    def slice_too_large(self, query: dict, window: tuple, where: str) -> Optional[dict]:
        """The api's refusal of a slice over the read limit (bulk-export.routes.ts), or None."""
        if "ticker" not in query or self.slice_max_bytes is None or where not in self.slice_limit_on:
            return None
        worst = self.window_hours(window) * self.slice_bytes_per_hour
        if worst <= self.slice_max_bytes:
            return None
        return {"code": "BULK_SLICE_TOO_LARGE", "error": "This slice would read more data than one request may. "
                "Split the range into shorter requests.", "worst_bytes": str(worst), "max_bytes": str(self.slice_max_bytes)}

    def in_window(self, key: str, window: tuple) -> bool:
        days, first_hour, last_hour, hourly = window
        match = re.search(r"/dt=(\d{4}-\d{2}-\d{2})(?:/hh=(\d{2}))?/", key)
        if not match or match.group(1) not in days:
            return False
        if not hourly:
            return True
        if match.group(2) is None:
            return False  # an hourly window drops an object whose key names no hour
        lo = first_hour if match.group(1) == days[0] else 0
        hi = last_hour if match.group(1) == days[-1] else 23
        return lo <= int(match.group(2)) <= hi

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
        window = self.window(query) if "from" in query and "to" in query else None
        if window is not None and (len(window[0]) > self.max_range_days or not window[0]
                                   or (len(window[0]) == 1 and window[2] < window[1])):
            return h._json(400, {"code": "INVALID_RANGE", "error": f"at most {self.max_range_days} days, in order"})
        if path.endswith("/bulk/estimate"):
            if self.estimate_override:
                return h._json(*self.estimate_override)
            refusal = self.slice_too_large(query, window, "estimate")
            if refusal:
                return h._json(409, refusal)
            chosen = self.slice_objects if "ticker" in query else [o for o in self.objects if self.in_window(o.key, window)]
            total = sum(len(o.data) for o in chosen)
            return h._json(200, {
                "venue": "kalshi", "dataset": query.get("dataset"), "from": query.get("from"), "to": query.get("to"),
                "ticker": query.get("ticker"), "tickers": [query["ticker"]] if "ticker" in query else [],
                "bytes": None if self.estimate_bytes_null else str(total), "credits": 1, "usd": 0.01,
                "usd_at_overage_rate": 0.01, "usd_reason": "test plan",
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
        refusal = self.slice_too_large(query, window, "manifest")
        if refusal:  # refused before any cut: nothing charged
            return h._json(409, refusal)
        if ticker and self.pending_polls > 0:
            with self.lock:
                self.pending_polls -= 1
            return h._json(202, {"state": "RUNNING", "query_execution_id": "q-1", "retry_after_seconds": 0, "ticker": ticker,
                                 "message": "The slice is being cut. Repeat this exact request to poll."}, {"Retry-After": "0"})
        objects = self.slice_objects if ticker else [o for o in self.objects if self.in_window(o.key, window)]
        if not ticker and not objects:
            return h._json(409, {"code": "BULK_RANGE_UNAVAILABLE", "error": "nothing served in this range",
                                 "unavailable_days": window[0]})
        if self.max_objects is not None and len(objects) > self.max_objects:
            return h._json(413, {"code": "BULK_RANGE_TOO_LARGE", "error": f"more than {self.max_objects} objects"})
        total = sum(len(o.data) for o in objects)
        with self.lock:
            if self.cap_bytes is not None and self.used_bytes + total > self.cap_bytes:
                return h._json(402, {"code": "BULK_DAILY_CAP_REACHED", "error": "allowance used",
                                     "used_bytes": str(self.used_bytes), "requested_bytes": str(total),
                                     "cap_bytes": str(self.cap_bytes), "resets_at": "2026-12-15T00:00:00.000Z"})
            self.used_bytes += total
            self.charged.append((query["from"], query["to"], total))
            self.events.append(("manifest", query["from"]))
            withhold = self.withhold_manifests > 0
            if withhold:
                self.withhold_manifests -= 1
            self.generation += 1
            gen = self.generation
        if withhold:  # the api's response guard: status kept (it was charged), body replaced
            return h._json(200, {"code": "RESPONSE_WITHHELD", "error": "withheld", "request_id": "req-test-1"})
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
            self.events.append(("get", name))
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
        if expired or name in self.deny_names:
            message = b"Request has expired" if expired else b"Access Denied"
            body = b"<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code><Message>" + message + b"</Message></Error>"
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
