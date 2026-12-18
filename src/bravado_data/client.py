"""The Data API calls, and how each kind of failure is reported.

Two kinds of call, treated differently on purpose:

* DISCOVERY (`/bulk/catalog`, `/bulk/estimate`) never grants bytes. A 429 or a
  lost answer is retried a few times with backoff.
* THE MANIFEST (`/bulk/{dataset}`) grants bytes and is charged when it answers
  200. A request whose answer was lost (timeout, reset connection, an HTML error
  page from the edge) may or may not have been charged, so it is reported as
  `UnknownOutcome` and is never retried automatically.
"""
from __future__ import annotations

import json
import random
import socket
import time
import urllib.error
import urllib.request
from typing import Callable, Dict, Optional, Tuple
from urllib.parse import urlsplit

from . import __version__
from .auth import Credentials, canonical_path, signed_headers
from .redact import redact

DEFAULT_API_URL = "https://partner-api.bravadotrade.com"
MOUNT = "/market-data/v1/bulk"
USER_AGENT = f"bravado-data/{__version__}"

HINTS = {
    "STALE_TIMESTAMP": "the request timestamp is more than 5 minutes off; check this machine's clock",
    "INVALID_SIGNATURE": "the signature did not verify; check that api_secret belongs to this api_key",
    "INVALID_KEY": "the api key is not recognised; check api_key",
    "KEY_DISABLED": "this key is revoked, expired, or not attached to a Data endpoint",
    "INSUFFICIENT_SCOPE": "this key does not carry the Data API scope (analytics.read)",
    "HISTORIC_DEPTH_REQUIRED": "downloads need the Historic Orderbook Depth product; catalog and estimate work without it",
    "BULK_DAILY_CAP_REACHED": "today's download allowance is used up; it resets at 00:00 UTC",
    "CREDIT_LIMIT_REACHED": "the organisation has no credits left for this request",
}


class ApiError(Exception):
    """The api answered with a refusal it explained (a JSON body with a `code`)."""

    def __init__(self, status: int, code: str, body: dict, headers: Optional[Dict[str, str]] = None):
        self.status, self.code, self.body, self.headers = status, code, body, headers or {}
        message = body.get("error") or body.get("message") or ""
        hint = HINTS.get(code)
        super().__init__(redact(f"{status} {code}" + (f": {message}" if message else "") + (f" ({hint})" if hint else "")))


class UnknownOutcome(Exception):
    """No readable answer. For a charged call this means: it may have been charged."""


class Response:
    def __init__(self, status: int, headers: Dict[str, str], body: dict):
        self.status, self.headers, self.body = status, headers, body


Transport = Callable[[urllib.request.Request, float], Tuple[int, Dict[str, str], bytes]]


def _urllib_transport(request: urllib.request.Request, timeout: float) -> Tuple[int, Dict[str, str], bytes]:
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            return reply.status, {k.lower(): v for k, v in reply.headers.items()}, reply.read()
    except urllib.error.HTTPError as error:
        return error.code, {k.lower(): v for k, v in (error.headers or {}).items()}, error.read() or b""


def retry_after(body: dict, headers: Optional[Dict[str, str]], default: float) -> float:
    """Seconds to wait, from the Retry-After header or `retry_after_seconds`, bounded to an hour."""
    for value in ((headers or {}).get("retry-after"), body.get("retry_after_seconds")):
        try:
            seconds = float(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if 0 <= seconds <= 3600:
            return seconds
    return default


def backoff(attempt: int, base: float = 1.0, cap: float = 30.0) -> float:
    """Exponential backoff with +-20% jitter: 1, 2, 4, 8 ... seconds, at most `cap`."""
    return min(cap, base * (2 ** attempt)) * random.uniform(0.8, 1.2)


class Client:
    def __init__(
        self,
        creds: Credentials,
        api_url: str = DEFAULT_API_URL,
        timeout: float = 120.0,
        transport: Optional[Transport] = None,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
        sleep: Callable[[float], None] = time.sleep,
    ):
        parts = urlsplit(api_url)
        if parts.scheme not in ("https", "http") or not parts.netloc or parts.path not in ("", "/") or parts.query or parts.fragment:
            raise ValueError("the api url must be https://host[:port], with no path or query")
        if parts.scheme == "http" and parts.hostname not in ("127.0.0.1", "localhost"):
            raise ValueError("the api url must be https (plain http is accepted only for localhost)")
        self.creds, self.base, self.timeout = creds, api_url.rstrip("/"), timeout
        self.transport = transport or _urllib_transport
        self.clock_ms, self.sleep = clock_ms, sleep

    def _get(self, path: str, query: Optional[dict] = None) -> Response:
        """One signed GET. The URL sent is the canonical path itself, so it matches the signature byte for byte."""
        canonical = canonical_path(MOUNT + path, {k: v for k, v in (query or {}).items() if v is not None})
        headers = signed_headers(self.creds, "GET", canonical, str(self.clock_ms()))
        headers.update({"Accept": "application/json", "User-Agent": USER_AGENT})
        request = urllib.request.Request(self.base + canonical, headers=headers, method="GET")
        try:
            status, reply_headers, raw = self.transport(request, self.timeout)
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError) as error:
            raise UnknownOutcome(f"no answer from the api ({type(error).__name__}: {redact(error)})") from None
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeDecodeError, ValueError):
            raise UnknownOutcome(f"the api answered {status} with a body that is not JSON") from None
        if not isinstance(body, dict):
            raise UnknownOutcome(f"the api answered {status} with an unexpected body")
        if status >= 400:
            code = body.get("code")
            if not isinstance(code, str):
                raise UnknownOutcome(f"the api answered {status} without an error code")
            raise ApiError(status, code, body, reply_headers)
        return Response(status, reply_headers, body)

    def _get_retrying(self, path: str, query: Optional[dict] = None, attempts: int = 4) -> Response:
        """Discovery only: nothing here grants bytes, so a retry cannot double a charge for data."""
        for attempt in range(attempts):
            try:
                return self._get(path, query)
            except ApiError as error:
                if error.status != 429 or attempt == attempts - 1:
                    raise
                self.sleep(retry_after(error.body, error.headers, default=backoff(attempt)))
            except UnknownOutcome:
                if attempt == attempts - 1:
                    raise
                self.sleep(backoff(attempt))
        raise AssertionError("unreachable")

    def catalog(self) -> dict:
        return self._get_retrying("/catalog").body

    def estimate(self, dataset: str, start: str, end: str, ticker: Optional[str] = None, series: Optional[str] = None) -> dict:
        return self._get_retrying("/estimate", {"dataset": dataset, "from": start, "to": end, "ticker": ticker, "series": series}).body

    def manifest(self, dataset: str, start: str, end: str, ticker: Optional[str] = None, series: Optional[str] = None) -> Response:
        """ONE attempt. 200 is a charged manifest; 202 is a slice still being cut (repeat the same request to poll)."""
        return self._get(f"/{dataset}", {"from": start, "to": end, "ticker": ticker, "series": series})
