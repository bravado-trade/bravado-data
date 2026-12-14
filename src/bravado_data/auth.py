"""HMAC request signing and credential loading.

The signature is the one the Bravado Data API verifies:

    payload   = f"{timestamp_ms}\\n{METHOD}\\n{canonical_path}\\n{sha256_hex(body)}"
    signature = hex(HMAC-SHA256(secret, payload))

`canonical_path` is the request path (percent-decoded once, a trailing `/`
removed) followed, when there is a query, by `?` and the parameters sorted by
key, each key and value percent-encoded per RFC 3986 (only `A-Z a-z 0-9 - _ . ~`
kept as is). The client sends exactly that string on the wire, so what is
signed is what the server receives.

Credentials come from the environment or from a file only its owner can read.
There is deliberately no command-line flag for the secret: argv is visible to
every user of the machine and lands in shell history.
"""
from __future__ import annotations

import configparser
import hashlib
import hmac
import os
import stat
from dataclasses import dataclass
from typing import Mapping, Optional
from urllib.parse import unquote

EMPTY_BODY_SHA256 = hashlib.sha256(b"").hexdigest()
_UNRESERVED = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~")

ENV_KEY = "BRAVADO_API_KEY"
ENV_SECRET = "BRAVADO_API_SECRET"
ENV_FILE = "BRAVADO_CREDENTIALS_FILE"
DEFAULT_FILE = os.path.join("~", ".config", "bravado", "credentials")
SECTION = "default"


class CredentialError(Exception):
    """Credentials are missing, malformed, or stored where others can read them."""


@dataclass(frozen=True)
class Credentials:
    api_key: str
    secret: str

    def __repr__(self) -> str:  # a secret never reaches a log or a traceback
        return f"Credentials(api_key={self.api_key[:8]!r}..., secret=<redacted>)"

    __str__ = __repr__


def percent_encode(value: str) -> str:
    return "".join(chr(b) if b in _UNRESERVED else "%{:02X}".format(b) for b in value.encode("utf-8"))


def canonical_path(path: str, query: Optional[Mapping[str, object]] = None) -> str:
    """The path and query exactly as they are signed and sent."""
    clean = path.split("?", 1)[0] or "/"
    try:
        decoded = unquote(clean, errors="strict")
    except UnicodeDecodeError:
        decoded = clean
    if len(decoded) > 1 and decoded.endswith("/"):
        decoded = decoded[:-1]
    entries = sorted((str(k), str(v)) for k, v in (query or {}).items() if v is not None)
    if not entries:
        return decoded
    return decoded + "?" + "&".join(f"{percent_encode(k)}={percent_encode(v)}" for k, v in entries)


def body_sha256(body: Optional[bytes]) -> str:
    return hashlib.sha256(body).hexdigest() if body else EMPTY_BODY_SHA256


def sign(secret: str, timestamp_ms: str, method: str, canonical: str, body: Optional[bytes] = None) -> str:
    payload = f"{timestamp_ms}\n{method.upper()}\n{canonical}\n{body_sha256(body)}"
    return hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


def signed_headers(creds: Credentials, method: str, canonical: str, timestamp_ms: str) -> dict:
    return {
        "X-BRAVADO-API-KEY": creds.api_key,
        "X-BRAVADO-TIMESTAMP": timestamp_ms,
        "X-BRAVADO-SIGNATURE": sign(creds.secret, timestamp_ms, method, canonical),
    }


def credentials_path(env: Optional[Mapping[str, str]] = None, override: Optional[str] = None) -> str:
    env = os.environ if env is None else env
    return os.path.expanduser(override or env.get(ENV_FILE, "") or DEFAULT_FILE)


def load_credentials(env: Optional[Mapping[str, str]] = None, path: Optional[str] = None) -> Credentials:
    """The environment first, then the credentials file. A file others can read is refused."""
    env = os.environ if env is None else env
    key, secret = env.get(ENV_KEY, "").strip(), env.get(ENV_SECRET, "").strip()
    if key and secret:
        return Credentials(key, secret)
    if key or secret:
        raise CredentialError(f"set both {ENV_KEY} and {ENV_SECRET}, or neither and use a credentials file")
    file = credentials_path(env, path)
    try:
        info = os.stat(file)
    except FileNotFoundError:
        raise CredentialError(
            f"no credentials found. Set {ENV_KEY} and {ENV_SECRET}, or create {file} (chmod 600) containing:\n"
            f"  [{SECTION}]\n  api_key = <your key>\n  api_secret = <your secret>"
        ) from None
    if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise CredentialError(f"{file} can be read by other users (mode {oct(info.st_mode & 0o777)}). Run: chmod 600 {file}")
    parser = configparser.ConfigParser(interpolation=None)
    try:
        with open(file, "r", encoding="utf-8") as handle:
            parser.read_file(handle)
    except (OSError, configparser.Error) as error:
        raise CredentialError(f"{file} is not a readable credentials file ({type(error).__name__})") from None
    if not parser.has_section(SECTION):
        raise CredentialError(f"{file} has no [{SECTION}] section")
    key = parser.get(SECTION, "api_key", fallback="").strip()
    secret = parser.get(SECTION, "api_secret", fallback="").strip()
    if not key or not secret:
        raise CredentialError(f"{file} must set api_key and api_secret under [{SECTION}]")
    return Credentials(key, secret)
