from __future__ import annotations

import hashlib
import hmac
import os

import pytest

from bravado_data.auth import (EMPTY_BODY_SHA256, CredentialError, Credentials, canonical_path, load_credentials,
                               percent_encode, sign)
from bravado_data.redact import redact

# The examples table of the api's HMAC contract, row for row.
CONTRACT_EXAMPLES = [
    ("/v1/trade/account", None, "/v1/trade/account"),
    ("/v1/trade/account/", None, "/v1/trade/account"),
    ("/v1/trade/orders/open", {"token_id": "42"}, "/v1/trade/orders/open?token_id=42"),
    ("/v1/trade/orders/open", {"b": "2", "a": "hello world"}, "/v1/trade/orders/open?a=hello%20world&b=2"),
    ("/v1/trade/positions", {"status": "open", "limit": "50"}, "/v1/trade/positions?limit=50&status=open"),
    ("/v1/trade/orders/0x%C2%A9", {"z": "1"}, "/v1/trade/orders/0x©?z=1"),
]


@pytest.mark.parametrize("path,query,expected", CONTRACT_EXAMPLES)
def test_canonical_path_matches_the_contract_examples(path, query, expected):
    assert canonical_path(path, query) == expected


def test_root_keeps_its_slash_and_none_values_are_dropped():
    assert canonical_path("/", None) == "/"
    assert canonical_path("/x", {"a": None, "b": "1"}) == "/x?b=1"


def test_percent_encoding_is_rfc3986_unreserved_only():
    assert percent_encode("A-Z_a.z~09") == "A-Z_a.z~09"
    assert percent_encode("a/b+c=d&e:f") == "a%2Fb%2Bc%3Dd%26e%3Af"
    assert percent_encode("©") == "%C2%A9"


def test_dotted_ticker_is_signed_with_its_dot():
    assert canonical_path("/market-data/v1/bulk/book_snapshots", {"to": "2026-12-13T05", "from": "2026-12-13T05",
                                                                   "ticker": "KXBTCD-26DEC13-T101999.99"}) == (
        "/market-data/v1/bulk/book_snapshots?from=2026-12-13T05&ticker=KXBTCD-26DEC13-T101999.99&to=2026-12-13T05")


def test_signature_is_hmac_sha256_hex_of_the_payload():
    payload = f"1714838400123\nGET\n/market-data/v1/bulk/catalog\n{EMPTY_BODY_SHA256}"
    expected = hmac.new(b"secret", payload.encode(), hashlib.sha256).hexdigest()
    assert sign("secret", "1714838400123", "get", "/market-data/v1/bulk/catalog") == expected
    assert EMPTY_BODY_SHA256 == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def test_credentials_from_env():
    creds = load_credentials(env={"BRAVADO_API_KEY": "key", "BRAVADO_API_SECRET": "sec"})
    assert (creds.api_key, creds.secret) == ("key", "sec")


def test_half_set_env_is_refused():
    with pytest.raises(CredentialError):
        load_credentials(env={"BRAVADO_API_KEY": "key"})


def _write(path, text, mode):
    path.write_text(text)
    os.chmod(path, mode)
    return str(path)


def test_credentials_file_owner_only(tmp_path):
    file = _write(tmp_path / "credentials", "[default]\napi_key = abc\napi_secret = xyz\n", 0o600)
    creds = load_credentials(env={}, path=file)
    assert (creds.api_key, creds.secret) == ("abc", "xyz")


def test_credentials_file_readable_by_others_is_refused(tmp_path):
    file = _write(tmp_path / "credentials", "[default]\napi_key = abc\napi_secret = xyz\n", 0o644)
    with pytest.raises(CredentialError, match="chmod 600"):
        load_credentials(env={}, path=file)


def test_credentials_file_without_section_is_refused(tmp_path):
    file = _write(tmp_path / "credentials", "api_key = abc\n", 0o600)
    with pytest.raises(CredentialError):
        load_credentials(env={}, path=file)


def test_secret_never_appears_in_repr():
    creds = Credentials("abcdef0123456789", "topsecretvalue")
    assert "topsecretvalue" not in repr(creds) and "topsecretvalue" not in str(creds)


def test_redact_hides_presigned_links():
    text = "failed https://store.example/a/b.parquet?X-Amz-Expires=3600&X-Amz-Signature=abc123 (timeout)"
    assert redact(text) == "failed https://store.example/<presigned-url-redacted> (timeout)"
    assert "X-Amz-Signature=REDACTED" in redact("query X-Amz-Signature=abc123&x=1")
    assert redact("see https://docs.bravadotrade.com/kalshi") == "see https://docs.bravadotrade.com/kalshi"
