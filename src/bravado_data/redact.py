"""Nothing a presigned URL grants may reach the screen or a log.

A presigned URL is a bearer grant: whoever holds it can download the file until
it expires. So the CLI never prints one, and every string it does print passes
through `redact`, which also catches URLs embedded in exception messages.
"""
from __future__ import annotations

import re

_SIGNED_PARAM = re.compile(r"(X-Amz-(?:Signature|Credential|Security-Token)=)[^&\s\"'<>]+", re.IGNORECASE)
_URL = re.compile(r"https?://[^\s\"'<>]+")


def redact(text: object) -> str:
    """Replace every URL that carries a signature with its host only, and scrub any stray signed parameter."""
    value = str(text)

    def _url(match: "re.Match[str]") -> str:
        url = match.group(0)
        if re.search(r"X-Amz-(?:Signature|Credential|Security-Token)=", url, re.IGNORECASE):
            host = re.match(r"https?://[^/?#]+", url)
            return (host.group(0) if host else "https://") + "/<presigned-url-redacted>"
        return url

    value = _URL.sub(_url, value)
    return _SIGNED_PARAM.sub(r"\1REDACTED", value)
