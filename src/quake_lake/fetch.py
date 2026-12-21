"""HTTP GET with retries, standard library only (the Lambda bundle needs no extra packages)."""

from __future__ import annotations

import gzip
import time
import zlib
from collections.abc import Callable
from email.message import Message
from http.client import HTTPException
from typing import IO, Any
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from quake_lake import __version__

USER_AGENT = f"quake-lake/{__version__} (+https://github.com/Julminus/quake-lake)"
# USGS sends a month of GeoJSON about 7 times smaller gzipped (measured: 2018's 12 months
# fetched 3 times, 4.7 MB plain vs 0.7 MB). urllib doesn't decode it itself; _decoded() does.
HEADERS = {"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"}
RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
MAX_DELAY = 60.0
# The only hosts plain http may reach, as a set source address or a redirect: this machine,
# e.g. the stand-in server (urlsplit lowercases the name).
LOOPBACK = ("127.0.0.1", "::1", "localhost")

Fetch = Callable[[str], bytes]


class FetchError(RuntimeError):
    """A request that failed for good: a non-retryable status, or retries ran out."""


class _NoDowngrade(HTTPRedirectHandler):
    """Follows redirects as urllib does, except to a non-https address, which would send the
    request and its answer in the clear: that fails the fetch, without a retry. The one
    exception is plain http to this machine from plain http (the stand-in server's)."""

    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: Any, newurl: str
    ) -> Request | None:
        old, new = urlsplit(req.full_url), urlsplit(newurl)
        # urlsplit reads the host up to the first ':', http.client connects to everything before
        # the last, so "http://127.0.0.1:evil:/" would pass the host check; its port won't parse.
        try:
            new.port  # noqa: B018
        except ValueError:
            local = False
        else:
            local = (
                old.scheme == new.scheme == "http"
                and new.hostname in LOOPBACK
                and "@" not in new.netloc
            )
        if new.scheme != "https" and not local:
            fp.close()
            raise FetchError(
                f"GET {req.full_url} failed: HTTP {code} to a non-https address, refused"
            )
        return super().redirect_request(req, fp, code, msg, headers, newurl)

    def http_error_302(self, req: Request, fp: IO[bytes], code: int, msg: str, headers: Any) -> Any:
        # urllib parses the address before redirect_request sees it, and a broken one such as
        # "http://[::1" raises a bare ValueError there; nothing has been sent to it yet.
        location = headers["location"] if "location" in headers else headers.get("uri", "")
        try:
            urlsplit(location)
        except ValueError:
            fp.close()
            raise FetchError(
                f"GET {req.full_url} failed: HTTP {code} to an address that doesn't parse, refused"
            ) from None
        return super().http_error_302(req, fp, code, msg, headers)

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def urlopen(request: Request, timeout: float) -> Any:
    """urllib's urlopen with the redirect rule above, its proxy and https handling unchanged."""
    return build_opener(_NoDowngrade).open(request, timeout=timeout)


def fetch(
    url: str,
    *,
    attempts: int = 4,
    timeout: float = 60.0,
    sleep: Callable[[float], None] | None = None,
) -> bytes:
    """Return the body of a successful response; retry network errors, 429 and 5xx."""
    attempt = 0
    while True:
        attempt += 1
        backoff = 2.0 ** (attempt - 1)
        try:
            with urlopen(Request(url, headers=HEADERS), timeout=timeout) as r:
                return _decoded(r.read(), r.headers)
        except HTTPError as e:
            try:
                # Only the start is needed, and it may be cut: a bounded read returns what
                # arrived, and decompressobj, unlike gzip.decompress, what it could decode.
                text = e.read(65536)
                if _gzipped(e.headers):
                    text = zlib.decompressobj(zlib.MAX_WBITS | 16).decompress(text, 300)
            # A stalled or corrupt error body must not escape the retry: say what we can.
            except (OSError, HTTPException, zlib.error):
                text = b""
            text = text[:300]
            detail = " ".join(text.decode("utf-8", "replace").split())  # one line
            problem = f"HTTP {e.code}: {detail}" if detail else f"HTTP {e.code}"
            if e.code not in RETRY_STATUS:
                raise FetchError(f"GET {url} failed: {problem}") from e
            delay = _seconds(e.headers.get("Retry-After"), backoff)
        # DNS, refused, reset, timeout, short read, a truncated or corrupt gzip body
        except (OSError, HTTPException, EOFError, zlib.error) as e:
            problem = f"{type(e).__name__}: {getattr(e, 'reason', e)}"
            delay = backoff
        if attempt >= attempts:
            raise FetchError(f"GET {url} failed after {attempt} attempts: {problem}")
        (sleep or time.sleep)(min(delay, MAX_DELAY))


def _decoded(body: bytes, headers: Message) -> bytes:
    """The body as the server meant it: gunzipped if it was sent gzip-encoded."""
    return gzip.decompress(body) if _gzipped(headers) else body


def _gzipped(headers: Message) -> bool:
    encoding = (headers.get("Content-Encoding") or "").strip().lower()  # case-insensitive
    return encoding in ("gzip", "x-gzip")


def _seconds(retry_after: str | None, default: float) -> float:
    """A numeric Retry-After in seconds; anything else (absent, an HTTP-date) is ``default``."""
    try:
        return max(0.0, float(retry_after)) if retry_after else default
    except ValueError:
        return default
