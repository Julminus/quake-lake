from __future__ import annotations

import gzip
import io
import random
import threading
import time
from collections.abc import Iterator
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import HTTPSHandler
from urllib.response import addinfourl

import pytest

from quake_lake.fetch import USER_AGENT, FetchError, _seconds, fetch


class Server:
    """A real local HTTP server that plays back a script of (status, headers, body).

    Status 0 hangs up without answering, which the client sees as a network error.
    A header "X-Stall: <seconds>" keeps the connection open that long after the body.
    """

    def __init__(self) -> None:
        self.script: list[tuple[int, dict[str, str], bytes]] = []
        self.user_agents: list[str | None] = []
        self.accept_encodings: list[str | None] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                server.user_agents.append(self.headers.get("User-Agent"))
                server.accept_encodings.append(self.headers.get("Accept-Encoding"))
                status, headers, body = server.script.pop(0)
                if status == 0:
                    self.close_connection = True
                    return
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                # A script may lie about the length, or send a chunked body itself.
                if "Content-Length" not in headers and "Transfer-Encoding" not in headers:
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                time.sleep(float(headers.get("X-Stall", 0)))

            def log_message(self, *args: object) -> None:
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/q"


@pytest.fixture
def server() -> Iterator[Server]:
    s = Server()
    # shutdown() waits for the next poll: the default 0.5 s cost every test half a second.
    thread = threading.Thread(target=s.httpd.serve_forever, args=(0.01,), daemon=True)
    thread.start()
    yield s
    s.httpd.shutdown()
    s.httpd.server_close()


def test_returns_body_and_sends_user_agent(server):
    server.script = [(200, {}, b'{"ok": 1}')]
    assert fetch(server.url) == b'{"ok": 1}'
    assert server.user_agents == [USER_AGENT]


def test_asks_for_gzip_and_returns_the_decoded_body(server):
    body = b'{"type": "FeatureCollection", "features": []}' * 50
    server.script = [(200, {"Content-Encoding": "gzip"}, gzip.compress(body))]
    assert fetch(server.url) == body
    assert server.accept_encodings == ["gzip"]


def test_a_server_that_ignores_accept_encoding_still_works(server):
    server.script = [(200, {}, b"plain")]
    assert fetch(server.url) == b"plain"


def test_a_gzip_error_body_is_decoded_into_the_message(server):
    server.script = [
        (400, {"Content-Encoding": "gzip"}, gzip.compress(b"Error 400: bad starttime"))
    ]
    with pytest.raises(FetchError, match=r"HTTP 400: Error 400: bad starttime$"):
        fetch(server.url, sleep=lambda s: None)


def _corrupt_deflate() -> bytes:
    body = bytearray(gzip.compress(b"x" * 1000))
    body[10] ^= 0xFF  # the first byte after the gzip header: zlib.error, "invalid code lengths"
    return bytes(body)


# One body for each way gzip.decompress fails: OSError (BadGzipFile), EOFError, zlib.error.
# Explicit ids: gzip stamps the time into its header, so the bytes change every second.
BAD_GZIP = pytest.mark.parametrize(
    "bad",
    [b"not gzip at all", gzip.compress(b"x" * 1000)[:20], _corrupt_deflate()],
    ids=["not-gzip", "cut", "corrupt-deflate"],
)


@pytest.mark.parametrize("encoding", ["GZIP", "x-gzip", " gzip "])
def test_content_encoding_is_read_case_insensitively(server, encoding):
    server.script = [(200, {"Content-Encoding": encoding}, gzip.compress(b"{}"))]
    assert fetch(server.url) == b"{}"


@BAD_GZIP
def test_a_corrupt_or_cut_gzip_body_is_retried_then_reported(server, bad):
    server.script = [(200, {"Content-Encoding": "gzip"}, bad)] * 2
    slept: list[float] = []
    with pytest.raises(FetchError, match="after 2 attempts"):
        fetch(server.url, attempts=2, sleep=slept.append)
    assert slept == [1.0]


@pytest.mark.parametrize(
    "bad", [b"not gzip at all", _corrupt_deflate()], ids=["not-gzip", "corrupt"]
)
def test_a_corrupt_gzip_error_body_still_gives_the_status(server, bad):
    server.script = [(404, {"Content-Encoding": "gzip"}, bad)]
    with pytest.raises(FetchError, match=r"failed: HTTP 404$"):
        fetch(server.url)


def test_a_stalled_error_body_is_retried_not_raised(server):
    # A 503 promising 100 bytes, sending 5, then going quiet: reading its reason times out.
    stall = {"Content-Length": "100", "X-Stall": "0.6"}
    server.script = [(503, stall, b"short"), (200, {}, b"ok")]
    slept: list[float] = []
    assert fetch(server.url, timeout=0.3, sleep=slept.append) == b"ok"
    assert slept == [1.0]


def test_a_chunked_error_body_cut_short_is_retried_not_raised(server):
    # A chunk announced as 0x64 = 100 bytes, 5 sent, then the connection closes.
    chunked = {"Transfer-Encoding": "chunked"}
    server.script = [(503, chunked, b"64\r\nshort"), (200, {}, b"ok")]
    slept: list[float] = []
    assert fetch(server.url, sleep=slept.append) == b"ok"
    assert slept == [1.0]


# Over 64 KB gzipped: the noise (hex of random bytes) barely compresses.
BIG_GZIP_ERROR = gzip.compress(
    b"Error 400: bad starttime " + random.Random(0).randbytes(100_000).hex().encode(), mtime=0
)


@pytest.mark.parametrize(
    ("length", "body"),
    [
        (len(BIG_GZIP_ERROR) + 1000, BIG_GZIP_ERROR[:5000]),  # the stream ends early
        (len(BIG_GZIP_ERROR), BIG_GZIP_ERROR),  # whole, but longer than the 64 KB read
    ],
    ids=["cut-mid-stream", "longer-than-read"],
)
def test_a_gzip_error_body_cut_short_still_gives_its_reason(server, length, body):
    assert len(BIG_GZIP_ERROR) > 65536
    server.script = [(400, {"Content-Encoding": "gzip", "Content-Length": str(length)}, body)]
    with pytest.raises(
        FetchError, match=r"failed: HTTP 400: Error 400: bad starttime [0-9a-f]+$"
    ) as e:
        fetch(server.url)
    # Only the first 300 bytes are decoded: a small gzip body can expand to megabytes.
    assert len(str(e.value).split("failed: HTTP 400: ", 1)[1]) == 300


def test_a_cut_error_body_still_gives_its_reason(server):
    server.script = [(400, {"Content-Length": "2000"}, b"Error 400: bad starttime")]
    with pytest.raises(FetchError, match=r"failed: HTTP 400: Error 400: bad starttime$"):
        fetch(server.url)


def test_retries_5xx_with_backoff(server):
    server.script = [(503, {}, b""), (502, {}, b""), (200, {}, b"done")]
    slept: list[float] = []
    assert fetch(server.url, sleep=slept.append) == b"done"
    assert slept == [1.0, 2.0]


def test_honours_retry_after_and_caps_it(server):
    server.script = [
        (429, {"Retry-After": "7"}, b""),
        (429, {"Retry-After": "86400"}, b""),
        (200, {}, b"ok"),
    ]
    slept: list[float] = []
    assert fetch(server.url, sleep=slept.append) == b"ok"
    assert slept == [7.0, 60.0]


def test_client_error_fails_at_once_with_the_servers_reason(server):
    server.script = [
        (400, {}, b"Error 400: Bad Request\n\n26761 matching events exceeds search limit of 20000.")
    ]
    slept: list[float] = []
    with pytest.raises(
        FetchError, match=r"HTTP 400: Error 400: Bad Request.*exceeds search limit"
    ) as e:
        fetch(server.url, sleep=slept.append)
    assert slept == []
    assert server.url in str(e.value)


def test_gives_up_after_the_last_attempt(server):
    server.script = [(500, {}, b"")] * 3
    slept: list[float] = []
    with pytest.raises(FetchError, match="after 3 attempts: HTTP 500"):
        fetch(server.url, attempts=3, sleep=slept.append)
    assert slept == [1.0, 2.0]


def test_network_errors_are_retried_then_reported(server):
    server.script = [(0, {}, b""), (0, {}, b"")]  # the server hangs up, twice
    slept: list[float] = []
    with pytest.raises(FetchError, match="after 2 attempts: RemoteDisconnected"):
        fetch(server.url, attempts=2, sleep=slept.append)
    assert slept == [1.0]


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (None, 4.0),
        ("", 4.0),
        ("3", 3.0),
        ("1.5", 1.5),
        ("-2", 0.0),
        ("Wed, 21 Oct 2026 07:28:00 GMT", 4.0),
    ],
)
def test_retry_after_parsing(header, expected):
    assert _seconds(header, 4.0) == expected


def test_a_redirect_on_the_same_scheme_is_followed(server):
    server.script = [(302, {"Location": "/moved"}, b""), (200, {}, b"here")]
    assert fetch(server.url) == b"here"


class FakeHttps:
    """Stands in for urllib's https handler (no TLS server here): answers a URL in
    ``redirects`` with a 301 to its target, anything else with 200 "secure"; records each URL
    asked for."""

    def __init__(self, monkeypatch, redirects: dict[str, str]) -> None:
        self.urls: list[str] = []

        def https_open(handler, req):
            self.urls.append(req.full_url)
            headers = Message()
            if req.full_url in redirects:
                headers["Location"] = redirects[req.full_url]
            r = addinfourl(
                io.BytesIO(b"secure"), headers, req.full_url, 301 if "Location" in headers else 200
            )
            r.msg = "Moved Permanently" if r.code == 301 else "OK"
            return r

        monkeypatch.setattr(HTTPSHandler, "https_open", https_open)


@pytest.mark.parametrize("scheme", ["http", "HTTP", "ftp"])
def test_an_https_request_redirected_off_https_fails_at_once(server, monkeypatch, scheme):
    to = server.url.replace("http", scheme, 1)
    https = FakeHttps(monkeypatch, {"https://example.org/q": to})
    slept: list[float] = []
    with pytest.raises(
        FetchError, match=r"^GET https://example\.org/q failed: HTTP 301 to a non-https address"
    ):
        fetch("https://example.org/q", sleep=slept.append)
    assert https.urls == ["https://example.org/q"]
    assert server.user_agents == []  # the http address was never asked
    assert slept == []


def test_a_downgrade_later_in_a_chain_fails_too(server, monkeypatch):
    https = FakeHttps(
        monkeypatch, {"https://example.org/q": "/moved", "https://example.org/moved": server.url}
    )
    with pytest.raises(FetchError, match=r"^GET https://example\.org/moved failed: HTTP 301"):
        fetch("https://example.org/q")
    assert https.urls == ["https://example.org/q", "https://example.org/moved"]
    assert server.user_agents == []


@pytest.mark.parametrize(
    "to",
    [
        "http://127.0.0.2:9/x",
        "http://example.invalid/x",
        "ftp://127.0.0.1/x",
        "http://x@127.0.0.1/x",
        # urlsplit reads the host up to the first ':', http.client connects to all before the last
        "http://127.0.0.1:evil.example.invalid:/x",
        "http://localhost:evil.example.invalid:/x",
        "http://localhost:%40evil.example.invalid:/x",
        "http://[::1]:evil.example.invalid:/x",
    ],
)
def test_plain_http_is_only_redirected_to_the_listed_loopback_names(server, to):
    # The stand-in's plain http may only reach this machine, even as a redirect.
    server.script = [(302, {"Location": to}, b"")]
    with pytest.raises(FetchError, match="HTTP 302 to a non-https address, refused"):
        fetch(server.url, attempts=1)


@pytest.mark.parametrize("to", ["http://[::1", "http://[::1/x", "https://[::1", "//[x]/y"])
def test_a_redirect_to_an_address_that_doesnt_parse_is_refused(server, monkeypatch, to):
    # urllib's own parse raised a bare ValueError here, before any request to it
    server.script = [(307, {"Location": to}, b"")]
    slept: list[float] = []
    with pytest.raises(FetchError, match="HTTP 307 to an address that doesn't parse, refused"):
        fetch(server.url, sleep=slept.append)
    assert slept == []
    FakeHttps(monkeypatch, {"https://example.org/q": to})  # https, through 301
    with pytest.raises(FetchError, match=r"^GET https://example\.org/q failed: HTTP 301 to an"):
        fetch("https://example.org/q")


@pytest.mark.parametrize("code", [301, 302, 303, 307, 308])
def test_every_redirect_code_refuses_an_address_that_doesnt_parse(server, code):
    # each code has its own handler method in urllib; one left out let the ValueError escape
    server.script = [(code, {"Location": "http://[::1"}, b"")]
    with pytest.raises(FetchError, match=f"HTTP {code} to an address that doesn't parse"):
        fetch(server.url, attempts=1)


def test_redirects_to_https_are_followed(server, monkeypatch):
    https = FakeHttps(monkeypatch, {"https://example.org/q": "https://example.org/moved"})
    assert fetch("https://example.org/q") == b"secure"
    assert https.urls == ["https://example.org/q", "https://example.org/moved"]
    # An upgrade, from http to https, too.
    server.script = [(302, {"Location": "https://example.org/up"}, b"")]
    assert fetch(server.url) == b"secure"
    assert https.urls[-1] == "https://example.org/up"
