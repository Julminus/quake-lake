"""A stand-in for USGS and BMKG that answers with the recorded fixtures (CI's whole-DAG test).

    python tests/stub_sources.py [PORT]     (default 8765, on 127.0.0.1)

then point the fetch at it:

    QUAKE_LAKE_USGS_URL=http://127.0.0.1:8765/fdsnws/event/1/query
    QUAKE_LAKE_BMKG_URL=http://127.0.0.1:8765/DataMKG/TEWS

USGS's query path answers usgs-updated-2026-12-03.json whatever it asks (the recording of the
daily fetch's kind of query), each BMKG feed its own recording, anything else 404. Every
request is logged to stderr. Standard library only: it runs in the Airflow image's Python too.

For the failure path, STUB_FAIL=usgs (or bmkg) makes that source answer every request with
503 and `Retry-After: 0`, so the fetch's own retries don't wait; and a POST to /alert (point
QUAKE_LAKE_ALERT_WEBHOOK at it) is answered 200 and its body logged as `alert <body>`.
"""

from __future__ import annotations

import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

FIXTURES = Path(__file__).parent / "fixtures"
SOURCES = {"usgs": "/fdsnws/", "bmkg": "/DataMKG/"}  # STUB_FAIL's names: their paths' start
ROUTES = {
    "/fdsnws/event/1/query": "usgs-updated-2026-12-03.json",
    **{
        f"/DataMKG/TEWS/{feed}.json": f"bmkg-{feed}.json"
        for feed in ("autogempa", "gempaterkini", "gempadirasakan")
    },
}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        name = ROUTES.get(path)
        if name is None:
            self.send_error(404)
            return
        failing = getattr(self.server, "fail", None)
        if failing and path.startswith(SOURCES[failing]):
            self.send_response(503)
            self.send_header("Retry-After", "0")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = (FIXTURES / name).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:
        if urlsplit(self.path).path != "/alert":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        # Before the answer, so it is logged once the sender returns. Not through log_message:
        # Python 3.12+ escapes its backslashes, so the JSON wouldn't load.
        sys.stderr.write(f"alert {body.decode('utf-8', 'replace')}\n")
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()


def serve(port: int = 0, fail: str | None = None) -> ThreadingHTTPServer:
    """A server on 127.0.0.1 (``port`` 0: any free one); call ``serve_forever`` on it.
    ``fail``: a key of SOURCES, the source that answers 503."""
    if fail and fail not in SOURCES:
        raise ValueError(f"STUB_FAIL={fail!r}: not one of {', '.join(SOURCES)}")
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.fail = fail  # type: ignore[attr-defined]
    return server


if __name__ == "__main__":
    server = serve(int(sys.argv[1]) if len(sys.argv) > 1 else 8765, os.environ.get("STUB_FAIL"))
    print(f"serving the recorded fixtures on http://127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()
