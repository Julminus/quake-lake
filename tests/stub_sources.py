"""A stand-in for USGS and BMKG that answers with the recorded fixtures (CI's whole-DAG test).

    python tests/stub_sources.py [PORT]     (default 8765, on 127.0.0.1)

then point the fetch at it:

    QUAKE_LAKE_USGS_URL=http://127.0.0.1:8765/fdsnws/event/1/query
    QUAKE_LAKE_BMKG_URL=http://127.0.0.1:8765/DataMKG/TEWS

USGS's query path answers usgs-updated-2026-12-03.json whatever it asks (the recording of the
daily fetch's kind of query), each BMKG feed its own recording, anything else 404. Every
request is logged to stderr. Standard library only: it runs in the Airflow image's Python too.
"""

from __future__ import annotations

import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

FIXTURES = Path(__file__).parent / "fixtures"
ROUTES = {
    "/fdsnws/event/1/query": "usgs-updated-2026-12-03.json",
    **{
        f"/DataMKG/TEWS/{feed}.json": f"bmkg-{feed}.json"
        for feed in ("autogempa", "gempaterkini", "gempadirasakan")
    },
}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        name = ROUTES.get(urlsplit(self.path).path)
        if name is None:
            self.send_error(404)
            return
        body = (FIXTURES / name).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def serve(port: int = 0) -> ThreadingHTTPServer:
    """A server on 127.0.0.1 (``port`` 0: any free one); call ``serve_forever`` on it."""
    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


if __name__ == "__main__":
    server = serve(int(sys.argv[1]) if len(sys.argv) > 1 else 8765)
    print(f"serving the recorded fixtures on http://127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()
