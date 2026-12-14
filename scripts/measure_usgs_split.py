"""Does the USGS fetch past the 20,000-event limit fit the ingest Lambda? Offline (S12p).

    python scripts/measure_usgs_split.py  # -> docs/results/usgs-split-s12p.json
    python scripts/measure_usgs_split.py --scale 2 --out docs/results/usgs-split-s12p-x2.json
    python scripts/measure_usgs_split.py --scale 1.43 --out docs/results/usgs-split-s12p-x1.43.json

Linux only (peak RSS from /proc, Lambda's CPU share from a systemd user scope); on
Windows run it in WSL with a Python that has boto3. Reads the bronze folder, never writes to
it, and asks no one on the internet:

1. The catalogue: every USGS event in the bronze folder's objects, the newest copy of each.
2. One local HTTP server plays both sides of the Lambda: USGS (the query's origin-time
   window, ``updatedafter``, gzip when asked, and HTTP 400 with USGS's own text past 20,000
   events, as recorded in tests/fixtures/usgs-over-limit-400.txt) and S3 (it takes PUTs and
   keeps only their sizes).
3. ``lambda_handler`` in fresh processes, each printing its peak RSS (VmHWM; S11's 51.3 MiB
   was ``ru_maxrss`` in AWS's image, scripts/measure_lambda.sh): imports only; a normal day
   (7 days of changes); and the whole catalogue changed (``days`` back to 2015, so the query
   is over the limit and splits). Then the last two again in a systemd scope with Lambda's
   CPU share for the memory in infra/ (MB / 1,769 of one CPU, S11's method) and that memory
   as a hard cap (``MemoryMax``, no swap): their duration, and that they stay under it.
   Last, the over-limit call three times in one process, as a warm Lambda reuses it.

``--scale 2`` serves every event twice (a second copy with its own id), a catalogue twice
today's, to see how the peak grows; ``--scale 1.43`` cuts today's catalogue into pieces just
under 20,000 events (the largest a piece can be, and the largest parse).
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import threading
from bisect import bisect_left, bisect_right
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from aws_cost import deployment  # noqa: E402  (the memory infra/ deploys, read the same way)

LIMIT = 20_000
HISTORY_START = datetime(2015, 1, 1, tzinfo=UTC)  # quake_lake.ingest's; the parent needs no boto3

# Runs in each fresh process: imports, the handler called `calls` times, its own peak RSS.
CHILD = r"""
import json, os, sys, time
def peak():
    # VmHWM: this process's peak RSS. Not ru_maxrss: Linux carries that across exec, so a
    # child of a big parent (this script, holding the catalogue) starts with the parent's.
    status = open("/proc/self/status").read()
    return round(int(status.split("VmHWM:")[1].split()[0]) / 1024, 1)  # kB
def cgroup_peak():  # the whole cgroup's, page cache included, as a container limit counts it
    path = "/sys/fs/cgroup" + open("/proc/self/cgroup").read().strip().split("::")[-1]
    try:
        return round(int(open(path + "/memory.peak").read()) / 2**20, 1)
    except OSError:
        return None
event, url, calls = json.loads(sys.argv[1]), sys.argv[2], int(sys.argv[3])
out = {"peak_at_start_mib": peak()}
t = time.perf_counter()
import ssl
from botocore.httpsession import get_cert_path
from quake_lake.handler import lambda_handler
os.environ["QUAKE_LAKE_USGS_URL"] = url  # the stand-in; wins over any already set
# The stand-in speaks plain HTTP; on AWS urllib (USGS) and botocore (S3) each load a CA
# bundle into a TLS context, so load both here and keep them alive (about 4 MiB).
tls = [ssl.create_default_context(), ssl.create_default_context(cafile=get_cert_path(True))]
out.update(import_seconds=round(time.perf_counter() - t, 3), peak_after_import_mib=peak())
if event is not None:
    out["peaks_mib"] = []  # after each call; more than one call is a warm Lambda reused
    for _ in range(calls):
        t, c = time.perf_counter(), time.process_time()
        r = lambda_handler(event)
        out.update(seconds=round(time.perf_counter() - t, 3),
            cpu_seconds=round(time.process_time() - c, 3), objects=len(r["objects"]),
            events=r["events"], bytes=sum(o["size"] for o in r["objects"]),
            largest_object=max((o["size"] for o in r["objects"]), default=0), peak_mib=peak())
        out["peaks_mib"].append(out["peak_mib"])
out["cgroup_peak_mib"] = cgroup_peak()
print(json.dumps(out))
"""


def catalogue(bronze: Path, scale: float = 1) -> tuple[list[tuple[int, int, str]], int]:
    """``[(time_ms, updated_ms, feature_json)]`` sorted by origin time, each event ``scale``
    times on average (copies get ids of their own; 1.43: every event once, 43 in each 100
    in time order twice), and the objects read."""
    newest: dict[str, dict[str, Any]] = {}
    paths = sorted((bronze / "source=usgs").rglob("*.json"))
    for path in paths:
        for f in json.loads(path.read_bytes())["features"]:
            old = newest.get(f["id"])
            if old is None or f["properties"]["updated"] >= old["properties"]["updated"]:
                newest[f["id"]] = f
    rows = [
        (
            f["properties"]["time"],
            f["properties"]["updated"],
            json.dumps(
                {**f, "id": f"{f['id']}x{k}" if k else f["id"]},
                separators=(",", ":"),
                ensure_ascii=False,
            ),
        )
        for i, f in enumerate(sorted(newest.values(), key=lambda f: f["properties"]["time"]))
        for k in range(int(scale) + (i % 100 < round(scale % 1 * 100)))
    ]
    return sorted(rows), len(paths)


def serve(rows: list[tuple[int, int, str]], over_limit: str) -> tuple[ThreadingHTTPServer, list]:
    times = [r[0] for r in rows]
    log: list[dict[str, Any]] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # boto3 keeps its connection open

        def do_GET(self) -> None:  # USGS
            q = {k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()}

            def ms(k: str) -> int:
                return int(datetime.fromisoformat(q[k]).replace(tzinfo=UTC).timestamp()) * 1000

            lo, hi = bisect_left(times, ms("starttime")), bisect_right(times, ms("endtime"))
            after = ms("updatedafter") if "updatedafter" in q else -1
            found = [r[2] for r in rows[lo:hi] if r[1] > after]
            if len(found) > LIMIT:
                status, kind = 400, "text/plain"
                body = re.sub(r"^\d+(?= matching)", str(len(found)), over_limit, flags=re.M)
                body = body.encode()
            else:
                status, kind = 200, "application/json"
                meta = {"title": "USGS Earthquakes", "status": 200, "count": len(found)}
                body = (
                    f'{{"type":"FeatureCollection","metadata":{json.dumps(meta)},'
                    f'"features":[{",".join(found)}]}}'
                ).encode()
            log.append({"start": q["starttime"], "end": q["endtime"], "status": status,
                        "events": len(found), "bytes": len(body)})  # fmt: skip
            gz = status == 200 and "gzip" in self.headers.get("Accept-Encoding", "")
            self._send(status, kind, gzip.compress(body) if gz else body, gz)

        def do_PUT(self) -> None:  # S3 PutObject
            size = len(self.rfile.read(int(self.headers["Content-Length"])))
            log.append({"put": urlsplit(self.path).path, "bytes": size})
            self._send(200, "application/xml", b"", False, '"0"')

        def _send(self, status: int, kind: str, body: bytes, gz: bool, etag: str = "") -> None:
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            if gz:
                self.send_header("Content-Encoding", "gzip")
            if etag:
                self.send_header("ETag", etag)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, log


def run(
    event: dict | None, port: int, cap: tuple[float, int] | None, calls: int, log: list
) -> dict:
    """One fresh process; ``cap`` = (CPU share, MB) runs it in a systemd scope with those limits."""
    url = f"http://127.0.0.1:{port}/fdsnws/event/1/query"
    cmd = [sys.executable, "-c", CHILD, json.dumps(event), url, str(calls)]
    if cap:
        share, mb = cap
        limits = [
            "-p",
            f"CPUQuota={share * 100:.2f}%",
            "-p",
            f"MemoryMax={mb}M",
            "-p",
            "MemorySwapMax=0",
        ]
        cmd = ["systemd-run", "--user", "--scope", "--quiet", *limits, *cmd]
    env = {
        "PATH": "/usr/bin:/bin",
        "PYTHONPATH": str(ROOT / "src"),
        "BRONZE_URI": "s3://measure/bronze",
        "AWS_ENDPOINT_URL_S3": f"http://127.0.0.1:{port}",
        "AWS_ACCESS_KEY_ID": "offline",
        "AWS_SECRET_ACCESS_KEY": "offline",
        "AWS_REGION": "ap-southeast-1",
        # systemd-run --user finds the user's manager through these
        **{
            k: v
            for k, v in os.environ.items()
            if k in ("XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
        },
    }
    del log[:]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    if p.returncode:
        raise SystemExit(f"{event} exited {p.returncode} (capped: {cap}):\n{p.stderr[-2000:]}")
    out = json.loads(p.stdout.splitlines()[-1])
    if not cap:  # uncapped, the cgroup is the whole session's
        del out["cgroup_peak_mib"]
    gets = [r for r in log if "status" in r]
    puts = [r for r in log if "put" in r]
    if event is not None:  # every piece served was stored (same sizes)
        served = [r["bytes"] for r in gets if r["status"] == 200]
        if sorted(served) != sorted(r["bytes"] for r in puts) or out["objects"] * calls != len(
            puts
        ):
            raise SystemExit(f"served {served}, stored {puts}")
    return {"event": event, "capped": bool(cap), "calls": calls, **out, "requests": gets}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", default="lake/bronze")
    p.add_argument("--out", default="docs/results/usgs-split-s12p.json")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--scale", type=float, default=1, help="serve each event this many times")
    args = p.parse_args()
    if sys.platform != "linux" or not shutil.which("systemd-run"):
        raise SystemExit("needs Linux with systemd (/proc VmHWM, CPUQuota): on Windows, use WSL")

    infra = ROOT / "infra"
    memory = deployment(
        (infra / "main.tf").read_text(encoding="utf-8"),
        (infra / "modules" / "ingest" / "main.tf").read_text(encoding="utf-8"),
    )["lambda_memory_mb"]
    share = memory / 1769  # Lambda's CPU share: 1,769 MB is one vCPU
    rows, objects = catalogue(Path(args.bronze), args.scale)
    fixture = (ROOT / "tests" / "fixtures" / "usgs-over-limit-400.txt").read_text(encoding="utf-8")
    if not re.search(r"^\d+ matching events exceeds", fixture, re.M):
        raise SystemExit("the recorded 400 no longer has the count where serve() replaces it")
    server, log = serve(rows, fixture)
    port = server.server_address[1]

    now = datetime.now(UTC)
    events = {
        "imports_only": None,
        "normal_day": {"sources": ["usgs"], "days": 7},
        "over_limit": {"sources": ["usgs"], "days": (now - HISTORY_START).days},
    }
    capped = f"_capped_{memory}_mb"
    kinds = [(n, e, None, 1) for n, e in events.items()]
    kinds += [(n + capped, events[n], (share, memory), 1) for n in ("normal_day", "over_limit")]
    kinds.append(("over_limit_warm_3_calls", events["over_limit"], None, 3))
    runs: dict[str, list[dict]] = {name: [] for name, *_ in kinds}
    for _ in range(args.repeats):  # interleaved, so drift hits each kind alike
        for name, event, cap, calls in kinds:
            runs[name].append(run(event, port, cap, calls, log))
    server.shutdown()

    summary = {
        name: {
            "peak_mib_max": max(r.get("peak_mib", r["peak_after_import_mib"]) for r in rs),
            "peak_after_import_mib_max": max(r["peak_after_import_mib"] for r in rs),
            "peak_at_start_mib_max": max(r["peak_at_start_mib"] for r in rs),
            **(
                {"cgroup_peak_mib_max": max(r["cgroup_peak_mib"] for r in rs)}
                if rs[0]["capped"]
                else {}
            ),
            **(
                {
                    "seconds_median": statistics.median(r["seconds"] for r in rs),
                    "cpu_seconds_median": statistics.median(r["cpu_seconds"] for r in rs),
                    "requests": len(rs[0]["requests"]) // rs[0]["calls"],  # per call
                    "largest_piece_events": max(
                        r["events"] for r in rs[0]["requests"] if r["status"] == 200
                    ),
                    "objects": rs[0]["objects"],
                    "events": rs[0]["events"],
                    "bytes": rs[0]["bytes"],
                    "largest_object": rs[0]["largest_object"],
                }
                if rs[0]["event"] is not None
                else {}
            ),
        }
        for name, rs in runs.items()
    }
    report = {
        "measured_at": now.replace(microsecond=0).isoformat(),
        "machine": f"{platform.system()} {platform.release()}, Python {platform.python_version()}",
        "boto3": subprocess.run(
            [sys.executable, "-c", "import boto3; print(boto3.__version__)"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip(),
        "bronze": args.bronze,
        "bronze_usgs_objects": objects,
        "scale": args.scale,
        "catalogue_events": len(rows),
        # Lambda's "MB" is MiB (GB-seconds bill memory / 1,024), as is systemd's MemoryMax=256M.
        "lambda_memory_mb": memory,
        "cpu_share": round(share, 4),
        **{
            f"{name}_peak_share_of_memory": round(summary[name]["peak_mib_max"] / memory, 3)
            for name in ("over_limit", "over_limit_warm_3_calls")
        },
        "summary": summary,
        "runs": runs,
    }
    Path(args.out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "runs"}, indent=2))


if __name__ == "__main__":
    main()
