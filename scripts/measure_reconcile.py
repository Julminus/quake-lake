"""`quake-lake reconcile` on the real lake, then on a copy with one fetch taken out; write
docs/results/reconcile-<id>.json.

    uv run python scripts/measure_reconcile.py --lake lake --id s12ak \\
        --drop updated_20261118T181554Z_20261225T181554Z.json --work <a new folder>

Reads the lake and never writes to it. USGS is asked once: the second comparison reuses the
first one's answers. The copy is bronze without the --drop object, in --work, and a silver
built from it there.
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from collections import Counter
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quake_lake.fetch import FetchError, fetch
from quake_lake.reconcile import Report, reconcile
from quake_lake.silver import build_silver
from quake_lake.storage import LocalStorage


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", default="lake")
    p.add_argument("--id", required=True)
    p.add_argument("--drop", required=True, help="file name of the bronze object to leave out")
    p.add_argument("--work", required=True, help="a folder that doesn't exist yet")
    args = p.parse_args()
    lake, work = Path(args.lake), Path(args.work)
    now = datetime.now(UTC).replace(microsecond=0)
    answers: dict[str, bytes | FetchError] = {}
    requests: list[dict[str, Any]] = []

    def ask(url: str) -> bytes:
        started = time.perf_counter()
        try:
            answers[url] = fetch(url)
        except FetchError as e:
            answers[url] = e
        answer = answers[url]
        size = len(answer) if isinstance(answer, bytes) else None  # None: over the limit
        requests.append(
            {"url": url, "bytes": size, "seconds": round(time.perf_counter() - started, 1)}
        )
        return replay(url)

    def replay(url: str) -> bytes:
        answer = answers[url]
        if isinstance(answer, FetchError):
            raise answer
        return answer

    started = time.perf_counter()
    real = reconcile(
        LocalStorage(lake / "bronze"), LocalStorage(lake / "silver"), now=now, fetch=ask
    )
    seconds = time.perf_counter() - started

    shutil.copytree(lake / "bronze", work / "bronze")
    (dropped,) = (work / "bronze").rglob(args.drop)
    dropped.unlink()
    bronze, silver = LocalStorage(work / "bronze"), LocalStorage(work / "silver")
    build_silver(bronze, silver)
    copy = reconcile(bronze, silver, now=now, fetch=replay)

    report = {
        "measured_at": now.isoformat(),
        "requests": requests,
        "seconds": round(seconds, 1),
        "lake": _summary(real, now),
        "copy_without": args.drop,
        "copy": _summary(copy, now),
    }
    text = json.dumps(report, indent=2, default=str, ensure_ascii=False) + "\n"
    Path(f"docs/results/reconcile-{args.id}.json").write_text(text, newline="\n", encoding="utf-8")
    print({k: v for k, v in report.items() if k not in ("lake", "copy")})
    for s in (report["lake"], report["copy"]):
        print({k: v for k, v in s.items() if k not in ("missed", "newer")})


def _summary(r: Report, now: datetime) -> dict[str, Any]:
    return {
        "missed_by_kind": dict(Counter(d.kind for d in r.missed)),
        "newer_by_kind": dict(Counter(d.kind for d in r.newer)),
        "days_to_close": r.days(now),
        **asdict(r),
    }


if __name__ == "__main__":
    main()
