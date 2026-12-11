"""Gold's marts as Parquet: one file per mart, read from the DuckDB file dbt builds.

For readers that can't share the DuckDB file with the `gold` task (DuckDB lets one process
write it), such as a dashboard in the compose stack, or Athena. Each file is written next to
its final name and then renamed over it, so a reader never sees a half-written one. The five
are replaced one at a time, so a reader joining two may briefly get one from each build.
On S3 (`export-gold --out s3://...`) each mart gets a folder instead, <mart>/part-0.parquet,
the layout Athena's tables in infra/ read; this flat local layout isn't.
"""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass
from pathlib import Path

import duckdb

# The tables in transform/models/marts/ (a test keeps the two in step).
MARTS = (
    "dim_province",
    "fct_earthquakes",
    "agg_daily_activity",
    "agg_daily_activity_local",
    "agg_province_magnitude",
)


@dataclass(frozen=True)
class Exported:
    table: str
    rows: int
    path: Path


def export_gold(gold: Path, out: Path) -> list[Exported]:
    """Write every mart in `gold` to `out/<mart>.parquet`."""
    if not gold.is_file():
        raise FileNotFoundError(f"no gold at {gold}: run `make gold` first")
    out.mkdir(parents=True, exist_ok=True)
    done = []
    with duckdb.connect(str(gold), read_only=True) as con:
        for table in MARTS:
            final = out / f"{table}.parquet"
            # Unique per call, as in LocalStorage.put: two overlapping exports never share a
            # temp file. shortcut: on Windows an open reader of a mart makes os.replace fail
            # (it raises; the old file stays). The dashboard with $GOLD_PARQUET is such a reader,
            # for milliseconds per load, so a clash is rare; the next export replaces it.
            # shortcut: a task killed mid-COPY (no `finally`) leaves its .tmp behind for good;
            # sweep them at the start once that happens in practice.
            tmp = out / f".{table}.parquet.{uuid.uuid4().hex[:8]}.tmp"
            try:
                # Table names are the constants above; the path is bound as a parameter.
                con.execute(f"COPY (SELECT * FROM {table}) TO $p (FORMAT parquet)", {"p": str(tmp)})
                os.replace(tmp, final)
            finally:
                tmp.unlink(missing_ok=True)  # only still there if the copy or rename failed
            rows = con.execute("SELECT count(*) FROM read_parquet($p)", {"p": str(final)})
            done.append(Exported(table, rows.fetchone()[0], final))  # type: ignore[index]
    return done
